//! unibus-nmea ingress CLI (proof + bench tool).
//!
//! Modes (receive-only):
//!   unibus-nmea file <path> <source_id>     replay a recorded NMEA file
//!   unibus-nmea stdin <source_id>           serial/USB via a pipe, e.g.
//!                                           `cat /dev/ttyACM0 | unibus-nmea stdin keelbit-a`
//!   unibus-nmea udp <addr> <source_id>      listen for UDP NMEA (Keelbit Wi-Fi,
//!                                           AIS-catcher forwarding), e.g. 0.0.0.0:10110
//!   unibus-nmea tcp <addr> <source_id>      connect to a TCP NMEA source
//!
//! Bench mode emits one JSON `unibus.stream.event.v1` value per line on
//! stdout. With `--bus-config <path>` (a ClientConfig JSON, schema_version
//! 2, capability `unibus.stream.source`) events publish to the Unibus hub
//! instead. Counters go to stderr on exit (file/stdin).

use std::io::{BufRead, BufReader, Read};
use std::net::{TcpStream, UdpSocket};
use std::time::{SystemTime, UNIX_EPOCH};
use unibus_nmea::{Adapter, EventSink, Policy, StreamEventOut};

/// Bench sink: one JSON stream event per line on stdout.
struct JsonLines;
impl EventSink for JsonLines {
    fn emit(&mut self, event: StreamEventOut) {
        println!(
            "{}",
            serde_json::to_string(&event).expect("event serializes")
        );
    }
}

/// Fleet sink: publish each event to the Unibus hub as a
/// `unibus.stream.event.v1` message. A publish failure is fatal (exit 1)
/// so the supervisor restarts and re-registers rather than silently
/// dropping a live feed.
struct BusSink {
    client: unibus::client::Client,
}
impl EventSink for BusSink {
    fn emit(&mut self, event: StreamEventOut) {
        let publish = (|| -> anyhow::Result<()> {
            let message =
                unibus::Message::new(unibus::STREAM_EVENT_KIND, serde_json::to_value(&event)?);
            let envelope = self.client.envelope(None, message)?;
            self.client.send(&envelope, &[])
        })();
        if let Err(error) = publish {
            eprintln!("unibus publish failed, exiting for supervisor restart: {error:#}");
            std::process::exit(1);
        }
    }
}

enum Sink {
    JsonLines(JsonLines),
    Bus(Box<BusSink>),
}
impl EventSink for Sink {
    fn emit(&mut self, event: StreamEventOut) {
        match self {
            Sink::JsonLines(sink) => sink.emit(event),
            Sink::Bus(sink) => sink.emit(event),
        }
    }
}

/// Extract `--bus-config <path>` from args (any position), returning the
/// remaining positional args and the optional config path.
fn extract_bus_config(args: &[String]) -> anyhow::Result<(Vec<String>, Option<String>)> {
    let mut positional = Vec::new();
    let mut bus_config = None;
    let mut iter = args.iter();
    while let Some(arg) = iter.next() {
        if arg == "--bus-config" {
            let path = iter
                .next()
                .ok_or_else(|| anyhow::anyhow!("--bus-config requires a path"))?;
            anyhow::ensure!(bus_config.is_none(), "--bus-config given twice");
            bus_config = Some(path.clone());
        } else {
            positional.push(arg.clone());
        }
    }
    Ok((positional, bus_config))
}

/// Load and validate a bus config, connect, and return the sink plus the
/// installation id the adapter should stamp on events. Accepts a flat
/// ClientConfig JSON or a frigate-style `{ "bus": { ... } }` wrapper.
fn connect_bus(path: &str) -> anyhow::Result<(Sink, String)> {
    let raw = std::fs::read(path).map_err(|e| anyhow::anyhow!("read bus config {path}: {e}"))?;
    let value: serde_json::Value = serde_json::from_slice(&raw)
        .map_err(|e| anyhow::anyhow!("parse bus config {path}: {e}"))?;
    let bus = value.get("bus").cloned().unwrap_or(value);
    let mut config: unibus::client::ClientConfig = serde_json::from_value(bus)
        .map_err(|e| anyhow::anyhow!("bus config {path} is not a ClientConfig: {e}"))?;
    config.resolve_token_file(std::path::Path::new(path));
    anyhow::ensure!(
        config.schema_version == 2,
        "bus config schema_version must be 2, got {}",
        config.schema_version
    );
    anyhow::ensure!(
        config
            .capabilities
            .iter()
            .any(|cap| cap == unibus::STREAM_SOURCE_CAPABILITY),
        "bus config capabilities must include {:?}",
        unibus::STREAM_SOURCE_CAPABILITY
    );
    let installation = config.installation_id.clone();
    let client = unibus::client::Client::connect(config)?;
    Ok((Sink::Bus(Box::new(BusSink { client })), installation))
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

fn main() {
    let raw_args: Vec<String> = std::env::args().skip(1).collect();
    let (args, bus_config) = match extract_bus_config(&raw_args) {
        Ok(parsed) => parsed,
        Err(error) => {
            eprintln!("{error:#}");
            std::process::exit(2);
        }
    };
    let (mut sink, installation) = match &bus_config {
        Some(path) => match connect_bus(path) {
            Ok(connected) => connected,
            Err(error) => {
                eprintln!("--bus-config {path}: {error:#}");
                std::process::exit(1);
            }
        },
        None => (
            Sink::JsonLines(JsonLines),
            std::env::var("RADIOMAN_INSTALLATION_ID").unwrap_or_else(|_| "home".into()),
        ),
    };
    let mut adapter = Adapter::new(installation, Policy::default());

    match args.first().map(String::as_str) {
        Some("file") => {
            let path = args.get(1).expect("usage: file <path> <source_id>");
            let source = args.get(2).map(String::as_str).unwrap_or("file");
            let text = std::fs::read_to_string(path).expect("read NMEA file");
            for line in text.lines() {
                adapter.ingest_line(source, "file", line, now_ms(), &mut sink);
            }
        }
        Some("stdin") => {
            let source = args.get(1).map(String::as_str).unwrap_or("serial");
            for line in BufReader::new(std::io::stdin()).lines() {
                let line = line.expect("read stdin");
                adapter.ingest_line(source, "serial", &line, now_ms(), &mut sink);
            }
        }
        Some("udp") => {
            let addr = args.get(1).expect("usage: udp <addr> <source_id>");
            let source = args.get(2).map(String::as_str).unwrap_or("udp");
            let socket = UdpSocket::bind(addr).expect("bind UDP");
            eprintln!("unibus-nmea listening udp {addr} source={source}");
            let mut buf = [0u8; 2048];
            loop {
                let (n, _peer) = socket.recv_from(&mut buf).expect("udp recv");
                let text = String::from_utf8_lossy(&buf[..n]);
                for line in text.lines() {
                    adapter.ingest_line(source, "udp", line, now_ms(), &mut sink);
                }
            }
        }
        Some("tcp") => {
            let addr = args.get(1).expect("usage: tcp <addr> <source_id>");
            let source = args.get(2).map(String::as_str).unwrap_or("tcp");
            let mut stream = TcpStream::connect(addr).expect("connect TCP NMEA source");
            let mut text = String::new();
            stream.read_to_string(&mut text).expect("read TCP");
            for line in text.lines() {
                adapter.ingest_line(source, "tcp", line, now_ms(), &mut sink);
            }
        }
        _ => {
            eprintln!("usage: unibus-nmea [--bus-config <path>] <file|stdin|udp|tcp> ...");
            std::process::exit(2);
        }
    }
    eprintln!(
        "counters {}",
        serde_json::to_string(&adapter.counters).expect("counters serialize")
    );
}
