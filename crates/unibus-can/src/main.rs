//! unibus-can ingress CLI (proof + bench tool). Listen-only: no TX path.
//!
//!   unibus-can replay <candump.log> [file.dbc]   recorded candump replay
//!   unibus-can stdin [file.dbc]                  live pipe, e.g.
//!     candump -L can0 | unibus-can stdin sample.dbc
//!
//! Buses named n2k* are declared NMEA 2000 for the bridge decode in this
//! bench tool; fleet policy declares bus kinds per interface explicitly.
//! Native SocketCAN ingress (listen-only interface, error frames, FD) is
//! the next step; candump pipe covers bench use. Bench mode emits JSON
//! stream events on stdout; with `--bus-config <path>` (a ClientConfig
//! JSON, schema_version 2, capability `unibus.stream.source`) events
//! publish to the Unibus hub instead. Counters on stderr. Listen-only
//! either way: publishing to Unibus never transmits onto a CAN bus.

use std::io::BufRead;
use std::time::{SystemTime, UNIX_EPOCH};
use unibus_can::{Adapter, BusKind, Dbc, EventSink, Policy, StreamEventOut};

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
    for bus in ["n2k0", "n2k1"] {
        adapter.declare_bus(bus, BusKind::Nmea2000);
    }

    let load_dbc = |adapter: &mut Adapter, path: Option<&String>| {
        if let Some(path) = path {
            let text = std::fs::read_to_string(path).expect("read DBC");
            adapter.load_dbc(Dbc::parse(&text));
        }
    };

    match args.first().map(String::as_str) {
        Some("replay") => {
            let path = args.get(1).expect("usage: replay <candump.log> [file.dbc]");
            load_dbc(&mut adapter, args.get(2));
            let text = std::fs::read_to_string(path).expect("read candump log");
            // Replay at recorded cadence compressed: 10ms per line so
            // coalescing behavior is visible without waiting.
            for (i, line) in text.lines().enumerate() {
                adapter.ingest_candump_line(line, 1_000 + (i as u64) * 10, &mut sink);
            }
        }
        Some("stdin") => {
            load_dbc(&mut adapter, args.get(1));
            for line in std::io::stdin().lock().lines() {
                adapter.ingest_candump_line(&line.expect("read stdin"), now_ms(), &mut sink);
            }
        }
        _ => {
            eprintln!("usage: unibus-can [--bus-config <path>] <replay|stdin> ...");
            std::process::exit(2);
        }
    }
    eprintln!(
        "counters {}",
        serde_json::to_string(&adapter.counters).expect("counters serialize")
    );
}
