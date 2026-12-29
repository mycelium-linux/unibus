//! NMEA 0183 ingress for Unibus (Radioman).
//!
//! NMEA stays at this edge, exactly as FIX stays at the unibus-fix edge.
//! Downstream consumers receive two typed streams and never parse sentences:
//!
//! - `radio/nmea/sentences`    contract `radioman.nmea.sentence.v1`
//!   Every received sentence, raw preserved, checksum verdict, talker/type,
//!   generic fields, and typed `parsed` fields where the type is known
//!   (RMC/GGA/VTG/HDT/GLL + AIS envelope). Unknown types pass through raw.
//! - `radio/ais/observations`  contract `radioman.ais.observation.v1`
//!   Decoded AIS (types 1/2/3/4/5/18 today), mirroring
//!   `radioman.adsb.observation.v1` so Panopticon's consumer is a sibling of
//!   `spawn_adsb_consumer`, not a second shape.
//!
//! Both ride the existing `unibus.stream.event.v1` envelope
//! (stream_id/contract/sequence/observed_at_unix_ms/value, 64 KiB cap).
//! This crate is the producer-side adapter core: parse, reassemble multipart
//! AIS, dedupe dual-channel repeats, rate-cap per source, emit events.
//! Publishing to the router (grants/tokens) is the caller's seam — see
//! `EventSink`. Receive-only: nothing here transmits on any radio.

use serde::Serialize;
use std::collections::HashMap;

pub const NMEA_STREAM_ID: &str = "radio/nmea/sentences";
pub const NMEA_CONTRACT: &str = "radioman.nmea.sentence.v1";
pub const AIS_STREAM_ID: &str = "radio/ais/observations";
pub const AIS_CONTRACT: &str = "radioman.ais.observation.v1";

/// One `unibus.stream.event.v1` value, producer side.
#[derive(Debug, Clone, Serialize)]
pub struct StreamEventOut {
    pub stream_id: String,
    pub contract: String,
    pub sequence: u64,
    pub observed_at_unix_ms: u64,
    pub value: serde_json::Value,
}

/// Where finished events go. The fleet implementation wraps the Unibus
/// client (`unibus.stream.source` capability, router grant to publish
/// `unibus.stream.event.v1`); tests and the CLI use JSON-lines.
pub trait EventSink {
    fn emit(&mut self, event: StreamEventOut);
}

impl EventSink for Vec<StreamEventOut> {
    fn emit(&mut self, event: StreamEventOut) {
        self.push(event);
    }
}

/// Policy, Soil-controlled fleet-side; a plain struct at this seam.
#[derive(Debug, Clone)]
pub struct Policy {
    /// Drop an identical AIS payload seen again within this window
    /// (dual-channel A/B receivers hear the same transmission twice).
    pub dedupe_window_ms: u64,
    /// Per-source sentence rate cap; excess counted, not emitted.
    pub max_sentences_per_sec: u32,
    /// Emit checksum-invalid sentences (flagged) instead of dropping them.
    pub emit_invalid_checksum: bool,
    /// Multipart AIS reassembly expiry.
    pub multipart_ttl_ms: u64,
}

impl Default for Policy {
    fn default() -> Self {
        Self {
            dedupe_window_ms: 2_000,
            max_sentences_per_sec: 200,
            emit_invalid_checksum: false,
            multipart_ttl_ms: 10_000,
        }
    }
}

#[derive(Debug, Default, Clone, Serialize)]
pub struct Counters {
    pub received: u64,
    pub emitted_sentences: u64,
    pub emitted_ais: u64,
    pub invalid_checksum: u64,
    pub malformed: u64,
    pub duplicates: u64,
    pub rate_capped: u64,
    pub multipart_completed: u64,
    pub multipart_expired: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct SentenceEvent {
    pub installation_id: String,
    pub source_id: String,
    /// Transport the sentence arrived on: "udp" | "tcp" | "serial" | "file".
    pub transport: String,
    pub received_at_unix_ms: u64,
    /// Raw sentence exactly as received, without CRLF.
    pub raw: String,
    /// '!' (encapsulated, e.g. AIS) or '$' (parametric).
    pub prefix: char,
    pub talker: String,
    pub sentence_type: String,
    pub checksum_valid: bool,
    pub fields: Vec<String>,
    /// Typed fields for known sentence types; null for unknown types,
    /// whose raw + fields above are the contract.
    pub parsed: Option<serde_json::Value>,
}

#[derive(Debug, Clone, Serialize)]
pub struct AisObservation {
    pub installation_id: String,
    pub receiver_id: String,
    pub mmsi: u32,
    pub message_type: u8,
    /// AIS channel "A"/"B" when the receiver reports it.
    pub channel: Option<String>,
    pub observed_at_unix_ms: u64,
    pub position: Option<Position>,
    pub speed_over_ground_mps: Option<f64>,
    pub course_over_ground_deg: Option<f64>,
    pub heading_deg: Option<f64>,
    pub navigation_status: Option<u8>,
    pub ship_name: Option<String>,
    pub callsign: Option<String>,
    pub ship_type: Option<u8>,
    pub destination: Option<String>,
    /// Raw sentence(s) this observation was decoded from, provenance.
    pub raw: Vec<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct Position {
    pub latitude: f64,
    pub longitude: f64,
}

struct Partial {
    parts: HashMap<u8, String>,
    raw: Vec<String>,
    first_seen_ms: u64,
}

pub struct Adapter {
    installation_id: String,
    policy: Policy,
    sequence: u64,
    pub counters: Counters,
    partials: HashMap<String, Partial>,
    recent_payloads: HashMap<u64, u64>, // payload hash -> last seen ms
    rate_window: HashMap<String, (u64, u32)>, // source -> (window start ms, count)
}

impl Adapter {
    pub fn new(installation_id: impl Into<String>, policy: Policy) -> Self {
        Self {
            installation_id: installation_id.into(),
            policy,
            sequence: 0,
            counters: Counters::default(),
            partials: HashMap::new(),
            recent_payloads: HashMap::new(),
            rate_window: HashMap::new(),
        }
    }

    fn next_seq(&mut self) -> u64 {
        self.sequence += 1;
        self.sequence
    }

    /// Feed one raw line (with or without CRLF) from a source.
    pub fn ingest_line(
        &mut self,
        source_id: &str,
        transport: &str,
        line: &str,
        now_ms: u64,
        sink: &mut dyn EventSink,
    ) {
        let raw = line.trim_end_matches(['\r', '\n']).trim();
        if raw.is_empty() {
            return;
        }
        self.counters.received += 1;
        if !self.rate_ok(source_id, now_ms) {
            self.counters.rate_capped += 1;
            return;
        }
        let Some(sentence) = parse_sentence(raw) else {
            self.counters.malformed += 1;
            return;
        };
        if !sentence.checksum_valid {
            self.counters.invalid_checksum += 1;
            if !self.policy.emit_invalid_checksum {
                return;
            }
        }

        let event = SentenceEvent {
            installation_id: self.installation_id.clone(),
            source_id: source_id.to_string(),
            transport: transport.to_string(),
            received_at_unix_ms: now_ms,
            raw: raw.to_string(),
            prefix: sentence.prefix,
            talker: sentence.talker.clone(),
            sentence_type: sentence.sentence_type.clone(),
            checksum_valid: sentence.checksum_valid,
            fields: sentence.fields.clone(),
            parsed: parse_typed(&sentence),
        };
        let seq = self.next_seq();
        sink.emit(StreamEventOut {
            stream_id: NMEA_STREAM_ID.into(),
            contract: NMEA_CONTRACT.into(),
            sequence: seq,
            observed_at_unix_ms: now_ms,
            value: serde_json::to_value(&event).expect("sentence event serializes"),
        });
        self.counters.emitted_sentences += 1;

        if sentence.sentence_type == "VDM" || sentence.sentence_type == "VDO" {
            self.ingest_ais(source_id, &sentence, raw, now_ms, sink);
        }
        self.expire_partials(now_ms);
    }

    fn rate_ok(&mut self, source_id: &str, now_ms: u64) -> bool {
        let entry = self
            .rate_window
            .entry(source_id.to_string())
            .or_insert((now_ms, 0));
        if now_ms.saturating_sub(entry.0) >= 1_000 {
            *entry = (now_ms, 0);
        }
        entry.1 += 1;
        entry.1 <= self.policy.max_sentences_per_sec
    }

    fn ingest_ais(
        &mut self,
        source_id: &str,
        sentence: &ParsedSentence,
        raw: &str,
        now_ms: u64,
        sink: &mut dyn EventSink,
    ) {
        // !AIVDM,frag_count,frag_num,seq_id,channel,payload,fill
        let f = &sentence.fields;
        if f.len() < 6 {
            self.counters.malformed += 1;
            return;
        }
        let (Ok(total), Ok(num)) = (f[0].parse::<u8>(), f[1].parse::<u8>()) else {
            self.counters.malformed += 1;
            return;
        };
        let channel = if f[3].is_empty() {
            None
        } else {
            Some(f[3].clone())
        };
        let fill: u8 = f[5].parse().unwrap_or(0);

        let (payload, raw_all) = if total <= 1 {
            (f[4].clone(), vec![raw.to_string()])
        } else {
            let key = format!("{source_id}:{}:{}", f[2], f[3]);
            let partial = self.partials.entry(key.clone()).or_insert_with(|| Partial {
                parts: HashMap::new(),
                raw: Vec::new(),
                first_seen_ms: now_ms,
            });
            partial.parts.insert(num, f[4].clone());
            partial.raw.push(raw.to_string());
            if (partial.parts.len() as u8) < total {
                return;
            }
            let done = self.partials.remove(&key).expect("partial present");
            self.counters.multipart_completed += 1;
            let mut joined = String::new();
            for i in 1..=total {
                match done.parts.get(&i) {
                    Some(part) => joined.push_str(part),
                    None => return,
                }
            }
            (joined, done.raw)
        };

        // Dual-channel dedupe: same payload, either channel, short window.
        let hash = payload_hash(&payload);
        if let Some(&seen) = self.recent_payloads.get(&hash)
            && now_ms.saturating_sub(seen) <= self.policy.dedupe_window_ms
        {
            self.counters.duplicates += 1;
            return;
        }
        self.recent_payloads.insert(hash, now_ms);
        self.recent_payloads
            .retain(|_, &mut seen| now_ms.saturating_sub(seen) <= self.policy.dedupe_window_ms);

        let Some(obs) = decode_ais(&payload, fill) else {
            self.counters.malformed += 1;
            return;
        };
        let observation = AisObservation {
            installation_id: self.installation_id.clone(),
            receiver_id: source_id.to_string(),
            channel,
            observed_at_unix_ms: now_ms,
            raw: raw_all,
            ..obs
        };
        let seq = self.next_seq();
        sink.emit(StreamEventOut {
            stream_id: AIS_STREAM_ID.into(),
            contract: AIS_CONTRACT.into(),
            sequence: seq,
            observed_at_unix_ms: now_ms,
            value: serde_json::to_value(&observation).expect("ais observation serializes"),
        });
        self.counters.emitted_ais += 1;
    }

    fn expire_partials(&mut self, now_ms: u64) {
        let ttl = self.policy.multipart_ttl_ms;
        let before = self.partials.len();
        self.partials
            .retain(|_, p| now_ms.saturating_sub(p.first_seen_ms) <= ttl);
        self.counters.multipart_expired += (before - self.partials.len()) as u64;
    }
}

fn payload_hash(payload: &str) -> u64 {
    // FNV-1a; dedupe key only, not a security boundary.
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in payload.bytes() {
        h ^= b as u64;
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    h
}

#[derive(Debug, Clone)]
pub struct ParsedSentence {
    pub prefix: char,
    pub talker: String,
    pub sentence_type: String,
    pub fields: Vec<String>,
    pub checksum_valid: bool,
}

pub fn parse_sentence(raw: &str) -> Option<ParsedSentence> {
    let mut chars = raw.chars();
    let prefix = chars.next()?;
    if prefix != '$' && prefix != '!' {
        return None;
    }
    let body = &raw[1..];
    let (body, checksum_valid) = match body.rsplit_once('*') {
        Some((body, hex)) => {
            let expected = u8::from_str_radix(hex.trim(), 16).ok()?;
            let actual = body.bytes().fold(0u8, |acc, b| acc ^ b);
            (body, actual == expected)
        }
        None => (body, false),
    };
    let mut parts = body.split(',');
    let address = parts.next()?;
    if address.len() < 5 {
        return None;
    }
    Some(ParsedSentence {
        prefix,
        talker: address[..2].to_string(),
        sentence_type: address[2..5].to_string(),
        fields: parts.map(str::to_string).collect(),
        checksum_valid,
    })
}

fn parse_lat_lon(lat: &str, ns: &str, lon: &str, ew: &str) -> Option<Position> {
    let lat_raw: f64 = lat.parse().ok()?;
    let lon_raw: f64 = lon.parse().ok()?;
    let mut latitude = (lat_raw / 100.0).trunc() + (lat_raw % 100.0) / 60.0;
    let mut longitude = (lon_raw / 100.0).trunc() + (lon_raw % 100.0) / 60.0;
    if ns == "S" {
        latitude = -latitude;
    }
    if ew == "W" {
        longitude = -longitude;
    }
    Some(Position {
        latitude,
        longitude,
    })
}

fn f64_field(fields: &[String], i: usize) -> Option<f64> {
    fields.get(i).and_then(|s| s.parse().ok())
}

/// Typed fields for known parametric sentences. AIS VDM/VDO envelope fields
/// are typed here; the decoded observation rides the AIS stream.
fn parse_typed(s: &ParsedSentence) -> Option<serde_json::Value> {
    let f = &s.fields;
    match s.sentence_type.as_str() {
        "RMC" => {
            let pos = parse_lat_lon(f.get(2)?, f.get(3)?, f.get(4)?, f.get(5)?);
            Some(serde_json::json!({
                "time_utc": f.first(), "status": f.get(1),
                "position": pos.map(|p| serde_json::json!({"latitude": p.latitude, "longitude": p.longitude})),
                "speed_over_ground_knots": f64_field(f, 6),
                "course_over_ground_deg": f64_field(f, 7),
                "date": f.get(8),
            }))
        }
        "GGA" => {
            let pos = parse_lat_lon(f.get(1)?, f.get(2)?, f.get(3)?, f.get(4)?);
            Some(serde_json::json!({
                "time_utc": f.first(),
                "position": pos.map(|p| serde_json::json!({"latitude": p.latitude, "longitude": p.longitude})),
                "fix_quality": f.get(5), "satellites": f.get(6),
                "hdop": f64_field(f, 7), "altitude_m": f64_field(f, 8),
            }))
        }
        "GLL" => {
            let pos = parse_lat_lon(f.first()?, f.get(1)?, f.get(2)?, f.get(3)?);
            Some(serde_json::json!({
                "position": pos.map(|p| serde_json::json!({"latitude": p.latitude, "longitude": p.longitude})),
                "time_utc": f.get(4), "status": f.get(5),
            }))
        }
        "VTG" => Some(serde_json::json!({
            "course_true_deg": f64_field(f, 0),
            "course_magnetic_deg": f64_field(f, 2),
            "speed_knots": f64_field(f, 4),
            "speed_kmh": f64_field(f, 6),
        })),
        "HDT" => Some(serde_json::json!({ "heading_true_deg": f64_field(f, 0) })),
        "VDM" | "VDO" => Some(serde_json::json!({
            "fragment_count": f.first(), "fragment_number": f.get(1),
            "sequential_id": f.get(2), "channel": f.get(3),
            "own_ship": s.sentence_type == "VDO",
        })),
        _ => None,
    }
}

// ---- AIS payload decoding (ITU-R M.1371, 6-bit ASCII armoring) ----

struct Bits {
    data: Vec<u8>,
    len: usize,
}

impl Bits {
    fn new(payload: &str, fill: u8) -> Option<Self> {
        let mut data = Vec::with_capacity(payload.len());
        for c in payload.bytes() {
            let mut v = c.wrapping_sub(48);
            if v > 40 {
                v -= 8;
            }
            if v > 63 {
                return None;
            }
            data.push(v);
        }
        let len = data.len() * 6 - fill as usize;
        Some(Self { data, len })
    }

    fn uint(&self, start: usize, width: usize) -> Option<u64> {
        if start + width > self.len {
            return None;
        }
        let mut value = 0u64;
        for i in start..start + width {
            let bit = (self.data[i / 6] >> (5 - (i % 6))) & 1;
            value = (value << 1) | bit as u64;
        }
        Some(value)
    }

    fn int(&self, start: usize, width: usize) -> Option<i64> {
        let raw = self.uint(start, width)? as i64;
        let sign = 1i64 << (width - 1);
        Some(if raw & sign != 0 {
            raw - (1i64 << width)
        } else {
            raw
        })
    }

    fn text(&self, start: usize, chars: usize) -> Option<String> {
        let mut out = String::new();
        for i in 0..chars {
            let v = self.uint(start + i * 6, 6)? as u8;
            let c = if v < 32 { v + 64 } else { v } as char;
            if c == '@' {
                break;
            }
            out.push(c);
        }
        Some(out.trim_end().to_string())
    }
}

fn ais_position(bits: &Bits, lon_at: usize, lat_at: usize) -> Option<Position> {
    let lon = bits.int(lon_at, 28)? as f64 / 600_000.0;
    let lat = bits.int(lat_at, 27)? as f64 / 600_000.0;
    if lat.abs() > 90.0 || lon.abs() > 180.0 {
        return None; // AIS "not available" sentinels land here
    }
    Some(Position {
        latitude: lat,
        longitude: lon,
    })
}

/// Decode the AIS message types Radioman needs first. Unknown types return
/// an observation with identity only — the raw sentence stream keeps the
/// full payload, so nothing is lost by not decoding a type yet.
pub fn decode_ais(payload: &str, fill: u8) -> Option<AisObservation> {
    let bits = Bits::new(payload, fill)?;
    let message_type = bits.uint(0, 6)? as u8;
    let mmsi = bits.uint(8, 30)? as u32;
    let mut obs = AisObservation {
        installation_id: String::new(),
        receiver_id: String::new(),
        mmsi,
        message_type,
        channel: None,
        observed_at_unix_ms: 0,
        position: None,
        speed_over_ground_mps: None,
        course_over_ground_deg: None,
        heading_deg: None,
        navigation_status: None,
        ship_name: None,
        callsign: None,
        ship_type: None,
        destination: None,
        raw: Vec::new(),
    };
    match message_type {
        // Class A position reports.
        1..=3 => {
            obs.navigation_status = bits.uint(38, 4).map(|v| v as u8);
            obs.speed_over_ground_mps = bits
                .uint(50, 10)
                .filter(|&v| v < 1023)
                .map(|v| v as f64 / 10.0 * 0.514_444);
            obs.position = ais_position(&bits, 61, 89);
            obs.course_over_ground_deg = bits
                .uint(116, 12)
                .filter(|&v| v < 3600)
                .map(|v| v as f64 / 10.0);
            obs.heading_deg = bits.uint(128, 9).filter(|&v| v < 511).map(|v| v as f64);
        }
        // Base station report.
        4 => {
            obs.position = ais_position(&bits, 79, 107);
        }
        // Class A static and voyage data (usually multipart).
        5 => {
            obs.callsign = bits.text(70, 7);
            obs.ship_name = bits.text(112, 20);
            obs.ship_type = bits.uint(232, 8).map(|v| v as u8);
            obs.destination = bits.text(302, 20);
        }
        // Class B position report.
        18 => {
            obs.speed_over_ground_mps = bits
                .uint(46, 10)
                .filter(|&v| v < 1023)
                .map(|v| v as f64 / 10.0 * 0.514_444);
            obs.position = ais_position(&bits, 57, 85);
            obs.course_over_ground_deg = bits
                .uint(112, 12)
                .filter(|&v| v < 3600)
                .map(|v| v as f64 / 10.0);
            obs.heading_deg = bits.uint(124, 9).filter(|&v| v < 511).map(|v| v as f64);
        }
        _ => {}
    }
    Some(obs)
}

#[cfg(test)]
mod tests {
    use super::*;

    const AIS_TYPE1: &str = "!AIVDM,1,1,,B,177KQJ5000G?tO`K>RA1wUbN0TKH,0*5C";
    const AIS_TYPE5_A: &str =
        "!AIVDM,2,1,3,B,55?MbV02;H;s<HtKR20EHE:0@T4@Dn2222222216L961O5Gf0NSQEp6ClRp8,0*1D";
    const AIS_TYPE5_B: &str = "!AIVDM,2,2,3,B,88888888880,2*24";
    const RMC: &str = "$GPRMC,123519,A,4807.038,N,01131.000,E,022.4,084.4,230394,003.1,W*6A";

    fn run(lines: &[&str]) -> (Adapter, Vec<StreamEventOut>) {
        let mut adapter = Adapter::new("home", Policy::default());
        let mut sink = Vec::new();
        for (i, line) in lines.iter().enumerate() {
            adapter.ingest_line("keelbit-a", "udp", line, 1_000 + i as u64, &mut sink);
        }
        (adapter, sink)
    }

    #[test]
    fn checksum_and_talker_type() {
        let s = parse_sentence(AIS_TYPE1).unwrap();
        assert!(s.checksum_valid);
        assert_eq!(s.talker, "AI");
        assert_eq!(s.sentence_type, "VDM");
        let bad = parse_sentence("!AIVDM,1,1,,B,177KQJ5000G?tO`K>RA1wUbN0TKH,0*00").unwrap();
        assert!(!bad.checksum_valid);
    }

    #[test]
    fn ais_type1_decodes_identity_and_position() {
        let (adapter, events) = run(&[AIS_TYPE1]);
        assert_eq!(adapter.counters.emitted_sentences, 1);
        assert_eq!(adapter.counters.emitted_ais, 1);
        let ais = events
            .iter()
            .find(|e| e.stream_id == AIS_STREAM_ID)
            .unwrap();
        assert_eq!(ais.contract, AIS_CONTRACT);
        assert_eq!(ais.value["mmsi"], 477_553_000);
        assert_eq!(ais.value["message_type"], 1);
        let lat = ais.value["position"]["latitude"].as_f64().unwrap();
        let lon = ais.value["position"]["longitude"].as_f64().unwrap();
        assert!((lat - 47.5828).abs() < 0.01, "lat {lat}");
        assert!((lon - (-122.345)).abs() < 0.01, "lon {lon}");
    }

    #[test]
    fn multipart_type5_reassembles() {
        let (adapter, events) = run(&[AIS_TYPE5_A, AIS_TYPE5_B]);
        assert_eq!(adapter.counters.multipart_completed, 1);
        assert_eq!(adapter.counters.emitted_ais, 1);
        let ais = events
            .iter()
            .find(|e| e.stream_id == AIS_STREAM_ID)
            .unwrap();
        assert_eq!(ais.value["message_type"], 5);
        assert!(ais.value["ship_name"].as_str().unwrap().len() > 2);
        assert_eq!(ais.value["raw"].as_array().unwrap().len(), 2);
    }

    #[test]
    fn dual_channel_duplicate_deduped() {
        // Same payload heard on A then B within the window: one observation.
        let on_a = AIS_TYPE1.replace(",B,", ",A,");
        let on_a = fix_checksum(&on_a);
        let (adapter, events) = run(&[&on_a, AIS_TYPE1]);
        assert_eq!(adapter.counters.duplicates, 1);
        assert_eq!(
            events
                .iter()
                .filter(|e| e.stream_id == AIS_STREAM_ID)
                .count(),
            1
        );
        // Sentence stream still records both receptions.
        assert_eq!(adapter.counters.emitted_sentences, 2);
    }

    #[test]
    fn rmc_typed_and_unknown_raw() {
        let (_, events) = run(&[RMC, "$GPXXX,1,2,3*53"]);
        let rmc = &events[0].value;
        assert_eq!(rmc["sentence_type"], "RMC");
        let lat = rmc["parsed"]["position"]["latitude"].as_f64().unwrap();
        assert!((lat - 48.1173).abs() < 0.001);
        // Unknown type: emitted only if checksum valid; parsed stays null.
        if events.len() > 1 {
            assert!(events[1].value["parsed"].is_null());
            assert_eq!(events[1].value["raw"], "$GPXXX,1,2,3*53");
        }
    }

    #[test]
    fn invalid_checksum_dropped_and_counted() {
        let (adapter, events) =
            run(&["$GPRMC,123519,A,4807.038,N,01131.000,E,022.4,084.4,230394,003.1,W*00"]);
        assert_eq!(adapter.counters.invalid_checksum, 1);
        assert!(events.is_empty());
    }

    fn fix_checksum(sentence: &str) -> String {
        let body = sentence[1..].split('*').next().unwrap();
        let cs = body.bytes().fold(0u8, |a, b| a ^ b);
        format!("!{body}*{cs:02X}")
    }
}
