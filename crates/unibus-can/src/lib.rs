//! CAN ingress for Unibus (Radioman). Listen-only by construction:
//! this crate exposes no transmit API at all. A SocketCAN interface feeding
//! it is configured `listen-only on` at the OS level; transmitting onto any
//! bus requires Avery's explicit go per bus and a different, gated path.
//!
//! Three streams on the existing `unibus.stream.event.v1` envelope, layered
//! so decoded views never replace the raw record:
//!
//! - `bus/can/frames`        `radioman.can.frame.v1`
//!   Raw frames: bus/asset id, CAN ID, extended/RTR/FD flags, DLC, payload
//!   hex, receive timestamp. Coalesced per (bus, ID) under policy — CAN
//!   buses run thousands of frames/sec and Unibus is not a logic analyzer;
//!   suppressed counts ride in counters, latest frame wins.
//! - `bus/can/signals`       `radioman.can.signal.v1`
//!   DBC-decoded signals (message + signal name, physical value, unit),
//!   emitted on change beyond deadband. Raw frame remains the record.
//! - `bus/nmea2000/messages` `radioman.nmea2000.message.v1`
//!   The bridge case: NMEA 2000 is CAN (250 kbit/s, 29-bit IDs, J1939-style
//!   PGNs). Extended frames on a bus declared `nmea2000` also decode to
//!   PGN/source/destination with typed fields for common PGNs, joining the
//!   NMEA 0183 world of unibus-nmea at the observation layer (position,
//!   COG/SOG, heading) rather than the sentence layer.

use serde::Serialize;
use std::collections::HashMap;

pub const CAN_FRAME_STREAM_ID: &str = "bus/can/frames";
pub const CAN_FRAME_CONTRACT: &str = "radioman.can.frame.v1";
pub const CAN_SIGNAL_STREAM_ID: &str = "bus/can/signals";
pub const CAN_SIGNAL_CONTRACT: &str = "radioman.can.signal.v1";
pub const N2K_STREAM_ID: &str = "bus/nmea2000/messages";
pub const N2K_CONTRACT: &str = "radioman.nmea2000.message.v1";

#[derive(Debug, Clone, Serialize)]
pub struct StreamEventOut {
    pub stream_id: String,
    pub contract: String,
    pub sequence: u64,
    pub observed_at_unix_ms: u64,
    pub value: serde_json::Value,
}

pub trait EventSink {
    fn emit(&mut self, event: StreamEventOut);
}
impl EventSink for Vec<StreamEventOut> {
    fn emit(&mut self, event: StreamEventOut) {
        self.push(event);
    }
}

/// What a bus is. Declared per interface in policy (Soil-controlled);
/// `Nmea2000` turns on the PGN bridge decode for extended frames.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BusKind {
    Generic,
    Nmea2000,
    J1939,
}

#[derive(Debug, Clone)]
pub struct Policy {
    /// Minimum interval between raw-frame events per (bus, CAN ID).
    /// 0 = every frame (bench/replay). Live buses: 100–1000 ms typical.
    pub raw_coalesce_ms: u64,
    /// Signal re-emit deadband as fraction of |value| (plus absolute floor).
    pub signal_deadband_frac: f64,
}

impl Default for Policy {
    fn default() -> Self {
        Self {
            raw_coalesce_ms: 100,
            signal_deadband_frac: 0.001,
        }
    }
}

#[derive(Debug, Default, Clone, Serialize)]
pub struct Counters {
    pub received: u64,
    pub emitted_frames: u64,
    pub coalesced_frames: u64,
    pub emitted_signals: u64,
    pub emitted_n2k: u64,
    pub malformed: u64,
    pub error_frames: u64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct CanFrame {
    pub bus_id: String,
    pub can_id: u32,
    pub extended: bool,
    pub rtr: bool,
    pub fd: bool,
    pub data: Vec<u8>,
}

#[derive(Debug, Clone, Serialize)]
pub struct FrameEvent {
    pub installation_id: String,
    pub bus_id: String,
    pub received_at_unix_ms: u64,
    pub can_id: u32,
    pub can_id_hex: String,
    pub extended: bool,
    pub rtr: bool,
    pub fd: bool,
    pub dlc: usize,
    pub data_hex: String,
}

/// Parse one candump line: `(ts) can0 123#DEADBEEF`, `can0 18FEEE00#...`,
/// RTR `123#R8`, CAN FD `123##1DEADBEEF...`. Also the SocketCAN error-frame
/// marker ID 0x20000000 is reported via counters by the caller path.
pub fn parse_candump(line: &str) -> Option<CanFrame> {
    let mut parts = line.split_whitespace();
    let mut bus = parts.next()?;
    if bus.starts_with('(') {
        bus = parts.next()?;
    }
    let frame = parts.next()?;
    let (id_hex, rest) = frame.split_once('#')?;
    let can_id = u32::from_str_radix(id_hex, 16).ok()?;
    let extended = id_hex.len() > 3 || can_id > 0x7FF;
    let (fd, rtr, data_hex) = if let Some(fd_rest) = rest.strip_prefix('#') {
        // FD: one flag nibble then data.
        (true, false, fd_rest.get(1..).unwrap_or(""))
    } else if let Some(rtr_len) = rest.strip_prefix('R') {
        let dlc: usize = rtr_len.parse().unwrap_or(0);
        return Some(CanFrame {
            bus_id: bus.to_string(),
            can_id,
            extended,
            rtr: true,
            fd: false,
            data: vec![0; dlc.min(8)],
        });
    } else {
        (false, false, rest)
    };
    if data_hex.len() % 2 != 0 || data_hex.len() > 128 {
        return None;
    }
    let mut data = Vec::with_capacity(data_hex.len() / 2);
    let bytes = data_hex.as_bytes();
    for pair in bytes.chunks(2) {
        let hi = char::from(pair[0]).to_digit(16)?;
        let lo = char::from(pair[1]).to_digit(16)?;
        data.push((hi * 16 + lo) as u8);
    }
    Some(CanFrame {
        bus_id: bus.to_string(),
        can_id,
        extended,
        rtr,
        fd,
        data,
    })
}

// ---- DBC subset: BO_ messages + SG_ signals, Intel/Motorola, signed ----

#[derive(Debug, Clone)]
pub struct DbcSignal {
    pub name: String,
    pub start_bit: u32,
    pub len: u32,
    pub big_endian: bool,
    pub signed: bool,
    pub factor: f64,
    pub offset: f64,
    pub unit: String,
}

#[derive(Debug, Clone, Default)]
pub struct Dbc {
    pub messages: HashMap<u32, (String, Vec<DbcSignal>)>,
}

impl Dbc {
    /// Parse the BO_/SG_ subset of a .dbc file. Everything else is ignored;
    /// this is an ingress decoder, not a DBC editor.
    pub fn parse(text: &str) -> Self {
        let mut dbc = Dbc::default();
        let mut current: Option<u32> = None;
        for line in text.lines() {
            let line = line.trim();
            if let Some(rest) = line.strip_prefix("BO_ ") {
                let mut it = rest.split_whitespace();
                if let (Some(id), Some(name)) = (it.next(), it.next()) {
                    // Extended IDs carry the 0x80000000 flag in DBC files.
                    if let Ok(id) = id.parse::<u32>() {
                        let id = id & 0x1FFF_FFFF;
                        dbc.messages
                            .insert(id, (name.trim_end_matches(':').to_string(), Vec::new()));
                        current = Some(id);
                        continue;
                    }
                }
                current = None;
            } else if let Some(rest) = line.strip_prefix("SG_ ") {
                let Some(id) = current else { continue };
                if let Some(signal) = parse_dbc_signal(rest)
                    && let Some((_, signals)) = dbc.messages.get_mut(&id)
                {
                    signals.push(signal);
                }
            }
        }
        dbc
    }

    pub fn decode(&self, frame: &CanFrame) -> Vec<(String, String, f64, String)> {
        let Some((message, signals)) = self.messages.get(&frame.can_id) else {
            return Vec::new();
        };
        signals
            .iter()
            .filter_map(|s| {
                extract_signal(&frame.data, s).map(|v| {
                    (
                        message.clone(),
                        s.name.clone(),
                        v * s.factor + s.offset,
                        s.unit.clone(),
                    )
                })
            })
            .collect()
    }
}

fn parse_dbc_signal(rest: &str) -> Option<DbcSignal> {
    // SG_ Name : 7|16@0- (0.1,0) [0|250] "km/h" Receiver
    let (name, rest) = rest.split_once(':')?;
    let name = name.split_whitespace().next()?.to_string();
    let mut it = rest.split_whitespace();
    let layout = it.next()?; // 7|16@0-
    let (start, rest) = layout.split_once('|')?;
    let (len, endian_sign) = rest.split_once('@')?;
    let mut es = endian_sign.chars();
    let big_endian = es.next()? == '0';
    let signed = es.next()? == '-';
    let scale = it.next()?.trim_matches(['(', ')']);
    let (factor, offset) = scale.split_once(',')?;
    let _range = it.next();
    let unit = it
        .next()
        .map(|u| u.trim_matches('"').to_string())
        .unwrap_or_default();
    Some(DbcSignal {
        name,
        start_bit: start.parse().ok()?,
        len: len.parse().ok()?,
        big_endian,
        signed,
        factor: factor.parse().ok()?,
        offset: offset.parse().ok()?,
        unit,
    })
}

fn extract_signal(data: &[u8], s: &DbcSignal) -> Option<f64> {
    let mut raw: u64 = 0;
    if s.big_endian {
        // Motorola: start_bit is the MSB position in DBC bit numbering.
        let mut bit = s.start_bit as i64;
        for _ in 0..s.len {
            let byte = (bit / 8) as usize;
            let offset = (bit % 8) as u32;
            let b = data.get(byte).map(|v| (v >> offset) & 1).unwrap_or(0);
            raw = (raw << 1) | b as u64;
            bit = if bit % 8 == 0 { bit + 15 } else { bit - 1 };
        }
    } else {
        for i in 0..s.len {
            let pos = s.start_bit + i;
            let byte = (pos / 8) as usize;
            let b = data.get(byte).map(|v| (v >> (pos % 8)) & 1).unwrap_or(0);
            raw |= (b as u64) << i;
        }
    }
    if s.signed && s.len > 0 && (raw >> (s.len - 1)) & 1 == 1 {
        Some(raw as i64 as f64 - (1u64 << s.len) as f64)
    } else {
        Some(raw as f64)
    }
}

// ---- NMEA 2000 bridge ----

#[derive(Debug, Clone, Serialize)]
pub struct N2kMessage {
    pub installation_id: String,
    pub bus_id: String,
    pub received_at_unix_ms: u64,
    pub priority: u8,
    pub pgn: u32,
    pub pgn_name: Option<String>,
    pub source: u8,
    pub destination: Option<u8>,
    pub data_hex: String,
    /// Typed fields for common PGNs; null otherwise (raw preserved above).
    pub parsed: Option<serde_json::Value>,
}

pub fn pgn_name(pgn: u32) -> Option<&'static str> {
    Some(match pgn {
        59392 => "ISO Acknowledgement",
        59904 => "ISO Request",
        60928 => "ISO Address Claim",
        126992 => "System Time",
        126996 => "Product Information",
        127250 => "Vessel Heading",
        127488 => "Engine Parameters, Rapid Update",
        127489 => "Engine Parameters, Dynamic",
        127505 => "Fluid Level",
        128259 => "Speed, Water Referenced",
        128267 => "Water Depth",
        129025 => "Position, Rapid Update",
        129026 => "COG & SOG, Rapid Update",
        129029 => "GNSS Position Data",
        129038 => "AIS Class A Position Report",
        129039 => "AIS Class B Position Report",
        129794 => "AIS Class A Static and Voyage Related Data",
        129809 => "AIS Class B Static Data, Part A",
        129810 => "AIS Class B Static Data, Part B",
        130306 => "Wind Data",
        130310 => "Environmental Parameters",
        130312 => "Temperature",
        130316 => "Temperature, Extended Range",
        _ => return None,
    })
}

/// Split a 29-bit CAN ID into N2K/J1939 priority, PGN, source, destination.
/// PDU1 (PF < 240): destination-specific, PS is the destination address.
/// PDU2 (PF >= 240): broadcast, PS is part of the PGN.
pub fn parse_n2k_id(can_id: u32) -> (u8, u32, u8, Option<u8>) {
    let priority = ((can_id >> 26) & 0x7) as u8;
    let pf = (can_id >> 16) & 0xFF;
    let ps = (can_id >> 8) & 0xFF;
    let source = (can_id & 0xFF) as u8;
    if pf < 240 {
        let pgn = (can_id >> 8) & 0x3_FF00;
        (priority, pgn, source, Some(ps as u8))
    } else {
        let pgn = (can_id >> 8) & 0x3_FFFF;
        (priority, pgn, source, None)
    }
}

fn le_i32(data: &[u8], at: usize) -> Option<i32> {
    Some(i32::from_le_bytes(data.get(at..at + 4)?.try_into().ok()?))
}
fn le_u16(data: &[u8], at: usize) -> Option<u16> {
    Some(u16::from_le_bytes(data.get(at..at + 2)?.try_into().ok()?))
}

fn parse_n2k_fields(pgn: u32, data: &[u8]) -> Option<serde_json::Value> {
    match pgn {
        // Position, Rapid Update: lat/lon i32 LE, 1e-7 degrees.
        129025 => {
            let lat = le_i32(data, 0)? as f64 * 1e-7;
            let lon = le_i32(data, 4)? as f64 * 1e-7;
            if lat.abs() > 90.0 || lon.abs() > 180.0 {
                return None;
            }
            Some(serde_json::json!({"latitude": lat, "longitude": lon}))
        }
        // COG & SOG, Rapid Update: SID, COG ref, COG u16 1e-4 rad, SOG u16 0.01 m/s.
        129026 => {
            let cog = le_u16(data, 2)
                .filter(|&v| v != 0xFFFF)
                .map(|v| v as f64 * 1e-4);
            let sog = le_u16(data, 4)
                .filter(|&v| v != 0xFFFF)
                .map(|v| v as f64 * 0.01);
            Some(serde_json::json!({
                "course_over_ground_rad": cog,
                "course_over_ground_deg": cog.map(|r| r.to_degrees()),
                "speed_over_ground_mps": sog,
            }))
        }
        // Vessel Heading: SID, heading u16 1e-4 rad, deviation, variation, ref.
        127250 => {
            let heading = le_u16(data, 1)
                .filter(|&v| v != 0xFFFF)
                .map(|v| v as f64 * 1e-4);
            Some(serde_json::json!({
                "heading_rad": heading,
                "heading_deg": heading.map(|r| r.to_degrees()),
            }))
        }
        // Wind Data: SID, speed u16 0.01 m/s, angle u16 1e-4 rad, reference.
        130306 => {
            let speed = le_u16(data, 1)
                .filter(|&v| v != 0xFFFF)
                .map(|v| v as f64 * 0.01);
            let angle = le_u16(data, 3)
                .filter(|&v| v != 0xFFFF)
                .map(|v| v as f64 * 1e-4);
            Some(serde_json::json!({
                "wind_speed_mps": speed,
                "wind_angle_deg": angle.map(|r| r.to_degrees()),
                "reference": data.get(5).map(|b| b & 0x07),
            }))
        }
        _ => None,
    }
}

// ---- Adapter ----

pub struct Adapter {
    installation_id: String,
    policy: Policy,
    buses: HashMap<String, BusKind>,
    dbc: Option<Dbc>,
    sequence: u64,
    pub counters: Counters,
    last_raw_emit: HashMap<(String, u32), u64>,
    last_signal: HashMap<(String, String, String), f64>,
}

impl Adapter {
    pub fn new(installation_id: impl Into<String>, policy: Policy) -> Self {
        Self {
            installation_id: installation_id.into(),
            policy,
            buses: HashMap::new(),
            dbc: None,
            sequence: 0,
            counters: Counters::default(),
            last_raw_emit: HashMap::new(),
            last_signal: HashMap::new(),
        }
    }

    pub fn declare_bus(&mut self, bus_id: &str, kind: BusKind) {
        self.buses.insert(bus_id.to_string(), kind);
    }

    pub fn load_dbc(&mut self, dbc: Dbc) {
        self.dbc = Some(dbc);
    }

    fn next_seq(&mut self) -> u64 {
        self.sequence += 1;
        self.sequence
    }

    pub fn ingest_candump_line(&mut self, line: &str, now_ms: u64, sink: &mut dyn EventSink) {
        let line = line.trim();
        if line.is_empty() {
            return;
        }
        match parse_candump(line) {
            Some(frame) => self.ingest_frame(frame, now_ms, sink),
            None => {
                self.counters.received += 1;
                self.counters.malformed += 1;
            }
        }
    }

    pub fn ingest_frame(&mut self, frame: CanFrame, now_ms: u64, sink: &mut dyn EventSink) {
        self.counters.received += 1;
        if frame.can_id & 0x2000_0000 != 0 {
            self.counters.error_frames += 1;
            return;
        }

        // Raw layer, coalesced per (bus, ID).
        let key = (frame.bus_id.clone(), frame.can_id);
        let due = self
            .last_raw_emit
            .get(&key)
            .map(|&last| now_ms.saturating_sub(last) >= self.policy.raw_coalesce_ms)
            .unwrap_or(true);
        if due {
            self.last_raw_emit.insert(key, now_ms);
            let event = FrameEvent {
                installation_id: self.installation_id.clone(),
                bus_id: frame.bus_id.clone(),
                received_at_unix_ms: now_ms,
                can_id: frame.can_id,
                can_id_hex: format!("{:X}", frame.can_id),
                extended: frame.extended,
                rtr: frame.rtr,
                fd: frame.fd,
                dlc: frame.data.len(),
                data_hex: frame.data.iter().map(|b| format!("{b:02X}")).collect(),
            };
            let seq = self.next_seq();
            sink.emit(StreamEventOut {
                stream_id: CAN_FRAME_STREAM_ID.into(),
                contract: CAN_FRAME_CONTRACT.into(),
                sequence: seq,
                observed_at_unix_ms: now_ms,
                value: serde_json::to_value(&event).expect("frame event serializes"),
            });
            self.counters.emitted_frames += 1;
        } else {
            self.counters.coalesced_frames += 1;
        }

        // DBC signal layer, on change beyond deadband. Never replaces raw.
        if let Some(dbc) = &self.dbc {
            for (message, signal, value, unit) in dbc.decode(&frame) {
                let key = (frame.bus_id.clone(), message.clone(), signal.clone());
                let changed = self
                    .last_signal
                    .get(&key)
                    .map(|&last| {
                        (value - last).abs()
                            > (last.abs() * self.policy.signal_deadband_frac).max(1e-9)
                    })
                    .unwrap_or(true);
                if !changed {
                    continue;
                }
                self.last_signal.insert(key, value);
                let seq = self.next_seq();
                sink.emit(StreamEventOut {
                    stream_id: CAN_SIGNAL_STREAM_ID.into(),
                    contract: CAN_SIGNAL_CONTRACT.into(),
                    sequence: seq,
                    observed_at_unix_ms: now_ms,
                    value: serde_json::json!({
                        "installation_id": self.installation_id,
                        "bus_id": frame.bus_id,
                        "received_at_unix_ms": now_ms,
                        "can_id": frame.can_id,
                        "message": message,
                        "signal": signal,
                        "value": value,
                        "unit": unit,
                    }),
                });
                self.counters.emitted_signals += 1;
            }
        }

        // NMEA 2000 bridge layer for declared marine buses.
        if frame.extended && self.buses.get(&frame.bus_id) == Some(&BusKind::Nmea2000) {
            let (priority, pgn, source, destination) = parse_n2k_id(frame.can_id);
            let message = N2kMessage {
                installation_id: self.installation_id.clone(),
                bus_id: frame.bus_id.clone(),
                received_at_unix_ms: now_ms,
                priority,
                pgn,
                pgn_name: pgn_name(pgn).map(str::to_string),
                source,
                destination,
                data_hex: frame.data.iter().map(|b| format!("{b:02X}")).collect(),
                parsed: parse_n2k_fields(pgn, &frame.data),
            };
            let seq = self.next_seq();
            sink.emit(StreamEventOut {
                stream_id: N2K_STREAM_ID.into(),
                contract: N2K_CONTRACT.into(),
                sequence: seq,
                observed_at_unix_ms: now_ms,
                value: serde_json::to_value(&message).expect("n2k message serializes"),
            });
            self.counters.emitted_n2k += 1;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn candump_variants() {
        let f = parse_candump("(1700000000.123456) can0 123#DEADBEEF").unwrap();
        assert_eq!(f.bus_id, "can0");
        assert_eq!(f.can_id, 0x123);
        assert!(!f.extended && !f.rtr && !f.fd);
        assert_eq!(f.data, vec![0xDE, 0xAD, 0xBE, 0xEF]);

        let ext = parse_candump("n2k0 09F80123#0102030405060708").unwrap();
        assert!(ext.extended);
        assert_eq!(ext.can_id, 0x09F8_0123);

        let rtr = parse_candump("can0 123#R8").unwrap();
        assert!(rtr.rtr && rtr.data.len() == 8);

        let fd = parse_candump("can0 123##1DEADBEEF00112233").unwrap();
        assert!(fd.fd && fd.data.len() == 8);
    }

    #[test]
    fn dbc_intel_and_motorola_signals() {
        let dbc = Dbc::parse(
            "BO_ 256 EngineData: 8 ECU\n\
             SG_ Rpm : 0|16@1+ (0.25,0) [0|8000] \"rpm\" Dash\n\
             SG_ Temp : 23|8@0- (1,-40) [-40|215] \"degC\" Dash\n",
        );
        // Rpm raw 0x1F40 LE = 8000 * 0.25 = 2000 rpm; Temp byte2 = 0x64 = 100-40=60.
        let frame = CanFrame {
            bus_id: "can0".into(),
            can_id: 256,
            extended: false,
            rtr: false,
            fd: false,
            data: vec![0x40, 0x1F, 0x64, 0, 0, 0, 0, 0],
        };
        let decoded = dbc.decode(&frame);
        assert_eq!(decoded.len(), 2);
        assert_eq!(decoded[0].2, 2000.0);
        assert_eq!(decoded[1].2, 60.0);
    }

    #[test]
    fn n2k_pgn_split_and_position() {
        // PGN 129025 (0x1F801), priority 2, source 0x23: id = 2<<26 | 0x1F801<<8 | 0x23
        let can_id = (2 << 26) | (129025 << 8) | 0x23;
        let (priority, pgn, source, dest) = parse_n2k_id(can_id);
        assert_eq!((priority, pgn, source, dest), (2, 129025, 0x23, None));
        // PDU1: PGN 59904 ISO Request to dest 0xFF... PF=0xEA <240.
        let (.., pgn, _, dest) = parse_n2k_id((6 << 26) | (0xEA << 16) | (0x21 << 8) | 0x05);
        assert_eq!(pgn, 59904);
        assert_eq!(dest, Some(0x21));

        let mut adapter = Adapter::new(
            "theseus",
            Policy {
                raw_coalesce_ms: 0,
                ..Default::default()
            },
        );
        adapter.declare_bus("n2k0", BusKind::Nmea2000);
        let mut sink = Vec::new();
        // lat 47.6, lon -122.3 as i32 LE 1e-7
        let mut data = Vec::new();
        data.extend_from_slice(&476_000_000i32.to_le_bytes());
        data.extend_from_slice(&(-1_223_000_000i32).to_le_bytes());
        adapter.ingest_frame(
            CanFrame {
                bus_id: "n2k0".into(),
                can_id,
                extended: true,
                rtr: false,
                fd: false,
                data,
            },
            1_000,
            &mut sink,
        );
        let n2k = sink.iter().find(|e| e.stream_id == N2K_STREAM_ID).unwrap();
        assert_eq!(n2k.value["pgn_name"], "Position, Rapid Update");
        assert!((n2k.value["parsed"]["latitude"].as_f64().unwrap() - 47.6).abs() < 1e-9);
        assert!((n2k.value["parsed"]["longitude"].as_f64().unwrap() + 122.3).abs() < 1e-9);
    }

    #[test]
    fn coalesce_and_signal_deadband() {
        let mut adapter = Adapter::new("lab", Policy::default());
        adapter.load_dbc(Dbc::parse(
            "BO_ 256 EngineData: 8 ECU\n SG_ Rpm : 0|16@1+ (0.25,0) [0|8000] \"rpm\" Dash\n",
        ));
        let mut sink = Vec::new();
        let frame = |rpm_raw: u16| CanFrame {
            bus_id: "can0".into(),
            can_id: 256,
            extended: false,
            rtr: false,
            fd: false,
            data: vec![
                (rpm_raw & 0xFF) as u8,
                (rpm_raw >> 8) as u8,
                0,
                0,
                0,
                0,
                0,
                0,
            ],
        };
        adapter.ingest_frame(frame(8000), 1_000, &mut sink);
        adapter.ingest_frame(frame(8000), 1_010, &mut sink); // coalesced + unchanged signal
        adapter.ingest_frame(frame(12000), 1_020, &mut sink); // coalesced raw, signal changed
        assert_eq!(adapter.counters.emitted_frames, 1);
        assert_eq!(adapter.counters.coalesced_frames, 2);
        assert_eq!(adapter.counters.emitted_signals, 2);
    }
}
