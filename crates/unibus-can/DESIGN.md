# Unibus-CAN — design + proof — 2026-12-28

Avery Dec 28 20:07 PT: "Maybe CANBus too?" Yes — same ingress family as
unibus-nmea, sibling crate, same envelope/sink/policy seams.
Prior art: `../PRIOR-ART.md` addendum (no CAN code in fleet; Taig pendant
STM32G474 FDCAN dock is a future bus this can listen to; Theseus has no
NMEA 2000 network recorded yet).

## Listen-only, by construction

The crate exposes **no transmit API**. SocketCAN interfaces feeding it are
configured `listen-only on` at the OS level (no ACK, no error frames onto
the bus). Transmitting onto any bus requires Avery's explicit go per bus
and a separate gated path — it is not a flag in this adapter.

## Streams (layered; decoded never replaces raw)

| Stream | Contract | Contents |
|---|---|---|
| `bus/can/frames` | `radioman.can.frame.v1` | Raw: bus/asset id, CAN ID (+hex), extended/RTR/FD flags, DLC, payload hex, receive ts. Coalesced per (bus, ID) at policy interval (default 100ms; 0 = every frame for bench) with suppressed counts — a live bus is thousands of fps, Unibus is not a logic analyzer |
| `bus/can/signals` | `radioman.can.signal.v1` | DBC-decoded (BO_/SG_ subset, Intel+Motorola, signed, factor/offset/unit), emitted on change beyond deadband. Message+signal names, physical value, unit, can_id provenance |
| `bus/nmea2000/messages` | `radioman.nmea2000.message.v1` | Bridge case: buses declared `nmea2000` decode 29-bit IDs to priority/PGN/source/destination (PDU1/PDU2 correct), PGN names for common marine PGNs, typed fields for 129025 position, 129026 COG/SOG, 127250 heading, 130306 wind. Raw hex preserved |

NMEA 2000 joins the 0183 work at the observation layer: PGN 129038/129039
AIS position reports and 129025/129026 own-ship position/COG/SOG feed the
same Panopticon entity shape as `radioman.ais.observation.v1` — a boat
with an N2K backbone and a Keelbit/AIS receiver becomes one picture.
Fast-packet reassembly (multi-frame PGNs >8 bytes: 129029, 129794, 126996)
is the named next slice; single-frame PGNs decode today, fast-packet
frames still land raw on `bus/can/frames` + PGN-identified on the N2K
stream, so nothing is lost meanwhile.

## Ingress

Proof/bench: candump replay + stdin pipe (`candump -L can0 | unibus-can
stdin bus.dbc`), zero extra deps. Landing: native SocketCAN in the unibus
workspace crate (listen-only interface verify, error-frame counters, CAN
FD, per-interface bus-kind + DBC assignment from Soil policy, router
grants/tokens like unibus-nmea). J1939 buses declare kind `j1939` — same
PGN split, signal layer via DBC; no separate contract until a real bus
needs one.

## Proof (fixture, labelled — no live bus)

- `cargo test --offline` 4/4: candump variants (std/extended/RTR/FD),
  DBC Intel+Motorola signed decode (2000 rpm, 60 °C), N2K PGN split
  PDU1/PDU2 + position 47.6,-122.3, coalesce + signal deadband.
  fmt + clippy clean. Sandbox proof compile; fleet build via bob.
- Fixture replay (6 candump lines + sample.dbc): 4 raw frame events
  (2 coalesced), 3 signal events, 2 N2K messages (position rapid update,
  vessel heading 274.07°), counters clean.

## First real buses, when they exist

Taig pendant FDCAN dock (lab, listen to wheel/base traffic), Theseus N2K
backbone if/when instruments land, any vehicle/lab CAN via USB SocketCAN
adapter (purchase = Avery go). Until then this is a ready adapter, not a
live feed — labelled as such.

## Landed 2026-12-28

In the unibus workspace (`crates/unibus-can`), listen-only preserved (no
TX API). `--bus-config <path>` publishes to the hub as
`unibus.stream.event.v1` (ClientConfig JSON, schema_version 2, capability
`unibus.stream.source` required, fail-loud); without it, JSON-lines
stdout bench behavior. Grants: `config/add-radioman-router.jq`; example
config `config/can.example.json`. Native SocketCAN ingress + N2K
fast-packet reassembly remain next slices.
