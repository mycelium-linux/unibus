# Unibus-NMEA — design + proof — 2026-12-28

Avery Dec 28 20:07 PT: "Can we add Unibus-NMEA support?" Yes. Built and proven headless
in this lane; landing into the unibus workspace + router grants is the next step.
Prior art: `../PRIOR-ART.md` addendum (no existing NMEA parser/contract in fleet;
patterns reused, nothing forked).

## Shape

NMEA stays at the adapter edge (unibus-fix precedent). Two streams on the existing
`unibus.stream.event.v1` envelope (stream_id/contract/sequence/observed_at_unix_ms/value):

| Stream | Contract | Contents |
|---|---|---|
| `radio/nmea/sentences` | `radioman.nmea.sentence.v1` | Every sentence: installation_id, source_id (asset), transport (udp/tcp/serial/file), received_at_unix_ms, raw preserved, prefix, talker, sentence_type, checksum_valid, fields, parsed (typed RMC/GGA/GLL/VTG/HDT + AIS envelope; null = unknown type, raw is the contract) |
| `radio/ais/observations` | `radioman.ais.observation.v1` | Decoded AIS types 1/2/3/4/5/18: mmsi, message_type, channel, position, SOG m/s, COG, heading, nav status, ship name/callsign/type/destination, raw sentence(s) provenance. Mirrors `radioman.adsb.observation.v1` field style |

Unknown AIS types still emit an identity-only observation; the sentence stream keeps
the full payload, so no data is lost by not decoding a type yet. AIS "not available"
sentinels (lat/lon, SOG 1023, COG 3600, heading 511) map to null, never fake values.

## Ingress

`unibus-nmea` binary modes, all receive-only: `udp <addr>` (Keelbit Wi-Fi, AIS-catcher
forwarding; conventional port 10110), `tcp <addr>` (connect to TCP NMEA source),
`stdin` (serial/USB pipe, e.g. Keelbit USB CDC), `file` (recorded replay).
Fleet spore replaces the JSON-lines stdout sink with the Unibus client sink
(`EventSink` trait seam); producer needs `unibus.stream.source` capability and a
router grant to publish `unibus.stream.event.v1`, tokens provisioned outside repo —
same runbook as `panopticon/docs/radioman-unibus-adsb.md`.

## Dedupe / rate / policy

- Dual-channel dedupe: identical AIS payload within 2s (either channel) emits one
  observation, counted as duplicate; both receptions still land on the sentence stream.
- Multipart reassembly keyed (source, sequential id, channel), 10s expiry, counted.
- Per-source rate cap 200 sentences/s default, excess counted not emitted.
- Checksum-invalid dropped + counted by default; policy flag emits them flagged.
- Policy struct is the Soil control seam (dedupe window, rate, invalid handling);
  Rust fast path does parse/decode. Language policy satisfied: no Python/JS domain logic.

## Panopticon as first consumer

Mirror `spawn_adsb_consumer` in `panopticon/src/radioman.rs`: 4-min interest lease,
2-min renew, seq-gap warn, entity from observation (uid `ais:<mmsi>`, TTL 300s to match
ais.lua, source `radioman-ais` own-receiver, distinct from public fallback label).
That replaces the AIS-catcher ships.json poll for own traffic; catcher stays as the
comparison/reference and for sources that only speak to it. Consumer code not written
in this slice — it belongs in the panopticon repo with its AGENTS.md test rules, and
its unibus path dependency still points at the `unibus-integration` sibling checkout
(mainline reconciliation is a pre-existing blocker, not created here).

## Proof (fixture, labelled — not live RF)

- `cargo test --offline`: 6/6 pass (checksum/talker, AIS type 1 identity+position
  47.5828,-122.3458 MMSI 477553000, multipart type 5 reassembly → EVER DIADEM,
  dual-channel dedupe, RMC typed + unknown raw passthrough, invalid checksum drop).
  `cargo fmt` + `clippy --all-targets` clean. Sandbox-local proof compile only;
  fleet build goes through bob per standing rule.
- Fixture replay `fixtures/sample.nmea` (8 sentences, public textbook examples):
  8 sentence events + 2 AIS observations, counters received=8 emitted_sentences=8
  emitted_ais=2 multipart_completed=1, zero invalid/malformed/duplicates.

## Landing path / blockers

1. Move crate to unibus workspace `crates/unibus-nmea` via Gitmycd from pris, bob build/test.
2. Router grants + tokens for producer (radioman-nmea) and Panopticon consumer.
3. Panopticon AIS consumer sibling to ADS-B consumer; retire ships.json poll for own source.
4. Live proof needs a source: Keelbit hardware (A/B/C pick pending), AIS-catcher UDP
   forwarding from radioman-pi (SSH still locked), or S22 GNSS NMEA over serial.
Director prior-art replies (ohmos/mycelium-program) still pending at write time.

## Landed 2026-12-28

In the unibus workspace (`crates/unibus-nmea`). `--bus-config <path>`
publishes to the hub as `unibus.stream.event.v1` (ClientConfig JSON,
schema_version 2, capability `unibus.stream.source` required, fail-loud);
without it, JSON-lines stdout bench behavior. Grants:
`config/add-radioman-router.jq`; example config `config/nmea.example.json`.
Panopticon AIS consumer + router grant application + live source remain.
