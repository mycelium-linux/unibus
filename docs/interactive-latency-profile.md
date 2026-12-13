# Source-independent interactive latency profile

Status: **contract + measured synthetic NVENC path, 2026-12-13.** No live
stream, HDMI input, display, or GPU lease was changed to produce this profile.

## Why this is not another stream registry

Stream identity, endpoint leases, and discovery already belong to
`stream.descriptor.v2` / `stream.endpoints.v2` and the legacy
`camera.stream.v1` / `media.video_stream.v1` announcements in `unibus-media`.
Those documents answer **what stream is this and where can it be reached**.

An interactive latency profile answers a different question: **what did this
already-authorized encode/decode path cost on this host/build, and which values
were actually measured?** It has no endpoint, credential, command, pipeline
string, or source URL. It is a bounded, expiring measurement document:

```text
media.interactive_latency_profile.v1
```

The same profile type applies to an NVR restream, a Surf browser capture, an
emulator/display adapter, or a future HDMI capture adapter. `profile_id` is a
slug, not a registry key; two profiles may describe the same pipeline with
different hardware, drivers, builds, or cadence.

## Contract

Implemented in [`crates/unibus-media/src/latency.rs`](../crates/unibus-media/src/latency.rs).

- `scope` is `capture_to_decode` or `glass_to_glass`.
- `pipeline` carries bounded adapter names (`gst:nvh264enc`, not a launch
  line), codec, geometry, and cadence. `transport` is optional because a local
  capture-to-decode measurement may not include one.
- `path` is the overall measurement a consumer compares to `target_micros`.
- `stages` is an optional decomposition into `capture`, `convert`, `encode`,
  `packetize`, `transport`, `demux`, `decode`, and `present`.
- Every value is tagged evidence:

```json
{"kind":"measured","p50_micros":1817,"p95_micros":3383,"samples":87,
 "method":"gstreamer-latency-tracer:element"}
```

or

```json
{"kind":"estimated","p50_micros":8000,
 "basis":"nominal-decoder-budget"}
```

The tag is the contract. There is no boolean or free-form field that can turn
an estimate into a measured value.

`fully_measured()` is true only when the path and every declared stage are
measured. `within_target()` returns `None` for an estimated path; an estimate
cannot pass a qualification. `measured_stage_micros()` and
`estimated_stage_micros()` are deliberately separate and are never summed
together.

## Measured synthetic path

[`scripts/measure-interactive-latency.py`](../scripts/measure-interactive-latency.py)
runs a bounded local GStreamer graph:

```text
videotestsrc (is-live, synthetic)
  -> NV12 caps
  -> nvh264enc (zerolatency, no B-frames, no lookahead)
  -> h264parse
  -> nvh264dec
  -> fakesink
```

It enables `GST_TRACERS=latency(flags=pipeline+element)`, discards the first
three pipeline-start samples, converts the tracer's nanoseconds to
microseconds, and writes the same JSON shape the Rust contract validates.

Measured on Agora One, RTX 3060 / driver 595.99.02, 1280x720@30, 87 retained
samples, 90-frame run:

| Evidence | p50 | p95 |
|---|---:|---:|
| Whole path (source buffer to sink) | **2.877 ms** | **4.606 ms** |
| Encode (`nvh264enc`) | 1.817 ms | 3.383 ms |
| Packetize (`h264parse`) | 0.094 ms | 0.170 ms |
| Decode (`nvh264dec`) | 0.953 ms | 1.312 ms |

The measured stage sum (2.864 ms) is close to the measured path, which is the
expected sanity relationship for this graph. It is not enforced as an invariant
because asynchronous elements may overlap.

This number is **not** a glass-to-glass claim, an HDMI capture claim, a network
transport claim, or a consumer decode claim. The transport stage is absent, not
estimated. The fixture
[`synthetic-nvenc-720p30.json`](../crates/unibus-media/tests/fixtures/synthetic-nvenc-720p30.json)
is the script output used by the contract integration test.

## Running it

```sh
scripts/measure-interactive-latency.py --frames 90 \
  --output crates/unibus-media/tests/fixtures/synthetic-nvenc-720p30.json
cargo test -p unibus-media --test interactive_latency
```

The script fails loudly if GStreamer cannot start the graph, emits no pipeline
samples, or emits no per-element stage samples. It does not reuse or stop a
running stream, and it does not create a persistent GPU encoder session.

For a non-NVENC host, pass `--encoder x264enc --decoder avdec_h264`; the output
is then honestly labelled as that pipeline rather than as NVENC.

## Consumer rules

1. Treat `path` as the measured value; use `stages` only as decomposition.
2. Never replace an `estimated` stage with a measured number from another
   profile.
3. Never compare a `capture_to_decode` profile to a `glass_to_glass` budget.
4. A profile is evidence with an expiry window. An expired profile is unknown,
   not a passing result.
5. A producer publishes the profile it measured; a consumer may reject it but
   may not silently rewrite its stages.
