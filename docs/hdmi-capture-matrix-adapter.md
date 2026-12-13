# HDMI capture and managed matrix source adapter — extension design

Status: **design only, 2026-12-13. No hardware was purchased, no PCIe or driver
configuration was changed, and no HDCP path was bypassed.**

## Existing pipeline to reuse

There is already more than one producer of the canonical media contract, and
none of them should be duplicated by an HDMI adapter:

- `unibus-hdhomerun` announces tuner inventory and MPEG-TS stream descriptors.
- `unibus-qemu` captures view-only RFB, encodes with NVENC, and announces
  `media.video_stream.v1` plus v2 descriptor/endpoint leases.
- `unibus-frigate` normalizes NVR detection events only. Frigate/go2rtc keeps
  media ownership; Canvas `canvas-frigate` currently pulls the RTSP restream
  into JPEG `live_image` frames, while `canvas-media-edge` can consume the
  canonical H.264 camera/video announcement.
- Surf publishes browser pixels with `surf-peek`; the browser WebTransport
  slice is a separate consumer capture path, not a second stream schema.
- Soil/Loam media contracts are host-owned (`soil:media` playback/encoded/image
  and `soil:streams` session transport). They do not define a competing video
  stream registry.

The HDMI extension is therefore one more **producer adapter** behind the same
`stream.descriptor.v2` + endpoint lease + `camera.stream.v1` /
`media.video_stream.v1` contracts. Canvas continues to consume through the
existing media edge.

## Adapter boundary

A future `unibus-hdmi-capture` adapter owns:

- one local capture input selected by a stable host-authored alias, never a
  caller-supplied device path or pipeline;
- a compiled, allowlisted GStreamer graph ending in NVENC (or an explicitly
  labelled software fallback);
- an expiring v2 descriptor and legacy stream announcement;
- an interactive latency profile for the capture/encode path;
- an availability/protection state, including "unavailable" and "protected";
- a managed matrix control client, if a matrix is configured.

It never owns discovery of arbitrary capture devices, HDCP handling, PCIe
topology, or a second media registry.

Example host config shape (illustrative, not implemented):

```json
{
  "adapter_id": "hdmi-capture-agora",
  "bus": { "producer_id": "hdmi-capture-agora" },
  "inputs": [
    {
      "input_id": "console",
      "source_resource": "hdmi/agora/console",
      "capture_alias": "hdmi-console",
      "encoder": "nvidia_nvenc",
      "max_width": 1920,
      "max_height": 1080,
      "max_fps": 60
    }
  ],
  "matrix": {
    "control_reference": "matrix/agora/main",
    "allowed_inputs": ["console", "media-pc", "spare"]
  },
  "latency_profile": "hdmi-nvenc-1080p60"
}
```

`capture_alias` is resolved by the host to an already-authorized local device.
The adapter does not accept a `/dev/*` path, FFmpeg/GStreamer string, shell
fragment, or URL from a bus message.

## HDCP and protected content

The adapter must fail closed:

- Query the capture device/driver's protection state before opening an encoder.
- If the source or capture path reports HDCP/protected content, publish an
  expiring `protected`/`unavailable` state and do not encode, record, mirror,
  or expose pixels.
- Never strip HDCP, use a capture device marketed as an HDCP bypass, change
  PCIe configuration, patch a driver, or route through an unprotected splitter.
- A matrix switch must not be used to defeat protection. Protection is checked
  after every switch.
- No silent blank tile: Canvas sees an explicit protected state.

There is no protection field in the current media contract. That is a concrete
integration gap: a small typed availability/protection observation should be
added before any hardware implementation, or the adapter must not publish a
stream at all when protected.

## Managed matrix switching

A managed matrix is a control-plane device, not a media source. The adapter:

1. validates the requested input against host-authored `allowed_inputs`;
2. checks the matrix's own authenticated, local control reference;
3. refuses to switch while an active capture/encode lease would be torn down,
   unless an explicit authorized drain says so;
4. applies one idempotent switch, waits for source lock/signal, then re-checks
   protection and stability;
5. only then announces a new stream generation and endpoint lease.

The matrix control API is not exposed to media consumers. Consumers request a
stream, not an input number, executable, or matrix command. One switch must not
restart unrelated streams, change another output, or take over the foreground
display. Existing GPU leases and active streams are preserved by default; a
switch that cannot preserve them fails with a typed conflict rather than
silently disrupting them.

## Latency evidence

The adapter publishes an `media.interactive_latency_profile.v1` document for
its compiled capture/encode graph. Capture-to-encode and encode stages are
measured locally; transport and consumer decode are not claimed unless measured
on that segment. A receiver's glass-to-glass profile is a different profile with
`scope: glass_to_glass`.

An HDMI adapter must never copy Surf's or QEMU's NVENC numbers into its own
profile. It may reuse the contract and the probe shape, not the evidence.

## Explicit gaps

- No HDMI capture hardware is present or purchased.
- No managed matrix control API is implemented or exercised here.
- No typed HDCP/protection or source-stability observation exists yet.
- Canvas's current NVR JPEG path (`canvas-frigate`) and the canonical v2 media
  edge are not unified; that is existing downstream work, not created by this
  design.
- The latency profile is a measurement document, not a stream announcement;
  there is intentionally no second discovery registry.
