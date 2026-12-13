#!/usr/bin/env python3
"""Measure a bounded local GStreamer encode/decode path and emit a profile.

This uses GStreamer's latency tracer, not a browser timer or a guessed budget.
The default source is synthetic and local, which is sufficient to measure the
pipeline stages and NVENC/NVDEC transit without touching a live stream, display,
HDMI input, or GPU lease owned by another process.

The `path` value is source-buffer-to-sink transit for the whole local pipeline.
Per-element values are the tracer's measured decomposition. A stage absent from
the graph is absent from the profile; it is not silently estimated.
"""
from __future__ import annotations

import argparse
import json
import math
import os
import re
import statistics
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

ANSI = re.compile(r"\x1b\[[0-9;]*m")
PIPELINE = re.compile(r"(?:^| )latency, .*?time=\(guint64\)(\d+)")
ELEMENT = re.compile(r"element-latency, .*? element=\(string\)([^,]+), .*?time=\(guint64\)(\d+)")

STAGE_FOR_ELEMENT = [
    ("videotestsrc", "capture"),
    ("nvh264enc", "encode"),
    ("x264enc", "encode"),
    ("mpegtsmux", "packetize"),
    ("h264parse", "packetize"),
    ("tsdemux", "demux"),
    ("nvh264dec", "decode"),
    ("avdec_h264", "decode"),
]


def percentile(samples: list[int], pct: float) -> int:
    if not samples:
        return 0
    ordered = sorted(samples)
    index = min(len(ordered) - 1, max(0, math.ceil(pct / 100.0 * len(ordered)) - 1))
    return ordered[index]


def evidence(samples: list[int], method: str) -> dict:
    samples = [s for s in samples if s >= 0]
    if not samples:
        raise SystemExit("no measured samples")
    return {
        "kind": "measured",
        "p50_micros": int(statistics.median(samples)),
        "p95_micros": percentile(samples, 95),
        "samples": len(samples),
        "method": method,
    }


def stage_for(element: str) -> str | None:
    for needle, stage in STAGE_FOR_ELEMENT:
        if needle in element:
            return stage
    return None


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--width", type=int, default=1280)
    parser.add_argument("--height", type=int, default=720)
    parser.add_argument("--fps", type=int, default=30)
    parser.add_argument("--frames", type=int, default=120)
    parser.add_argument("--target-ms", type=int, default=50)
    parser.add_argument("--encoder", default="nvh264enc")
    parser.add_argument("--decoder", default="nvh264dec")
    parser.add_argument("--profile-id", default=None)
    parser.add_argument("--output", type=Path, default=None)
    parser.add_argument("--gst-launch", default="gst-launch-1.0")
    args = parser.parse_args()

    if not (1 <= args.fps <= 60) or not (1 <= args.frames <= 600):
        raise SystemExit("--fps must be 1..60 and --frames 1..600")

    pipeline = [
        args.gst_launch, "-q",
        "videotestsrc", "is-live=true", f"num-buffers={args.frames}",
        "!", f"video/x-raw,format=NV12,width={args.width},height={args.height},framerate={args.fps}/1",
        "!", args.encoder,
        "zerolatency=true", "bframes=0", "rc-lookahead=0",
        f"gop-size={max(1, args.fps)}", "bitrate=2500",
        "!", "h264parse",
        "!", args.decoder,
        "!", "fakesink", "sync=false",
    ]
    env = dict(os.environ)
    env["GST_DEBUG"] = "GST_TRACER:7"
    env["GST_TRACERS"] = "latency(flags=pipeline+element)"
    timeout = max(20.0, args.frames / args.fps * 2.0 + 10.0)
    started = time.monotonic()
    try:
        result = subprocess.run(
            pipeline, env=env, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE,
            text=True, timeout=timeout,
        )
    except FileNotFoundError:
        raise SystemExit(f"{args.gst_launch} is not installed")
    except subprocess.TimeoutExpired:
        raise SystemExit("GStreamer pipeline timed out; no profile written")
    if result.returncode != 0:
        sys.stderr.write(result.stderr[-4000:])
        raise SystemExit(f"GStreamer pipeline exited {result.returncode}")

    path_samples: list[int] = []
    element_samples: dict[str, list[int]] = {}
    for raw in result.stderr.splitlines():
        line = ANSI.sub("", raw)
        match = ELEMENT.search(line)
        if match:
            element_samples.setdefault(match.group(1), []).append(int(match.group(2)) // 1000)
            continue
        match = PIPELINE.search(line)
        if match:
            path_samples.append(int(match.group(1)) // 1000)

    # Drop pipeline-start samples. The tracer reports the first few buffers
    # while caps negotiation and decoder allocation are still in progress.
    warmup = min(3, max(0, len(path_samples) - 1))
    path_samples = path_samples[warmup:]
    stages: dict[str, list[int]] = {}
    for element, samples in element_samples.items():
        stage = stage_for(element)
        if stage is None:
            continue
        stages.setdefault(stage, []).extend(samples[warmup:])
    if not path_samples:
        raise SystemExit("GStreamer latency tracer emitted no pipeline samples")

    now = int(time.time() * 1000)
    profile_id = args.profile_id or f"synthetic-nvenc-{args.height}p{args.fps}"
    document = {
        "schema_version": 1,
        "profile_id": profile_id,
        "scope": "capture_to_decode",
        "pipeline": {
            "capture": "gst:videotestsrc",
            "encoder": f"gst:{args.encoder}",
            "codec": "h264",
            "decoder": f"gst:{args.decoder}",
            "width": args.width,
            "height": args.height,
            "frame_rate_millihz": args.fps * 1000,
        },
        "target_micros": args.target_ms * 1000,
        "path": evidence(path_samples, "gstreamer-latency-tracer:pipeline"),
        "stages": [
            {"stage": stage, "evidence": evidence(samples, "gstreamer-latency-tracer:element")}
            for stage, samples in sorted(stages.items())
        ],
        "observed_at_unix_ms": now,
        "valid_until_unix_ms": now + 24 * 60 * 60 * 1000,
        "provenance": (
            "synthetic local videotestsrc; "
            f"{args.encoder}/{args.decoder}; H.264 Annex-B; "
            f"elapsed {int((time.monotonic() - started) * 1000)}ms; "
            "transport stage absent; no hardware capture, HDMI, network transport, "
            "live stream, or GPU lease changed"
        ),
    }
    if not document["stages"]:
        raise SystemExit("no per-element stage samples; refusing to claim a profile")
    text = json.dumps(document, indent=2, sort_keys=True) + "\n"
    if args.output:
        args.output.write_text(text)
        print(args.output)
    else:
        sys.stdout.write(text)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
