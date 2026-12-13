//! Source-independent interactive latency evidence.
//!
//! A profile describes one already-authorized encode/decode path and the
//! measured or estimated cost of its stages. It is not a stream registry:
//! `profile_id` names an operational measurement, not a media source, and no
//! endpoint, credential, or producer-supplied command belongs here.
//!
//! The overall `path` and every per-stage value are explicit tagged evidence.
//! An estimate can never be summed into a measured total merely because it is
//! present, and a measured path is the only value that can satisfy a target.

use crate::{ContractError, VideoCodec};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

pub const INTERACTIVE_LATENCY_PROFILE_CONTRACT: &str = "media.interactive_latency_profile.v1";
pub const LATENCY_SCHEMA_VERSION: u32 = 1;
pub const MAX_LATENCY_STAGES: usize = 8;
pub const MAX_STAGE_MICROS: u64 = 120_000_000;
pub const MAX_TARGET_MICROS: u64 = 500_000;
const MAX_VALIDITY_MS: u64 = 24 * 60 * 60 * 1_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LatencyScope {
    /// Source frame handed to the adapter through decoded frame ready.
    CaptureToDecode,
    /// Displayed source frame through displayed consumer frame.
    GlassToGlass,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LatencyStage {
    Capture,
    Convert,
    Encode,
    Packetize,
    Transport,
    Demux,
    Decode,
    Present,
}

impl LatencyStage {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Capture => "capture",
            Self::Convert => "convert",
            Self::Encode => "encode",
            Self::Packetize => "packetize",
            Self::Transport => "transport",
            Self::Demux => "demux",
            Self::Decode => "decode",
            Self::Present => "present",
        }
    }
}

/// One value with its evidence class attached. The tag is the contract: there
/// is no boolean that a producer can use to relabel an estimate as measured.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum StageEvidence {
    Measured {
        p50_micros: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        p95_micros: Option<u64>,
        samples: u32,
        /// Bounded method name, e.g. `gstreamer-latency-tracer`.
        method: String,
    },
    Estimated {
        p50_micros: u64,
        /// What the estimate is based on, e.g. `one-frame-at-source-cadence`.
        basis: String,
    },
}

impl StageEvidence {
    pub fn is_measured(&self) -> bool {
        matches!(self, Self::Measured { .. })
    }

    pub fn p50_micros(&self) -> u64 {
        match self {
            Self::Measured { p50_micros, .. } | Self::Estimated { p50_micros, .. } => *p50_micros,
        }
    }

    pub fn method(&self) -> &str {
        match self {
            Self::Measured { method, .. } => method,
            Self::Estimated { basis, .. } => basis,
        }
    }

    fn validate(&self, field: &str) -> Result<(), ContractError> {
        match self {
            Self::Measured {
                p50_micros,
                p95_micros,
                samples,
                method,
            } => {
                if *p50_micros > MAX_STAGE_MICROS
                    || p95_micros.is_some_and(|p95| p95 < *p50_micros || p95 > MAX_STAGE_MICROS)
                {
                    return Err(ContractError(format!(
                        "{field} measurement is out of bounds"
                    )));
                }
                if *samples == 0 || *samples > 1_000_000 {
                    return Err(ContractError(format!(
                        "{field} measured sample count is invalid"
                    )));
                }
                token(field, method, 128)?;
            }
            Self::Estimated { p50_micros, basis } => {
                if *p50_micros > MAX_STAGE_MICROS {
                    return Err(ContractError(format!("{field} estimate is out of bounds")));
                }
                token(field, basis, 256)?;
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LatencyPipeline {
    /// Bounded adapter names, never launch strings or device paths.
    pub capture: String,
    pub encoder: String,
    pub codec: VideoCodec,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transport: Option<String>,
    pub decoder: String,
    pub width: u32,
    pub height: u32,
    pub frame_rate_millihz: u32,
}

impl LatencyPipeline {
    fn validate(&self) -> Result<(), ContractError> {
        token("capture adapter", &self.capture, 96)?;
        token("encoder adapter", &self.encoder, 96)?;
        token("decoder adapter", &self.decoder, 96)?;
        if let Some(transport) = &self.transport {
            token("transport adapter", transport, 96)?;
        }
        if !(16..=7680).contains(&self.width)
            || !(16..=4320).contains(&self.height)
            || !(1_000..=60_000).contains(&self.frame_rate_millihz)
        {
            return Err(ContractError("latency pipeline geometry is invalid".into()));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StageMeasurement {
    pub stage: LatencyStage,
    pub evidence: StageEvidence,
}

/// One source-independent, expiring interactive latency profile.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InteractiveLatencyProfile {
    pub schema_version: u32,
    /// Slug, not a registry key: two profiles may describe the same pipeline
    /// with different hardware, builds, or cadences.
    pub profile_id: String,
    pub scope: LatencyScope,
    pub pipeline: LatencyPipeline,
    /// The interactive budget for `path`, in microseconds.
    pub target_micros: u64,
    /// Overall path evidence. This is the value a consumer compares to target.
    pub path: StageEvidence,
    pub stages: Vec<StageMeasurement>,
    pub observed_at_unix_ms: u64,
    pub valid_until_unix_ms: u64,
    pub provenance: String,
}

impl InteractiveLatencyProfile {
    pub fn validate(&self) -> Result<(), ContractError> {
        if self.schema_version != LATENCY_SCHEMA_VERSION {
            return Err(ContractError("unsupported latency profile schema".into()));
        }
        slug("profile_id", &self.profile_id, 64)?;
        self.pipeline.validate()?;
        if !(1_000..=MAX_TARGET_MICROS).contains(&self.target_micros) {
            return Err(ContractError(
                "interactive latency target is out of bounds".into(),
            ));
        }
        self.path.validate("path")?;
        if self.stages.is_empty() || self.stages.len() > MAX_LATENCY_STAGES {
            return Err(ContractError(format!(
                "latency profile must contain 1..={MAX_LATENCY_STAGES} stages"
            )));
        }
        let mut seen = BTreeSet::new();
        for measurement in &self.stages {
            if !seen.insert(measurement.stage) {
                return Err(ContractError(format!(
                    "duplicate latency stage {}",
                    measurement.stage.as_str()
                )));
            }
            measurement
                .evidence
                .validate(&format!("stage {}", measurement.stage.as_str()))?;
        }
        if self.observed_at_unix_ms == 0
            || self.valid_until_unix_ms <= self.observed_at_unix_ms
            || self.valid_until_unix_ms - self.observed_at_unix_ms > MAX_VALIDITY_MS
        {
            return Err(ContractError(
                "latency profile validity window is invalid".into(),
            ));
        }
        token("latency provenance", &self.provenance, 256)?;
        Ok(())
    }

    /// Sum only measured stage evidence. This is a decomposition, not a
    /// substitute for the measured `path`.
    pub fn measured_stage_micros(&self) -> u64 {
        self.stages
            .iter()
            .filter(|measurement| measurement.evidence.is_measured())
            .map(|measurement| measurement.evidence.p50_micros())
            .sum()
    }

    /// Sum only explicitly estimated stages. Never mixed into the measured
    /// total above.
    pub fn estimated_stage_micros(&self) -> u64 {
        self.stages
            .iter()
            .filter(|measurement| !measurement.evidence.is_measured())
            .map(|measurement| measurement.evidence.p50_micros())
            .sum()
    }

    /// True only when the overall path and every declared stage are measured.
    pub fn fully_measured(&self) -> bool {
        self.path.is_measured()
            && self
                .stages
                .iter()
                .all(|measurement| measurement.evidence.is_measured())
    }

    /// A target verdict is unavailable unless the path itself was measured.
    /// An estimate is never promoted to a passing qualification.
    pub fn within_target(&self) -> Option<bool> {
        self.path
            .is_measured()
            .then(|| self.path.p50_micros() <= self.target_micros)
    }
}

fn slug(field: &str, value: &str, max: usize) -> Result<(), ContractError> {
    if value.is_empty()
        || value.len() > max
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
    {
        return Err(ContractError(format!("{field} must be a lowercase slug")));
    }
    Ok(())
}

fn token(field: &str, value: &str, max: usize) -> Result<(), ContractError> {
    // These are bounded descriptive references, never executed. Reject empty,
    // overlong, or control-bearing values; printable punctuation is allowed so
    // evidence can carry a human-readable basis without becoming a command
    // field.
    if value.is_empty() || value.len() > max || value.chars().any(char::is_control) {
        return Err(ContractError(format!("{field} is invalid")));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn measured(p50_micros: u64) -> StageEvidence {
        StageEvidence::Measured {
            p50_micros,
            p95_micros: Some(p50_micros + 100),
            samples: 30,
            method: "gstreamer-latency-tracer".into(),
        }
    }

    fn pipeline() -> LatencyPipeline {
        LatencyPipeline {
            capture: "gst:videotestsrc".into(),
            encoder: "gst:nvh264enc".into(),
            codec: VideoCodec::H264,
            transport: Some("mpeg-ts-local".into()),
            decoder: "gst:nvh264dec".into(),
            width: 1280,
            height: 720,
            frame_rate_millihz: 30_000,
        }
    }

    fn profile(path: StageEvidence, stages: Vec<StageMeasurement>) -> InteractiveLatencyProfile {
        InteractiveLatencyProfile {
            schema_version: LATENCY_SCHEMA_VERSION,
            profile_id: "synthetic-nvenc-720p30".into(),
            scope: LatencyScope::CaptureToDecode,
            pipeline: pipeline(),
            target_micros: 50_000,
            path,
            stages,
            observed_at_unix_ms: 1_000,
            valid_until_unix_ms: 61_000,
            provenance: "bounded local synthetic source; no hardware capture".into(),
        }
    }

    #[test]
    fn measured_and_estimated_stages_are_never_merged() {
        let profile = profile(
            measured(4_000),
            vec![
                StageMeasurement {
                    stage: LatencyStage::Encode,
                    evidence: measured(2_500),
                },
                StageMeasurement {
                    stage: LatencyStage::Decode,
                    evidence: StageEvidence::Estimated {
                        p50_micros: 9_000,
                        basis: "nominal-decoder-budget".into(),
                    },
                },
            ],
        );
        profile.validate().unwrap();
        assert_eq!(profile.measured_stage_micros(), 2_500);
        assert_eq!(profile.estimated_stage_micros(), 9_000);
        assert!(!profile.fully_measured());
        assert_eq!(profile.within_target(), Some(true));
    }

    #[test]
    fn only_a_measured_path_can_pass_the_target() {
        let estimated_path = profile(
            StageEvidence::Estimated {
                p50_micros: 10_000,
                basis: "sum-of-nominal-stages".into(),
            },
            vec![StageMeasurement {
                stage: LatencyStage::Decode,
                evidence: measured(1_000),
            }],
        );
        estimated_path.validate().unwrap();
        assert_eq!(estimated_path.within_target(), None);

        let measured_path = profile(
            measured(8_000),
            vec![
                StageMeasurement {
                    stage: LatencyStage::Encode,
                    evidence: measured(3_000),
                },
                StageMeasurement {
                    stage: LatencyStage::Decode,
                    evidence: measured(5_000),
                },
            ],
        );
        measured_path.validate().unwrap();
        assert_eq!(measured_path.within_target(), Some(true));
        assert!(measured_path.fully_measured());
    }

    #[test]
    fn duplicate_stages_and_bad_evidence_are_rejected() {
        let duplicate = profile(
            measured(1_000),
            vec![
                StageMeasurement {
                    stage: LatencyStage::Encode,
                    evidence: measured(100),
                },
                StageMeasurement {
                    stage: LatencyStage::Encode,
                    evidence: measured(100),
                },
            ],
        );
        assert!(duplicate.validate().is_err());

        let zero_samples = profile(
            measured(1_000),
            vec![StageMeasurement {
                stage: LatencyStage::Encode,
                evidence: StageEvidence::Measured {
                    p50_micros: 100,
                    p95_micros: None,
                    samples: 0,
                    method: "gstreamer-latency-tracer".into(),
                },
            }],
        );
        assert!(zero_samples.validate().is_err());

        let bad_percentile = profile(
            measured(1_000),
            vec![StageMeasurement {
                stage: LatencyStage::Decode,
                evidence: StageEvidence::Measured {
                    p50_micros: 100,
                    p95_micros: Some(99),
                    samples: 2,
                    method: "gstreamer-latency-tracer".into(),
                },
            }],
        );
        assert!(bad_percentile.validate().is_err());
    }

    #[test]
    fn evidence_tag_and_unknown_fields_are_strict() {
        let profile = profile(
            measured(4_000),
            vec![StageMeasurement {
                stage: LatencyStage::Encode,
                evidence: measured(2_000),
            }],
        );
        let json = serde_json::to_value(&profile).unwrap();
        assert_eq!(json["path"]["kind"], "measured");
        assert_eq!(json["stages"][0]["stage"], "encode");
        let decoded: InteractiveLatencyProfile = serde_json::from_value(json.clone()).unwrap();
        assert_eq!(decoded, profile);

        let mut unknown = json;
        unknown["stages"][0]["evidence"]["pretend_measured"] = true.into();
        assert!(serde_json::from_value::<InteractiveLatencyProfile>(unknown).is_err());
    }
}
