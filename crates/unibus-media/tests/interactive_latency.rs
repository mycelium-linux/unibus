//! The measurement script's real output must validate against the wire type.

use unibus_media::latency::{
    INTERACTIVE_LATENCY_PROFILE_CONTRACT, InteractiveLatencyProfile, LatencyScope, LatencyStage,
};

#[test]
fn synthetic_nvenc_profile_is_measured_and_inside_its_target() {
    let bytes = include_bytes!("fixtures/synthetic-nvenc-720p30.json");
    let profile: InteractiveLatencyProfile = serde_json::from_slice(bytes).unwrap();
    profile.validate().unwrap();
    assert_eq!(
        INTERACTIVE_LATENCY_PROFILE_CONTRACT,
        "media.interactive_latency_profile.v1"
    );
    assert_eq!(profile.scope, LatencyScope::CaptureToDecode);
    assert!(profile.fully_measured(), "the fixture has no estimates");
    assert_eq!(profile.within_target(), Some(true));
    assert_eq!(profile.path.method(), "gstreamer-latency-tracer:pipeline");
    assert!(
        profile
            .stages
            .iter()
            .any(|m| m.stage == LatencyStage::Encode)
    );
    assert!(
        profile
            .stages
            .iter()
            .any(|m| m.stage == LatencyStage::Decode)
    );
    assert!(profile.measured_stage_micros() > 0);
    assert_eq!(profile.estimated_stage_micros(), 0);
}
