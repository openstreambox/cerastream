//! How soon a session dials again after its connection was lost, by the way its media
//! travels and by why the last dial failed.

use super::*;
use cerastream_core::config::RelayProtocol;
use cerastream_ipc::messages::StartParams;
use serde_json::json;

const SRT_TIMEOUT: i32 = 16;
const SRT_BUSY: i32 = 1000;

/// The retry policy of a real session whose media travels over `protocol`.
fn episode_over(protocol: RelayProtocol) -> ReconnectEpisode {
    let mut config = Config::default();
    config.srt.relay_protocol = protocol;
    let engine = Engine::new(config, HardwareKind::Generic);
    let params: StartParams = serde_json::from_value(json!({
        "pipeline": "test",
        "srt": {"host": "127.0.0.1", "port": 9000, "latency_ms": 200},
        "bitrate": {"min_bitrate": 500, "max_bitrate": 6000, "balancer": "adaptive"},
        "video_passthrough": "off", "audio": {"mode": "none"}
    }))
    .expect("start params");
    engine.build_session(&params).expect("session").reconnect
}

/// When the egress worker dials within the first 100 s of an outage, in seconds after the
/// loss, if every dial fails at once with `reason`.
fn dials(episode: ReconnectEpisode, reason: i32) -> Vec<u64> {
    let h = Harness::new(false, None, None);
    h.set_episode(episode);
    h.link.connect_reason.store(reason, Ordering::Release);
    h.reconnect_request.store(true, Ordering::Release);
    let ctx = h.engine.egress_ctx();
    let mut dialled = Vec::new();
    for second in 0..=100 {
        let before = h.link.starts();
        let poll = || ctx.reconnect_step(&h.reconnect_cancel, &mut None, || second * 1_000);
        poll();
        if h.link.starts() > before {
            dialled.push(second);
            // The worker polls every few milliseconds, so the next pause starts at once.
            poll();
        }
    }
    dialled
}

/// After a tunnel or a lift the links are back at a moment nobody can predict, and every
/// second until the next dial is a second without a picture. So the session behind
/// `srtla_send` pauses 4 s at most, unless the receiver answers and refuses.
#[test]
fn a_bonded_session_dials_again_within_seconds_while_nobody_answers() {
    gst::init().expect("GStreamer");
    let bonded = || episode_over(RelayProtocol::Srtla);
    let rare = [1, 3, 7, 15, 31, 61, 91];

    let unanswered = dials(bonded(), SRT_TIMEOUT);
    assert_eq!(unanswered[..7], [1, 3, 7, 11, 15, 19, 23]);
    assert_eq!(dials(bonded(), SRT_BUSY), rare);
    assert_eq!(dials(episode_over(RelayProtocol::Srt), SRT_TIMEOUT), rare);
}
