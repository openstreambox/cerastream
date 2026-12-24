//! The microphone is out, its cable loose or its hub gone, and the stream goes on in
//! silence. The streamer opens the page, changes a setting and presses Apply: the
//! change is refused, but the stream has to stay up as it was.

use super::*;

/// What the sound of the stream comes from, one name per source.
fn heard(engine: &Engine) -> Vec<String> {
    let inner = engine.inner.lock();
    let session = inner.session.as_ref().unwrap();
    match &session.audio_mix {
        Some(mix) => mix.active_ids(),
        None => session
            .audio
            .iter()
            .map(|branch| branch.lock().active_id())
            .collect(),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_apply_while_the_microphone_is_out_keeps_the_stream() {
    for audio in [
        serde_json::json!({"mode": "device", "device": "hw:CARD=Gone", "codec": "opus"}),
        serde_json::json!({"codec": "opus", "inputs": [{"input_id": "hw:CARD=Gone", "tracks": [1]}]}),
    ] {
        let fixture = Fixture::new();
        let (engine, _) = streaming(&fixture, &["rear"], Some("rear"), &[]).await;
        // The microphone was there when this stream proved itself.
        let proven = {
            let mut inner = engine.inner.lock();
            let running = inner.current_params.as_mut().unwrap();
            running.audio = serde_json::from_value(audio.clone()).unwrap();
            running.clone()
        };
        engine.force_known_good(proven);

        let applied = apply_720p(&engine).await;

        assert_eq!(applied.phase, ConfigChangePhase::Reverted, "{applied:?}");
        assert_eq!(engine.inner.lock().state, StreamState::Streaming);
        assert_eq!(on_air(&engine), air("rear", "1920x1080", &["rear"]));
        assert_eq!(heard(&engine), ["silence"], "{audio}");
        engine.stop(None).await.expect("the stream stops");
    }
}
