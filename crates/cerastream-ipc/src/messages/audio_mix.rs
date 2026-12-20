//! Additive audio-mix wire types. Runtime support is negotiated separately.
use serde::{Deserialize, Serialize};

/// One configured input; `embedded` reserves audio inside the selected network source.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AudioInputConfig {
    pub input_id: String,
    /// Track numbers (1 through 4 when mixing is supported).
    pub tracks: Vec<u8>,
    /// Gain in dB, distinct from measured dBFS.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gain_db: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mute: Option<bool>,
    /// Per-input delay in unsigned milliseconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delay_ms: Option<u32>,
    /// Additive (0.27.0): with the reserved `silent-source` id, the leg captures
    /// silence and needs no device lookup, like `embedded`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub silent: Option<bool>,
    /// Additive (0.27.0): with the reserved `source` id, the device (or `embedded`)
    /// the Source leg captures; the leg id stays `source`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub device: Option<String>,
}

/// Live values to change for one input, preserving omitted values.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AudioMixUpdate {
    pub input_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gain_db: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mute: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delay_ms: Option<u32>,
}

/// Fully applied gain (dB), mute and delay (milliseconds) for one input.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AudioMixState {
    pub input_id: String,
    pub gain_db: f64,
    pub mute: bool,
    pub delay_ms: u32,
    /// Additive (0.27.0): the device the leg captures now, which a re-bind changes
    /// while `input_id` stays the leg's identity.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bound_device: Option<String>,
    /// Additive (0.27.0): the leg's running tracks, after any session-only drop or remap.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tracks: Option<Vec<u8>>,
}

/// `get-audio-mix` result: the running mix session's applied state.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct GetAudioMixResult {
    /// The running session's [`SessionAudio::session_seq`].
    pub session_seq: u64,
    pub inputs: Vec<AudioMixState>,
}

/// A session's effective audio launch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AudioLaunch {
    /// No audio branch.
    None,
    /// Only the silence track.
    Silence,
    /// One leg: a device, or a network source's `embedded` audio.
    Single,
    /// An audio mix.
    Mix,
}

/// Additive (0.27.0) session audio report, flattened into the `start` result and
/// the `status` event. Absent fields are unknown.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionAudio {
    /// Increments on every start.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_seq: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub audio_launch: Option<AudioLaunch>,
    /// For `single`: the device id or `embedded` fixed at Start, never `silence`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub audio_device: Option<String>,
    /// For `single`: whether the silence leg is selected, or the embedded sound
    /// of a network input ended or cannot be decoded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub audio_silenced: Option<bool>,
}

/// `set-audio-mix` params; input/track membership is a start-time configuration.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SetAudioMixParams {
    pub inputs: Vec<AudioMixUpdate>,
}

/// `set-audio-mix` applied state.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SetAudioMixResult {
    pub inputs: Vec<AudioMixState>,
}

/// Optional audio-mix capability bounds; absent until the engine supports mixing.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AudioMixCaps {
    pub max_inputs: u8,
    pub max_tracks: u8,
    pub gain_db_min: f64,
    pub gain_db_max: f64,
    pub delay_ms_max: u32,
}
