//! Audio level telemetry for the preview channel: per-channel RMS/peak in dBFS,
//! a ≤10 Hz emit throttle, and the JSON event the WebSocket forwards.
//!
//! The dB math and throttle are pure (unit tested); [`AudioLevel::from_structure`]
//! adapts a GStreamer `level` element message and is gated on the `gst` feature.

/// Default minimum gap between emitted level events: 100 ms ⇒ ≤10 Hz.
pub const MIN_EMIT_INTERVAL_US: i64 = 100_000;

/// The peak under which a reading is zero-filled data rather than any sample. The
/// meter sidecar converts to S16, whose smallest non-zero sample is about -90 dBFS.
pub const DIGITAL_SILENCE_DB: f64 = -100.0;

/// Per-channel audio levels, in dBFS. `0.0` is full scale; silence is
/// `f64::NEG_INFINITY`. Valid values lie in `(-inf, 0]`.
#[derive(Debug, Clone, PartialEq)]
pub struct AudioLevel {
    pub pts_us: i64,
    pub rms_db: Vec<f64>,
    pub peak_db: Vec<f64>,
}

impl AudioLevel {
    #[must_use]
    pub fn new(pts_us: i64, rms_db: Vec<f64>, peak_db: Vec<f64>) -> Self {
        Self {
            pts_us,
            rms_db,
            peak_db,
        }
    }

    /// True when every channel's RMS and peak is a real dBFS value: not NaN and
    /// `<= 0` (negative infinity — digital silence — is allowed).
    #[must_use]
    pub fn is_valid(&self) -> bool {
        self.rms_db
            .iter()
            .chain(self.peak_db.iter())
            .all(|&v| !v.is_nan() && v <= 0.0)
    }

    /// True when every channel's peak is below [`DIGITAL_SILENCE_DB`]: the buffers
    /// carried nothing but zeros. A reading with no channels is not silence.
    #[must_use]
    pub fn is_digital_silence(&self) -> bool {
        !self.peak_db.is_empty() && self.peak_db.iter().all(|&db| db < DIGITAL_SILENCE_DB)
    }

    /// The `type:"audio-level"` JSON event for the WebSocket. Non-finite values
    /// (digital silence) serialize as the sentinel `-1e6`, since JSON has no
    /// `-Infinity`; the browser maps it back to "floor".
    #[must_use]
    pub fn to_json(&self, seq: u64) -> String {
        let finite = |v: &f64| if v.is_finite() { *v } else { -1.0e6 };
        let rms: Vec<f64> = self.rms_db.iter().map(finite).collect();
        let peak: Vec<f64> = self.peak_db.iter().map(finite).collect();
        serde_json::json!({
            "type": "audio-level",
            "seq": seq,
            "pts_us": self.pts_us,
            "rms_db": rms,
            "peak_db": peak,
        })
        .to_string()
    }
}

/// Rate limiter that caps level emission at a fixed frequency. The gst `level`
/// element is configured to post at 10 Hz; this is a deterministic, testable
/// second gate guaranteeing the contract regardless of upstream jitter.
#[derive(Debug, Clone)]
pub struct LevelThrottle {
    last_emit_us: Option<i64>,
    min_interval_us: i64,
}

impl LevelThrottle {
    #[must_use]
    pub fn new(min_interval_us: i64) -> Self {
        Self {
            last_emit_us: None,
            min_interval_us,
        }
    }

    /// Decide whether a sample timestamped `now_us` may be emitted, updating the
    /// internal clock when it may.
    pub fn should_emit(&mut self, now_us: i64) -> bool {
        match self.last_emit_us {
            Some(last) if now_us - last < self.min_interval_us => false,
            _ => {
                self.last_emit_us = Some(now_us);
                true
            }
        }
    }
}

impl Default for LevelThrottle {
    fn default() -> Self {
        Self::new(MIN_EMIT_INTERVAL_US)
    }
}

#[cfg(feature = "gst")]
impl AudioLevel {
    /// Adapt a GStreamer `level` element message structure into an [`AudioLevel`].
    /// Reads the `running-time`/`timestamp` and the per-channel `rms`/`peak`
    /// arrays. Returns `None` if the structure is not a level message.
    #[must_use]
    pub fn from_structure(s: &gstreamer::StructureRef) -> Option<Self> {
        if s.name() != "level" {
            return None;
        }
        let rms = value_array_f64(s, "rms")?;
        let peak = value_array_f64(s, "peak")?;
        let pts_us = s
            .get::<gstreamer::ClockTime>("running-time")
            .or_else(|_| s.get::<gstreamer::ClockTime>("timestamp"))
            .map(|t| i64::try_from(t.useconds()).unwrap_or(i64::MAX))
            .unwrap_or(0);
        Some(Self::new(pts_us, rms, peak))
    }
}

/// Read a `GValueArray` of doubles from a level message field.
#[cfg(feature = "gst")]
fn value_array_f64(s: &gstreamer::StructureRef, field: &str) -> Option<Vec<f64>> {
    let arr = s.get::<gstreamer::glib::ValueArray>(field).ok()?;
    arr.iter().map(|v| v.get::<f64>().ok()).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dbfs_in_range_is_valid() {
        assert!(AudioLevel::new(0, vec![-12.0, -18.0], vec![-6.0, -9.0]).is_valid());
        assert!(AudioLevel::new(0, vec![0.0], vec![0.0]).is_valid());
        assert!(AudioLevel::new(0, vec![f64::NEG_INFINITY], vec![f64::NEG_INFINITY]).is_valid());
    }

    #[test]
    fn positive_or_nan_db_is_invalid() {
        assert!(!AudioLevel::new(0, vec![0.5], vec![-6.0]).is_valid());
        assert!(!AudioLevel::new(0, vec![-6.0], vec![f64::NAN]).is_valid());
    }

    #[test]
    fn throttle_enforces_10hz_ceiling() {
        let mut t = LevelThrottle::default();
        assert!(t.should_emit(0));
        assert!(!t.should_emit(50_000), "50 ms later is too soon (<100 ms)");
        assert!(!t.should_emit(99_999));
        assert!(t.should_emit(100_000), "exactly 100 ms later is allowed");
        assert!(t.should_emit(250_000));
    }

    #[test]
    fn throttle_over_one_second_emits_at_most_ten() {
        let mut t = LevelThrottle::default();
        let mut emitted = 0;
        // A producer posting every 10 ms for 1 s must be capped to 10 emits.
        for ms in 0..100 {
            if t.should_emit(ms * 10_000) {
                emitted += 1;
            }
        }
        assert!(emitted <= 10, "emitted {emitted} > 10 Hz");
    }

    #[test]
    fn silence_serializes_as_floor_sentinel() {
        let json: serde_json::Value = serde_json::from_str(
            &AudioLevel::new(7, vec![f64::NEG_INFINITY], vec![-3.0]).to_json(4),
        )
        .unwrap();
        assert_eq!(json["type"], "audio-level");
        assert_eq!(json["seq"], 4);
        assert_eq!(json["rms_db"][0], -1.0e6);
        assert_eq!(json["peak_db"][0], -3.0);
    }
}
