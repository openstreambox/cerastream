//! Config TDD suite: defaults (transcribed from ceracoder
//! `tests/test_integration.c`), native TOML, legacy-INI migration round-trips,
//! and range/field-path validation.

use cerastream_core::config::{
    config_bitrate_bps, AudioBackend, Balancer, Config, ConfigError, InputMode, PreviewTier,
    SRT_LATENCY_MIN,
};

const INI_EXAMPLE: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../tests/fixtures/ceracoder.conf.example"
));
const TOML_GOLDEN: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../tests/fixtures/cerastream.toml"
));
const INI_INVALID: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../tests/fixtures/ceracoder.conf.invalid"
));

// Transcribed from test_integration.c:test_config_load — config_init_defaults.
#[test]
fn defaults_match_ceracoder_config_init_defaults() {
    let cfg = Config::default();

    assert_eq!(cfg.general.min_bitrate, 300);
    assert_eq!(cfg.general.max_bitrate, 6000);
    assert_eq!(cfg.general.balancer, Balancer::Adaptive);
    assert_eq!(cfg.srt.latency, 2000);

    assert_eq!(cfg.adaptive.incr_step, 30);
    assert_eq!(cfg.adaptive.decr_step, 100);
    assert_eq!(cfg.adaptive.incr_interval, 500);
    assert_eq!(cfg.adaptive.decr_interval, 200);

    assert_eq!(cfg.aimd.incr_step, 50);
    assert!(cfg.aimd.decr_mult > 0.74 && cfg.aimd.decr_mult < 0.76);
    assert!(!cfg.aimd.bdp_threshold, "ceracoder's fixed threshold");
}

#[test]
fn aimd_bdp_threshold_reads_from_ini_and_toml() {
    let ini = Config::from_ini_str("[aimd]\nbdp_threshold = true\n").expect("INI parse");
    assert!(ini.aimd.bdp_threshold);
    let toml = Config::from_toml_str("[aimd]\nbdp_threshold = true\n").expect("TOML parse");
    assert_eq!(ini.aimd, toml.aimd);
    let err = Config::from_ini_str("[aimd]\nbdp_threshold = maybe\n").expect_err("not a bool");
    assert!(format!("{err:?}").contains("aimd.bdp_threshold"), "{err:?}");
}

// Transcribed from test_integration.c:test_config_bitrate_conversion.
#[test]
fn bitrate_conversion_kbps_to_bps() {
    assert_eq!(config_bitrate_bps(500), 500_000);
    assert_eq!(config_bitrate_bps(6000), 6_000_000);
    assert_eq!(config_bitrate_bps(1), 1_000);
}

#[test]
fn cerastream_default_sections_present() {
    let cfg = Config::default();
    assert_eq!(cfg.ipc.socket_dir, "/run/cerastream");
    assert!(cfg.preview.enabled);
    assert_eq!(cfg.preview.tier, PreviewTier::Webcodecs);
    assert_eq!(cfg.switching.mode, InputMode::Manual);
    assert_eq!(cfg.audio.backend, AudioBackend::Pipewire);
}

#[test]
fn a_config_that_never_spelled_the_audio_key_runs_pipewire() {
    let cfg = Config::from_toml_str("").expect("parse");
    assert_eq!(cfg.audio.backend, AudioBackend::Pipewire);

    let serialized = cfg.to_toml_string().expect("serialize");
    assert!(
        !serialized.contains("[audio]"),
        "the default backend must stay off the serialized output: {serialized}"
    );
    assert_eq!(
        Config::from_toml_str(&serialized)
            .expect("re-parse")
            .audio
            .backend,
        AudioBackend::Pipewire
    );
}

#[test]
fn audio_backend_pipewire_round_trips_through_toml() {
    let cfg = Config::from_toml_str("[audio]\nbackend = \"pipewire\"\n").expect("parse");
    assert_eq!(cfg.audio.backend, AudioBackend::Pipewire);

    assert_eq!(
        Config::from_toml_str(&cfg.to_toml_string().expect("serialize"))
            .expect("re-parse")
            .audio
            .backend,
        AudioBackend::Pipewire
    );
}

#[test]
fn the_alsa_rollback_hatch_round_trips_and_is_written_out() {
    let cfg = Config::from_toml_str("[audio]\nbackend = \"alsa\"\n").expect("parse");
    assert_eq!(cfg.audio.backend, AudioBackend::Alsa);

    let serialized = cfg.to_toml_string().expect("serialize");
    assert!(
        serialized.contains("[audio]\nbackend = \"alsa\""),
        "the rollback hatch is non-default and must survive a rewrite: {serialized}"
    );
    assert_eq!(
        Config::from_toml_str(&serialized)
            .expect("re-parse")
            .audio
            .backend,
        AudioBackend::Alsa
    );
}

#[test]
fn an_unknown_audio_backend_is_a_typed_parse_error() {
    assert!(matches!(
        Config::from_toml_str("[audio]\nbackend = \"pulseaudio\"\n"),
        Err(ConfigError::Parse { .. })
    ));
}

#[test]
fn ini_example_parses() {
    let cfg = Config::from_ini_str(INI_EXAMPLE).expect("example INI must parse");
    assert_eq!(cfg.general.min_bitrate, 500);
    assert_eq!(cfg.general.max_bitrate, 6000);
    assert_eq!(cfg.general.balancer, Balancer::Adaptive);
    assert_eq!(cfg.srt.latency, 2000);
    // loss_threshold is omitted in the example -> default
    assert!((cfg.adaptive.loss_threshold - 0.5).abs() < f64::EPSILON);
    assert!((cfg.aimd.decr_mult - 0.75).abs() < f64::EPSILON);
}

// EXPECTED OUTCOME #1: the example parses via the INI path and the resulting
// struct equals the TOML-equivalent fixture.
#[test]
fn ini_example_equals_toml_fixture() {
    let from_ini = Config::from_ini_str(INI_EXAMPLE).expect("INI parse");
    let from_toml = Config::from_toml_str(TOML_GOLDEN).expect("TOML parse");
    assert_eq!(from_ini, from_toml);
}

// EXPECTED OUTCOME #2: migrate (parse INI -> serialize TOML) round-trips to an
// equal struct on re-parse, and the serialization is byte-stable (golden).
#[test]
fn migrate_roundtrip_equality() {
    let from_ini = Config::from_ini_str(INI_EXAMPLE).expect("INI parse");
    let toml = from_ini.to_toml_string().expect("serialize TOML");
    let reparsed = Config::from_toml_str(&toml).expect("re-parse TOML");
    assert_eq!(from_ini, reparsed);
    assert_eq!(
        toml, TOML_GOLDEN,
        "serialization drifted from golden fixture"
    );
}

// EXPECTED OUTCOME #3: a range violation (latency 50, below the 100 floor) yields
// a field-path error, not a silent default-substitution.
#[test]
fn latency_below_floor_is_field_error() {
    let err = Config::from_ini_str(INI_INVALID).expect_err("latency 50 must be rejected");
    let ConfigError::Validation(errs) = err else {
        panic!("expected a validation error, got {err:?}");
    };
    let field = errs
        .field("srt.latency")
        .expect("error must be addressed to srt.latency");
    assert!(
        field.message.contains(&SRT_LATENCY_MIN.to_string()),
        "message should cite the {SRT_LATENCY_MIN} ms floor: {}",
        field.message
    );
    assert!(
        field.message.contains("50"),
        "message should cite the bad value"
    );
}

#[test]
fn latency_below_floor_via_toml_also_rejected() {
    let err = Config::from_toml_str("[srt]\nlatency = 50\n").expect_err("must reject");
    let ConfigError::Validation(errs) = err else {
        panic!("expected validation error");
    };
    assert!(errs.field("srt.latency").is_some());
}

#[test]
fn missing_keys_fall_back_to_defaults() {
    let cfg = Config::from_toml_str("[general]\nmax_bitrate = 8000\n").expect("parse");
    assert_eq!(cfg.general.max_bitrate, 8000);
    assert_eq!(cfg.general.min_bitrate, 300);
    assert_eq!(cfg.general.balancer, Balancer::Adaptive);
    assert_eq!(cfg.srt.latency, 2000);
}

#[test]
fn invalid_numeric_value_is_typed_error_not_zero() {
    let err = Config::from_ini_str("[general]\nmin_bitrate = notanumber\n")
        .expect_err("non-numeric value must be rejected");
    let ConfigError::Validation(errs) = err else {
        panic!("expected validation error");
    };
    assert!(errs.field("general.min_bitrate").is_some());
}

#[test]
fn unknown_keys_and_sections_are_ignored() {
    let cfg = Config::from_ini_str(
        "[general]\nmin_bitrate = 700\nunknown_key = 1\n\n[mystery]\nfoo = bar\n",
    )
    .expect("unknown keys ignored, known keys applied");
    assert_eq!(cfg.general.min_bitrate, 700);
}

#[test]
fn min_greater_than_max_is_field_error() {
    let err = Config::from_toml_str("[general]\nmin_bitrate = 9000\nmax_bitrate = 6000\n")
        .expect_err("min > max must be rejected");
    let ConfigError::Validation(errs) = err else {
        panic!("expected validation error");
    };
    assert!(errs.field("general.min_bitrate").is_some());
}

#[test]
fn unknown_balancer_is_field_error() {
    let err = Config::from_ini_str("[general]\nbalancer = bogus\n").expect_err("must reject");
    let ConfigError::Validation(errs) = err else {
        panic!("expected validation error");
    };
    assert!(errs.field("general.balancer").is_some());
}

#[test]
fn reload_rereads_from_disk() {
    let dir = std::env::temp_dir();
    let path = dir.join(format!("cerastream-reload-{}.toml", std::process::id()));
    std::fs::write(&path, "[general]\nmax_bitrate = 4000\n").expect("write");
    let first = Config::reload(&path).expect("first read");
    assert_eq!(first.general.max_bitrate, 4000);

    std::fs::write(&path, "[general]\nmax_bitrate = 12000\n").expect("rewrite");
    let second = Config::reload(&path).expect("second read");
    assert_eq!(second.general.max_bitrate, 12000);

    let _ = std::fs::remove_file(&path);
}

#[test]
fn load_dispatches_on_extension() {
    let dir = std::env::temp_dir();
    let toml_path = dir.join(format!("cerastream-load-{}.toml", std::process::id()));
    std::fs::write(&toml_path, TOML_GOLDEN).expect("write toml");
    let from_toml = Config::load(&toml_path).expect("load toml");

    let ini_path = dir.join(format!("cerastream-load-{}.conf", std::process::id()));
    std::fs::write(&ini_path, INI_EXAMPLE).expect("write ini");
    let from_ini = Config::load(&ini_path).expect("load ini");

    assert_eq!(from_toml, from_ini);

    let _ = std::fs::remove_file(&toml_path);
    let _ = std::fs::remove_file(&ini_path);
}

// Todo 38: `[platform] hardware` — an absent section auto-detects (None); a known
// token parses; an unknown token is a typed `platform.hardware` field error.
#[test]
fn platform_absent_defaults_to_auto_detect() {
    let cfg = Config::from_toml_str("[general]\nmax_bitrate = 8000\n").expect("parse");
    assert_eq!(cfg.platform.hardware, None);
    assert_eq!(Config::default().platform.hardware, None);
}

#[test]
fn platform_known_token_parses() {
    for token in ["rk3588", "jetson", "n100", "generic"] {
        let toml = format!("[platform]\nhardware = \"{token}\"\n");
        let cfg =
            Config::from_toml_str(&toml).unwrap_or_else(|e| panic!("{token} must parse: {e}"));
        assert_eq!(cfg.platform.hardware.as_deref(), Some(token));
    }
}

#[test]
fn platform_token_is_case_and_whitespace_insensitive() {
    let cfg = Config::from_toml_str("[platform]\nhardware = \"  RK3588 \"\n").expect("parse");
    assert_eq!(cfg.platform.hardware.as_deref(), Some("  RK3588 "));
}

#[test]
fn platform_unknown_token_is_field_error() {
    let err =
        Config::from_toml_str("[platform]\nhardware = \"banana\"\n").expect_err("must reject");
    let ConfigError::Validation(errs) = err else {
        panic!("expected a validation error, got {err:?}");
    };
    let field = errs
        .field("platform.hardware")
        .expect("error must be addressed to platform.hardware");
    assert!(
        field.message.contains("banana"),
        "message should cite the bad value: {}",
        field.message
    );
    assert!(
        field.message.contains("rk3588"),
        "message should name the accepted tokens: {}",
        field.message
    );
}

// Byte-stability: an auto-detect (unset) config emits no `[platform]` table, so
// pre-Todo-38 serialized output is unchanged.
#[test]
fn platform_unset_is_omitted_from_serialization() {
    let toml = Config::default().to_toml_string().expect("serialize");
    assert!(
        !toml.contains("[platform]"),
        "an unset platform must not emit a [platform] table:\n{toml}"
    );
}

#[test]
fn platform_set_roundtrips_through_toml() {
    let toml = Config::from_toml_str("[platform]\nhardware = \"jetson\"\n")
        .expect("parse")
        .to_toml_string()
        .expect("serialize");
    assert!(
        toml.contains("[platform]"),
        "set platform must emit its table"
    );
    let reparsed = Config::from_toml_str(&toml).expect("re-parse");
    assert_eq!(reparsed.platform.hardware.as_deref(), Some("jetson"));
}

#[test]
fn preview_port_defaults_to_9997() {
    assert_eq!(Config::default().preview.port, Some(9997));
    let cfg = Config::from_toml_str("[preview]\nenabled = true\n").expect("parse");
    assert_eq!(cfg.preview.port, Some(9997));
}

#[test]
fn preview_port_none_is_omitted_from_serialization() {
    let mut cfg = Config::default();
    cfg.preview.port = None;
    let toml = cfg.to_toml_string().expect("serialize");
    assert!(
        !toml.contains("port ="),
        "a disabled preview port must be omitted from serialization:\n{toml}"
    );
}
