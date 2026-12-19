//! Legacy ceracoder INI reader.
//!
//! Mirrors `ceracoder/src/core/config.c`: `[section]` headers, `key = value`
//! lines, `#`/`;` comments, an implicit `general` section, and silent skipping of
//! unknown keys/sections. It diverges in one deliberate way — a non-numeric value
//! for a numeric key is a typed [`ConfigError`] (with the field path) rather than
//! `atoi`'s silent `0`, honouring the "no silent fallback on invalid values" rule.

use super::error::{ConfigError, ValidationErrors};
use super::{AudioBackend, Balancer, Config, InputMode, PreviewTier};

pub(super) fn parse_ini(input: &str) -> Result<Config, ConfigError> {
    let mut cfg = Config::default();
    let mut errs = ValidationErrors::new();
    let mut section = String::from("general");

    for raw in input.lines() {
        let line = raw.trim();
        if line.is_empty() || line.starts_with('#') || line.starts_with(';') {
            continue;
        }

        if let Some(rest) = line.strip_prefix('[') {
            if let Some(end) = rest.find(']') {
                section = rest[..end].trim().to_string();
            }
            continue;
        }

        let Some(eq) = line.find('=') else { continue };
        let key = line[..eq].trim();
        let value = strip_inline_comment(&line[eq + 1..]);
        apply(&mut cfg, &section, key, value, &mut errs);
    }

    cfg.collect_validation(&mut errs);
    if errs.is_empty() {
        Ok(cfg)
    } else {
        Err(ConfigError::Validation(errs))
    }
}

/// ceracoder's `atoi` stops at the first non-digit, so inline `# …` / `; …`
/// trailers after a value are ignored. Legacy values are numbers or bare words
/// (no `#`/`;` inside), so cutting at the first such char reproduces that.
fn strip_inline_comment(value: &str) -> &str {
    let cut = value.find(['#', ';']).unwrap_or(value.len());
    value[..cut].trim()
}

fn apply(cfg: &mut Config, section: &str, key: &str, value: &str, errs: &mut ValidationErrors) {
    match (section, key) {
        ("general", "min_bitrate") => set_u32(
            &mut cfg.general.min_bitrate,
            "general.min_bitrate",
            value,
            errs,
        ),
        ("general", "max_bitrate") => set_u32(
            &mut cfg.general.max_bitrate,
            "general.max_bitrate",
            value,
            errs,
        ),
        ("general", "balancer") => set_balancer(&mut cfg.general.balancer, value, errs),

        ("srt", "latency") => set_u32(&mut cfg.srt.latency, "srt.latency", value, errs),

        ("adaptive", "incr_step") => set_u32(
            &mut cfg.adaptive.incr_step,
            "adaptive.incr_step",
            value,
            errs,
        ),
        ("adaptive", "decr_step") => set_u32(
            &mut cfg.adaptive.decr_step,
            "adaptive.decr_step",
            value,
            errs,
        ),
        ("adaptive", "incr_interval") => set_u32(
            &mut cfg.adaptive.incr_interval,
            "adaptive.incr_interval",
            value,
            errs,
        ),
        ("adaptive", "decr_interval") => set_u32(
            &mut cfg.adaptive.decr_interval,
            "adaptive.decr_interval",
            value,
            errs,
        ),
        ("adaptive", "loss_threshold") => set_f64(
            &mut cfg.adaptive.loss_threshold,
            "adaptive.loss_threshold",
            value,
            errs,
        ),

        ("aimd", "incr_step") => set_u32(&mut cfg.aimd.incr_step, "aimd.incr_step", value, errs),
        ("aimd", "decr_mult") => set_f64(&mut cfg.aimd.decr_mult, "aimd.decr_mult", value, errs),
        ("aimd", "incr_interval") => set_u32(
            &mut cfg.aimd.incr_interval,
            "aimd.incr_interval",
            value,
            errs,
        ),
        ("aimd", "decr_interval") => set_u32(
            &mut cfg.aimd.decr_interval,
            "aimd.decr_interval",
            value,
            errs,
        ),
        ("aimd", "bdp_threshold") => set_bool(
            &mut cfg.aimd.bdp_threshold,
            "aimd.bdp_threshold",
            value,
            errs,
        ),

        // cerastream-only sections also migrate 1:1 if a legacy file carries them.
        ("ipc", "socket_dir") => cfg.ipc.socket_dir = value.to_string(),
        ("preview", "enabled") => {
            set_bool(&mut cfg.preview.enabled, "preview.enabled", value, errs)
        }
        ("preview", "tier") => set_tier(&mut cfg.preview.tier, value, errs),
        ("switching", "mode") => set_mode(&mut cfg.switching.mode, value, errs),
        ("audio", "backend") => set_audio_backend(&mut cfg.audio.backend, value, errs),

        ("spool", "enabled") => set_bool(&mut cfg.spool.enabled, "spool.enabled", value, errs),
        ("spool", "max_bytes") => set_u64(&mut cfg.spool.max_bytes, "spool.max_bytes", value, errs),
        ("spool", "data_reserve_bytes") => set_u64(
            &mut cfg.spool.data_reserve_bytes,
            "spool.data_reserve_bytes",
            value,
            errs,
        ),
        ("spool", "dir") => cfg.spool.dir = value.to_string(),

        _ => {}
    }
}

fn set_u32(slot: &mut u32, field: &str, value: &str, errs: &mut ValidationErrors) {
    match value.parse::<u32>() {
        Ok(v) => *slot = v,
        Err(_) => errs.push(
            field,
            format!("expected a non-negative integer, got '{value}'"),
        ),
    }
}

fn set_u64(slot: &mut u64, field: &str, value: &str, errs: &mut ValidationErrors) {
    match value.parse::<u64>() {
        Ok(v) => *slot = v,
        Err(_) => errs.push(
            field,
            format!("expected a non-negative integer, got '{value}'"),
        ),
    }
}

fn set_f64(slot: &mut f64, field: &str, value: &str, errs: &mut ValidationErrors) {
    match value.parse::<f64>() {
        Ok(v) => *slot = v,
        Err(_) => errs.push(field, format!("expected a number, got '{value}'")),
    }
}

fn set_bool(slot: &mut bool, field: &str, value: &str, errs: &mut ValidationErrors) {
    match value {
        "true" | "1" | "yes" | "on" => *slot = true,
        "false" | "0" | "no" | "off" => *slot = false,
        _ => errs.push(field, format!("expected a boolean, got '{value}'")),
    }
}

fn set_balancer(slot: &mut Balancer, value: &str, errs: &mut ValidationErrors) {
    match value {
        "adaptive" => *slot = Balancer::Adaptive,
        "fixed" => *slot = Balancer::Fixed,
        "aimd" => *slot = Balancer::Aimd,
        _ => errs.push(
            "general.balancer",
            format!("expected adaptive|fixed|aimd, got '{value}'"),
        ),
    }
}

fn set_tier(slot: &mut PreviewTier, value: &str, errs: &mut ValidationErrors) {
    match value {
        "webcodecs" => *slot = PreviewTier::Webcodecs,
        "webrtc" => *slot = PreviewTier::Webrtc,
        _ => errs.push(
            "preview.tier",
            format!("expected webcodecs|webrtc, got '{value}'"),
        ),
    }
}

fn set_mode(slot: &mut InputMode, value: &str, errs: &mut ValidationErrors) {
    match value {
        "manual" => *slot = InputMode::Manual,
        "auto" => *slot = InputMode::Auto,
        _ => errs.push(
            "switching.mode",
            format!("expected manual|auto, got '{value}'"),
        ),
    }
}

fn set_audio_backend(slot: &mut AudioBackend, value: &str, errs: &mut ValidationErrors) {
    match value {
        "alsa" => *slot = AudioBackend::Alsa,
        "pipewire" => *slot = AudioBackend::Pipewire,
        _ => errs.push(
            "audio.backend",
            format!("expected alsa|pipewire, got '{value}'"),
        ),
    }
}
