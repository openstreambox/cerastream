//! cerastream — engine entry point.
//!
//! Runs as the long-lived `cerastream.service` systemd unit. At maturity it
//! parses config, wires `cerastream-{core,hal,transport,bitrate,ipc}`, and serves
//! the JSON-RPC control plane. See `docs/ARCHITECTURE.md`.
//!
//! Today it ships `migrate-config` (legacy ceracoder INI → native TOML), the
//! `run --config` engine + control-plane path ([`run`]), and the simulated
//! supervisor for `run` without `--config` ([`supervise`]). Both are systemd
//! `Type=notify` (ADR-0005): `READY=1` once the control plane is up (an idle
//! daemon is ready — readiness does not wait for a live stream), `WATCHDOG=1`
//! gated on frame liveness while streaming, `STOPPING=1` on shutdown. With no
//! subcommand it prints a build banner.

mod audio;
mod dump_pipeline;
mod engine;
mod gst_startup;
mod idle_restart;
mod journal_level;
mod memory_policy;
mod notify;
mod pipewire_watch;
mod probe_encoder;
mod run;
mod spool;
mod stream_history;
mod supervise;
mod watchdog;

use std::path::{Path, PathBuf};
use std::process::ExitCode;

use cerastream_core::config::{self, Config, ConfigFormat};
use clap::{Parser, Subcommand};

use crate::notify::SystemdNotifier;

/// CalVer package version + the build's short git SHA (ceracoder's git-SHA build id
/// over the CalVer package version), e.g. `2026.6.0+7f29497`. Stamped by `build.rs`.
const VERSION: &str = concat!(env!("CARGO_PKG_VERSION"), "+", env!("CERASTREAM_GIT_SHA"));

fn banner() -> String {
    format!(
        "cerastream {} [core={} hal={} transport={} bitrate={} ipc={}]",
        VERSION,
        cerastream_core::version(),
        cerastream_hal::version(),
        cerastream_transport::version(),
        cerastream_bitrate::version(),
        cerastream_ipc::version(),
    )
}

#[derive(Parser)]
#[command(name = "cerastream", version = VERSION, about = "CeraLive streaming engine")]
struct Cli {
    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(Subcommand)]
enum Command {
    /// Convert a legacy ceracoder INI config to native cerastream TOML.
    MigrateConfig {
        #[arg(long = "in", value_name = "PATH")]
        input: PathBuf,
        #[arg(long = "out", value_name = "PATH")]
        output: PathBuf,
    },
    /// Validate a config file (native TOML or legacy INI) and report the result.
    CheckConfig {
        #[arg(value_name = "PATH")]
        config: PathBuf,
    },
    /// Run as the supervised cerastream.service (systemd Type=notify). With
    /// `--config` it drives the real engine + control plane; without, the
    /// simulated supervision contract (used by the systemd smokes).
    Run {
        #[arg(long, value_name = "PATH")]
        config: Option<PathBuf>,
    },
    /// Echo the SELECTED launch string for a `(platform, source, codec)` build
    /// without starting a stream — the pipeline-spec echo the board
    /// byte-comparison in `docs/adding-a-platform.md` diffs.
    DumpPipeline {
        #[arg(long, value_name = "PLATFORM")]
        platform: String,
        #[arg(long, value_name = "SOURCE")]
        source: String,
        #[arg(long, value_name = "CODEC", default_value = "h265")]
        codec: String,
    },
    /// Bring up the real encoder for a `(platform, codec, resolution, framerate)`
    /// and exit. Not an operator command: the engine spawns it as a CHILD so an
    /// encoder that takes its process down takes the child, not the engine.
    ProbeEncoder {
        #[arg(long, value_name = "PLATFORM")]
        platform: String,
        #[arg(long, value_name = "CODEC")]
        codec: String,
        #[arg(long, value_name = "WxH")]
        resolution: String,
        #[arg(long, value_name = "FPS")]
        framerate: String,
    },
}

fn migrate_config(input: &Path, output: &Path) -> ExitCode {
    if ConfigFormat::detect(input) == ConfigFormat::Ini {
        cerastream_core::jlog!(
            Info,
            "notice: '{}' is a legacy ceracoder INI config; migrating to TOML. \
             INI support is deprecated and will be removed in a future release.",
            input.display()
        );
    }

    match config::migrate_file(input, output) {
        Ok(cfg) => {
            println!(
                "migrated {} -> {} (general.balancer={:?}, general.min_bitrate={}, \
                 general.max_bitrate={}, srt.latency={})",
                input.display(),
                output.display(),
                cfg.general.balancer,
                cfg.general.min_bitrate,
                cfg.general.max_bitrate,
                cfg.srt.latency,
            );
            ExitCode::SUCCESS
        }
        Err(e) => {
            cerastream_core::jlog!(Error, "error: config migration failed: {e}");
            ExitCode::FAILURE
        }
    }
}

fn check_config(path: &Path) -> ExitCode {
    match Config::load(path) {
        Ok(cfg) => {
            println!(
                "ok: {} is valid (general.balancer={:?}, general.min_bitrate={}, \
                 general.max_bitrate={}, srt.latency={})",
                path.display(),
                cfg.general.balancer,
                cfg.general.min_bitrate,
                cfg.general.max_bitrate,
                cfg.srt.latency,
            );
            ExitCode::SUCCESS
        }
        Err(e) => {
            cerastream_core::jlog!(Error, "error: {} is invalid: {e}", path.display());
            ExitCode::FAILURE
        }
    }
}

fn main() -> ExitCode {
    journal_level::initialize();
    if gst_startup::is_registry_builder() {
        return match gst_startup::build_registry() {
            Ok(()) => ExitCode::SUCCESS,
            Err(error) => {
                cerastream_core::jlog!(Error, "GStreamer registry builder: {error}");
                ExitCode::FAILURE
            }
        };
    }
    match memory_policy::initialize() {
        Ok(memory_policy::Policy::System) => {}
        Ok(policy) => cerastream_core::jlog!(Info, "allocator policy enabled: {policy:?}"),
        Err(error) => {
            cerastream_core::jlog!(Error, "{error}");
            return ExitCode::FAILURE;
        }
    }
    match Cli::parse().command {
        Some(Command::MigrateConfig { input, output }) => migrate_config(&input, &output),
        Some(Command::CheckConfig { config }) => check_config(&config),
        Some(Command::Run { config }) => match config {
            Some(path) => run::run(&SystemdNotifier, &path),
            None => supervise::run(&SystemdNotifier),
        },
        Some(Command::DumpPipeline {
            platform,
            source,
            codec,
        }) => dump_pipeline::dump(&platform, &source, &codec),
        Some(Command::ProbeEncoder {
            platform,
            codec,
            resolution,
            framerate,
        }) => probe_encoder::probe(&platform, &codec, &resolution, &framerate),
        None => {
            println!("{}", banner());
            ExitCode::SUCCESS
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn banner_names_every_crate() {
        let b = banner();
        for crate_tag in ["core=", "hal=", "transport=", "bitrate=", "ipc="] {
            assert!(b.contains(crate_tag), "banner missing {crate_tag}");
        }
    }
}
