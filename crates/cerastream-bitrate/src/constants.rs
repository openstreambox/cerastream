// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) 2020 BELABOX project
// Copyright (C) 2026 CERALIVE
//! Tuning constants ported verbatim from ceracoder's `bitrate_control.h`,
//! `balancer_aimd.c`, and `config.c`. Values are load-bearing for parity: changing
//! any one of them diverges from the C controller. Do not "improve" them here.

pub const BITRATE_UPDATE_INTERVAL_MS: u64 = 20;

pub const BITRATE_INCR_INT: i32 = 500;
pub const BITRATE_DECR_INT: i32 = 200;
pub const BITRATE_DECR_FAST_INT: i32 = 250;

pub const BITRATE_INCR_MIN: i32 = 30 * 1000;
pub const BITRATE_INCR_SCALE: i64 = 30;
pub const BITRATE_DECR_MIN: i32 = 100 * 1000;
pub const BITRATE_DECR_SCALE: i64 = 10;

pub const EMA_SLOW: f64 = 0.99;
pub const EMA_FAST: f64 = 0.01;
pub const EMA_RTT_DELTA: f64 = 0.8;
pub const EMA_RTT_DELTA_NEW: f64 = 0.2;
pub const EMA_THROUGHPUT: f64 = 0.97;
pub const EMA_THROUGHPUT_NEW: f64 = 0.03;

pub const RTT_MIN_DRIFT: f64 = 1.001;
pub const RTT_IGNORE_VALUE: i32 = 100;
pub const RTT_INITIAL: i32 = 300;
pub const RTT_MIN_INITIAL: f64 = 200.0;

pub const BS_TH3_MULT: f64 = 4.0;
pub const BS_TH2_JITTER_MULT: f64 = 3.0;
pub const BS_TH1_JITTER_MULT: f64 = 2.5;
pub const BS_TH_MIN: f64 = 50.0;
pub const RTT_JITTER_MULT: f64 = 4.0;
pub const RTT_AVG_PERCENT: f64 = 15.0;
pub const RTT_STABLE_DELTA: f64 = 0.01;
pub const RTT_MIN_JITTER: f64 = 1.0;

pub const LOSS_RATE_THRESHOLD: f64 = 0.5;
pub const EMA_LOSS: f64 = 0.9;
pub const EMA_LOSS_NEW: f64 = 0.1;

pub const AIMD_DEF_INCR_RATE: i32 = 50 * 1000;
pub const AIMD_DEF_DECR_MULT: f64 = 0.75;
pub const AIMD_DEF_INCR_INTERVAL: i32 = 500;
pub const AIMD_DEF_DECR_INTERVAL: i32 = 200;
pub const AIMD_RTT_MULT: f64 = 1.5;
pub const AIMD_RTT_BASELINE_EMA: f64 = 0.95;
pub const AIMD_BS_THRESHOLD: i32 = 100;
/// Smallest margin, in ms, by which an RTT sample must exceed the AIMD baseline to
/// count as congestion. Not a ceracoder constant: see the README's deviations.
pub const AIMD_RTT_MIN_MARGIN_MS: f64 = 3.0;
/// Headroom over the packets in flight before the send buffer counts as a queue
/// (`aimd_bdp_threshold`). Raised to `1 / decr_mult + 0.1` when that is larger, so
/// one cut always clears the in-flight data that was there before it.
pub const AIMD_BDP_HEADROOM: f64 = 1.5;
/// Upward drift per step of AIMD's minimum-RTT tracker (doubles in about 14 s of
/// 20 ms steps), so a path that really got longer is followed.
pub const AIMD_RTT_MIN_DRIFT: f64 = 1.001;

pub const BITRATE_ROUNDING_BPS: i32 = 100 * 1000;
