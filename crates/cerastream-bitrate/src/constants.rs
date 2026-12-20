// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) 2020 BELABOX project
// Copyright (C) 2026 CERALIVE
//! Tuning constants ported verbatim from ceracoder's `bitrate_control.h` and
//! `config.c`. Values are load-bearing for parity: changing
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
pub const AIMD_DEF_INCR_INTERVAL: i32 = 500;

pub const BITRATE_ROUNDING_BPS: i32 = 100 * 1000;

/// Not from ceracoder: the share of the target a stream has to send for its
/// deliveries to say something about the target. An encoder stays above it with
/// a picture, and far below it without one.
pub const FILLED_FROM: f64 = 0.75;
