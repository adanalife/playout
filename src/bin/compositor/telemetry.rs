//! The compositor's own metrics, pushed by `otlp`. The `obs_*` gauges come
//! from tripbot polling `GetStats`; these say what that request cannot: which
//! input is short of frames, and what keeps failing.

use std::sync::LazyLock;

use opentelemetry::metrics::Counter;
use opentelemetry::{KeyValue, global};

use crate::otlp::attrs;

pub static FRAMES: LazyLock<Counter<u64>> = LazyLock::new(|| {
    global::meter("compositor")
        .u64_counter("compositor_frames_total")
        .with_description("Video frames leaving the mixer; rate() is the program's fps")
        .build()
});

pub static INPUT_BUFFERS: LazyLock<Counter<u64>> = LazyLock::new(|| {
    global::meter("compositor")
        .u64_counter("compositor_input_buffers_total")
        .with_description(
            "Buffers an input handed its mixer, by input; for a video input rate() is its fps",
        )
        .build()
});

pub static INPUT_FAILURES: LazyLock<Counter<u64>> = LazyLock::new(|| {
    global::meter("compositor")
        .u64_counter("compositor_input_failures_total")
        .with_description(
            "Inputs torn down for a retry after an error or a dropped connection, by input",
        )
        .build()
});

pub static OUTPUT_FAILURES: LazyLock<Counter<u64>> = LazyLock::new(|| {
    global::meter("compositor")
        .u64_counter("compositor_output_failures_total")
        .with_description("Stream outputs torn down for a retry after an error")
        .build()
});

/// The attributes for one input's data points.
pub fn input_attrs(input: &'static str) -> Vec<KeyValue> {
    [attrs(), &[KeyValue::new("input", input)]].concat()
}
