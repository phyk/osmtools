//! Shared helpers for unit tests.

/// Tolerance for distances computed through a CRS transformation.
///
/// The transformation runs through platform `libm` trig functions and
/// proj4rs/geo internals, so the last few bits differ between macOS and
/// Linux and across dependency versions (observed drift: ~1e-9 m). One
/// micrometre is far below anything that matters for routing.
pub const DISTANCE_TOLERANCE_M: f64 = 1e-6;

/// Asserts that two distances in metres agree within [`DISTANCE_TOLERANCE_M`].
#[track_caller]
pub fn assert_distance_eq(actual: f64, expected: f64) {
    assert!(
        (actual - expected).abs() < DISTANCE_TOLERANCE_M,
        "distance {actual} m differs from expected {expected} m by more than {DISTANCE_TOLERANCE_M} m"
    );
}
