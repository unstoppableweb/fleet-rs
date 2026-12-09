//! Cargo runs test binaries in sequence. Keep the churn latency test in its
//! own binary so other CLI tests cannot launch competing daemons and children.

#![cfg(unix)]
#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "integration tests: a failed setup step should panic with its message"
)]

#[path = "../../../tests/support/daemon.rs"]
mod daemon_guard;
#[path = "cli/fleet.rs"]
mod fleet;

use fleet::{bench, metric};

#[test]
fn bench_sessions_smoke_with_processes_and_churn() {
    let report = bench(&[
        "sessions",
        "--sessions",
        "24",
        "--turns",
        "2",
        "--chunks",
        "6",
        "--interval-ms",
        "10",
        "--prompt-bytes",
        "54",
        "--idle-secs",
        "1",
        "--list-rounds",
        "5",
        "--procs",
        "--churn",
        "16",
        "--churn-concurrency",
        "4",
    ]);
    assert_eq!(report["scenario"], "sessions");
    assert_eq!(metric(&report, "create", "sessions created"), 24.0);
    assert_eq!(metric(&report, "turns", "turns completed"), 48.0);
    assert_eq!(metric(&report, "turns", "errors"), 0.0);
    let event_p99_ms = metric(&report, "events", "event latency p99");
    let ceiling_ms = 1000.0;
    assert!(
        event_p99_ms < ceiling_ms,
        "event latency p99 was {event_p99_ms:.1} ms (ceiling {ceiling_ms:.0} ms, \
         1 active test thread)"
    );
    assert!(metric(&report, "events", "journal gaps seen").abs() < f64::EPSILON);
    assert_eq!(metric(&report, "child churn", "cycles completed"), 16.0);
    assert!(metric(&report, "graceful shutdown", "SIGTERM to exit") < 15_000.0);
    // The SLO table is there, with a verdict for the targets that apply.
    let slos = report["slo"].as_array().unwrap();
    assert!(slos.iter().any(|s| s["name"] == "daemon idle CPU"));
    assert!(slos.iter().any(|s| s["verdict"] == "not_applicable"));
}
