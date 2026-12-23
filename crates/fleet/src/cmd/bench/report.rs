//! The result of a bench run: JSON for machines, a table for people, and
//! pass/fail against the ARCHITECTURE section 12 SLO targets.

use std::io;

use serde::Serialize;
use serde_json::{Value, json};

use super::stats::Summary;
use crate::out::{Table, line};

/// One measured number (or text) with its unit.
#[derive(Debug, Clone, Serialize)]
pub(super) struct Metric {
    pub(super) name: String,
    pub(super) value: Value,
    pub(super) unit: &'static str,
}

/// A group of metrics (a phase of the run).
#[derive(Debug, Clone, Serialize)]
pub(super) struct Section {
    pub(super) title: String,
    pub(super) metrics: Vec<Metric>,
}

impl Section {
    pub(super) fn new(title: impl Into<String>) -> Self {
        Self {
            title: title.into(),
            metrics: Vec::new(),
        }
    }

    pub(super) fn num(&mut self, name: &str, value: f64, unit: &'static str) -> &mut Self {
        // JSON has no NaN/inf.
        let value = if value.is_finite() {
            json!((value * 1000.0).round() / 1000.0)
        } else {
            Value::Null
        };
        self.metrics.push(Metric {
            name: name.to_owned(),
            value,
            unit,
        });
        self
    }

    pub(super) fn int(&mut self, name: &str, value: u64, unit: &'static str) -> &mut Self {
        self.metrics.push(Metric {
            name: name.to_owned(),
            value: json!(value),
            unit,
        });
        self
    }

    pub(super) fn text(&mut self, name: &str, value: impl Into<String>) -> &mut Self {
        self.metrics.push(Metric {
            name: name.to_owned(),
            value: Value::String(value.into()),
            unit: "",
        });
        self
    }

    /// `<name> count/min/mean/p50/p90/p99/max` from a latency summary.
    pub(super) fn latency(&mut self, name: &str, s: &Summary) -> &mut Self {
        self.int(&format!("{name} samples"), s.count, "");
        self.num(&format!("{name} p50"), s.p50_ms, "ms");
        self.num(&format!("{name} p90"), s.p90_ms, "ms");
        self.num(&format!("{name} p99"), s.p99_ms, "ms");
        self.num(&format!("{name} p99.9"), s.p999_ms, "ms");
        self.num(&format!("{name} max"), s.max_ms, "ms");
        self
    }
}

/// How an SLO observation compares with its target.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Verdict {
    Pass,
    Fail,
    /// The run's parameters are below the scale the target is defined at.
    NotApplicable,
}

#[derive(Debug, Clone, Serialize)]
pub(super) struct Slo {
    pub(super) name: String,
    pub(super) target: String,
    pub(super) observed: String,
    pub(super) verdict: Verdict,
}

impl Slo {
    /// `observed < limit`, judged only when `applies`.
    pub(super) fn below(name: &str, observed: f64, limit: f64, unit: &str, applies: bool) -> Self {
        let verdict = if !applies {
            Verdict::NotApplicable
        } else if observed < limit {
            Verdict::Pass
        } else {
            Verdict::Fail
        };
        Self {
            name: name.to_owned(),
            target: format!("< {limit} {unit}"),
            observed: format!("{observed:.2} {unit}"),
            verdict,
        }
    }
}

#[derive(Debug, Serialize)]
pub(super) struct Machine {
    os: &'static str,
    arch: &'static str,
    cpus: usize,
    load_avg_1m: Option<f64>,
}

impl Machine {
    pub(super) fn probe() -> Self {
        Self {
            os: std::env::consts::OS,
            arch: std::env::consts::ARCH,
            cpus: std::thread::available_parallelism().map_or(1, usize::from),
            load_avg_1m: load_avg_1m(),
        }
    }
}

#[cfg(windows)]
const fn load_avg_1m() -> Option<f64> {
    None
}

#[cfg(not(windows))]
fn load_avg_1m() -> Option<f64> {
    if let Ok(text) = std::fs::read_to_string("/proc/loadavg") {
        return text.split_whitespace().next()?.parse().ok();
    }
    let out = std::process::Command::new("sysctl")
        .args(["-n", "vm.loadavg"])
        .output()
        .ok()?;
    String::from_utf8_lossy(&out.stdout)
        .split_whitespace()
        .find_map(|t| t.parse().ok())
}

#[derive(Debug, Serialize)]
pub(super) struct Report {
    pub(super) scenario: &'static str,
    pub(super) machine: Machine,
    pub(super) params: Value,
    pub(super) sections: Vec<Section>,
    pub(super) slo: Vec<Slo>,
    pub(super) notes: Vec<String>,
}

impl Report {
    pub(super) fn new(scenario: &'static str, params: Value) -> Self {
        Self {
            scenario,
            machine: Machine::probe(),
            params,
            sections: Vec::new(),
            slo: Vec::new(),
            notes: Vec::new(),
        }
    }

    pub(super) fn note(&mut self, text: impl Into<String>) {
        self.notes.push(text.into());
    }

    /// Human-readable rendering on stdout.
    pub(super) fn print_table(&self) -> io::Result<()> {
        line(&format!(
            "fleet bench {}  ({} {}, {} cpus, load {})",
            self.scenario,
            self.machine.os,
            self.machine.arch,
            self.machine.cpus,
            self.machine
                .load_avg_1m
                .map_or_else(|| "?".into(), |l| format!("{l:.1}")),
        ))?;
        line(&format!("params: {}", self.params))?;
        for section in &self.sections {
            line("")?;
            line(&format!("[{}]", section.title))?;
            let mut table = Table::new(&["metric", "value", "unit"]);
            for m in &section.metrics {
                let value = match &m.value {
                    Value::String(s) => s.clone(),
                    Value::Null => "-".into(),
                    other => other.to_string(),
                };
                table.row(vec![m.name.clone(), value, m.unit.to_owned()]);
            }
            table.print("(nothing measured)")?;
        }
        if !self.slo.is_empty() {
            line("")?;
            line("[SLO targets (docs/ARCHITECTURE.md section 12)]")?;
            let mut table = Table::new(&["slo", "target", "observed", "verdict"]);
            for s in &self.slo {
                let verdict = match s.verdict {
                    Verdict::Pass => "PASS",
                    Verdict::Fail => "FAIL",
                    Verdict::NotApplicable => "n/a (below scale)",
                };
                table.row(vec![
                    s.name.clone(),
                    s.target.clone(),
                    s.observed.clone(),
                    verdict.to_owned(),
                ]);
            }
            table.print("")?;
        }
        for n in &self.notes {
            line(&format!("note: {n}"))?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::{Machine, Report, Section, Slo, Verdict};

    #[test]
    fn report_probe_and_slo_serialize_cleanly() {
        let machine = Machine::probe();
        assert_eq!(machine.os, std::env::consts::OS);
        assert_eq!(machine.arch, std::env::consts::ARCH);
        assert!(machine.cpus >= 1);
        #[cfg(windows)]
        assert!(machine.load_avg_1m.is_none());

        let mut report = Report::new("sample", json!({ "count": 1 }));
        let mut sec = Section::new("phase");
        sec.int("items", 1, "").num("nan", f64::NAN, "ms");
        report.sections.push(sec);
        report.slo.push(Slo::below("lat", 1.0, 5.0, "ms", true));
        report.slo.push(Slo::below("lat", 10.0, 5.0, "ms", false));
        assert_eq!(report.slo[0].verdict, Verdict::Pass);
        assert_eq!(report.slo[1].verdict, Verdict::NotApplicable);

        let encoded = serde_json::to_value(&report).expect("serialize report");
        assert_eq!(encoded["scenario"], "sample");
        assert_eq!(encoded["sections"][0]["metrics"][1]["value"], json!(null));
    }

    #[cfg(windows)]
    #[test]
    fn windows_resource_labels_use_handles_in_table_and_json() {
        use super::super::sample::{
            OPEN_RESOURCES_LABEL, OPEN_RESOURCES_UNIT, PER_CHILD_RESOURCES_LABEL, RESOURCES_UNIT,
            WHOLE_DAEMON_PER_CHILD_RESOURCES_LABEL,
        };

        let mut report = Report::new("resources", json!({}));
        let mut sec = Section::new("daemon resources");
        sec.int(OPEN_RESOURCES_LABEL, 42, OPEN_RESOURCES_UNIT)
            .num(PER_CHILD_RESOURCES_LABEL, 6.0, RESOURCES_UNIT)
            .num(WHOLE_DAEMON_PER_CHILD_RESOURCES_LABEL, 8.0, RESOURCES_UNIT);
        report.sections.push(sec);

        let encoded = serde_json::to_value(&report).expect("serialize report");
        let metrics = encoded["sections"][0]["metrics"]
            .as_array()
            .expect("metrics");
        assert_eq!(metrics[0]["name"], "open handles");
        assert_eq!(metrics[0]["unit"], "handles");
        assert_eq!(
            metrics[1]["name"],
            "handles per child (stdin, stdout, stderr pipes + reaper)"
        );
        assert_eq!(metrics[1]["unit"], "handles");
        assert_eq!(
            metrics[2]["name"],
            "handles per child (whole daemon / children)"
        );
        assert_eq!(metrics[2]["unit"], "handles");
        for m in metrics {
            let name = m["name"].as_str().expect("name");
            let unit = m["unit"].as_str().expect("unit");
            assert!(!name.contains("fd"), "unexpected fd label: {name}");
            assert!(!unit.contains("fd"), "unexpected fd unit: {unit}");
        }
    }
}
