//! Query-pipeline accounting, including compaction and native subagents.
//! Main-loop `result.usage` is deliberately excluded from precise accounting.

use std::collections::BTreeMap;

use compact_str::CompactString;
use fleet_core::usage::TokenUsage;
use serde_json::Value;

use crate::wire::{ModelUsage, ResultMsg};

type Models = BTreeMap<CompactString, ModelUsage>;
const KEY: &str = "token_usage_v1";

pub(crate) struct Tracker {
    /// None means resumed history has no trustworthy baseline.
    baseline: Option<Models>,
    /// Delivery indices are process-local. Do not persist them across resume.
    result_index: Option<u64>,
}

impl Tracker {
    pub(crate) fn new(fresh: bool, extra: &Value) -> Self {
        let baseline = if fresh {
            Some(Models::new())
        } else {
            extra
                .get(KEY)
                .and_then(|v| serde_json::from_value(v.clone()).ok())
        };
        Self {
            baseline,
            result_index: None,
        }
    }

    pub(crate) fn accepts(&mut self, index: Option<u64>) -> bool {
        if let Some(index) = index {
            if self.result_index.is_some_and(|last| index <= last) {
                return false;
            }
            self.result_index = Some(index);
        }
        true
    }

    pub(crate) fn reset(&mut self) {
        self.baseline = Some(Models::new());
    }

    /// Only typed, allowlisted counters and model ids enter NativeRef.extra.
    pub(crate) fn extra(&self) -> Value {
        self.baseline
            .as_ref()
            .map_or(Value::Null, |baseline| serde_json::json!({ KEY: baseline }))
    }

    pub(crate) fn report(&mut self, result: &ResultMsg) -> Option<Box<TokenUsage>> {
        let interval = result.model_usage_since_last_result.as_ref();
        let cumulative = result.model_usage.as_ref().filter(|m| !m.is_empty());
        let delta;
        let models = if let Some(interval) = interval.filter(|m| !m.is_empty()) {
            Some(interval)
        } else if let Some(current) = cumulative {
            delta = self.baseline.as_ref().map(|baseline| {
                current
                    .iter()
                    .map(|(model, usage)| (model.clone(), difference(usage, baseline.get(model))))
                    .collect::<Models>()
            });
            delta.as_ref()
        } else {
            None
        };
        let report = models.and_then(aggregate);
        // Missing snapshots break continuity: a later total must not charge the
        // missing interval to the next turn. Explicit reset reestablishes zero.
        self.baseline = cumulative.cloned();
        report.map(Box::new)
    }
}

fn difference(current: &ModelUsage, previous: Option<&ModelUsage>) -> ModelUsage {
    fn diff(now: Option<u64>, before: Option<u64>, new_model: bool) -> Option<u64> {
        now.zip(if new_model { Some(0) } else { before })
            .and_then(|(now, before)| now.checked_sub(before))
    }
    let new = previous.is_none();
    let before = previous.cloned().unwrap_or_default();
    ModelUsage {
        input_tokens: diff(current.input_tokens, before.input_tokens, new),
        output_tokens: diff(current.output_tokens, before.output_tokens, new),
        cache_read_input_tokens: diff(
            current.cache_read_input_tokens,
            before.cache_read_input_tokens,
            new,
        ),
        cache_creation_input_tokens: diff(
            current.cache_creation_input_tokens,
            before.cache_creation_input_tokens,
            new,
        ),
        thinking_tokens: diff(current.thinking_tokens, before.thinking_tokens, new),
        context_window: current.context_window,
    }
}

fn aggregate(models: &Models) -> Option<TokenUsage> {
    let mut total: Option<TokenUsage> = None;
    let mut parts = Vec::new();
    for (model, u) in models {
        // Cumulative snapshots retain models from earlier turns. Do not let an
        // explicitly unchanged model erase attribution for this interval.
        if [
            u.input_tokens,
            u.output_tokens,
            u.cache_read_input_tokens,
            u.cache_creation_input_tokens,
            // The output includes the reasoning: without output there is none.
            u.thinking_tokens.or(u.output_tokens),
        ]
        .iter()
        .all(|n| *n == Some(0))
        {
            continue;
        }
        let next = TokenUsage {
            input_tokens: u.input_tokens,
            output_tokens: u.output_tokens,
            cache_read_tokens: u.cache_read_input_tokens,
            cache_write_tokens: u.cache_creation_input_tokens,
            reasoning_tokens: u.thinking_tokens,
            input_includes_cache: Some(false),
            output_includes_reasoning: Some(true),
            model: Some(model.clone()),
            context_window: u.context_window,
            ..TokenUsage::default()
        };
        parts.push(next.clone());
        if let Some(total) = &mut total {
            let window = (total.context_window == next.context_window)
                .then_some(total.context_window)
                .flatten();
            total.accumulate(&next);
            total.context_window = window;
        } else {
            total = Some(next);
        }
    }
    if let Some(total) = total.as_mut().filter(|_| parts.len() > 1) {
        total.models = parts;
    }
    // An explicit map of zero counters is a measured zero, not missing usage.
    total.or_else(|| {
        models.iter().next().map(|(model, u)| TokenUsage {
            input_tokens: u.input_tokens,
            output_tokens: u.output_tokens,
            cache_read_tokens: u.cache_read_input_tokens,
            cache_write_tokens: u.cache_creation_input_tokens,
            reasoning_tokens: u.thinking_tokens,
            input_includes_cache: Some(false),
            output_includes_reasoning: Some(true),
            model: Some(model.clone()),
            context_window: u.context_window,
            ..TokenUsage::default()
        })
    })
}

#[cfg(test)]
mod token_usage_contract {
    use super::*;
    use serde_json::json;

    fn recorded(text: &str) -> ResultMsg {
        text.lines()
            .find_map(|line| {
                let v: Value = serde_json::from_str(line).unwrap();
                (v["type"] == "result").then(|| serde_json::from_value(v).unwrap())
            })
            .unwrap()
    }

    #[test]
    fn recorded_cumulative_deltas_survive_resume_and_tail_fork() {
        let mut first = recorded(include_str!("../tests/fixtures/perm_denied_after.ndjson"));
        let mut second = recorded(include_str!("../tests/fixtures/perm_allowed_after.ndjson"));
        first.model_usage_since_last_result = None;
        second.model_usage_since_last_result = None;
        let mut tracker = Tracker::new(true, &Value::Null);
        let first_usage = tracker.report(&first).unwrap();
        assert_eq!(first_usage.input_tokens, Some(1196));
        let saved = tracker.extra();
        // Both resume and a tail fork subtract the inherited cumulative ledger.
        for _ in 0..2 {
            let mut resumed = Tracker::new(false, &saved);
            let usage = resumed.report(&second).unwrap();
            assert_eq!(
                (usage.input_tokens, usage.output_tokens),
                (Some(273), Some(111))
            );
            assert_eq!(usage.cache_read_tokens, Some(51780));
        }
        let mut imported = Tracker::new(false, &Value::Null);
        assert!(imported.report(&first).is_none());
        assert_eq!(imported.report(&second).unwrap().input_tokens, Some(273));
        // A fork at a prior message has no exact baseline, like an import.
        assert!(Tracker::new(false, &Value::Null).report(&second).is_none());
        assert!(!saved.to_string().contains("costUSD"));
        assert!(!saved.to_string().contains("provider"));
    }

    #[test]
    fn a_turn_with_two_models_reports_each_and_one_model_adds_no_field() {
        let turn = |models: Value| {
            let result: ResultMsg =
                serde_json::from_value(json!({ "modelUsage": models })).unwrap();
            let usage = Tracker::new(true, &Value::Null).report(&result).unwrap();
            serde_json::to_value(usage).unwrap()
        };
        let main = json!({"inputTokens": 10, "outputTokens": 8, "contextWindow": 1000});
        let helper = json!({"inputTokens": 5, "outputTokens": 1, "contextWindow": 200});
        let idle = json!({"inputTokens": 0, "outputTokens": 0, "cacheReadInputTokens": 0,
            "cacheCreationInputTokens": 0, "thinkingTokens": 0});

        let two = turn(json!({"main": main, "helper": helper, "idle": idle}));
        assert_eq!(
            (&two["model"], &two["input_tokens"]),
            (&Value::Null, &json!(15))
        );
        let parts: Vec<_> = two["models"]
            .as_array()
            .unwrap()
            .iter()
            .map(|m| {
                (
                    &m["model"],
                    &m["input_tokens"],
                    &m["output_tokens"],
                    &m["context_window"],
                )
            })
            .collect();
        assert_eq!(
            parts,
            [
                (&json!("helper"), &json!(5), &json!(1), &json!(200)),
                (&json!("main"), &json!(10), &json!(8), &json!(1000)),
            ]
        );
        // The store and older rows: the field reads back, and its absence is fine.
        let read: TokenUsage = serde_json::from_value(two.clone()).unwrap();
        assert_eq!(serde_json::to_value(read).unwrap(), two);

        // A model without calls in this turn does not count.
        let one = turn(json!({"main": main, "idle": idle}));
        assert_eq!((&one["model"], one.get("models")), (&json!("main"), None));
        let read: TokenUsage = serde_json::from_value(one).unwrap();
        assert_eq!(read.models.len(), 0);

        // The next snapshot repeats the helper, and neither has a count of thinking tokens.
        let mut tracker = Tracker::new(true, &Value::Null);
        let mut next = |input: u64| {
            let main = json!({"inputTokens": input, "outputTokens": 8});
            let helper = json!({"inputTokens": 5, "outputTokens": 1,
                "cacheReadInputTokens": 0, "cacheCreationInputTokens": 0});
            let result = json!({ "modelUsage": {"main": main, "helper": helper} });
            let result: ResultMsg = serde_json::from_value(result).unwrap();
            tracker.report(&result).unwrap()
        };
        assert_eq!(next(10).models.len(), 2);
        let second = next(20);
        assert_eq!(
            (second.model.as_deref(), second.models.len()),
            (Some("main"), 0)
        );
    }

    #[test]
    fn pipeline_calls_reset_missing_counters_and_delivery_indices() {
        let mut tracker = Tracker::new(true, &Value::Null);
        let result: ResultMsg = serde_json::from_value(json!({
            "usage": {"input_tokens": 2, "output_tokens": 4},
            "modelUsage": {
                "main": {"inputTokens": 10, "outputTokens": 8, "thinkingTokens": 3},
                "compact": {"inputTokens": 5, "outputTokens": 1, "thinkingTokens": 0}
            }
        }))
        .unwrap();
        let usage = tracker.report(&result).unwrap();
        assert_eq!(
            (
                usage.input_tokens,
                usage.output_tokens,
                usage.reasoning_tokens
            ),
            (Some(15), Some(9), Some(3))
        );
        assert_eq!((usage.model, usage.cache_read_tokens), (None, None));
        // A regression without /clear cannot establish the missing delta.
        let reset: ResultMsg = serde_json::from_value(json!({"modelUsage": {
            "main": {"inputTokens": 3, "outputTokens": 1}
        }}))
        .unwrap();
        assert_eq!(tracker.report(&reset).unwrap().input_tokens, None);
        tracker.reset();
        assert_eq!(tracker.report(&reset).unwrap().input_tokens, Some(3));
        assert!(tracker.report(&ResultMsg::default()).is_none());
        assert!(tracker.report(&reset).is_none());
        assert!(tracker.accepts(Some(4)));
        assert!(!tracker.accepts(Some(4)));
        assert!(!tracker.accepts(Some(3)));
        assert!(tracker.accepts(Some(5)));
        assert!(Tracker::new(false, &tracker.extra()).accepts(Some(0)));
    }
}
