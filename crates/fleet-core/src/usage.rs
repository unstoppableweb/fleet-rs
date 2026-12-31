//! Allowlisted native token counters. Absence never means zero.

use compact_str::CompactString;
use serde::{Deserialize, Serialize};

/// Native model usage. Event intervals follow the enclosing `Usage.scope`.
/// Durable turn reports exclude history inherited at resume or fork.
/// Check the category flags before combining cache, output and reasoning counts.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct TokenUsage {
    /// Input tokens, with cache overlap described by `input_includes_cache`.
    pub input_tokens: Option<u64>,
    /// Output tokens, with reasoning overlap described by `output_includes_reasoning`.
    pub output_tokens: Option<u64>,
    /// Input served from cache.
    pub cache_read_tokens: Option<u64>,
    /// Input written to cache.
    pub cache_write_tokens: Option<u64>,
    /// Reported reasoning tokens. Check `output_includes_reasoning` for overlap.
    pub reasoning_tokens: Option<u64>,
    /// Whether input includes separately reported cache categories. Unknown for generic ACP.
    pub input_includes_cache: Option<bool>,
    /// Whether output includes reasoning tokens. Unknown for generic ACP.
    pub output_includes_reasoning: Option<bool>,
    /// Model id for these calls. Unknown when multiple models contributed.
    pub model: Option<CompactString>,
    /// Reasoning effort selected for these calls.
    pub effort: Option<CompactString>,
    /// Latest context consumption. This is not an additive counter.
    pub context_tokens: Option<u64>,
    /// Context capacity. This is not an additive counter.
    pub context_window: Option<u64>,
    /// One report per model when several models contributed to one turn.
    /// Empty otherwise, and always empty in a session total.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub models: Vec<TokenUsage>,
}

impl TokenUsage {
    /// Adds another measured interval. A missing counter makes its sum unknown.
    /// Overflow is unknown. Metadata must agree, except context uses the latest report.
    pub fn accumulate(&mut self, next: &Self) {
        fn add(a: Option<u64>, b: Option<u64>) -> Option<u64> {
            a.zip(b).and_then(|(a, b)| a.checked_add(b))
        }
        self.input_tokens = add(self.input_tokens, next.input_tokens);
        self.output_tokens = add(self.output_tokens, next.output_tokens);
        self.cache_read_tokens = add(self.cache_read_tokens, next.cache_read_tokens);
        self.cache_write_tokens = add(self.cache_write_tokens, next.cache_write_tokens);
        self.reasoning_tokens = add(self.reasoning_tokens, next.reasoning_tokens);
        if self.input_includes_cache != next.input_includes_cache {
            self.input_includes_cache = None;
        }
        if self.output_includes_reasoning != next.output_includes_reasoning {
            self.output_includes_reasoning = None;
        }
        if self.model != next.model {
            self.model = None;
        }
        if self.effort != next.effort {
            self.effort = None;
        }
        self.context_tokens = next.context_tokens;
        self.context_window = next.context_window;
    }
}
