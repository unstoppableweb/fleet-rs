//! The models Claude Code offers, for pickers.
//!
//! Claude Code answers its `initialize` request with the models the account
//! can use (`value`, display name, description and the effort levels each
//! accepts; 2.1.316). The driver keeps the newest such answer in a
//! [`ModelCache`], so listing harnesses costs nothing and tracks the CLI
//! (new models, a different account). The daemon saves that answer and hands
//! it back at the next boot ([`ModelCache::restore`]), so the list survives a
//! restart. The list is built from, best source first:
//!
//! 1. the newest live `initialize` answer, else the one an earlier run saved;
//! 2. the aliases `claude --help` documents for `--model` (probed once by the
//!    driver, see `help`), appended after the learned models when the answer
//!    omits them: the CLI accepts every documented alias;
//! 3. with nothing learned at all, those aliases alone ([`fallback`]), a
//!    short built-in list standing in when the probe failed.
//!
//! A model's selectable id is always the alias Claude Code accepts; only its
//! display name carries the version ([`display_name`]).

use std::sync::Arc;

use fleet_core::capabilities::ModelInfo;
use fleet_harness::ModelsSaved;
use parking_lot::Mutex;
use serde_json::Value;

/// The effort levels `--effort` accepts (`claude --help`, 2.1.316).
pub(crate) const EFFORT_LEVELS: &[&str] = &["low", "medium", "high", "xhigh", "max"];

/// The alias that stands for "whatever Claude Code defaults to".
const DEFAULT_ALIAS: &str = "default";

/// The aliases `claude --help` named for `--model` in 2.1.316; stands in when
/// the help could not be read.
const HELP_ALIASES: &[&str] = &["fable", "opus", "sonnet"];

/// Aliases every Claude Code accepts although its help does not name them.
const UNDOCUMENTED_ALIASES: &[&str] = &["haiku"];

/// The alias a session without a model runs, when the list has it.
const DEFAULT_MODEL_ALIAS: &str = "opus";

/// The aliases the CLI documents: what the help said, else the built-in list.
fn documented(probed: &[String]) -> Vec<&str> {
    if probed.is_empty() {
        HELP_ALIASES.to_vec()
    } else {
        probed.iter().map(String::as_str).collect()
    }
}

/// `alias` with a capital: the name of an alias the driver has no name for.
fn capitalized(alias: &str) -> String {
    let mut chars = alias.chars();
    chars
        .next()
        .map(|first| first.to_uppercase().chain(chars).collect())
        .unwrap_or_default()
}

/// A model known only by its alias. No version: the live answer has it.
fn alias_model(alias: &str) -> ModelInfo {
    let (name, description, efforts) = match alias {
        "fable" => ("Fable".to_owned(), "For the hardest problems", false),
        "opus" => ("Opus".to_owned(), "Best for everyday, complex tasks", true),
        "sonnet" => ("Sonnet".to_owned(), "Efficient for routine tasks", true),
        "haiku" => ("Haiku".to_owned(), "Fastest for quick answers", false),
        other => (capitalized(other), "", false),
    };
    let mut model = ModelInfo::new(alias, name);
    if !description.is_empty() {
        model = model.describe(description);
    }
    if efforts {
        model = model.with_efforts(EFFORT_LEVELS.iter().copied());
    }
    model
}

/// Models known without asking a running CLI: every alias `claude --help`
/// documents (`probed`, else the built-in list) plus the undocumented ones,
/// with exactly one default.
pub(crate) fn fallback(probed: &[String]) -> Vec<ModelInfo> {
    let mut aliases = documented(probed);
    for extra in UNDOCUMENTED_ALIASES {
        if !aliases.contains(extra) {
            aliases.push(extra);
        }
    }
    let mut models: Vec<ModelInfo> = aliases.into_iter().map(alias_model).collect();
    let default = models
        .iter()
        .position(|m| m.id == DEFAULT_MODEL_ALIAS)
        .unwrap_or(0);
    if let Some(model) = models.get_mut(default) {
        model.is_default = true;
    }
    models
}

/// `learned` plus the documented aliases it does not list, after it.
fn merge_documented(mut learned: Vec<ModelInfo>, probed: &[String]) -> Vec<ModelInfo> {
    for alias in documented(probed) {
        if !learned.iter().any(|m| m.id.eq_ignore_ascii_case(alias)) {
            learned.push(alias_model(alias));
        }
    }
    learned
}

#[derive(Default)]
struct Inner {
    /// The newest `initialize` answer's models (or the saved ones).
    learned: Option<Vec<ModelInfo>>,
    /// What the help documents; empty until probed.
    probed: Vec<String>,
    /// Where a changed `learned` goes to be saved.
    saved: Option<ModelsSaved>,
}

/// The newest `initialize` answer's models, shared by every session of a
/// driver.
#[derive(Clone, Default)]
pub(crate) struct ModelCache(Arc<Mutex<Inner>>);

impl std::fmt::Debug for ModelCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let inner = self.0.lock();
        f.debug_struct("ModelCache")
            .field("learned", &inner.learned.as_ref().map(Vec::len))
            .field("probed", &inner.probed)
            .finish_non_exhaustive()
    }
}

impl ModelCache {
    /// Remembers the models of an `initialize` response (its `models` array)
    /// and passes a changed list to the save callback; an answer without any
    /// model keeps what is there.
    pub(crate) fn learn(&self, models: &Value) {
        let parsed = parse(models);
        if parsed.is_empty() {
            return;
        }
        let saved = {
            let mut inner = self.0.lock();
            if inner.learned.as_deref() == Some(parsed.as_slice()) {
                return;
            }
            inner.learned = Some(parsed.clone());
            inner.saved.clone()
        };
        // Outside the lock: the callback belongs to the daemon.
        if let Some(saved) = saved {
            saved(None, &parsed);
        }
    }

    /// Takes a list an earlier run saved, unless a live answer is already
    /// there. Not passed to the save callback.
    pub(crate) fn restore(&self, models: Vec<ModelInfo>) {
        let mut inner = self.0.lock();
        if inner.learned.is_none() && !models.is_empty() {
            inner.learned = Some(models);
        }
    }

    /// Sets where a newly learned list is saved.
    pub(crate) fn save_with(&self, saved: ModelsSaved) {
        self.0.lock().saved = Some(saved);
    }

    /// Records the aliases `claude --help` documents.
    pub(crate) fn set_documented(&self, aliases: Vec<String>) {
        self.0.lock().probed = aliases;
    }

    /// What was learned plus the documented aliases it omits, else
    /// [`fallback`].
    pub(crate) fn get(&self) -> Vec<ModelInfo> {
        let inner = self.0.lock();
        match &inner.learned {
            Some(learned) => merge_documented(learned.clone(), &inner.probed),
            None => fallback(&inner.probed),
        }
    }
}

/// `value` is `<number>[.<number>]...`.
fn is_version(value: &str) -> bool {
    value.starts_with(|c: char| c.is_ascii_digit())
        && value.ends_with(|c: char| c.is_ascii_digit())
        && value.chars().all(|c| c.is_ascii_digit() || c == '.')
        && !value.contains("..")
}

/// The family and version of a model id shaped
/// `claude-<family>-<major>[-<minor>][-<date>]`: `claude-opus-5-5` is
/// `("opus", "5.5")`, `claude-sonnet-5-20260101` is `("sonnet", "5")`. A
/// `[1m]`-style suffix is ignored.
fn resolved_version(resolved: &str) -> Option<(&str, String)> {
    let base = resolved.split('[').next()?;
    let mut parts = base.strip_prefix("claude-")?.split('-');
    let family = parts
        .next()
        .filter(|f| !f.is_empty() && f.chars().all(|c| c.is_ascii_alphabetic()))?;
    // One or two digits: an eight-digit part is a date, not a minor version.
    let number =
        |part: &&str| (1..=2).contains(&part.len()) && part.bytes().all(|b| b.is_ascii_digit());
    let major = parts.next().filter(number)?;
    Some(match parts.next().filter(number) {
        Some(minor) => (family, format!("{major}.{minor}")),
        None => (family, major.to_owned()),
    })
}

/// The name a picker shows: the family with its version ("Opus 5.5").
///
/// `display` is what Claude Code calls the model ("Opus"). A bare family name
/// gets the version from the description when that is a version label
/// ("Opus 5.5"), else from the model id it resolves to; anything else
/// (already versioned, qualified like "Opus (1M context)", an unreadable id)
/// is kept. `id` names the model when `display` is missing.
pub(crate) fn display_name(
    id: &str,
    display: Option<&str>,
    description: Option<&str>,
    resolved: Option<&str>,
) -> String {
    let name = display.filter(|n| !n.is_empty()).unwrap_or(id);
    if name.contains(|c: char| c.is_whitespace() || c.is_ascii_digit()) {
        return name.to_owned();
    }
    let from_description = description.and_then(|d| {
        let (family, version) = d.trim().split_once(' ')?;
        (family.eq_ignore_ascii_case(name) && is_version(version)).then_some(version)
    });
    if let Some(version) = from_description {
        return format!("{name} {version}");
    }
    match resolved.and_then(resolved_version) {
        Some((family, version)) if family.eq_ignore_ascii_case(name) => {
            format!("{name} {version}")
        }
        _ => name.to_owned(),
    }
}

/// Reads the `models` array of an `initialize` response.
///
/// The `default` entry is not a model of its own: it names the one Claude
/// Code runs when none is chosen (`resolvedModel`), and the model with that
/// resolution is marked as the default instead (pickers show "Default"
/// themselves).
pub(crate) fn parse(models: &Value) -> Vec<ModelInfo> {
    let Some(entries) = models.as_array() else {
        return Vec::new();
    };
    let default_resolved = entries
        .iter()
        .find(|m| m.get("value").and_then(Value::as_str) == Some(DEFAULT_ALIAS))
        .and_then(|m| m.get("resolvedModel").and_then(Value::as_str));
    entries
        .iter()
        .filter_map(|entry| {
            let text = |key: &str| entry.get(key).and_then(Value::as_str);
            let id = text("value")?;
            if id.is_empty() || id == DEFAULT_ALIAS {
                return None;
            }
            let resolved = text("resolvedModel");
            let name = display_name(id, text("displayName"), text("description"), resolved);
            let mut model = ModelInfo::new(id, name);
            if let Some(description) = text("description") {
                model = model.describe(description);
            }
            if entry.get("supportsEffort").and_then(Value::as_bool) != Some(false)
                && let Some(levels) = entry.get("supportedEffortLevels").and_then(Value::as_array)
            {
                model = model.with_efforts(levels.iter().filter_map(Value::as_str));
            }
            if default_resolved.is_some() && resolved == default_resolved {
                model = model.default_model();
            }
            Some(model)
        })
        .collect()
}

/// `value` to `resolvedModel` for each entry of the same array, `default` included.
pub(crate) fn resolved(models: &Value) -> impl Iterator<Item = (String, String)> {
    let text = |entry: &Value, key: &str| entry[key].as_str().map(str::to_owned);
    let entries = models.as_array().into_iter().flatten();
    entries.filter_map(move |entry| Some((text(entry, "value")?, text(entry, "resolvedModel")?)))
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    /// Shaped like the answer of Claude Code 2.1.316 (scrubbed).
    fn initialize_models() -> Value {
        json!([
            {"value": "default", "resolvedModel": "claude-opus-5-5",
             "displayName": "Default (recommended)", "description": "Use the default model",
             "supportsEffort": true,
             "supportedEffortLevels": ["low", "medium", "high", "xhigh", "max"]},
            {"value": "opus", "resolvedModel": "claude-opus-5-5", "displayName": "Opus",
             "description": "Opus 5.5", "supportsEffort": true,
             "supportedEffortLevels": ["low", "medium", "high", "xhigh", "max"]},
            {"value": "sonnet", "resolvedModel": "claude-sonnet-5-5", "displayName": "Sonnet",
             "description": "Sonnet 5.5", "supportsEffort": true,
             "supportedEffortLevels": ["low", "medium", "high"]},
            {"value": "plain", "displayName": "Plain", "supportsEffort": false,
             "supportedEffortLevels": ["low"]},
            {"displayName": "no value"},
        ])
    }

    fn ids(models: &[ModelInfo]) -> Vec<&str> {
        models.iter().map(|m| m.id.as_str()).collect()
    }

    fn names(models: &[ModelInfo]) -> Vec<&str> {
        models.iter().map(|m| m.name.as_str()).collect()
    }

    #[test]
    fn the_initialize_answer_becomes_a_model_list_without_the_default_alias() {
        let models = parse(&initialize_models());
        assert_eq!(ids(&models), ["opus", "sonnet", "plain"]);
        // The model the default resolves to carries the flag.
        assert!(models[0].is_default && !models[1].is_default && !models[2].is_default);
        assert_eq!(models[0].efforts, ["low", "medium", "high", "xhigh", "max"]);
        assert_eq!(models[1].efforts, ["low", "medium", "high"]);
        assert_eq!(models[0].description, "Opus 5.5");
        // A model that says it has no effort setting offers none.
        assert!(models[2].efforts.is_empty(), "no effort setting");
    }

    #[test]
    fn the_names_carry_the_version() {
        let models = parse(&initialize_models());
        // From the description, from nothing (no version to show).
        assert_eq!(names(&models), ["Opus 5.5", "Sonnet 5.5", "Plain"]);
    }

    #[test]
    fn display_names_come_from_the_description_then_the_resolved_model() {
        // The description is a version label.
        assert_eq!(
            display_name(
                "opus",
                Some("Opus"),
                Some("Opus 5.5"),
                Some("claude-opus-4-1")
            ),
            "Opus 5.5"
        );
        assert_eq!(
            display_name("fable", Some("Fable"), Some("Fable 5.1"), None),
            "Fable 5.1"
        );
        // Case differences between the name and the label do not matter; the
        // name's own spelling is kept.
        assert_eq!(
            display_name("haiku", Some("Haiku"), Some("haiku 4.5"), None),
            "Haiku 4.5"
        );
        // The description says something else: the resolved model decides.
        assert_eq!(
            display_name(
                "opus",
                Some("Opus"),
                Some("Best for complex tasks"),
                Some("claude-opus-5-5")
            ),
            "Opus 5.5"
        );
        assert_eq!(
            display_name("fable", Some("Fable"), None, Some("claude-fable-5-1")),
            "Fable 5.1"
        );
        // A one-part version, a date after it, a context suffix.
        assert_eq!(
            display_name("sonnet", Some("Sonnet"), None, Some("claude-sonnet-5")),
            "Sonnet 5"
        );
        assert_eq!(
            display_name(
                "sonnet",
                Some("Sonnet"),
                None,
                Some("claude-sonnet-5-20260101")
            ),
            "Sonnet 5"
        );
        assert_eq!(
            display_name("opus", Some("Opus"), None, Some("claude-opus-4-8-20260101")),
            "Opus 4.8"
        );
        assert_eq!(
            display_name("opus", Some("Opus"), None, Some("claude-opus-5-5[1m]")),
            "Opus 5.5"
        );
        assert_eq!(
            display_name(
                "haiku",
                Some("Haiku"),
                None,
                Some("claude-haiku-4-5-20251001")
            ),
            "Haiku 4.5"
        );
    }

    #[test]
    fn display_names_fall_back_to_what_the_cli_said() {
        // No description, no resolved model, no display name.
        assert_eq!(display_name("opus", Some("Opus"), None, None), "Opus");
        assert_eq!(display_name("opus", None, None, None), "opus");
        assert_eq!(display_name("opus", Some(""), None, None), "opus");
        // Missing or unreadable resolved model.
        for resolved in [
            "",
            "claude-",
            "claude-opus",
            "claude-3-5-sonnet-20241022",
            "gpt-5",
        ] {
            assert_eq!(
                display_name("sonnet", Some("Sonnet"), None, Some(resolved)),
                "Sonnet",
                "{resolved}"
            );
        }
        // A resolved model of another family never lends its version.
        assert_eq!(
            display_name("opus", Some("Opus"), None, Some("claude-sonnet-5-5")),
            "Opus"
        );
        // A description that is not a label for this model.
        for description in [
            "Sonnet 5.5",
            "Opus",
            "Opus 5.5 with 1M context",
            "Opus five",
            "Opus .",
        ] {
            assert_eq!(
                display_name("opus", Some("Opus"), Some(description), None),
                "Opus",
                "{description}"
            );
        }
        // Names that already say more are kept.
        assert_eq!(
            display_name(
                "opus[1m]",
                Some("Opus (1M context)"),
                Some("Opus 5.5"),
                Some("claude-opus-5-5")
            ),
            "Opus (1M context)"
        );
        assert_eq!(
            display_name(
                "opus",
                Some("Opus 5.5"),
                Some("Opus 5.5"),
                Some("claude-opus-5-5")
            ),
            "Opus 5.5"
        );
    }

    #[test]
    fn a_resolved_model_names_a_version_for_every_family() {
        let models = parse(&json!([
            {"value": "default", "resolvedModel": "claude-opus-5-5", "displayName": "Default"},
            {"value": "opus", "resolvedModel": "claude-opus-5-5", "displayName": "Opus",
             "description": "Our most capable"},
            {"value": "sonnet", "resolvedModel": "claude-sonnet-5-5-20260301", "displayName": "Sonnet"},
            {"value": "fable", "resolvedModel": "claude-fable-5-1", "displayName": "Fable",
             "description": "Fable 5.1"},
            {"value": "haiku", "resolvedModel": "claude-haiku-4-5-20251001", "displayName": "Haiku"},
        ]));
        assert_eq!(ids(&models), ["opus", "sonnet", "fable", "haiku"]);
        assert_eq!(
            names(&models),
            ["Opus 5.5", "Sonnet 5.5", "Fable 5.1", "Haiku 4.5"]
        );
    }

    #[test]
    fn the_cache_keeps_the_newest_answer_and_falls_back_before_any() {
        let cache = ModelCache::default();
        assert_eq!(cache.get(), fallback(&[]));
        cache.learn(&initialize_models());
        // The three learned models, then what the CLI documents and they omit.
        assert_eq!(ids(&cache.get()), ["opus", "sonnet", "plain", "fable"]);
        // An answer without models (older CLI, a garbled reply) changes nothing.
        cache.learn(&json!(null));
        cache.learn(&json!([]));
        assert_eq!(ids(&cache.get()), ["opus", "sonnet", "plain", "fable"]);
    }

    #[test]
    fn documented_aliases_the_answer_omits_follow_the_learned_models_once() {
        let cache = ModelCache::default();
        cache.set_documented(vec![
            "fable".into(),
            "opus".into(),
            "sonnet".into(),
            "nova".into(),
        ]);
        cache.learn(&initialize_models());
        let models = cache.get();
        assert_eq!(ids(&models), ["opus", "sonnet", "plain", "fable", "nova"]);
        // The learned entries keep their names and levels; the merged ones
        // are plain aliases, and the default stays where it was.
        assert_eq!(models[0].name, "Opus 5.5");
        assert_eq!(models[3].name, "Fable");
        assert_eq!(models[4].name, "Nova");
        assert_eq!(models.iter().filter(|m| m.is_default).count(), 1);
        assert!(models[0].is_default);

        // An answer that has fable keeps its own entry (and its position).
        cache.learn(&json!([
            {"value": "fable", "resolvedModel": "claude-fable-5-1", "displayName": "Fable",
             "description": "Fable 5.1", "supportsEffort": true,
             "supportedEffortLevels": ["low", "high"]},
            {"value": "opus", "displayName": "Opus"},
        ]));
        let models = cache.get();
        assert_eq!(ids(&models), ["fable", "opus", "sonnet", "nova"]);
        assert_eq!(models[0].name, "Fable 5.1");
        assert_eq!(models[0].efforts, ["low", "high"]);
    }

    #[test]
    fn a_saved_list_serves_until_a_live_answer_replaces_it() {
        let cache = ModelCache::default();
        cache.restore(parse(&initialize_models()));
        assert_eq!(names(&cache.get())[..2], ["Opus 5.5", "Sonnet 5.5"]);

        // A live answer replaces it...
        cache.learn(&json!([
            {"value": "opus", "resolvedModel": "claude-opus-5-6", "displayName": "Opus"},
        ]));
        assert_eq!(cache.get()[0].name, "Opus 5.6");
        // ...and a later restore (or an empty one) never does.
        cache.restore(parse(&initialize_models()));
        assert_eq!(cache.get()[0].name, "Opus 5.6");
        let empty = ModelCache::default();
        empty.restore(Vec::new());
        assert_eq!(empty.get(), fallback(&[]));
    }

    #[test]
    fn a_changed_answer_is_passed_to_the_save_callback_once() {
        // One line per call: the agent, then the model names.
        let seen: Arc<Mutex<Vec<String>>> = Arc::default();
        let cache = ModelCache::default();
        let sink = Arc::clone(&seen);
        cache.save_with(Arc::new(move |agent, models| {
            let names: Vec<&str> = models.iter().map(|m| m.name.as_str()).collect();
            sink.lock().push(format!("{agent:?} {names:?}"));
        }));
        // A restore is not news.
        cache.restore(parse(&initialize_models()));
        assert!(seen.lock().is_empty());

        // The same list again is not either; a different one is.
        cache.learn(&initialize_models());
        assert!(seen.lock().is_empty(), "same as the restored list");
        let changed =
            json!([{"value": "opus", "resolvedModel": "claude-opus-5-6", "displayName": "Opus"}]);
        cache.learn(&changed);
        cache.learn(&changed);
        cache.learn(&json!([]));
        // The learned list is saved as the CLI said it: no merged aliases.
        assert_eq!(*seen.lock(), [r#"None ["Opus 5.6"]"#]);
    }

    #[test]
    fn the_fallback_lists_every_documented_alias_with_one_default() {
        let models = fallback(&[]);
        assert_eq!(ids(&models), ["fable", "opus", "sonnet", "haiku"]);
        assert_eq!(models.iter().filter(|m| m.is_default).count(), 1);
        assert!(
            models
                .iter()
                .find(|m| m.id == "opus")
                .is_some_and(|m| m.is_default)
        );
        for level in models.iter().flat_map(|m| &m.efforts) {
            assert!(EFFORT_LEVELS.contains(&level.as_str()), "{level}");
        }
        // No version is made up without the CLI saying it.
        assert_eq!(names(&models), ["Fable", "Opus", "Sonnet", "Haiku"]);
    }

    #[test]
    fn the_fallback_follows_the_probed_aliases() {
        let probed = ["nova".to_owned(), "sonnet".to_owned()];
        let models = fallback(&probed);
        // Documented ones first, in the CLI's order; haiku is still accepted.
        assert_eq!(ids(&models), ["nova", "sonnet", "haiku"]);
        assert_eq!(names(&models)[0], "Nova");
        // Without opus the first model is the default.
        assert_eq!(models.iter().filter(|m| m.is_default).count(), 1);
        assert!(models[0].is_default);
    }
}
