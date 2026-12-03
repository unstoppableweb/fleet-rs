//! Text rewrites shared by the Codex projections: target conditionals,
//! harness-vocabulary normalization, link and invocation rewriting, and
//! skill naming. Ported from agent-plugins' `emitters/codex.ts` and
//! `templating.ts` and Canopy's `plugin-interop/src/projection.ts`.

use std::borrow::Cow;
use std::collections::BTreeSet;
use std::sync::LazyLock;

use regex::{Captures, Regex};

use crate::path::{relative_between, resolve_within};

/// Which reference generator's quirks to follow.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Dialect {
    /// agent-plugins `packages/plugin-helper` (Source -> Codex).
    AgentPlugins,
    /// Canopy `packages/plugin-interop` (Claude -> Codex).
    Canopy,
}

/// Compiles `pattern`, making `\b` ASCII-only like JavaScript's.
fn rx(pattern: &str) -> Regex {
    let ascii = pattern.replace("\\b", "(?-u:\\b)");
    // Patterns are compile-time constants; a failure is a programming error
    // caught by the tests that exercise every rule.
    Regex::new(&ascii).unwrap_or_else(|e| panic!("invalid built-in regex {pattern:?}: {e}"))
}

// ── {% if claude %} … {% endif %} ──

/// The template target.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Target {
    Claude,
    Codex,
}

impl Target {
    const fn keyword(self) -> &'static str {
        match self {
            Self::Claude => "claude",
            Self::Codex => "codex",
        }
    }
}

static TEMPLATE_TOKEN: LazyLock<Regex> =
    LazyLock::new(|| rx(r"\{%\s*(if\s+(claude|codex)|else|endif)\s*%\}"));

struct Frame {
    keyword: String,
    truthy: String,
    falsy: String,
    in_else: bool,
}

/// Evaluates `{% if claude|codex %}…{% else %}…{% endif %}` blocks (nestable).
/// Text on the lines holding the directives is preserved exactly, so the
/// surrounding newlines remain, as in the reference generator.
pub(crate) fn render_conditionals(content: &str, target: Target) -> Result<String, &'static str> {
    if !content.contains("{%") {
        return Ok(content.to_owned());
    }
    let mut root = String::with_capacity(content.len());
    let mut stack: Vec<Frame> = Vec::new();
    let mut last = 0;
    let append = |root: &mut String, stack: &mut Vec<Frame>, text: &str| {
        if text.is_empty() {
            return;
        }
        match stack.last_mut() {
            None => root.push_str(text),
            Some(frame) if frame.in_else => frame.falsy.push_str(text),
            Some(frame) => frame.truthy.push_str(text),
        }
    };
    for caps in TEMPLATE_TOKEN.captures_iter(content) {
        let whole = caps.get(0).map_or(0..0, |m| m.range());
        append(&mut root, &mut stack, &content[last..whole.start]);
        let directive = caps.get(1).map_or("", |m| m.as_str());
        if directive.starts_with("if") {
            stack.push(Frame {
                keyword: caps
                    .get(2)
                    .map_or_else(String::new, |m| m.as_str().to_owned()),
                truthy: String::new(),
                falsy: String::new(),
                in_else: false,
            });
        } else if directive == "else" {
            let frame = stack
                .last_mut()
                .ok_or("`{% else %}` without a matching `{% if %}`")?;
            if frame.in_else {
                return Err("duplicate `{% else %}` within one conditional block");
            }
            frame.in_else = true;
        } else {
            let frame = stack
                .pop()
                .ok_or("`{% endif %}` without a matching `{% if %}`")?;
            let chosen = if frame.keyword == target.keyword() {
                frame.truthy
            } else {
                frame.falsy
            };
            append(&mut root, &mut stack, &chosen);
        }
        last = whole.end;
    }
    append(&mut root, &mut stack, &content[last..]);
    if stack.is_empty() {
        Ok(root)
    } else {
        Err("unclosed `{% if %}` block")
    }
}

// ── normalization of Claude vocabulary for Codex ──

enum Replacement {
    Lit(&'static str),
    Func(fn(&Captures<'_>) -> String),
}

struct Rule {
    pattern: Regex,
    replacement: Replacement,
}

fn lit(pattern: &str, replacement: &'static str) -> Rule {
    Rule {
        pattern: rx(pattern),
        replacement: Replacement::Lit(replacement),
    }
}

fn func(pattern: &str, f: fn(&Captures<'_>) -> String) -> Rule {
    Rule {
        pattern: rx(pattern),
        replacement: Replacement::Func(f),
    }
}

fn group1(caps: &Captures<'_>) -> String {
    caps.get(1)
        .map_or_else(String::new, |m| m.as_str().to_owned())
}

fn build_rules(dialect: Dialect) -> Vec<Rule> {
    let ask = r"\b(?:Use|use) `?AskUserQuestion`?";
    let mut rules = vec![lit(
        &format!("{ask} to ask the user to provide either:"),
        "Ask the user directly to provide either:",
    )];
    if dialect == Dialect::AgentPlugins {
        rules.push(lit(
            &format!("{ask} to ask the user to provide the name of"),
            "Ask the user directly for the name of",
        ));
    }
    rules.push(lit(
        &format!("{ask} to ask the user how to proceed:"),
        "Ask the user directly how to proceed:",
    ));
    rules.push(lit(
        &format!("{ask} to prompt the user for"),
        "Ask the user directly for",
    ));
    rules.push(lit(
        &format!("{ask} to provide options:"),
        "Ask the user directly and provide options:",
    ));
    if dialect == Dialect::Canopy {
        rules.push(lit(
            &format!(r"{ask} to ask the user\b"),
            "Ask the user directly",
        ));
    }
    rules.push(lit(&format!("{ask} with"), "Ask the user directly with"));
    rules.push(lit("via AskUserQuestion", "by asking the user directly"));
    rules.extend([
        lit("`?AskUserQuestion`?", "ask the user directly"),
        lit(r"(?i)Use the Bash tool", "Use the terminal"),
        lit(r"\bThe Bash tool\b", "The terminal"),
        lit(r"\bBash tool\b", "terminal"),
        lit(r"\bUse the Task tool with\b", "Delegate to a subagent with"),
        lit(r"\bUse Task tool with\b", "Delegate to a subagent with"),
        lit(r"\bvia the Agent tool\b", "via a subagent"),
        lit(r"\busing the Agent tool\b", "using a subagent"),
        lit(r"\bTask tool\b", "subagent support"),
        lit(r"\bAgent tool\b", "subagent support"),
        lit(r"\bClaude Code settings\b", "Codex settings"),
        lit(r"\bconfigured in Claude Code\b", "configured in Codex"),
        lit(r"\bin Claude Code\b", "in Codex"),
        lit("claude-plugins/", "codex-plugins/"),
        lit(r" \(mode: `bypassPermissions`\)", ""),
        lit(
            " with `bypassPermissions` mode",
            " with the permissions already available in the session",
        ),
        lit(r#", `mode: "bypassPermissions"`"#, ""),
        lit(r#"\n(\s*)"mode": "bypassPermissions",?\n"#, "\n"),
    ]);
    if dialect == Dialect::AgentPlugins {
        rules.extend([
            func(r"Use the Skill tool to load '([^']+)' skill first", |c| format!("Invoke the `${}` skill first", group1(c))),
            func(r"Use the Skill tool to load the '([^']+)' skill first", |c| format!("Invoke the `${}` skill first", group1(c))),
            func(r"Use the Skill tool to load the '([^']+)' skill", |c| format!("Invoke the `${}` skill", group1(c))),
            func(r#"Skill tool with skill parameter: "([^"]+)""#, |c| format!("Explicit invocation: `${}`", group1(c))),
            func(
                r"will load the `([^`]+)` skill themselves using the Skill tool as their first step",
                |c| format!("will explicitly invoke `${}` themselves as their first step", group1(c)),
            ),
            func(r"Both agents will use Skill tool to load `([^`]+)` as first step", |c| {
                format!("Both agents should explicitly invoke `${}` as the first step", group1(c))
            }),
        ]);
    }
    rules.push(lit(r"\bSkill tool\b", "explicit skill invocation"));
    if dialect == Dialect::AgentPlugins {
        let invoke = |c: &Captures<'_>| {
            format!(
                "Invoke explicit skill `{}` with description `{}`",
                c.get(1).map_or("", |m| m.as_str()),
                c.get(2).map_or("", |m| m.as_str())
            )
        };
        rules.extend([
            func(r#"Use Task tool with `subagent_type: "(\$[^"]+)"`, `description: "([^"]+)"`"#, invoke),
            func(r#"Delegate to a subagent with `subagent_type: "(\$[^"]+)"`, `description: "([^"]+)"`"#, invoke),
            func(r#"`subagent_type: "(\$[^"]+)"`"#, |c| format!("`{}`", group1(c))),
            func(r"Spawn `(\$[^`]+)` agent", |c| format!("Invoke `{}` skill", group1(c))),
            func(r"`(\$[^`]+)` agent", |c| format!("`{}` skill", group1(c))),
        ]);
    }
    rules
}

static AP_RULES: LazyLock<Vec<Rule>> = LazyLock::new(|| build_rules(Dialect::AgentPlugins));
static CANOPY_RULES: LazyLock<Vec<Rule>> = LazyLock::new(|| build_rules(Dialect::Canopy));

/// Rewrites Claude-specific tool vocabulary into harness-neutral wording.
pub(crate) fn normalize_generated(content: &str, dialect: Dialect) -> String {
    let rules = match dialect {
        Dialect::AgentPlugins => &*AP_RULES,
        Dialect::Canopy => &*CANOPY_RULES,
    };
    let mut text = Cow::Borrowed(content);
    for rule in rules {
        let replaced = match &rule.replacement {
            Replacement::Lit(s) => rule.pattern.replace_all(&text, regex::NoExpand(s)),
            Replacement::Func(f) => rule.pattern.replace_all(&text, f),
        };
        if let Cow::Owned(new) = replaced {
            text = Cow::Owned(new);
        }
    }
    text.into_owned()
}

// ── links ──

static MD_LINK: LazyLock<Regex> = LazyLock::new(|| rx(r"(!?\[[^\]]*\]\()([^)]+)(\))"));
static COMMAND_LINK: LazyLock<Regex> =
    LazyLock::new(|| rx(r"(!?\[[^\]]*\]\()commands/([^)]+\.md)(\))"));

fn is_relative_target(target: &str) -> bool {
    let has_scheme = {
        let mut chars = target.chars();
        chars.next().is_some_and(|c| c.is_ascii_alphabetic())
            && target.split_once(':').is_some_and(|(scheme, _)| {
                scheme
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '.' | '-'))
            })
    };
    !target.is_empty() && !target.starts_with(['#', '/', '<']) && !has_scheme
}

/// Re-points relative markdown links of `source_file` so they still resolve
/// from `dest_file` after the file moved (both plugin-relative).
pub(crate) fn rewrite_relative_links(content: &str, source_file: &str, dest_file: &str) -> String {
    let source_dir = source_file.rsplit_once('/').map_or("", |(d, _)| d);
    let dest_dir = dest_file.rsplit_once('/').map_or("", |(d, _)| d);
    MD_LINK
        .replace_all(content, |caps: &Captures<'_>| {
            let whole = caps.get(0).map_or("", |m| m.as_str());
            let target = caps.get(2).map_or("", |m| m.as_str());
            let (path_part, suffix) = match target.find(['?', '#']) {
                Some(i) => (&target[..i], &target[i..]),
                None => (target, ""),
            };
            if !is_relative_target(path_part) {
                return whole.to_owned();
            }
            match resolve_within(source_dir, path_part) {
                Some(resolved) => format!(
                    "{}{}{}{}",
                    &caps[1],
                    relative_between(dest_dir, &resolved),
                    suffix,
                    &caps[3]
                ),
                None => whole.to_owned(),
            }
        })
        .into_owned()
}

/// `[x](commands/foo.md)` -> `[x](skills/<generated>/SKILL.md)`.
pub(crate) fn rewrite_command_links(
    content: &str,
    lookup: &dyn Fn(&str) -> Option<String>,
    dialect: Dialect,
) -> String {
    COMMAND_LINK
        .replace_all(content, |caps: &Captures<'_>| {
            let whole = caps.get(0).map_or("", |m| m.as_str());
            let file = caps.get(2).map_or("", |m| m.as_str());
            let name = file.strip_suffix(".md").unwrap_or(file);
            let generated = lookup(name).or_else(|| {
                (dialect == Dialect::Canopy)
                    .then(|| lookup(&name.replace(['-', '_'], " ")))
                    .flatten()
            });
            match generated {
                Some(g) => format!("{}skills/{}/SKILL.md{}", &caps[1], g, &caps[3]),
                None => whole.to_owned(),
            }
        })
        .into_owned()
}

// ── invocation references ──

fn is_name_char(c: char) -> bool {
    c.is_ascii_alphanumeric() || c == '-'
}

/// Replaces `needle` where the preceding char is not `[A-Za-z0-9-$]` and the
/// following char is not `[A-Za-z0-9-]` (JS lookbehind/lookahead).
fn replace_bounded(text: &str, needle: &str, replacement: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut last = 0;
    for (start, _) in text.match_indices(needle) {
        if start < last {
            continue;
        }
        let before_ok = text[..start]
            .chars()
            .next_back()
            .is_none_or(|c| !(is_name_char(c) || c == '$'));
        let end = start + needle.len();
        let after_ok = text[end..].chars().next().is_none_or(|c| !is_name_char(c));
        if before_ok && after_ok {
            out.push_str(&text[last..start]);
            out.push_str(replacement);
            last = end;
        }
    }
    out.push_str(&text[last..]);
    out
}

/// `/plugin:member` and bare `plugin:member` -> Codex invocation. `refs` must
/// already be ordered longest key first.
pub(crate) fn rewrite_qualified(content: &str, refs: &[(String, String)]) -> String {
    let mut text = content.to_owned();
    for (qualified, invocation) in refs {
        if !text.contains(qualified.as_str()) {
            continue;
        }
        text = replace_bounded(&text, &format!("/{qualified}"), invocation);
        text = replace_bounded(&text, qualified, invocation);
    }
    text
}

/// Inserts into an insertion-ordered map: a repeated key keeps its original
/// position and takes the new value (JavaScript `Map.set` semantics).
pub(crate) fn set_ref(refs: &mut Vec<(String, String)>, key: String, value: String) {
    match refs.iter_mut().find(|(k, _)| *k == key) {
        Some(entry) => entry.1 = value,
        None => refs.push((key, value)),
    }
}

/// Stable sort of `(qualified, invocation)` pairs by descending key length.
pub(crate) fn sort_refs(refs: &mut [(String, String)]) {
    refs.sort_by_key(|entry| std::cmp::Reverse(entry.0.chars().count()));
}

/// An agent being projected to a skill, for reference rewriting.
pub(crate) struct AgentRef<'a> {
    pub(crate) name: &'a str,
    pub(crate) generated: &'a str,
}

/// Rewrites references to subagents into references to their generated skills.
pub(crate) fn rewrite_agent_refs(
    content: &str,
    plugin: &str,
    agents: &[AgentRef<'_>],
    dialect: Dialect,
) -> String {
    let mut text = content.to_owned();
    for agent in agents {
        let qualified = format!("{plugin}:{}", agent.name);
        let invocation = format!("${plugin}:{}", agent.generated);
        let task = Regex::new(&format!(
            "Use Task tool with `subagent_type: \"{}\"`, `description: \"([^\"]+)\"`",
            regex::escape(&qualified)
        ));
        if let Ok(task) = task {
            text = task
                .replace_all(&text, |c: &Captures<'_>| {
                    format!(
                        "Invoke explicit skill `{invocation}` with description `{}`",
                        &c[1]
                    )
                })
                .into_owned();
        }
        text = text.replace(
            &format!("`subagent_type: \"{qualified}\"`"),
            &format!("`{invocation}`"),
        );
        text = text.replace(
            &format!("Spawn the **{}** agent", agent.name),
            &format!("Invoke the **{invocation}** skill"),
        );
        if dialect == Dialect::AgentPlugins {
            text = text.replace(
                &format!(
                    "The `{}` agent preloads the skill automatically via its frontmatter",
                    agent.name
                ),
                &format!("The `{invocation}` skill already packages that agent workflow directly"),
            );
        }
        text = text.replace(
            &format!("`{qualified}` agent"),
            &format!("`{invocation}` skill"),
        );
    }
    text
}

// ── naming ──

/// Lowercase, non `[a-z0-9-]` runs to `-`, collapse and trim dashes.
pub(crate) fn sanitize_kebab(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    let mut pending_dash = false;
    for c in value.chars().flat_map(char::to_lowercase) {
        if c.is_ascii_lowercase() || c.is_ascii_digit() {
            if pending_dash && !out.is_empty() {
                out.push('-');
            }
            pending_dash = false;
            out.push(c);
        } else {
            // `-` and every other character both act as a separator.
            pending_dash = true;
        }
    }
    out
}

const MAX_SKILL_NAME: usize = 64;

fn with_counter_suffix(candidate: &str, counter: usize) -> String {
    let suffix = format!("-{counter}");
    let max_base = MAX_SKILL_NAME - suffix.len();
    let truncated: String = candidate.chars().take(max_base).collect();
    let truncated = truncated.trim_end_matches('-');
    format!(
        "{}{suffix}",
        if truncated.is_empty() {
            "skill"
        } else {
            truncated
        }
    )
}

/// Deterministic, collision-free skill name for a generated command/agent skill.
pub(crate) fn generated_skill_name(source: &str, used: &mut BTreeSet<String>) -> String {
    let sanitized = sanitize_kebab(source);
    let base = if sanitized.is_empty() {
        "skill".to_owned()
    } else {
        sanitized
    };
    let truncated: String = base.chars().take(MAX_SKILL_NAME).collect();
    let mut resolved = truncated.trim_end_matches('-').to_owned();
    if resolved.is_empty() {
        "skill".clone_into(&mut resolved);
    }
    let mut counter = 2;
    while used.contains(&resolved) {
        resolved = with_counter_suffix(&base, counter);
        counter += 1;
    }
    used.insert(resolved.clone());
    resolved
}

const KNOWN_ACRONYMS: [&str; 12] = [
    "pr", "cli", "api", "ci", "cd", "ui", "url", "id", "sdk", "mcp", "gcp", "aws",
];

fn capitalize(part: &str) -> String {
    let mut chars = part.chars();
    chars.next().map_or_else(String::new, |first| {
        first.to_uppercase().chain(chars).collect()
    })
}

/// `memory-audit` -> `Memory Audit`. agent-plugins upper-cases known acronyms
/// and splits on `-` only; Canopy splits on `-`, `_` and whitespace.
pub(crate) fn title_case_kebab(value: &str, dialect: Dialect) -> String {
    let parts: Vec<String> = match dialect {
        Dialect::AgentPlugins => value
            .split('-')
            .filter(|p| !p.is_empty())
            .map(|p| {
                if KNOWN_ACRONYMS.contains(&p.to_lowercase().as_str()) {
                    p.to_uppercase()
                } else {
                    capitalize(p)
                }
            })
            .collect(),
        Dialect::Canopy => value
            .split(|c: char| c == '-' || c == '_' || c.is_whitespace())
            .filter(|p| !p.is_empty())
            .map(capitalize)
            .collect(),
    };
    parts.join(" ")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn conditionals_pick_branches_and_keep_newlines() {
        let src = "a\n{% if claude %}\nC\n{% endif %}\n{% if codex %}\nX\n{% endif %}\nz\n";
        assert_eq!(
            render_conditionals(src, Target::Claude).unwrap(),
            "a\n\nC\n\n\nz\n"
        );
        assert_eq!(
            render_conditionals(src, Target::Codex).unwrap(),
            "a\n\n\nX\n\nz\n"
        );
    }

    #[test]
    fn conditionals_else_and_nesting() {
        let src = "{% if claude %}c{% else %}other{% endif %}|{%if codex%}x{%if claude%}never{%else%}inner{%endif%}y{%endif%}";
        assert_eq!(render_conditionals(src, Target::Claude).unwrap(), "c|");
        assert_eq!(
            render_conditionals(src, Target::Codex).unwrap(),
            "other|xinnery"
        );
    }

    #[test]
    fn conditionals_report_errors() {
        assert!(render_conditionals("{% if claude %}x", Target::Claude).is_err());
        assert!(render_conditionals("x{% endif %}", Target::Claude).is_err());
        assert!(render_conditionals("{% else %}", Target::Claude).is_err());
        assert!(
            render_conditionals(
                "{% if claude %}{% else %}{% else %}{% endif %}",
                Target::Claude
            )
            .is_err()
        );
        // Unknown targets are not `if` directives, so their `endif` is stray (as in agent-plugins).
        assert!(render_conditionals("{% if cursor %}x{% endif %}", Target::Claude).is_err());
    }

    #[test]
    fn normalizes_claude_vocabulary() {
        let n = |s: &str| normalize_generated(s, Dialect::AgentPlugins);
        assert_eq!(
            n("Use `AskUserQuestion` to ask the user to provide either:"),
            "Ask the user directly to provide either:"
        );
        assert_eq!(
            n("use AskUserQuestion with options"),
            "Ask the user directly with options"
        );
        assert_eq!(n("via AskUserQuestion"), "by asking the user directly");
        assert_eq!(
            n("call AskUserQuestion now"),
            "call ask the user directly now"
        );
        assert_eq!(
            n("Use the Bash tool. The Bash tool runs. A Bash tool."),
            "Use the terminal. The terminal runs. A terminal."
        );
        assert_eq!(n("USE THE BASH TOOL"), "Use the terminal");
        assert_eq!(
            n("Use the Task tool with x; via the Agent tool; Task tool"),
            "Delegate to a subagent with x; via a subagent; subagent support"
        );
        assert_eq!(
            n("in Claude Code and Claude Code settings"),
            "in Codex and Codex settings"
        );
        assert_eq!(n("see claude-plugins/x"), "see codex-plugins/x");
        assert_eq!(n("run (mode: `bypassPermissions`)"), "run");
        assert_eq!(
            n("Use the Skill tool to load 'foo' skill first"),
            "Invoke the `$foo` skill first"
        );
        assert_eq!(n("the Skill tool"), "the explicit skill invocation");
        assert_eq!(n("a\n  \"mode\": \"bypassPermissions\",\nb"), "a\nb");
        assert_eq!(n("Spawn `$p:x` agent"), "Invoke `$p:x` skill");
        // Word boundaries.
        assert_eq!(n("TaskTool tool"), "TaskTool tool");
    }

    #[test]
    fn dialects_differ_where_the_references_differ() {
        let s = "Use AskUserQuestion to ask the user for a name";
        assert_eq!(
            normalize_generated(s, Dialect::Canopy),
            "Ask the user directly for a name"
        );
        assert_eq!(
            normalize_generated(s, Dialect::AgentPlugins),
            "Use ask the user directly to ask the user for a name"
        );
        assert_eq!(
            normalize_generated(
                "Use the Skill tool to load 'x' skill first",
                Dialect::Canopy
            ),
            "Use the explicit skill invocation to load 'x' skill first"
        );
    }

    #[test]
    fn qualified_references_respect_boundaries() {
        let refs = vec![("ud-git:open-pr".to_owned(), "$ud-git:open-pr".to_owned())];
        let out = rewrite_qualified(
            "run /ud-git:open-pr, or ud-git:open-pr-2, `ud-git:open-pr`, x/ud-git:open-pr, $ud-git:open-pr",
            &refs,
        );
        assert_eq!(
            out,
            "run $ud-git:open-pr, or ud-git:open-pr-2, `$ud-git:open-pr`, x/$ud-git:open-pr, $ud-git:open-pr"
        );
    }

    #[test]
    fn longer_keys_win() {
        let mut refs = vec![
            ("p:a".to_owned(), "$a".to_owned()),
            ("p:a-b".to_owned(), "$p:a-b".to_owned()),
        ];
        sort_refs(&mut refs);
        assert_eq!(rewrite_qualified("p:a-b and p:a", &refs), "$p:a-b and $a");
    }

    #[test]
    fn relative_links_follow_moved_files() {
        let src = "see [r](../references/r.md#x) [w](https://x.io/a) [h](#top) [abs](/a) [out](../../../etc) ![i](img.png)";
        let out = rewrite_relative_links(src, "commands/c.md", "skills/c/SKILL.md");
        assert_eq!(
            out,
            "see [r](../../references/r.md#x) [w](https://x.io/a) [h](#top) [abs](/a) [out](../../../etc) ![i](../../commands/img.png)"
        );
    }

    #[test]
    fn command_links_map_to_skills() {
        let lookup = |n: &str| (n == "open-pr").then(|| "open-pr-2".to_owned());
        assert_eq!(
            rewrite_command_links(
                "[a](commands/open-pr.md) [b](commands/other.md)",
                &lookup,
                Dialect::AgentPlugins
            ),
            "[a](skills/open-pr-2/SKILL.md) [b](commands/other.md)"
        );
        let spaced = |n: &str| (n == "open pr").then(|| "g".to_owned());
        assert_eq!(
            rewrite_command_links("[a](commands/open-pr.md)", &spaced, Dialect::Canopy),
            "[a](skills/g/SKILL.md)"
        );
        assert_eq!(
            rewrite_command_links("[a](commands/open-pr.md)", &spaced, Dialect::AgentPlugins),
            "[a](commands/open-pr.md)"
        );
    }

    #[test]
    fn agent_references_become_skill_invocations() {
        let agents = [AgentRef {
            name: "memory-auditor",
            generated: "memory-auditor",
        }];
        let src = "Use Task tool with `subagent_type: \"ud-perf:memory-auditor\"`, `description: \"Audit\"`; Spawn the **memory-auditor** agent; `ud-perf:memory-auditor` agent";
        assert_eq!(
            rewrite_agent_refs(src, "ud-perf", &agents, Dialect::Canopy),
            "Invoke explicit skill `$ud-perf:memory-auditor` with description `Audit`; Invoke the **$ud-perf:memory-auditor** skill; `$ud-perf:memory-auditor` skill"
        );
    }

    #[test]
    fn naming() {
        assert_eq!(sanitize_kebab("Open PR!! now"), "open-pr-now");
        assert_eq!(sanitize_kebab("--a__b--"), "a-b");
        let mut used = BTreeSet::from(["open-pr".to_owned()]);
        assert_eq!(generated_skill_name("Open PR", &mut used), "open-pr-2");
        assert_eq!(generated_skill_name("open-pr", &mut used), "open-pr-3");
        assert_eq!(generated_skill_name("!!!", &mut used), "skill");
        let long = "a".repeat(80);
        let mut used = BTreeSet::new();
        let first = generated_skill_name(&long, &mut used);
        assert_eq!(first.len(), 64);
        let second = generated_skill_name(&long, &mut used);
        assert_eq!(second.len(), 64);
        assert!(second.ends_with("-2"));
        assert_eq!(
            title_case_kebab("pr-review-cli", Dialect::AgentPlugins),
            "PR Review CLI"
        );
        assert_eq!(
            title_case_kebab("pr_review x", Dialect::Canopy),
            "Pr Review X"
        );
    }
}
