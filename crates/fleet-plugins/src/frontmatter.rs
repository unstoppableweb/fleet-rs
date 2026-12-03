//! Markdown frontmatter splitting and typed access.
//!
//! Semantics follow Canopy's `parseFrontmatterAndBody` (regex
//! `^---\r?\n([\s\S]*?)\r?\n---`, body = remainder minus one leading line
//! break). Two deliberate quirks are kept so output stays byte-compatible with
//! the reference generators: the closing fence is the first `\n---` after the
//! opening line (so `---\n---` is *not* an empty block), and text after the
//! closing `---` on the same line is kept in the body. A leading UTF-8 BOM is
//! ignored. Malformed YAML yields empty metadata but the body is still
//! stripped, matching Canopy.

use crate::yaml::{self, Yaml};

/// Parsed frontmatter metadata. Empty when the file has none or it is invalid.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Frontmatter(Option<Yaml>);

impl Frontmatter {
    /// A string-typed field (numbers, booleans and null are `None`).
    #[must_use]
    pub fn str(&self, key: &str) -> Option<&str> {
        self.0.as_ref()?.get(key)?.as_str()
    }

    /// A boolean-typed field (`"true"` strings are `None`).
    #[must_use]
    pub fn bool(&self, key: &str) -> Option<bool> {
        self.0.as_ref()?.get(key)?.as_bool()
    }

    /// Whether a key is present at all.
    #[must_use]
    pub fn contains(&self, key: &str) -> bool {
        self.0.as_ref().is_some_and(|m| m.get(key).is_some())
    }

    /// The first element-wise string list under `key`.
    #[must_use]
    pub fn str_list(&self, key: &str) -> Option<Vec<&str>> {
        self.0
            .as_ref()?
            .get(key)?
            .as_seq()?
            .iter()
            .map(Yaml::as_str)
            .collect()
    }
}

/// `(yaml_source, body)` if `raw` starts with a frontmatter block.
#[must_use]
pub fn split(raw: &str) -> Option<(&str, &str)> {
    let raw = raw.strip_prefix('\u{feff}').unwrap_or(raw);
    let after_open = raw.strip_prefix("---")?;
    let rest = after_open
        .strip_prefix("\r\n")
        .or_else(|| after_open.strip_prefix('\n'))?;
    let open_end = raw.len() - rest.len();
    let tail = &raw[open_end..];
    let nl = tail.find("\n---")?;
    let yaml_src = tail[..nl].strip_suffix('\r').unwrap_or(&tail[..nl]);
    let rest = &tail[nl + 4..];
    let body = rest
        .strip_prefix("\r\n")
        .or_else(|| rest.strip_prefix('\n'))
        .unwrap_or(rest);
    Some((yaml_src, body))
}

/// Parses `raw` into metadata and body. Never fails: see the module docs.
#[must_use]
pub fn parse(raw: &str) -> (Frontmatter, &str) {
    match split(raw) {
        None => (
            Frontmatter(None),
            raw.strip_prefix('\u{feff}').unwrap_or(raw),
        ),
        Some((src, body)) => {
            let meta = match yaml::parse(src) {
                Ok(doc @ Yaml::Map(_)) => Frontmatter(Some(doc)),
                _ => Frontmatter(None),
            };
            (meta, body)
        }
    }
}

/// Renders a `---` block followed by `body` the way gray-matter does:
/// `---\n<yaml trimmed>\n---\n<body, newline-terminated>`. `line_width` is
/// the `js-yaml` fold width (`Some(80)` for agent-plugins, `None` for Canopy).
pub(crate) fn render(entries: &[(&str, &str)], body: &str, line_width: Option<usize>) -> String {
    let doc = Yaml::Map(
        entries
            .iter()
            .map(|(k, v)| ((*k).to_owned(), Yaml::Str((*v).to_owned())))
            .collect(),
    );
    let yaml_text = yaml::emit(&doc, yaml::EmitStyle::JsYaml { line_width });
    let mut out = String::with_capacity(yaml_text.len() + body.len() + 10);
    out.push_str("---\n");
    out.push_str(yaml_text.trim());
    out.push_str("\n---\n");
    out.push_str(body);
    if !out.ends_with('\n') {
        out.push('\n');
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn splits_basic() {
        let (fm, body) = parse("---\nname: x\ndescription: \"d\"\n---\n# Title\ntext\n");
        assert_eq!(fm.str("name"), Some("x"));
        assert_eq!(fm.str("description"), Some("d"));
        assert_eq!(body, "# Title\ntext\n");
    }

    #[test]
    fn handles_crlf_and_bom() {
        let (fm, body) = parse("\u{feff}---\r\nname: x\r\n---\r\nbody\r\n");
        assert_eq!(fm.str("name"), Some("x"));
        assert_eq!(body, "body\r\n");
    }

    #[test]
    fn no_frontmatter_returns_whole_input() {
        let (fm, body) = parse("# Just markdown\n---\nnot: frontmatter\n---\n");
        assert_eq!(fm, Frontmatter::default());
        assert_eq!(body, "# Just markdown\n---\nnot: frontmatter\n---\n");
        assert!(split("--- \nname: x\n---\n").is_none());
        assert!(split("----\nname: x\n---\n").is_none());
    }

    #[test]
    fn unclosed_block_is_body() {
        let (fm, body) = parse("---\nname: x\nno closing fence\n");
        assert!(!fm.contains("name"));
        assert!(body.starts_with("---"));
    }

    #[test]
    fn empty_block_quirk_matches_canopy() {
        // `---\n---\nbody` is not an empty block; with no later fence it is all body.
        let (fm, body) = parse("---\n---\nbody\n");
        assert_eq!(fm, Frontmatter::default());
        assert_eq!(body, "---\n---\nbody\n");
        // With a blank line the block is empty but valid.
        let (fm, body) = parse("---\n\n---\nbody\n");
        assert_eq!(fm, Frontmatter::default());
        assert_eq!(body, "body\n");
    }

    #[test]
    fn invalid_yaml_gives_empty_metadata_but_strips_block() {
        let (fm, body) = parse("---\nname: [unclosed\n---\nbody\n");
        assert_eq!(fm, Frontmatter::default());
        assert_eq!(body, "body\n");
    }

    #[test]
    fn typed_access_distinguishes_types() {
        let (fm, _) = parse(
            "---\nname: 123\ndescription: true\ndisable-model-invocation: true\nuser-invocable: \"false\"\ntools: Read, Grep\nskills:\n  - a\n  - b\n---\n",
        );
        assert_eq!(fm.str("name"), None, "numbers are not strings");
        assert_eq!(fm.str("description"), None);
        assert_eq!(fm.bool("disable-model-invocation"), Some(true));
        assert_eq!(
            fm.bool("user-invocable"),
            None,
            "quoted booleans are strings"
        );
        assert_eq!(fm.str("tools"), Some("Read, Grep"));
        assert_eq!(fm.str_list("skills"), Some(vec!["a", "b"]));
    }

    #[test]
    fn closing_fence_quirks() {
        // Fence followed by text on the same line keeps the text.
        let (_, body) = parse("---\na: b\n---trailing\nrest\n");
        assert_eq!(body, "trailing\nrest\n");
        // A later horizontal rule is not mistaken for the fence when the first fence exists.
        let (fm, body) = parse("---\na: b\n---\nx\n---\ny\n");
        assert_eq!(fm.str("a"), Some("b"));
        assert_eq!(body, "x\n---\ny\n");
    }

    #[test]
    fn render_matches_gray_matter_shape() {
        assert_eq!(
            render(
                &[("name", "nm"), ("description", "d: x")],
                "# T\n",
                Some(80)
            ),
            "---\nname: nm\ndescription: 'd: x'\n---\n# T\n"
        );
        assert_eq!(
            render(&[("name", "nm")], "no newline", None),
            "---\nname: nm\n---\nno newline\n"
        );
    }
}
