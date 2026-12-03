//! `plugin.yaml`, the manifest of agent-plugins' source layout.

use serde::Serialize;

use crate::yaml::{self, Yaml};

/// A plugin author as written in manifests.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize)]
pub struct Author {
    /// Display name.
    pub name: String,
    /// Contact email.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub email: Option<String>,
    /// Homepage URL.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
}

/// Values agent-plugins takes from its repository's root `package.json` when a
/// `plugin.yaml` omits them. Callers that want byte-identical output with a
/// given repository pass that repository's values.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct SourceDefaults {
    /// Default author.
    pub author: Option<Author>,
    /// Default homepage.
    pub homepage: Option<String>,
    /// Default repository URL.
    pub repository: Option<String>,
    /// Default SPDX license.
    pub license: Option<String>,
}

/// Parsed `plugin.yaml` (only what projections read).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct SourceConfig {
    /// Plugin name.
    pub name: String,
    /// Version.
    pub version: Option<String>,
    /// Description.
    pub description: Option<String>,
    /// Author (fields override [`SourceDefaults::author`] individually).
    pub author: Option<Author>,
    /// Homepage.
    pub homepage: Option<String>,
    /// Repository.
    pub repository: Option<String>,
    /// License.
    pub license: Option<String>,
    /// Keywords.
    pub keywords: Option<Vec<String>>,
    /// Marketplace category.
    pub category: Option<String>,
    /// `targets.claude.description`.
    pub claude_description: Option<String>,
    /// `targets.codex.description`.
    pub codex_description: Option<String>,
    /// `targets.codex.compatibilityNotes`.
    pub codex_notes: Vec<String>,
}

fn scalar_text(v: &Yaml) -> Option<String> {
    match v {
        Yaml::Str(s) | Yaml::Number(s) => Some(s.clone()),
        Yaml::Bool(b) => Some(b.to_string()),
        _ => None,
    }
}

impl SourceConfig {
    /// Parses `plugin.yaml` text. The error is a human-readable reason.
    pub fn parse(text: &str) -> Result<Self, String> {
        let doc = yaml::parse(text).map_err(|e| e.to_string())?;
        if !matches!(doc, Yaml::Map(_)) {
            return Err("top level is not a mapping".into());
        }
        let field = |key: &str| doc.get(key).and_then(scalar_text);
        let name = field("name")
            .filter(|n| !n.trim().is_empty())
            .ok_or("missing `name`")?;
        let author = doc.get("author").and_then(|a| match a {
            Yaml::Map(_) => Some(Author {
                name: a.get("name").and_then(scalar_text).unwrap_or_default(),
                email: a.get("email").and_then(scalar_text),
                url: a.get("url").and_then(scalar_text),
            }),
            other => scalar_text(other).map(|name| Author {
                name,
                ..Author::default()
            }),
        });
        let keywords = doc
            .get("keywords")
            .and_then(Yaml::as_seq)
            .map(|items| items.iter().filter_map(scalar_text).collect());
        let target = |t: &str, key: &str| {
            doc.get("targets")
                .and_then(|x| x.get(t))
                .and_then(|x| x.get(key))
        };
        Ok(Self {
            name,
            version: field("version"),
            description: field("description"),
            author,
            homepage: field("homepage"),
            repository: field("repository"),
            license: field("license"),
            keywords,
            category: field("category"),
            claude_description: target("claude", "description").and_then(scalar_text),
            codex_description: target("codex", "description").and_then(scalar_text),
            codex_notes: target("codex", "compatibilityNotes")
                .and_then(Yaml::as_seq)
                .map(|items| items.iter().filter_map(scalar_text).collect())
                .unwrap_or_default(),
        })
    }

    /// Applies agent-plugins' defaulting: version `1.0.0`, empty description and
    /// keywords, repository-level author/homepage/repository/license.
    #[must_use]
    pub(crate) fn resolve(&self, defaults: &SourceDefaults) -> ResolvedSource {
        let author = match (&defaults.author, &self.author) {
            (None, None) => None,
            (Some(d), None) => Some(d.clone()),
            (None, Some(a)) => Some(a.clone()),
            (Some(d), Some(a)) => Some(Author {
                name: if a.name.is_empty() {
                    d.name.clone()
                } else {
                    a.name.clone()
                },
                email: a.email.clone().or_else(|| d.email.clone()),
                url: a.url.clone().or_else(|| d.url.clone()),
            }),
        }
        .filter(|a| !a.name.is_empty());
        ResolvedSource {
            name: self.name.clone(),
            version: self.version.clone().unwrap_or_else(|| "1.0.0".into()),
            description: self.description.clone().unwrap_or_default(),
            author,
            homepage: self.homepage.clone().or_else(|| defaults.homepage.clone()),
            repository: self
                .repository
                .clone()
                .or_else(|| defaults.repository.clone()),
            license: self.license.clone().or_else(|| defaults.license.clone()),
            keywords: self.keywords.clone().unwrap_or_default(),
            claude_description: self.claude_description.clone(),
            codex_description: self.codex_description.clone(),
            codex_notes: self.codex_notes.clone(),
        }
    }
}

/// [`SourceConfig`] with defaults applied.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ResolvedSource {
    pub(crate) name: String,
    pub(crate) version: String,
    pub(crate) description: String,
    pub(crate) author: Option<Author>,
    pub(crate) homepage: Option<String>,
    pub(crate) repository: Option<String>,
    pub(crate) license: Option<String>,
    pub(crate) keywords: Vec<String>,
    pub(crate) claude_description: Option<String>,
    pub(crate) codex_description: Option<String>,
    pub(crate) codex_notes: Vec<String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_full_config() {
        let cfg = SourceConfig::parse(
            "name: ud-x\nversion: 1.4.0\ndescription: A plugin: with colon\ncategory: development\nlicense: MIT\nkeywords:\n  - a\n  - b\nauthor:\n  name: Me\n  email: me@x.io\ntargets:\n  claude:\n    description: for claude\n  codex:\n    description: for codex\n    compatibilityNotes:\n      - note one\n",
        )
        .unwrap();
        assert_eq!(cfg.name, "ud-x");
        assert_eq!(cfg.version.as_deref(), Some("1.4.0"));
        assert_eq!(cfg.description.as_deref(), Some("A plugin: with colon"));
        assert_eq!(cfg.keywords, Some(vec!["a".into(), "b".into()]));
        assert_eq!(
            cfg.author,
            Some(Author {
                name: "Me".into(),
                email: Some("me@x.io".into()),
                url: None
            })
        );
        assert_eq!(cfg.claude_description.as_deref(), Some("for claude"));
        assert_eq!(cfg.codex_notes, ["note one"]);
    }

    #[test]
    fn defaults_and_overrides() {
        let defaults = SourceDefaults {
            author: Some(Author {
                name: "Org".into(),
                email: Some("org@x.io".into()),
                url: None,
            }),
            homepage: Some("https://h".into()),
            repository: Some("git+https://r".into()),
            license: Some("ISC".into()),
        };
        let bare = SourceConfig::parse("name: p\n").unwrap().resolve(&defaults);
        assert_eq!(bare.version, "1.0.0");
        assert_eq!(bare.description, "");
        assert_eq!(bare.license.as_deref(), Some("ISC"));
        assert_eq!(bare.author.as_ref().map(|a| a.name.as_str()), Some("Org"));
        let over = SourceConfig::parse("name: p\nlicense: MIT\nauthor:\n  name: Me\n")
            .unwrap()
            .resolve(&defaults);
        assert_eq!(over.license.as_deref(), Some("MIT"));
        assert_eq!(
            over.author,
            Some(Author {
                name: "Me".into(),
                email: Some("org@x.io".into()),
                url: None
            })
        );
        let none = SourceConfig::parse("name: p\n")
            .unwrap()
            .resolve(&SourceDefaults::default());
        assert!(none.author.is_none() && none.homepage.is_none());
    }

    #[test]
    fn rejects_invalid() {
        assert!(SourceConfig::parse("version: 1\n").is_err());
        assert!(SourceConfig::parse("- a\n").is_err());
        assert!(SourceConfig::parse("name: [\n").is_err());
        assert!(SourceConfig::parse("name: ''\n").is_err());
    }

    #[test]
    fn numeric_version_is_kept_as_written() {
        let cfg = SourceConfig::parse("name: p\nversion: 1.0\n").unwrap();
        assert_eq!(cfg.version.as_deref(), Some("1.0"));
    }
}
