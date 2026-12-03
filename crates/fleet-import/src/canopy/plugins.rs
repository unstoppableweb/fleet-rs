//! Canopy's plugins and marketplaces as import items.
//!
//! Canopy does not host plugin installs: it drives the Claude and Codex CLIs
//! and keeps a *cache* of the marketplaces it manages in `plugins-cache.json`
//! (version 2; version 1 is the older shape and shares the fields read here).
//! Two kinds of item come out of it:
//!
//! * a **marketplace** item for each git (`github`) marketplace, which fleet
//!   ingests whole (`AddMarketplace`); never pre-selected, because the
//!   official marketplace alone has hundreds of plugins;
//! * a **plugin** item for each plugin the user selected by default (globally
//!   in `preferences.json`, or as a project default in `workspace.json`),
//!   resolved through the cache to a git URL and directory.
//!
//! Marketplaces that live in a provider's own folder (Codex), ship inside the
//! app (built-in) or are materialized from Canopy Cloud (curated) have no
//! source another machine or tool can fetch from; they are mentioned in one
//! note, and a selected plugin from one is listed as unavailable.

use std::collections::BTreeMap;
use std::path::Path;

use fleet_core::import::{ImportFact, ImportItemId, ImportItemKind, ImportNote};

use super::files::{Loaded, Notes, read_plain, read_versioned};
use super::model::{CachedPlugin, Marketplace, PluginsCache, Preferences, Selections};
use super::projects::{SelectionUse, strip_credentials};
use crate::source::{GitOrigin, Intent, MarketplaceIntent, PluginIntent, SourceItem};

/// What reading the plugin cache and the selections gave.
#[derive(Debug, Default)]
pub(super) struct PluginItems {
    pub(super) items: Vec<SourceItem>,
}

/// Whether Canopy can say where a marketplace's plugins come from.
fn portable(marketplace: &Marketplace) -> bool {
    marketplace.source_type == "github"
        && ["https://", "ssh://", "git@", "file://"]
            .iter()
            .any(|scheme| marketplace.source_url.starts_with(scheme))
}

/// How many marketplaces `root` lists that fleet could import (detection:
/// reads the plugin cache and nothing else).
pub(super) fn count_marketplaces(root: &Path, notes: &mut Notes) -> usize {
    read_versioned::<PluginsCache>(
        &root.join("plugins-cache.json"),
        "plugins-cache.json",
        &[1, 2],
        notes,
    )
    .found()
    .map_or(0, |cache| {
        cache.marketplaces.iter().filter(|m| portable(m)).count()
    })
}

/// Reads the plugin cache and builds the items.
///
/// `project_selections` are the plugins selected as a project default
/// (collected while reading the workspaces).
pub(super) fn scan(
    root: &Path,
    project_selections: BTreeMap<(String, String), SelectionUse>,
    notes: &mut Notes,
) -> PluginItems {
    let cache: PluginsCache = read_versioned(
        &root.join("plugins-cache.json"),
        "plugins-cache.json",
        &[1, 2],
        notes,
    )
    .found()
    .unwrap_or_default();
    let mut uses = project_selections;
    for (marketplace, plugin) in global_selections(root, notes) {
        uses.entry((marketplace, plugin)).or_default().global = true;
    }
    let mut items = Vec::new();
    let (mut local, mut other) = (0u32, 0u32);
    for marketplace in &cache.marketplaces {
        if portable(marketplace) {
            items.push(marketplace_item(marketplace));
        } else if !marketplace.id.is_empty() {
            if marketplace.source_type == "codex" {
                local += 1;
            } else {
                other += 1;
            }
        }
    }
    if local + other > 0 {
        notes.info(format!(
            "{} marketplace(s) were not listed: they live in a provider's folder or ship with \
             Canopy, so there is no source fleet could fetch them from",
            local + other
        ));
    }
    for ((marketplace_id, plugin), usage) in &uses {
        items.push(plugin_item(&cache, marketplace_id, plugin, usage));
    }
    PluginItems { items }
}

/// `globalPluginSelections.pluginRefs` of `preferences.json`.
fn global_selections(root: &Path, notes: &mut Notes) -> Vec<(String, String)> {
    // The envelope is `{ version, generation, preferences }`; an older flat
    // document is read as the preferences themselves. The version is only
    // advisory here, since every key but one is ignored.
    let Loaded::Found(prefs): Loaded<Preferences> =
        read_plain(&root.join("preferences.json"), "preferences.json", notes)
    else {
        return Vec::new();
    };
    let selections: Option<Selections> = prefs
        .preferences
        .and_then(|p| p.global_plugin_selections)
        .or(prefs.global_plugin_selections);
    selections
        .map(|s| {
            s.plugin_refs
                .into_iter()
                .filter(|r| !r.marketplace_id.is_empty() && !r.plugin_name.is_empty())
                .map(|r| (r.marketplace_id, r.plugin_name))
                .collect()
        })
        .unwrap_or_default()
}

fn marketplace_item(marketplace: &Marketplace) -> SourceItem {
    let url = origin_url(&marketplace.source_url);
    let count = u32::try_from(marketplace.plugins.len()).unwrap_or(u32::MAX);
    let name = if marketplace.name.is_empty() {
        marketplace.id.clone()
    } else {
        marketplace.name.clone()
    };
    SourceItem {
        id: ImportItemId::new(format!("marketplace:{}", marketplace.id)),
        kind: ImportItemKind::Marketplace,
        name,
        group: None,
        facts: vec![
            ImportFact::new("Repository", url.clone()),
            ImportFact::new("Plugins", count.to_string()),
        ],
        notes: vec![ImportNote::info(
            "Adds every plugin of the repository to fleet's catalog",
        )],
        selected: false,
        unavailable: None,
        intent: Intent::Marketplace(MarketplaceIntent {
            url,
            plugins: count,
        }),
    }
}

fn plugin_item(
    cache: &PluginsCache,
    marketplace_id: &str,
    plugin: &str,
    usage: &SelectionUse,
) -> SourceItem {
    let marketplace = cache.marketplaces.iter().find(|m| m.id == marketplace_id);
    let cached = marketplace.and_then(|m| m.plugins.iter().find(|p| p.name == plugin));
    let (origin, unavailable) = match (marketplace, cached) {
        (None, _) => (
            None,
            Some(format!(
                "Marketplace `{marketplace_id}` is not in Canopy's plugin cache"
            )),
        ),
        (Some(m), _) if !portable(m) => (
            None,
            Some(format!(
                "Marketplace `{marketplace_id}` has no source fleet can fetch (provider-local, built-in or curated)"
            )),
        ),
        (Some(_), None) => (
            None,
            Some(format!(
                "Plugin `{plugin}` is not listed in marketplace `{marketplace_id}`"
            )),
        ),
        (Some(m), Some(p)) => match origin_of(m, p) {
            Some(origin) => (Some(origin), None),
            None => (
                None,
                Some("Canopy records no usable location for the plugin".to_owned()),
            ),
        },
    };
    let mut facts = vec![ImportFact::new("Marketplace", marketplace_id.to_owned())];
    if let Some(origin) = &origin {
        facts.push(ImportFact::new("Repository", origin.url.clone()));
        if let Some(subdir) = &origin.subdir {
            facts.push(ImportFact::new("Directory", subdir.clone()));
        }
    }
    facts.push(ImportFact::new("Selected", describe_use(usage)));
    SourceItem {
        id: ImportItemId::new(format!("plugin:{marketplace_id}/{plugin}")),
        kind: ImportItemKind::Plugin,
        name: plugin.to_owned(),
        group: Some(marketplace_id.to_owned()),
        facts,
        notes: Vec::new(),
        selected: true,
        unavailable,
        intent: Intent::Plugin(PluginIntent {
            name: plugin.to_owned(),
            marketplace: marketplace_id.to_owned(),
            origin: origin.unwrap_or(GitOrigin {
                url: String::new(),
                rev: None,
                subdir: None,
            }),
        }),
    }
}

/// Where the plugin's files are: another repository when the marketplace
/// entry says so, otherwise a directory of the marketplace's own.
fn origin_of(marketplace: &Marketplace, plugin: &CachedPlugin) -> Option<GitOrigin> {
    if let Some(external) = &plugin.external_source
        && let Some(url) = external.url.as_deref().filter(|u| !u.trim().is_empty())
    {
        return Some(GitOrigin {
            url: origin_url(url),
            rev: external.git_ref.clone().filter(|r| !r.is_empty()),
            subdir: external.path.as_deref().and_then(clean_subdir),
        });
    }
    let subdir = clean_subdir(&plugin.source_path);
    // A marketplace entry whose path leaves the repository is not fetchable.
    let is_root = matches!(plugin.source_path.trim(), "" | "." | "./");
    (is_root || subdir.is_some()).then(|| GitOrigin {
        url: origin_url(&marketplace.source_url),
        rev: None,
        subdir,
    })
}

/// A plugin's repository URL without credentials. It is persisted in the
/// plugin catalog, listed by `fleet plugin list` and passed to `git` as an
/// argument, so a token embedded in Canopy's copy (`https://tok@host/o/r`,
/// `https://user:pw@host/...`) must not travel. An `ssh://` user without a
/// password is a login name (`git@`), not a secret, and the fetch needs it.
fn origin_url(url: &str) -> String {
    let url = url.trim();
    let ssh_login = url.split_once("://").is_some_and(|(scheme, rest)| {
        scheme.to_ascii_lowercase().ends_with("ssh")
            && rest
                .split('/')
                .next()
                .and_then(|authority| authority.rsplit_once('@'))
                .is_some_and(|(user, _)| !user.is_empty() && !user.contains(':'))
    });
    let url = if ssh_login {
        url
    } else {
        &strip_credentials(url)
    };
    // A query string or fragment is no part of a repository location and is
    // where `?token=` goes.
    url.split(['?', '#']).next().unwrap_or(url).to_owned()
}

/// A repository-relative directory (`./plugins/x/` -> `plugins/x`); `None`
/// for the root, for an empty path and for anything that is not a plain
/// relative path.
fn clean_subdir(path: &str) -> Option<String> {
    let trimmed = path.trim().trim_start_matches("./").trim_matches('/');
    if trimmed.is_empty() || trimmed == "." {
        return None;
    }
    trimmed
        .split('/')
        .all(|part| !part.is_empty() && part != "." && part != ".." && !part.contains('\\'))
        .then(|| trimmed.to_owned())
}

fn describe_use(usage: &SelectionUse) -> String {
    let mut parts = Vec::new();
    if usage.global {
        parts.push("for every chat".to_owned());
    }
    match usage.projects.len() {
        0 => {}
        1 => parts.push(format!("by default in {}", usage.projects[0])),
        n => parts.push(format!("by default in {n} projects")),
    }
    if parts.is_empty() {
        "in Canopy".to_owned()
    } else {
        parts.join(" and ")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn plugin_directories_are_cleaned_or_refused() {
        assert_eq!(clean_subdir("./plugins/x/"), Some("plugins/x".into()));
        assert_eq!(clean_subdir("plugins/x"), Some("plugins/x".into()));
        for none in ["", "./", ".", "../x", "a/../b", "/abs/./x/.."] {
            assert_eq!(clean_subdir(none), None, "{none}");
        }
    }

    #[test]
    fn repository_urls_lose_credentials_but_keep_ssh_logins() {
        for (given, kept) in [
            (
                "https://ghp_secret@github.test/o/r.git",
                "https://github.test/o/r.git",
            ),
            (
                "https://user:pw@github.test/o/r.git",
                "https://github.test/o/r.git",
            ),
            (
                "https://github.test/o/r.git?token=abc#frag",
                "https://github.test/o/r.git",
            ),
            (" https://github.test/o/r ", "https://github.test/o/r"),
            (
                "ssh://git@github.test/o/r.git",
                "ssh://git@github.test/o/r.git",
            ),
            (
                "ssh://git:pw@github.test/o/r.git",
                "ssh://github.test/o/r.git",
            ),
            ("git@github.test:o/r.git", "git@github.test:o/r.git"),
        ] {
            assert_eq!(origin_url(given), kept, "{given}");
        }
    }

    #[test]
    fn use_is_described_in_words() {
        let mut usage = SelectionUse::default();
        assert_eq!(describe_use(&usage), "in Canopy");
        usage.global = true;
        usage.projects = vec!["a".into(), "b".into()];
        assert_eq!(
            describe_use(&usage),
            "for every chat and by default in 2 projects"
        );
    }
}
