//! The plugin manager's screenshots and its end-to-end checks, headlessly.
//!
//! Each shot is the real page or dialog driven through the real state and
//! views; the daemon's answers are pushed through the mailbox the way the
//! bridge would, and the folder picker is a [`FixedPicker`], so nothing opens
//! and nothing touches the disk or the network.

use std::path::{Path, PathBuf};

use anyhow::{Context as _, Result, anyhow};
use compact_str::CompactString;
use fleet_core::plugins::{
    CatalogEffect, MarketplacePreview, PluginEntry, PluginPreview, PluginSource, PluginUpdate,
    PluginUsage, SkippedPlugin,
};
use fleet_core::{ProjectId, SessionId};

use super::HeadlessApp;
use crate::bridge::{Update, demo_plugin_catalog};
use crate::model::{
    Outcome, PluginDone, PluginRequest, PluginTarget, SourceForm, SourceKind, UpdateChange,
};
use crate::picker::{FixedPicker, set_picker};
use crate::state::{AppState, OverlayRequest};
use crate::theme::ThemeMode;
use crate::views::Workspace;

impl HeadlessApp {
    /// Shows the plugin manager page, as the sidebar's Plugins row does.
    fn show_plugins_page(&mut self, from: Option<PluginTarget>) {
        self.with_state(|s, cx| s.open_plugins_page(from, cx));
    }

    /// The operation the manager waits for, if any.
    fn running_plugin_op(&mut self) -> Option<(u64, PluginRequest)> {
        self.with_state(|s, _| s.manager.running().map(|r| (r.id, r.request.clone())))
    }

    /// Answers the running operation the way the bridge would.
    fn answer_plugin_op(&mut self, result: Result<PluginDone, String>) -> Result<()> {
        let (id, _) = self
            .running_plugin_op()
            .ok_or_else(|| anyhow!("no catalog operation is running"))?;
        self.push(&mut vec![Update::PluginDone { id, result }]);
        self.settle();
        Ok(())
    }

    fn fill_source_dialog(&mut self, form: &SourceForm) {
        let window = self.window;
        window
            .update(&mut self.cx, |ws, _, cx| ws.fill_source_dialog(form, cx))
            .ok();
        self.settle();
    }

    fn press_source_primary(&mut self) {
        let window = self.window;
        window
            .update(&mut self.cx, |ws, _, cx| ws.press_source_primary(cx))
            .ok();
        self.settle();
    }

    fn press_source_browse(&mut self) {
        let window = self.window;
        window
            .update(&mut self.cx, |ws, window, cx| {
                ws.press_source_browse(window, cx);
            })
            .ok();
        self.settle();
    }

    fn ticked_in_dialog(&mut self) -> Option<Vec<CompactString>> {
        let window = self.window;
        window
            .read_with(&self.cx, Workspace::source_dialog_ticked)
            .ok()
            .flatten()
    }

    fn untick_in_dialog(&mut self, plugin: &str) {
        let window = self.window;
        let plugin = plugin.to_owned();
        window
            .update(&mut self.cx, |ws, _, cx| {
                ws.untick_source_plugin(&plugin, cx);
            })
            .ok();
        self.settle();
    }

    /// Installs a folder picker that answers `path` without showing anything.
    fn answer_folder_picks_with(&mut self, path: &Path) {
        let picker = FixedPicker(Some(path.to_path_buf()));
        self.cx.update(|cx| set_picker(cx, picker));
    }
}

/// A usage listing shaped like a busy fleet: `ud-perf` is on by default in
/// the first project and in a few sessions, one `ud-canopy-data` project.
fn demo_usage(app: &mut HeadlessApp) -> Vec<PluginUsage> {
    let (projects, sessions): (Vec<ProjectId>, Vec<SessionId>) = app.with_state(|s, _| {
        let mut projects = Vec::new();
        let mut sessions = Vec::new();
        for row in s.model.rows() {
            match row.key {
                crate::model::NodeKey::Project(id) => projects.push(id),
                crate::model::NodeKey::Session(id) if sessions.len() < 5 => sessions.push(id),
                _ => {}
            }
        }
        (projects, sessions)
    });
    vec![
        PluginUsage {
            plugin: "ud-perf".into(),
            projects: projects.iter().take(2).copied().collect(),
            sessions: sessions.clone(),
            sessions_total: 14,
            sessions_live: 3,
        },
        PluginUsage {
            plugin: "ud-canopy-data".into(),
            projects: projects.iter().take(1).copied().collect(),
            sessions: Vec::new(),
            sessions_total: 0,
            sessions_live: 0,
        },
    ]
}

/// What `add_marketplace` would find in a folder of agent-plugins: two new
/// plugins, one already in the catalog with other content, one that is the
/// same, and a directory that is not a plugin.
fn demo_preview(source: &PluginSource) -> MarketplacePreview {
    let catalog = demo_plugin_catalog();
    let from = |entry: &PluginEntry, effect: CatalogEffect| PluginPreview {
        name: entry.name.clone(),
        version: entry.version.clone(),
        description: entry.description.clone(),
        source: match source {
            PluginSource::Path { path, .. } => PluginSource::Path {
                path: path.join("plugins").join(entry.name.as_str()),
                root: None,
            },
            PluginSource::Git { .. } => source.clone(),
        },
        layouts: entry.layouts.clone(),
        agy_layout: entry.agy_layout,
        inventory: entry.inventory.clone(),
        warnings: entry.warnings.clone(),
        effect,
    };
    let mut plugins = Vec::new();
    for (entry, effect) in catalog.iter().zip([
        CatalogEffect::Unchanged,
        CatalogEffect::Unchanged,
        CatalogEffect::Replaces,
    ]) {
        plugins.push(from(entry, effect));
    }
    let mut api = from(&catalog[2], CatalogEffect::New);
    api.name = "ud-api-design".into();
    api.version = Some("0.3.0".to_owned());
    api.description = Some("Review REST and GraphQL designs against house conventions".to_owned());
    plugins.insert(0, api);
    MarketplacePreview {
        plugins,
        skipped: vec![SkippedPlugin {
            path: "plugins/wip".to_owned(),
            reason: "plugins/wip is not a plugin: expected `.claude-plugin/plugin.json`, \
                     `.codex-plugin/plugin.json` or `plugin.yaml`"
                .to_owned(),
        }],
        truncated: false,
    }
}

/// The catalog entry the daemon would store for a previewed plugin.
fn entry_of(p: &PluginPreview) -> PluginEntry {
    PluginEntry {
        builtin: false,
        name: p.name.clone(),
        version: p.version.clone(),
        description: p.description.clone(),
        source: p.source.clone(),
        root: format!("{:064x}", p.name.len()),
        layouts: p.layouts.clone(),
        agy_layout: p.agy_layout,
        inventory: p.inventory.clone(),
        warnings: p.warnings.clone(),
        added_at: fleet_core::Timestamp::now(),
    }
}

/// Adds or replaces `entry` in the sorted catalog.
fn upsert(catalog: &mut Vec<PluginEntry>, entry: PluginEntry) {
    catalog.retain(|e| e.name != entry.name);
    catalog.push(entry);
    catalog.sort_by(|a, b| a.name.cmp(&b.name));
}

fn expect(condition: bool, what: &str) -> Result<()> {
    condition.then_some(()).ok_or_else(|| anyhow!("{what}"))
}

/// The plugin manager shots: the catalog page (dark and light, with a plugin
/// open and a success notice), the empty catalog, the add-plugin form (folder
/// and repository, running and failed), the marketplace preview with its tick
/// list (dark and light) and the removal confirmation (dark and light),
/// checking the wiring end to end on the way. Returns the files written.
///
/// # Errors
///
/// See [`HeadlessApp::new`] and [`HeadlessApp::screenshot`]; also when a
/// check of the click path fails.
pub fn render_manager_shots(dir: &Path) -> Result<Vec<PathBuf>> {
    std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
    let mut app = HeadlessApp::demo(80, ThemeMode::Dark)?;
    app.answer_folder_picks_with(Path::new("/Users/dev/agent-plugins/plugins/ud-perf"));
    let mut written = Vec::new();
    let mut catalog = demo_plugin_catalog();
    let mut shot = |app: &mut HeadlessApp, name: &str| -> Result<()> {
        let path = dir.join(name);
        app.screenshot(&path)?;
        written.push(path);
        Ok(())
    };

    // -- the page, from the sidebar -----------------------------------------
    app.show_plugins_page(None);
    expect(
        app.with_state(|s, _| s.plugins_page_open()),
        "the Plugins row did not open the page",
    )?;
    let usage = demo_usage(&mut app);
    app.push(&mut vec![
        Update::PluginCatalog(demo_plugin_catalog()),
        Update::PluginUsage(usage),
    ]);
    app.with_state(|s, cx| s.toggle_plugin_details("ud-perf", cx));
    shot(&mut app, "plugins-manager-dark.png")?;
    app.toggle_theme();
    shot(&mut app, "plugins-manager-light.png")?;
    app.toggle_theme();

    // Selecting anything in the tree takes the page away.
    app.select_worktree();
    expect(
        !app.with_state(|s, _| s.plugins_page_open()),
        "selecting a worktree left the plugins page showing",
    )?;
    app.show_plugins_page(None);

    // -- add one plugin: a folder, picked with Browse ---------------------------
    app.open_overlay(OverlayRequest::AddPlugin);
    app.press_source_browse();
    shot(&mut app, "plugins-add-folder-dark.png")?;
    app.press_source_primary();
    let (_, request) = app
        .running_plugin_op()
        .ok_or_else(|| anyhow!("Add plugin did not start an operation"))?;
    expect(
        request
            == PluginRequest::Add {
                source: PluginSource::Path {
                    path: "/Users/dev/agent-plugins/plugins/ud-perf".into(),
                    root: None,
                },
            },
        "the picked folder did not become the plugin's source",
    )?;
    shot(&mut app, "plugins-add-progress-dark.png")?;
    app.answer_plugin_op(Err(
        "/Users/dev/agent-plugins/plugins/ud-perf: No such file or directory (os error 2)"
            .to_owned(),
    ))?;
    expect(
        app.has_overlay(),
        "a failed add closed the form instead of keeping it open",
    )?;
    shot(&mut app, "plugins-add-error-dark.png")?;
    app.dismiss_overlay();

    // -- add one plugin: a git repository, closed while it clones -------------
    app.open_overlay(OverlayRequest::AddPlugin);
    app.fill_source_dialog(&SourceForm {
        kind: SourceKind::Repository,
        url: "https://github.com/acme/agent-plugins.git".to_owned(),
        rev: "main".to_owned(),
        subdir: "plugins/ud-api-design".to_owned(),
        ..SourceForm::default()
    });
    shot(&mut app, "plugins-add-git-dark.png")?;
    app.press_source_primary();
    expect(
        app.running_plugin_op().is_some_and(|(_, r)| {
            matches!(
                r,
                PluginRequest::Add {
                    source: PluginSource::Git { .. }
                }
            )
        }),
        "the repository form did not start a git add",
    )?;
    app.dismiss_overlay();
    // The page keeps the status while the clone runs, and its buttons wait.
    shot(&mut app, "plugins-clone-running-dark.png")?;
    let mut added = demo_plugin_catalog().remove(2);
    added.name = "ud-api-design".into();
    upsert(&mut catalog, added.clone());
    app.push(&mut vec![Update::PluginCatalog(catalog.clone())]);
    app.answer_plugin_op(Ok(PluginDone::Added(added)))?;
    expect(
        app.with_state(|s, _| {
            matches!(
                s.manager.notice().map(|f| &f.outcome),
                Some(Outcome::Added { name, .. }) if name == "ud-api-design"
            )
        }),
        "a finished add left no notice on the page",
    )?;

    // -- add a marketplace: read it, untick one, add the rest -----------------
    app.open_overlay(OverlayRequest::AddMarketplace);
    app.fill_source_dialog(&SourceForm {
        folder: "/Users/dev/agent-plugins".to_owned(),
        ..SourceForm::default()
    });
    app.press_source_primary();
    expect(
        app.running_plugin_op()
            .is_some_and(|(_, r)| matches!(r, PluginRequest::Preview { .. })),
        "Read marketplace did not ask for a preview",
    )?;
    let source = PluginSource::Path {
        path: "/Users/dev/agent-plugins".into(),
        root: None,
    };
    app.answer_plugin_op(Ok(PluginDone::Previewed(demo_preview(&source))))?;
    expect(
        app.ticked_in_dialog().is_some_and(|t| t.len() == 4),
        "the preview did not start with every plugin ticked",
    )?;
    shot(&mut app, "plugins-marketplace-preview-dark.png")?;
    app.toggle_theme();
    shot(&mut app, "plugins-marketplace-preview-light.png")?;
    app.toggle_theme();
    app.untick_in_dialog("ud-canopy-data");
    app.press_source_primary();
    let (_, request) = app
        .running_plugin_op()
        .ok_or_else(|| anyhow!("Add plugins did not start an operation"))?;
    let PluginRequest::AddMarketplace { only, .. } = request else {
        return Err(anyhow!("the tick list did not become an add of the ticked"));
    };
    expect(
        only.len() == 3 && !only.iter().any(|n| n == "ud-canopy-data"),
        "the add did not leave out the unticked plugin",
    )?;
    let entries: Vec<PluginEntry> = demo_preview(&source)
        .plugins
        .iter()
        .filter(|p| only.contains(&p.name))
        .map(entry_of)
        .collect();
    for entry in &entries {
        upsert(&mut catalog, entry.clone());
    }
    app.push(&mut vec![Update::PluginCatalog(catalog.clone())]);
    app.answer_plugin_op(Ok(PluginDone::MarketplaceAdded(entries)))?;
    expect(
        !app.has_overlay(),
        "a finished marketplace add left its dialog open",
    )?;
    shot(&mut app, "plugins-marketplace-added-dark.png")?;

    // -- an update that changed something --------------------------------------
    app.with_state(|s, cx| {
        s.run_plugin(
            PluginRequest::Update {
                name: "ud-perf".into(),
            },
            cx,
        );
    });
    let mut newer = demo_plugin_catalog().remove(2);
    newer
        .inventory
        .skills
        .push(fleet_core::plugins::PluginMember {
            name: "bundle-size".into(),
            description: "Find what grew the bundle".to_owned(),
        });
    newer.root = "cd".repeat(32);
    app.answer_plugin_op(Ok(PluginDone::Updated(PluginUpdate {
        plugin: newer,
        changed: true,
    })))?;
    expect(
        app.with_state(|s, _| {
            matches!(
                s.manager.notice().map(|f| &f.outcome),
                Some(Outcome::Updated { change: UpdateChange::Changed(c), .. }) if !c.is_empty()
            )
        }),
        "an update that changed a plugin did not say how",
    )?;
    shot(&mut app, "plugins-updated-dark.png")?;

    // -- remove, with who uses it ---------------------------------------------
    app.with_state(|s, cx| s.request_remove_plugin("ud-perf".into(), cx));
    expect(app.has_overlay(), "Remove did not ask for a confirmation")?;
    app.with_state(|s, cx| s.read_approvals(None, cx));
    expect(app.has_overlay(), "refresh closed plugin removal")?;
    shot(&mut app, "plugins-remove-dark.png")?;
    app.toggle_theme();
    shot(&mut app, "plugins-remove-light.png")?;
    app.toggle_theme();
    app.dismiss_overlay();

    // -- from a project's panel: enable what was added ------------------------
    let project = app
        .with_state(|s, _| {
            s.model.rows().iter().find_map(|r| match r.key {
                crate::model::NodeKey::Project(id) => Some(id),
                _ => None,
            })
        })
        .ok_or_else(|| anyhow!("demo fleet has no project"))?;
    app.with_state(|s, cx| s.open_plugins_page(Some(PluginTarget::Project(project)), cx));
    app.with_state(|s, cx| {
        s.run_plugin(
            PluginRequest::Add {
                source: PluginSource::Path {
                    path: "/Users/dev/agent-plugins/plugins/ud-api-design".into(),
                    root: None,
                },
            },
            cx,
        );
    });
    let mut api = demo_plugin_catalog().remove(2);
    api.name = "ud-api-design-2".into();
    upsert(&mut catalog, api.clone());
    app.push(&mut vec![Update::PluginCatalog(catalog.clone())]);
    app.answer_plugin_op(Ok(PluginDone::Added(api)))?;
    shot(&mut app, "plugins-added-enable-offer-dark.png")?;
    let offer = app
        .with_state(|s, _| s.manager.enable_offer())
        .ok_or_else(|| anyhow!("missing enable offer"))?;
    app.with_state(AppState::enable_added_plugins);
    expect(
        app.with_state(|s, _| s.manager.is_busy()),
        "enabling waits for the daemon instead of reporting success immediately",
    )?;
    app.answer_plugin_op(Err(
        "This project no longer accepts plugin changes".to_owned()
    ))?;
    expect(app.with_state(|s, _| matches!(s.manager.notice().map(|n| &n.outcome), Some(Outcome::Failed(reason)) if reason.contains("no longer accepts"))), "a project enable refusal is visible on the manager")?;
    shot(&mut app, "plugins-enable-refused-dark.png")?;
    app.toggle_theme();
    shot(&mut app, "plugins-enable-refused-light.png")?;
    app.toggle_theme();
    // Settings links to the manager, so its own action banner carries a refusal.
    app.with_state(|s, cx| {
        s.run_plugin(PluginRequest::Enable(offer.clone()), cx);
        s.open_settings_page(Some(crate::model::SettingsSection::Plugins), cx);
    });
    app.answer_plugin_op(Err("The plugin could not be enabled".to_owned()))?;
    expect(app.with_state(|s, _| matches!(s.manager.notice().map(|n| &n.outcome), Some(Outcome::Failed(reason)) if reason == "The plugin could not be enabled")), "an enable refusal is visible in Settings Plugins")?;
    expect(
        app.with_state(|s, _| {
            s.page_error()
                .is_some_and(|e| e.contains("The plugin could not be enabled"))
        }),
        "Settings renders its own enable-failure banner",
    )?;
    shot(&mut app, "settings-plugins-enable-refused-dark.png")?;
    app.toggle_theme();
    shot(&mut app, "settings-plugins-enable-refused-light.png")?;
    app.toggle_theme();
    // Only the numbered success reply is allowed to say Enabled.
    app.with_state(|s, cx| {
        s.run_plugin(PluginRequest::Enable(offer.clone()), cx);
    });
    let (id, _) = app
        .running_plugin_op()
        .ok_or_else(|| anyhow!("enable is not running"))?;
    app.push(&mut vec![Update::PluginDone {
        id: id - 1,
        result: Ok(PluginDone::Enabled(offer.clone())),
    }]);
    expect(
        app.with_state(|s, _| s.manager.is_busy()),
        "an older enable reply cannot settle the current operation",
    )?;
    app.answer_plugin_op(Ok(PluginDone::Enabled(offer)))?;
    expect(
        app.with_state(|s, _| {
            matches!(
                s.manager.notice().map(|n| &n.outcome),
                Some(Outcome::Enabled { .. })
            )
        }),
        "Enabled follows daemon success",
    )?;
    app.show_plugins_page(None);

    // -- an empty catalog ------------------------------------------------------
    app.push(&mut vec![
        Update::PluginCatalog(Vec::new()),
        Update::PluginUsage(Vec::new()),
    ]);
    app.with_state(|s, _| s.manager.dismiss());
    shot(&mut app, "plugins-manager-empty-dark.png")?;
    approval_shots(&mut app, &mut shot)?;
    Ok(written)
}

fn approval_shots(
    app: &mut HeadlessApp,
    shot: &mut impl FnMut(&mut HeadlessApp, &str) -> Result<()>,
) -> Result<()> {
    use crate::bridge::{Command, ConnState, demo_daemon_summary};
    use fleet_core::plugins::{ApprovalAction, ApprovalPage, ApprovalRow, ApprovalScope};
    use fleet_protocol::{Catalog, EventBody};
    let mut capture = |app: &mut HeadlessApp, label: &str, page: &ApprovalPage| -> Result<()> {
        let read = app.with_state(|s, _| s.manager.approval_read);
        app.push(&mut vec![Update::Approvals(read, Ok(page.clone()))]);
        shot(app, &format!("approvals-{label}-dark.png"))?;
        app.toggle_theme();
        shot(app, &format!("approvals-{label}-light.png"))?;
        app.toggle_theme();
        Ok(())
    };
    let mut page = ApprovalPage {
        session_totals: Some((0, 0)),
        ..ApprovalPage::default()
    };
    app.push(&mut vec![Update::PluginCatalog(demo_plugin_catalog())]);
    app.show_plugins_page(None);
    let opened = app.with_state(|s, _| s.commands.last() == Some(&Command::ListApprovals(0, None)));
    expect(opened, "open must read approvals")?;
    capture(app, "empty", &page)?;
    {
        let empty = app.cx.capture_screenshot(app.window.into())?;
        page.stale_count = Some(2);
        page.stale_labels = vec![
            format!("notes (tools_only) · project demo {}", ProjectId::new()),
            format!(
                "notes (tools_only) · project demo · session \"Draft notes\" {}",
                SessionId::new()
            ),
        ];
        capture(app, "stale", &page)?;
        let stale = app.cx.capture_screenshot(app.window.into())?;
        let changed = empty
            .enumerate_pixels()
            .any(|(col, row, pixel)| col > empty.width() / 2 && pixel != stale.get_pixel(col, row));
        expect(changed, "stale approvals must change the empty page")?;
        page.stale_count = None;
        page.stale_labels.clear();
    }
    let row = |scope: ApprovalScope, origin: &str| -> serde_json::Result<ApprovalRow> {
        let label = match scope {
            ApprovalScope::Project(_) => "project demo".to_owned(),
            ApprovalScope::Session(id) => format!("project demo · session \"Draft notes\" {id}"),
        };
        serde_json::from_value(serde_json::json!({
            "key":{"scope":scope,"id":"notes","generation":7},
            "scope_label":label,"enabled":matches!(scope, ApprovalScope::Project(_)),
            "approval":{"id":"notes","digest":"a".repeat(64),"grants":["tools"],
                "mode":"stamped_declared","origin":origin,"changed_at":1_798_082_951_000_i64,
                "changed_by":"person","seen":true}
        }))
    };
    let project = ProjectId::new();
    page.rows = vec![
        row(ApprovalScope::Project(project), "cli")?,
        row(ApprovalScope::Session(SessionId::new()), "inheritance")?,
    ];
    page.rows[0].session_copies = Some("0 on, 1 off (1 pending)".into());
    page.session_totals = Some((0, 1));
    let read = app.with_state(|s, _| s.manager.approval_read);
    app.push(&mut vec![Update::Approvals(read, Ok(page.clone()))]);
    app.settle();
    let ready = app.cx.capture_screenshot(app.window.into())?;
    page.rows[1].approval.stamp.pending_from = Some(project);
    app.push(&mut vec![Update::Approvals(read, Ok(page.clone()))]);
    app.settle();
    let pending = app.cx.capture_screenshot(app.window.into())?;
    expect(
        ready != pending,
        "a pending copy must change the approval row",
    )?;
    page.rows[1].enabled = true;
    app.push(&mut vec![Update::Approvals(read, Ok(page.clone()))]);
    app.settle();
    let pending_on = app.cx.capture_screenshot(app.window.into())?;
    expect(
        pending != pending_on,
        "a pending row must show if the plugin is on",
    )?;
    page.rows[1].enabled = false;
    capture(app, "several", &page)?;
    page.rows[0].session_copies = Some("1 on, 1 off (1 pending)".into());
    page.session_totals = Some((1, 1));
    let session = SessionId::new();
    let mut new = row(ApprovalScope::Session(session), "cli")?;
    new.enabled = true;
    new.requester = Some("Draft notes".into());
    let stamp = &mut new.approval.stamp;
    stamp.changed_by = Some("session".into());
    stamp.session = Some(session);
    stamp.changed_at = Some(fleet_core::Timestamp(1_798_083_100_000));
    stamp.seen = false;
    page.rows.insert(0, new);
    page.unseen = 1;
    capture(app, "new", &page)?;
    let expected = "Approval for notes in project demo was removed at ";
    let session_note = "Approval for notes in project demo · session \"Draft notes\", ";
    for (index, action) in [(0, ApprovalAction::Seen), (1, ApprovalAction::Disable)] {
        let key = page.rows[index].key.clone();
        let cursor = Some((None, key.scope, "opaque".into()));
        app.with_state(|s, cx| s.read_approvals(cursor.clone(), cx));
        let read = app.with_state(|s, _| s.manager.approval_read);
        let closed = "The list is no longer open, load it again.";
        app.push(&mut vec![Update::Approvals(read, Err(closed.into()))]);
        app.settle();
        let first = Command::ListApprovals(0, None);
        let restarted = app.with_state(|s, _| s.commands.last() == Some(&first));
        expect(restarted, "an expired cursor must load page one")?;
        app.with_state(|s, cx| s.read_approvals(cursor, cx));
        let old = app.with_state(|s, _| s.manager.approval_read);
        app.push(&mut vec![Update::Approvals(old, Ok(page.clone()))]);
        app.settle();
        app.with_state(|s, cx| s.request_approval(key.clone(), action, cx));
        if action == ApprovalAction::Disable {
            expect(app.has_overlay(), "Disable must ask before sending")?;
            let counts = app.with_state(|s, _| s.manager.confirmation(&key));
            let busy = app.with_state(|s, _| s.manager.is_busy());
            let expected = "project demo · Session approvals: 1 on, 1 off (1 pending). \
                            Removal deletes only the pending copies. The other session approvals stay.";
            expect(
                !busy && counts.as_deref() == Some(expected),
                "show the counts and explain which session approvals removal deletes",
            )?;
            capture(app, "confirm", &page)?;
            let changed = EventBody::CatalogChanged(Catalog::Plugins);
            app.push(&mut vec![Update::Event(changed)]);
            app.settle();
            let refresh = app.with_state(|state, _| state.manager.approval_read);
            let next = || Update::Event(EventBody::CatalogChanged(Catalog::Plugins));
            let failed = Update::Approvals(refresh, Err("busy".into()));
            app.push(&mut vec![failed, next()]);
            app.settle();
            let kept = app.with_state(|s, _| s.manager.approval(&key).is_some());
            expect(kept && app.has_overlay(), "failed refresh lost approvals")?;
            let failed = app.with_state(|s, _| s.manager.refresh_note.is_some());
            expect(failed, "explain the failed refresh")?;
            let mut first = page.clone();
            first.rows.remove(index);
            first.next = Some((None, key.scope, "older".into()));
            let read = app.with_state(|s, _| s.manager.approval_read);
            app.push(&mut vec![Update::Approvals(read, Ok(first)), next()]);
            app.settle();
            let staged = app.with_state(|s, _| s.manager.confirmation(&key));
            expect(app.has_overlay() && staged.is_some(), "keep dialog open")?;
            let read = app.with_state(|s, _| s.manager.approval_read);
            app.push(&mut vec![Update::Approvals(read, Ok(page.clone())), next()]);
            app.settle();
            expect(app.has_overlay(), "the same approval must keep its dialog")?;
            let mut changed = page.clone();
            changed.rows[index].session_copies = Some("2 on, 0 off".into());
            let read = app.with_state(|s, _| s.manager.approval_read);
            app.push(&mut vec![Update::Approvals(read, Ok(changed)), next()]);
            app.settle();
            let reason = app.with_state(|s, _| s.manager.approval_note.clone());
            let named = matches!(&reason, Some(Ok(text)) if text.starts_with("Approval for notes in project demo, ")
                && text.ends_with(" UTC: Approval changed. Check it again."));
            expect(named, "explain which approval changed and when")?;
            expect(
                !app.has_overlay() && app.with_state(|state, _| state.manager.after.is_none()),
                "page one must close Disable and replace the older page",
            )?;
            let read = app.with_state(|s, _| s.manager.approval_read);
            app.push(&mut vec![Update::Approvals(read, Ok(page.clone()))]);
            app.settle();
            let kept = app.with_state(|s, _| s.manager.approval_note == reason);
            expect(kept, "keep the reason after a refresh")?;
            app.push(&mut vec![
                Update::Conn(ConnState::Reconnecting { attempt: 1 }),
                Update::Conn(ConnState::Connected(demo_daemon_summary())),
            ]);
            app.settle();
            let kept = app.with_state(|s, _| {
                s.manager.approval_read > read && s.manager.approval_note == reason
            });
            expect(kept, "reconnect requests approvals and keeps the reason")?;
            capture(app, "changed", &page)?;
            let kept = app.with_state(|s, _| s.manager.approval_note == reason);
            expect(kept, "keep the reason after reconnect")?;
            app.with_state(|state, cx| state.request_approval(key.clone(), action, cx));
            let cleared = app.with_state(|s, _| s.manager.approval_note.is_none());
            expect(cleared, "a new action clears the reason")?;
            app.with_state(|s, cx| s.read_approvals(None, cx));
            expect(!app.has_overlay(), "refresh left Disable open")?;
            let read = app.with_state(|s, _| s.manager.approval_read);
            app.push(&mut vec![Update::Approvals(read, Err("busy".into()))]);
            app.settle();
            let failed = app.with_state(|s, _| matches!(&s.manager.approvals, Some(Err(_))));
            expect(failed, "a failed manual refresh leaves the list empty")?;
            app.with_state(|s, cx| s.read_approvals(None, cx));
            let read = app.with_state(|s, _| s.manager.approval_read);
            app.push(&mut vec![Update::Approvals(read, Ok(page.clone()))]);
            app.settle();
            app.with_state(|s, cx| s.request_approval(key.clone(), action, cx));
            app.dismiss_overlay();
            app.with_state(|s, cx| s.edit_approval(key.clone(), action, cx));
        }
        let command = Command::EditApproval(key, action);
        let sent = app.with_state(|s, _| s.commands.last() == Some(&command));
        expect(sent, "action must use the displayed generation")?;
        let message = if action == ApprovalAction::Seen {
            page.rows[0].approval.stamp.seen = true;
            page.unseen = 0;
            "Marked as seen"
        } else {
            page.rows.remove(index);
            "notes: session approvals: 1 on, 1 off. List: fleet plugin approvals. Remove each: fleet session plugins <session> --disable-extension notes"
        };
        app.push(&mut vec![Update::ApprovalEdited(Ok(message.into()))]);
        app.settle();
        let note = match action {
            ApprovalAction::Seen => session_note,
            ApprovalAction::Disable => expected,
        };
        expect(
            app.with_state(|s, _| {
                s.commands.last() == Some(&Command::ListApprovals(0, None))
                    && s.manager.approvals.is_none()
                    && s.manager.disable.is_none()
                    && matches!(&s.manager.approval_note, Some(Ok(text)) if text.starts_with(note))
            }),
            "an edit must read page one again and keep the result",
        )?;
        let read = app.with_state(|s, _| s.manager.approval_read);
        app.push(&mut vec![
            Update::Approvals(read, Ok(page.clone())),
            Update::Approvals(old, Err("old page".into())),
        ]);
        app.settle();
        let visible = app.with_state(|s, _| s.manager.approvals == Some(Ok(page.clone())));
        expect(visible, "the current rows must stay visible")?;
    }
    let note = app.with_state(|s, _| s.manager.approval_note.clone());
    let kept = matches!(note, Some(Ok(text)) if text.contains(" UTC. Session copies at removal: 1 on, 1 off."));
    expect(
        kept,
        "project approval notice shows a UTC time and copy counts",
    )?;
    capture(app, "disabled", &page)?;
    page.session_totals = None;
    page.rows.retain(|row| row.enabled);
    let note = app.with_state(|s, _| s.manager.approval_note.clone());
    app.select_worktree();
    let closed = !app.with_state(|s, _| s.plugins_page_open());
    app.show_plugins_page(None);
    let kept = app.with_state(|s, _| s.manager.approval_note == note);
    expect(closed && note.is_some() && kept, "leaving lost the result")?;
    capture(app, "older", &page)?;
    let key = page.rows[0].key.clone();
    for result in [Ok("Marked as seen".to_owned()), Err("busy".to_owned())] {
        app.with_state(|s, cx| s.edit_approval(key.clone(), ApprovalAction::Seen, cx));
        app.push(&mut vec![Update::ApprovalEdited(result.clone())]);
        app.settle();
        let note = app.with_state(|s, _| s.manager.approval_note.clone());
        let named = match (&note, &result) {
            (Some(Ok(text)), Ok(end)) | (Some(Err(text)), Err(end)) => {
                text.starts_with(session_note) && text.ends_with(&format!(" UTC: {end}"))
            }
            _ => false,
        };
        expect(named, "a result names its row and its time")?;
        capture(app, if result.is_ok() { "seen" } else { "failed" }, &page)?;
    }
    let mut gone = key;
    gone.generation += 1;
    app.with_state(|s, cx| s.edit_approval(gone.clone(), ApprovalAction::Seen, cx));
    let command = Command::EditApproval(gone, ApprovalAction::Seen);
    let sent = app.with_state(|s, _| s.commands.last() == Some(&command));
    app.push(&mut vec![Update::ApprovalEdited(Err("changed".into()))]);
    app.settle();
    let note = app.with_state(|s, _| s.manager.approval_note.clone());
    let named = matches!(note, Some(Err(text)) if text.starts_with("Approval for notes, "));
    expect(
        sent && named,
        "a click on a row that left the list says why",
    )
}
