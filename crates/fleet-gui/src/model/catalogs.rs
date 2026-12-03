//! What a batch of `catalog_changed` events makes the open pages read again.
//! Pure Rust: no GPUI.
//!
//! The daemon announces a catalog change (the plugin catalog, a project's
//! default plugins, the endpoint profiles, Claude's setting sources, the
//! agent limits, the harnesses' models, the Canopy account) as an invalidation, whoever made it. A page loads its
//! data when it opens and keeps nothing it does not show, so the rule is: a
//! page that is open and shows the catalog reads it again, once per drained
//! batch however many events the batch holds; a page that is closed does
//! nothing (no request, no notify, no frame).
//!
//! The harness list is the exception: it is not a page's data but the app's
//! (the pickers and the composer's model controls read it), so a change to it
//! is always read again. So is the Canopy account (fleetd's memory, never the
//! network): a committed account change toasts whatever page is open. It changes only when a harness reports a different
//! model list, a handful of times in a daemon's life. What the daemon does
//! with interrupted sessions at its next start (`on_restart`) is the app's
//! too: the sidebar shows the Interrupted Sessions row only in manual mode.

use fleet_core::ProjectId;
use fleet_protocol::Catalog;

use super::PluginTarget;

/// Which pages that show a catalog are open.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Showing {
    /// The plugin manager page, or Settings > Plugins: the catalog and where
    /// its plugins are used.
    pub manager: bool,
    /// The plugins panel and what it edits (it lists the catalog too).
    pub panel: Option<PluginTarget>,
    /// Settings > Account proxy: the endpoint profiles.
    pub endpoints: bool,
    /// Settings > Harnesses: Claude's setting sources.
    pub setting_sources: bool,
    /// Settings > Limits: the agent limits.
    pub limits: bool,
    /// Settings > Canopy: the Canopy account.
    pub canopy: bool,
    /// The managed MCP servers: Settings > MCP servers, or the panel on a
    /// daemon that toggles them.
    pub mcp_servers: bool,
}

/// What to read again. Each is one request, made at most once per batch.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Refetch {
    /// `list_plugins`.
    pub plugins: bool,
    /// `list_plugin_usage`.
    pub usage: bool,
    /// `get_project_plugins` of the project the panel edits.
    pub project_plugins: Option<ProjectId>,
    /// `list_endpoints`.
    pub endpoints: bool,
    /// `get_claude_setting_sources`.
    pub setting_sources: bool,
    /// `get_limits`.
    pub limits: bool,
    /// `list_harnesses`.
    pub harnesses: bool,
    /// `list_mcp_servers`.
    pub mcp_servers: bool,
    /// `get_on_restart`.
    pub on_restart: bool,
    /// `get_canopy_account` (fleetd's memory; never the network refresh).
    pub canopy: bool,
    /// `get_usage_resume`.
    pub usage_resume: bool,
    /// `list_scheduled_sends` (the open ones; events keep them current, so
    /// only a re-listed view reads them again).
    pub scheduled: bool,
}

impl Refetch {
    /// Takes one changed catalog into account.
    pub fn note(&mut self, catalog: Catalog, showing: &Showing) {
        match catalog {
            Catalog::Plugins => {
                // Settings > MCP servers lists the plugins' servers too.
                self.plugins |= showing.manager || showing.panel.is_some() || showing.mcp_servers;
                self.usage |= showing.manager;
            }
            Catalog::ProjectPlugins { project } => {
                if showing.panel == Some(PluginTarget::Project(project)) {
                    self.project_plugins = Some(project);
                }
                // The manager counts the projects whose defaults use a plugin.
                self.usage |= showing.manager;
            }
            Catalog::Endpoints => self.endpoints |= showing.endpoints,
            Catalog::ClaudeSettingSources => self.setting_sources |= showing.setting_sources,
            Catalog::Limits => self.limits |= showing.limits,
            Catalog::Harnesses => self.harnesses = true,
            Catalog::McpServers => self.mcp_servers |= showing.mcp_servers,
            Catalog::OnRestart => self.on_restart = true,
            Catalog::UsageResume => self.usage_resume = true,
            // The app's too: an account change toasts on any page. Rare, and
            // a read of fleetd's memory only.
            Catalog::Canopy => self.canopy = true,
            // Remote Control has no app page yet (Phase 07), and a catalog
            // newer than this app is not one it shows.
            Catalog::RemoteControl | Catalog::Unknown => {}
        }
    }

    /// Takes into account a change to what the manager's "used by" counts:
    /// a session's plugin selection, a session starting or ending (live
    /// sessions are counted apart), or a project or worktree going away
    /// (with its defaults, or its sessions).
    pub fn note_usage_changed(&mut self, showing: &Showing) {
        self.usage |= showing.manager;
    }

    /// Everything shown may be stale: the view was re-listed (a lagged or
    /// expired subscription, a new connection, a full mailbox) and catalog
    /// changes may have been lost in the gap. Every open list is read again,
    /// and the harness list.
    pub fn note_all(&mut self, showing: &Showing) {
        self.plugins |= showing.manager || showing.panel.is_some() || showing.mcp_servers;
        self.mcp_servers |= showing.mcp_servers;
        self.usage |= showing.manager;
        if let Some(PluginTarget::Project(project)) = showing.panel {
            self.project_plugins = Some(project);
        }
        self.endpoints |= showing.endpoints;
        self.setting_sources |= showing.setting_sources;
        self.limits |= showing.limits;
        self.canopy = true;
        self.harnesses = true;
        self.on_restart = true;
        self.usage_resume = true;
        self.scheduled = true;
    }

    /// Whether nothing is to be read.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        *self == Self::default()
    }
}

#[cfg(test)]
mod tests {
    use fleet_core::SessionId;

    use super::*;

    fn plan(catalogs: &[Catalog], showing: Showing) -> Refetch {
        let mut refetch = Refetch::default();
        for catalog in catalogs {
            refetch.note(*catalog, &showing);
        }
        refetch
    }

    const EVERY_PAGE_CATALOG: [Catalog; 5] = [
        Catalog::Plugins,
        Catalog::Endpoints,
        Catalog::ClaudeSettingSources,
        Catalog::Limits,
        Catalog::McpServers,
    ];

    #[test]
    fn with_every_page_closed_nothing_is_read_but_the_harnesses() {
        let project = ProjectId::new();
        let mut all = EVERY_PAGE_CATALOG.to_vec();
        all.push(Catalog::ProjectPlugins { project });
        all.push(Catalog::Unknown);
        let closed = Showing::default();
        assert!(plan(&all, closed).is_empty());
        let mut refetch = Refetch::default();
        refetch.note_usage_changed(&closed);
        assert!(refetch.is_empty());
        // The harness list is the app's, not a page's; so is what the
        // daemon does with interrupted sessions (the sidebar's row).
        assert_eq!(
            plan(&[Catalog::Harnesses], closed),
            Refetch {
                harnesses: true,
                ..Refetch::default()
            }
        );
        assert_eq!(
            plan(&[Catalog::OnRestart; 3], closed),
            Refetch {
                on_restart: true,
                ..Refetch::default()
            }
        );
    }

    #[test]
    fn a_burst_is_one_read_per_open_list() {
        let burst = vec![Catalog::Plugins; 50];
        let manager = Showing {
            manager: true,
            ..Showing::default()
        };
        assert_eq!(
            plan(&burst, manager),
            Refetch {
                plugins: true,
                usage: true,
                ..Refetch::default()
            }
        );
    }

    #[test]
    fn each_open_page_reads_what_it_shows() {
        let endpoints = Showing {
            endpoints: true,
            ..Showing::default()
        };
        assert_eq!(
            plan(&EVERY_PAGE_CATALOG, endpoints),
            Refetch {
                endpoints: true,
                ..Refetch::default()
            }
        );
        let sources = Showing {
            setting_sources: true,
            ..Showing::default()
        };
        assert_eq!(
            plan(&EVERY_PAGE_CATALOG, sources),
            Refetch {
                setting_sources: true,
                ..Refetch::default()
            }
        );
        let limits = Showing {
            limits: true,
            ..Showing::default()
        };
        assert_eq!(
            plan(&EVERY_PAGE_CATALOG, limits),
            Refetch {
                limits: true,
                ..Refetch::default()
            }
        );
        let session_panel = Showing {
            panel: Some(PluginTarget::Session(SessionId::new())),
            ..Showing::default()
        };
        assert_eq!(
            plan(&EVERY_PAGE_CATALOG, session_panel),
            Refetch {
                plugins: true,
                ..Refetch::default()
            }
        );
    }

    #[test]
    fn a_projects_defaults_are_read_only_by_its_own_panel() {
        let (mine, theirs) = (ProjectId::new(), ProjectId::new());
        let panel = Showing {
            panel: Some(PluginTarget::Project(mine)),
            ..Showing::default()
        };
        assert!(plan(&[Catalog::ProjectPlugins { project: theirs }], panel).is_empty());
        assert_eq!(
            plan(&[Catalog::ProjectPlugins { project: mine }], panel),
            Refetch {
                project_plugins: Some(mine),
                ..Refetch::default()
            }
        );
        // The manager's usage counts every project's defaults.
        let manager = Showing {
            manager: true,
            ..Showing::default()
        };
        assert_eq!(
            plan(&[Catalog::ProjectPlugins { project: theirs }], manager),
            Refetch {
                usage: true,
                ..Refetch::default()
            }
        );
        let mut refetch = Refetch::default();
        refetch.note_usage_changed(&manager);
        assert!(refetch.usage);
    }

    #[test]
    fn after_a_relist_every_open_list_is_read_again() {
        let project = ProjectId::new();
        let mut refetch = Refetch::default();
        refetch.note_all(&Showing::default());
        assert_eq!(
            refetch,
            Refetch {
                harnesses: true,
                on_restart: true,
                canopy: true,
                usage_resume: true,
                scheduled: true,
                ..Refetch::default()
            },
            "nothing open: only the app's own lists"
        );
        let mut refetch = Refetch::default();
        refetch.note_all(&Showing {
            manager: true,
            panel: Some(PluginTarget::Project(project)),
            endpoints: true,
            setting_sources: true,
            limits: true,
            canopy: true,
            mcp_servers: true,
        });
        assert_eq!(
            refetch,
            Refetch {
                plugins: true,
                usage: true,
                project_plugins: Some(project),
                endpoints: true,
                setting_sources: true,
                limits: true,
                harnesses: true,
                mcp_servers: true,
                on_restart: true,
                canopy: true,
                usage_resume: true,
                scheduled: true,
            }
        );
    }

    #[test]
    fn managed_servers_are_read_again_only_where_shown() {
        let mcp = Showing {
            mcp_servers: true,
            ..Showing::default()
        };
        assert_eq!(
            plan(&[Catalog::McpServers, Catalog::McpServers], mcp),
            Refetch {
                mcp_servers: true,
                ..Refetch::default()
            }
        );
        assert_eq!(
            plan(&[Catalog::Plugins], mcp),
            Refetch {
                plugins: true,
                ..Refetch::default()
            },
            "the page lists the plugins' servers"
        );
        assert!(plan(&[Catalog::McpServers], Showing::default()).is_empty());
    }
}
