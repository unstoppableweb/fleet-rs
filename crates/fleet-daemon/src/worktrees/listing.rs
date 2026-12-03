//! Paged listing: rows from the store, status joined from the cache.
//!
//! Per-project listings use the store's ordered keyset cursor as is. The
//! all-projects listing walks projects in user order, then each project's
//! worktrees in user order, with a composite cursor carrying both positions.
//! It never materializes all worktree ids to locate a cursor.

use std::fmt::Write as _;
use std::str::FromStr as _;

use fleet_core::ProjectId;
use fleet_core::model::Worktree;
use fleet_protocol::page::{Page as WirePage, PageRequest};
use fleet_protocol::response::{DiffProvenance, WorktreeEntry};
use fleet_store::{Cursor, MAX_PAGE_LIMIT, Page, projects, worktrees};

use super::Inner;
use super::index::Entry;
use crate::error::{ServiceError, ServiceResult};

fn hex(bytes: &[u8; 16]) -> String {
    bytes.iter().fold(String::with_capacity(32), |mut s, b| {
        let _ = write!(s, "{b:02x}");
        s
    })
}

fn diff_provenance(entry: &Entry) -> Option<Box<DiffProvenance>> {
    let cache = entry
        .status
        .as_ref()
        .and_then(|status| status.diff.as_ref())
        .and(entry.diff_cache.committed.as_ref());
    let resolved_base = entry.diff_base.as_ref();
    let cached_base = cache.and_then(|cache| cache.base.as_ref());
    let cached_head = cache
        .map(|cache| &cache.head)
        .filter(|head| !head.is_empty());
    (resolved_base.is_some() || cached_base.is_some() || cached_head.is_some()).then(|| {
        Box::new(DiffProvenance {
            resolved_base_oid: resolved_base.map(|base| base.oid.clone()),
            cached_base_oid: cached_base.map(|base| base.oid.clone()),
            cached_head: cached_head.cloned(),
        })
    })
}

struct AllCursor {
    project_id: ProjectId,
    project_order: Cursor,
    worktree_order: Cursor,
}

fn parse_all_cursor(token: &str) -> ServiceResult<AllCursor> {
    let malformed = || ServiceError::invalid("malformed page cursor");
    let (prefix, worktree_order) = token.rsplit_once('.').ok_or_else(malformed)?;
    let (project_order, project_text) = prefix.rsplit_once('.').ok_or_else(malformed)?;
    let project_id = ProjectId::from_str(project_text).map_err(|_| malformed())?;
    if !valid_order_cursor(project_order)
        || !valid_order_cursor(worktree_order)
        || !project_order.ends_with(&format!(":{}", hex(project_id.as_bytes())))
    {
        return Err(malformed());
    }
    Ok(AllCursor {
        project_id,
        project_order: Cursor::from_token(project_order),
        worktree_order: Cursor::from_token(worktree_order),
    })
}

fn valid_order_cursor(token: &str) -> bool {
    let Some((key, id)) = token.split_once(':') else {
        return false;
    };
    key.parse::<i64>().is_ok()
        && id.len() == 32
        && id
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

/// `project_order` is the project's position token: its current one while
/// scanning, the one carried in from the previous cursor while resuming.
fn all_cursor(project_order: &str, project: ProjectId, worktree: &Worktree) -> String {
    format!(
        "{project_order}.{project}.{}",
        worktrees::cursor_of(worktree).as_str()
    )
}

type Rows = (Vec<Worktree>, Option<String>);

impl Inner {
    pub(super) async fn list(
        &self,
        project: Option<ProjectId>,
        page: PageRequest,
        pinned: bool,
    ) -> ServiceResult<WirePage<WorktreeEntry>> {
        let limit = page.effective_limit().min(MAX_PAGE_LIMIT);
        let (rows, next) = if let Some(project) = project {
            self.list_project(project, page.after.as_deref(), limit, pinned)
                .await?
        } else {
            self.list_all(page.after.as_deref(), limit, pinned).await?
        };
        let items = {
            let st = self.state.read();
            rows.into_iter()
                .map(|worktree| {
                    let pull_request = self.deps.github.pull_request(worktree.id);
                    let entry = st.get(worktree.id);
                    WorktreeEntry {
                        worktree,
                        status: entry.and_then(|entry| entry.status.clone()),
                        diff_provenance: entry.and_then(diff_provenance),
                        pull_request,
                    }
                })
                .collect()
        };
        Ok(WirePage { items, next })
    }

    async fn list_project(
        &self,
        project: ProjectId,
        after: Option<&str>,
        limit: u32,
        pinned: bool,
    ) -> ServiceResult<Rows> {
        let after = after.map(Cursor::from_token);
        let paged = self
            .deps
            .store
            .read(move |conn| {
                worktrees::list_by_project(conn, project, &Page { after, limit }, pinned)
            })
            .await
            .map_err(super::map_store_page)?;
        Ok((paged.rows, paged.next.map(|c| c.as_str().to_owned())))
    }

    /// Projects in user order, each project's worktrees in user order. Pages
    /// the project and worktree indexes directly; it never materializes all
    /// worktree ids to locate a cursor. With `pinned`, each project's query
    /// reads only its pinned rows (`worktrees_pinned`).
    async fn list_all(&self, after: Option<&str>, limit: u32, pinned: bool) -> ServiceResult<Rows> {
        let after = after.map(parse_all_cursor).transpose()?;
        let rows = self
            .deps
            .store
            .read(move |conn| {
                let want = limit as usize;
                let mut rows: Vec<Worktree> = Vec::with_capacity(want);
                let mut next = None;
                let mut more = false;

                let mut project_after = None;
                if let Some(cursor) = after {
                    if projects::get(conn, cursor.project_id)?.is_some() {
                        let page = worktrees::list_by_project(
                            conn,
                            cursor.project_id,
                            &Page {
                                after: Some(cursor.worktree_order),
                                limit,
                            },
                            pinned,
                        )?;
                        // Rows of the resumed project keep the position the
                        // listing reached it at, not the one it moved to.
                        for row in page.rows {
                            next = Some(all_cursor(
                                cursor.project_order.as_str(),
                                cursor.project_id,
                                &row,
                            ));
                            rows.push(row);
                        }
                        more = page.next.is_some();
                    }
                    // Resume after the project's position when the page was
                    // cut, not its current one: a project moved since then
                    // must not make the listing skip the ones it passed (it
                    // may come again at its new place instead).
                    project_after = Some(cursor.project_order);
                }

                while !more {
                    let page = projects::list(
                        conn,
                        &Page {
                            after: project_after.take(),
                            limit: MAX_PAGE_LIMIT,
                        },
                    )?;
                    if page.rows.is_empty() {
                        break;
                    }
                    let mut scanned_through = None;
                    for project in page.rows {
                        scanned_through = Some(projects::cursor_of(&project));
                        if rows.len() == want {
                            let probe = worktrees::list_by_project(
                                conn,
                                project.id,
                                &Page {
                                    after: None,
                                    limit: 1,
                                },
                                pinned,
                            )?;
                            if !probe.rows.is_empty() {
                                more = true;
                                break;
                            }
                            continue;
                        }
                        let remaining = u32::try_from(want - rows.len()).unwrap_or(limit);
                        let worktrees_page = worktrees::list_by_project(
                            conn,
                            project.id,
                            &Page {
                                after: None,
                                limit: remaining,
                            },
                            pinned,
                        )?;
                        for row in worktrees_page.rows {
                            next = Some(all_cursor(
                                projects::cursor_of(&project).as_str(),
                                project.id,
                                &row,
                            ));
                            rows.push(row);
                        }
                        if worktrees_page.next.is_some() {
                            more = true;
                            break;
                        }
                    }
                    if more || page.next.is_none() {
                        break;
                    }
                    project_after = scanned_through;
                }
                Ok((rows, more.then_some(next).flatten()))
            })
            .await
            .map_err(super::map_store_page)?;
        Ok(rows)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn composite_cursor_parses_order_tokens_and_rejects_malformed_parts() {
        let project = ProjectId::new();
        let project_order = format!("17:{}", hex(project.as_bytes()));
        let worktree_order = format!("29:{}", "01".repeat(16));
        let token = format!("{project_order}.{project}.{worktree_order}");

        let parsed = match parse_all_cursor(&token) {
            Ok(parsed) => parsed,
            Err(error) => panic!("valid composite cursor was rejected: {error}"),
        };
        assert_eq!(parsed.project_id, project);
        assert_eq!(parsed.project_order.as_str(), project_order);
        assert_eq!(parsed.worktree_order.as_str(), worktree_order);

        for malformed in [
            "bad",
            "17:00000000000000000000000000000000.not-a-project.29:00000000000000000000000000000000",
            "17:00000000000000000000000000000000.project.29:xyz",
            "17:00000000000000000000000000000000.project.not-an-order",
        ] {
            assert!(parse_all_cursor(malformed).is_err(), "cursor: {malformed}");
        }
    }
}
