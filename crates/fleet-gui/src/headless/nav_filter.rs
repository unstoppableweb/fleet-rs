//! The sidebar's search, Filter menu and sticky parent rows, through the
//! real views, in both themes: at rest, the menu open on Status, a fuzzy
//! result that keeps its ancestors, and the pinned parents mid-scroll with
//! and without a filter.

use std::path::{Path, PathBuf};

use anyhow::Result;
use gpui::{Focusable as _, point, px};

use super::origin::point_at;
use super::{HeadlessApp, SHOT_SESSIONS, expect};
use crate::model::nav_filter::sticky_stack;
use crate::model::{NavFilter, StateKind};
use crate::state::OverlayRequest;
use crate::theme::ThemeMode;
use crate::ui::{MENU_PADDING, MENU_ROW_HEIGHT, ROW_HEIGHT};
use crate::views::SIDEBAR_LIST_TOP;

/// Where the Filter menu opens in the captures.
const MENU_AT: (f32, f32) = (64.0, SIDEBAR_LIST_TOP);
/// How far the list is scrolled for the sticky captures.
const SCROLL: f32 = 520.0;
/// A query that matches a demo title ("Refactor ...") out of order of words.
const QUERY: &str = "rfctr";

impl HeadlessApp {
    /// Types `text` into the sidebar's search field and focuses it.
    fn search(&mut self, text: &str) {
        let window = self.window;
        let text = text.to_owned();
        window
            .update(&mut self.cx, |ws, window, cx| {
                let input = ws.sidebar_search(cx);
                input.update(cx, |i, cx| i.set_text(&text, cx));
                window.focus(&input.focus_handle(cx), cx);
            })
            .ok();
        self.settle();
    }

    /// Whether the sticky stack pins at least `n` rows at `scroll`.
    fn pins_at_least(&mut self, n: usize) -> bool {
        self.with_state(|s, _| {
            let m = &s.model;
            sticky_stack(m.rows(), m.row_parents(), SCROLL, ROW_HEIGHT, 4).len() >= n
        })
    }

    fn filter(&mut self, f: impl FnOnce(&mut NavFilter)) {
        self.with_state(|s, cx| {
            s.model.update_nav_filter(f);
            cx.notify();
        });
    }

    fn scroll_sidebar(&mut self) {
        self.wheel(point(px(120.0), px(SIDEBAR_LIST_TOP + 200.0)), -SCROLL);
        self.settle();
    }
}

fn shot(app: &mut HeadlessApp, dir: &Path, name: &str, out: &mut Vec<PathBuf>) -> Result<()> {
    let path = dir.join(format!("{name}.png"));
    app.screenshot(&path)?;
    out.push(path);
    Ok(())
}

/// Renders `nav-{at-rest,filter-menu,filtered,sticky,sticky-filtered}-
/// {dark,light}.png` and checks what they show.
///
/// # Errors
/// Returns renderer, assertion or screenshot write failures.
pub fn render_nav_filter_shots(dir: &Path) -> Result<Vec<PathBuf>> {
    std::fs::create_dir_all(dir)?;
    let mut out = Vec::new();
    for (appearance, theme) in [("dark", ThemeMode::Dark), ("light", ThemeMode::Light)] {
        let mut app = HeadlessApp::demo(SHOT_SESSIONS, theme)?;
        app.select_worktree();
        shot(
            &mut app,
            dir,
            &format!("nav-at-rest-{appearance}"),
            &mut out,
        )?;

        app.filter(|f| f.states = vec![StateKind::Running, StateKind::AwaitingApproval]);
        expect(
            app.with_state(|s, _| s.model.nav_counts().is_some_and(|(m, n)| m > 0 && m < n)),
            "the field counts the sessions the filter keeps",
        )?;
        let at = point(px(MENU_AT.0), px(MENU_AT.1));
        app.open_overlay(OverlayRequest::NavFilter { at });
        point_at(
            &mut app,
            MENU_AT.0 + 60.0,
            MENU_AT.1 + MENU_PADDING + 1.5 * MENU_ROW_HEIGHT,
        );
        app.settle();
        shot(
            &mut app,
            dir,
            &format!("nav-filter-menu-{appearance}"),
            &mut out,
        )?;
        app.dismiss_overlay();
        app.filter(NavFilter::clear_filters);

        app.search(QUERY);
        let (shape, bold) = app.with_state(|s, _| {
            let m = &s.model;
            let rows = m.rows();
            // Every row matches, or has a kept row under it (an ancestor).
            let shape = !rows.is_empty()
                && rows.iter().enumerate().all(|(i, r)| {
                    m.nav_hits(r.key).is_some()
                        || rows.get(i + 1).is_some_and(|n| n.depth > r.depth)
                });
            (shape, rows.iter().any(|r| m.nav_hits(r.key).is_some()))
        });
        expect(shape, "a result keeps only matches and their ancestors")?;
        expect(bold, "matched characters are recorded for bold")?;
        shot(
            &mut app,
            dir,
            &format!("nav-filtered-{appearance}"),
            &mut out,
        )?;

        app.search("");
        app.with_state(|s, cx| {
            s.model.expand_all();
            cx.notify();
        });
        app.scroll_sidebar();
        expect(app.pins_at_least(2), "parents pin at the top, no filter")?;
        shot(&mut app, dir, &format!("nav-sticky-{appearance}"), &mut out)?;

        app.filter(|f| f.states = vec![StateKind::Running]);
        app.scroll_sidebar();
        expect(app.pins_at_least(2), "parents pin at the top, filtered")?;
        shot(
            &mut app,
            dir,
            &format!("nav-sticky-filtered-{appearance}"),
            &mut out,
        )?;
    }
    Ok(out)
}
