//! The sidebar's search, Filter menu and sticky parent rows, through the
//! real views, in both themes: at rest, the menu open on Status, a fuzzy
//! result that keeps its ancestors, and the pinned parents mid-scroll with
//! and without a filter. Between the shots it checks, through real input:
//! letters typed in the field stay in the field, the keyboard opens and
//! works the Filter menu, the wheel scrolls over the pinned rows, a click on
//! a pinned row selects it, and nothing drops on the pinned rows.

use std::path::{Path, PathBuf};

use anyhow::Result;
use gpui::{Focusable as _, point, px};
use smallvec::SmallVec;

use super::origin::point_at;
use super::{HeadlessApp, SHOT_SESSIONS, expect};
use crate::model::nav_filter::{Pinned, sticky_stack};
use crate::model::{NavFilter, NodeKey, StateKind};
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
/// A pointer x inside the sidebar's rows.
const ROW_X: f32 = 120.0;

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

    /// The list's real scroll offset and the rows pinned at it.
    fn nav_pinned(&mut self) -> (f32, SmallVec<[Pinned; 4]>) {
        let window = self.window;
        let top = window
            .update(&mut self.cx, |ws, _, cx| ws.sidebar_scroll_top(cx))
            .unwrap_or(0.0);
        let stack = self.with_state(|s, _| {
            let m = &s.model;
            sticky_stack(m.rows(), m.row_parents(), top, ROW_HEIGHT, 4)
        });
        (top, stack)
    }

    pub(super) fn filter(&mut self, f: impl FnOnce(&mut NavFilter)) {
        self.with_state(|s, cx| {
            s.model.update_nav_filter(f);
            cx.notify();
        });
    }

    fn selection(&mut self) -> Option<NodeKey> {
        self.with_state(|s, _| s.model.selection())
    }

    /// Scrolls the list down by `SCROLL` with the wheel and checks that the
    /// list really moved there and that parents are pinned.
    fn scroll_sidebar(&mut self, what: &str) -> Result<SmallVec<[Pinned; 4]>> {
        self.wheel(point(px(ROW_X), px(SIDEBAR_LIST_TOP + 200.0)), -SCROLL);
        self.settle();
        let (top, stack) = self.nav_pinned();
        expect(
            (top - SCROLL).abs() < 1.0,
            &format!("{what}: the wheel scrolled the list"),
        )?;
        expect(stack.len() >= 2, &format!("{what}: parents pin at the top"))?;
        Ok(stack)
    }

    /// The pinned rows take the pointer and the wheel scrolls under them;
    /// nothing drops on them.
    fn check_pinned_input(&mut self, stack: &[Pinned], what: &str) -> Result<()> {
        let covered = point(px(ROW_X), px(SIDEBAR_LIST_TOP + ROW_HEIGHT / 2.0));
        let session = self.with_state(|s, _| {
            s.model
                .rows()
                .iter()
                .map(|r| r.key)
                .find(|k| matches!(k, NodeKey::Session(_)))
        });
        if let Some(key) = session {
            let window = self.window;
            let target = window
                .update(&mut self.cx, |ws, _, cx| {
                    ws.sidebar_drop_target(key, covered, cx)
                })
                .ok()
                .flatten();
            expect(
                target.is_none(),
                &format!("{what}: no drop on a pinned row"),
            )?;
        }
        let (before, _) = self.nav_pinned();
        self.wheel(covered, -ROW_HEIGHT);
        self.settle();
        let (after, _) = self.nav_pinned();
        expect(
            after > before,
            &format!("{what}: the wheel scrolls over pinned rows"),
        )?;
        self.wheel(covered, ROW_HEIGHT);
        self.settle();
        let first = self.with_state(|s, _| s.model.rows().get(stack[0].ix).map(|r| r.key));
        self.click_at(ROW_X, SIDEBAR_LIST_TOP + ROW_HEIGHT / 2.0);
        expect(
            first.is_some() && self.selection() == first,
            &format!("{what}: a click on a pinned row selects it"),
        )
    }

    /// The keyboard path to the Filter menu: Tab from the field, Enter on
    /// the button, Down and Enter into a filter, Enter on a value, Escape
    /// twice.
    fn check_filter_keyboard(&mut self) -> Result<()> {
        self.search("");
        let before = self.selection();
        self.press("j")?;
        expect(
            self.selection() == before,
            "a letter typed in the field moves no row",
        )?;
        self.search("");
        self.press("tab enter")?;
        expect(self.has_overlay(), "Tab then Enter opens the Filter menu")?;
        self.press("down enter enter")?;
        let on = self.with_state(|s, _| s.model.nav_filter().projects.len());
        expect(on == 1, "Down, Enter, Enter turns on the first project")?;
        self.press("escape escape")?;
        expect(!self.has_overlay(), "Escape twice closes the Filter menu")?;
        self.press("enter")?;
        expect(
            self.has_overlay(),
            "Escape gives the Filter button the keyboard back",
        )?;
        self.press("escape")?;
        self.filter(NavFilter::clear_filters);
        Ok(())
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
        app.check_filter_keyboard()?;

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
        expect(
            app.with_state(|s, _| {
                s.model
                    .rows()
                    .iter()
                    .all(|r| s.model.nav_hits(r.key).is_none())
            }),
            "no bold is left once the query is cleared",
        )?;
        app.with_state(|s, cx| {
            s.model.expand_all();
            cx.notify();
        });
        let stack = app.scroll_sidebar("no filter")?;
        shot(&mut app, dir, &format!("nav-sticky-{appearance}"), &mut out)?;
        app.check_pinned_input(&stack, "no filter")?;

        app.filter(|f| f.states = vec![StateKind::Running]);
        let stack = app.scroll_sidebar("filtered")?;
        shot(
            &mut app,
            dir,
            &format!("nav-sticky-filtered-{appearance}"),
            &mut out,
        )?;
        app.check_pinned_input(&stack, "filtered")?;
    }
    Ok(out)
}
