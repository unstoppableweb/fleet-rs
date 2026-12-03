//! Pixel-level sticky hand-off, reversible message clamping, and no-overflow
//! wheel checks. Uses only GPUI's offscreen renderer; never opens a GUI window.
#![expect(
    clippy::print_stdout,
    reason = "the example reports checks and PNG paths"
)]

use std::cell::Cell;
use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::Arc;

use anyhow::{Result, ensure};
use fleet_core::event::{Item, ToolKind, ToolStatus, TurnOutcome};
use fleet_core::model::SessionState;
use fleet_core::{ItemId, SessionId, TurnId};
use fleet_gui::assets::{self, Assets};
use fleet_gui::bridge::{MAILBOX_CAPACITY, Mailbox};
use fleet_gui::clock::Clock;
use fleet_gui::model::{ExpandDefaults, Model, SessionRow};
use fleet_gui::perf::Perf;
use fleet_gui::state::AppState;
use fleet_gui::theme::{Theme, ThemeMode};
use fleet_gui::transcript::{SessionSlot, sample};
use fleet_gui::views::SessionView;
use gpui::{
    AppContext as _, Entity, HeadlessAppContext, InputEvent as _, ListOffset, MouseButton,
    MouseDownEvent, MouseMoveEvent, MouseUpEvent, ScrollDelta, ScrollEvent, Subscription,
    WindowHandle, point, px, size,
};

struct Page(Entity<SessionView>);

impl gpui::Render for Page {
    fn render(
        &mut self,
        _: &mut gpui::Window,
        _: &mut gpui::Context<'_, Self>,
    ) -> impl gpui::IntoElement {
        use gpui::{ParentElement as _, Styled as _};
        gpui::div()
            .size_full()
            .font_family(fleet_gui::theme::typography::SANS)
            .child(self.0.clone())
    }
}

struct Scene {
    cx: HeadlessAppContext,
    window: WindowHandle<Page>,
    view: Entity<SessionView>,
}

impl Scene {
    fn new(items: Vec<Item>, running: bool) -> Result<Self> {
        let mut cx = HeadlessAppContext::with_platform(
            gpui_platform::current_platform(true).text_system(),
            Arc::new(Assets),
            gpui_platform::current_headless_renderer,
        );
        cx.update(|cx| {
            assets::load_fonts(cx)?;
            cx.set_reduce_motion(true);
            cx.set_global(Theme::resolve(
                ThemeMode::Dark,
                gpui::WindowAppearance::Dark,
            ));
            cx.set_global(Perf::new());
            cx.set_global(Clock::new(cx));
            Ok::<_, anyhow::Error>(())
        })?;
        let id = SessionId::new();
        let state = cx.update(|cx| {
            cx.new(|cx| {
                let mut state = AppState::new(
                    cx,
                    Mailbox::new(MAILBOX_CAPACITY),
                    ExpandDefaults::default(),
                    true,
                );
                let mut session = sample::session(id);
                if running {
                    session.state = SessionState::Running {
                        turn: TurnId::new(),
                    };
                }
                state.model = Model::new(ExpandDefaults::default());
                state
                    .model
                    .upsert_session(SessionRow::from(session.clone()));
                state.session = Some(SessionSlot::with_model(sample::model_in(
                    id,
                    session.state,
                    items,
                    None,
                )));
                state
            })
        });
        let mut view = None;
        let window = cx.open_window(size(px(1000.), px(860.)), |_, cx| {
            let entity = cx.new(|cx| SessionView::new(state.clone(), cx));
            view = Some(entity.clone());
            cx.new(|_| Page(entity))
        })?;
        let mut scene = Self {
            cx,
            window,
            view: view.ok_or_else(|| anyhow::anyhow!("no view"))?,
        };
        for _ in 0..3 {
            scene.draw()?;
        }
        Ok(scene)
    }

    fn draw(&mut self) -> Result<()> {
        self.cx.run_until_parked();
        self.cx.update_window(self.window.into(), |_, window, cx| {
            window.draw(cx).clear(cx);
        })?;
        Ok(())
    }

    fn scroll(&mut self, row: usize, offset: f32) -> Result<()> {
        self.view.update(&mut self.cx, |v, cx| {
            v.list().scroll_to(ListOffset {
                item_ix: row,
                offset_in_item: px(offset),
            });
            cx.notify();
        });
        self.draw()
    }

    fn head_bounds(&self) -> Result<gpui::Bounds<gpui::Pixels>> {
        self.view
            .read_with(&self.cx, |v, _| v.list().bounds_for_item(0))
            .ok_or_else(|| anyhow::anyhow!("head not laid out"))
    }

    fn toggle(&mut self, id: ItemId) -> Result<()> {
        let view = self.view.clone();
        self.cx.update_window(self.window.into(), |_, _, cx| {
            view.update(cx, |v, cx| v.toggle_user_message(id, cx));
        })?;
        self.draw()
    }

    fn shot(&mut self, dir: &Path, name: &str) -> Result<()> {
        let path = dir.join(format!("sticky-{name}.png"));
        self.cx
            .capture_screenshot(self.window.into())?
            .save(&path)?;
        println!("{}", path.display());
        Ok(())
    }

    fn wheel(&mut self, delta: f32) -> Result<()> {
        let bounds = self
            .view
            .read_with(&self.cx, |v, _| v.list().viewport_bounds());
        self.cx.update_window(self.window.into(), |_, window, cx| {
            let position = bounds.center();
            window.dispatch_event(
                MouseMoveEvent {
                    position,
                    ..Default::default()
                }
                .to_platform_input(),
                cx,
            );
            window.dispatch_event(
                ScrollEvent {
                    position,
                    delta: ScrollDelta::Pixels(point(px(0.), px(delta))),
                    ..Default::default()
                }
                .to_platform_input(),
                cx,
            );
        })?;
        self.cx.run_until_parked();
        Ok(())
    }

    fn click(&mut self, position: gpui::Point<gpui::Pixels>) -> Result<()> {
        self.cx.update_window(self.window.into(), |_, window, cx| {
            window.dispatch_event(
                MouseMoveEvent {
                    position,
                    ..Default::default()
                }
                .to_platform_input(),
                cx,
            );
            window.dispatch_event(
                MouseDownEvent {
                    position,
                    button: MouseButton::Left,
                    click_count: 1,
                    ..Default::default()
                }
                .to_platform_input(),
                cx,
            );
            window.dispatch_event(
                MouseUpEvent {
                    position,
                    button: MouseButton::Left,
                    click_count: 1,
                    ..Default::default()
                }
                .to_platform_input(),
                cx,
            );
        })?;
        self.draw()
    }

    fn watch(&mut self) -> (Rc<Cell<usize>>, Subscription) {
        let counter = Rc::new(Cell::new(0));
        let out = Rc::clone(&counter);
        let sub = self
            .cx
            .update(|cx| cx.observe(&self.view, move |_, _| out.set(out.get() + 1)));
        (counter, sub)
    }
}

fn main() -> Result<()> {
    let dir = std::env::args_os().nth(1).map_or_else(
        || PathBuf::from("target/sticky-polish-shots"),
        PathBuf::from,
    );
    std::fs::create_dir_all(&dir)?;
    let mut request_text = String::new();
    for n in 1..=60 {
        writeln!(
            &mut request_text,
            "Request line {n}: keep this message anchored."
        )?;
    }
    let request = sample::user(&request_text);
    let request_id = request.id;
    let mut items = vec![request];
    for _ in 0..2 {
        items.push(sample::tool(
            ToolKind::Read,
            "Read",
            "src/lib.rs",
            ToolStatus::Completed,
            Some("done"),
        ));
    }
    items.push(sample::assistant(
        &"Response text keeps the transcript scrollable.\n\n".repeat(60),
    ));
    items.push(sample::turn_end(TurnOutcome::Completed));
    let mut app = Scene::new(items, false)?;
    app.scroll(0, 0.)?;
    let height = app.head_bounds()?.size.height;
    app.scroll(0, f32::from(height) - 140.)?;
    ensure!(
        app.view
            .read_with(&app.cx, |v, _| v.pinned().is_some_and(|p| p.head == 0)),
        "partly visible long head unpinned"
    );
    app.shot(&dir, "long-bottom-summary")?;
    app.scroll(0, 0.01)?;
    ensure!(
        app.view.read_with(&app.cx, |v, _| v.pinned().is_some()),
        "subpixel scroll lost the pin"
    );
    app.scroll(0, 0.)?;
    ensure!(
        app.view.read_with(&app.cx, |v, _| v.pinned().is_none()),
        "head at top pinned"
    );
    app.shot(&dir, "handoff")?;
    app.draw()?;
    ensure!(
        app.view.read_with(&app.cx, |v, _| v.pinned().is_none()),
        "handoff changed a frame later"
    );

    // Show more preserves the on-screen head even while following the tail.
    app.toggle(request_id)?;
    let expanded_height = app.head_bounds()?.size.height;
    ensure!(expanded_height > height, "Show more did not expand");
    ensure!(
        app.view
            .read_with(&app.cx, |v, _| v.list().logical_scroll_top().offset_in_item)
            == px(0.),
        "expansion moved the head"
    );
    app.scroll(0, f32::from(expanded_height) - 500.)?;
    app.shot(&dir, "expanded-show-less")?;
    // Click the actual Show less control at the bottom of the expanded bubble.
    let bottom = app.head_bounds()?.bottom();
    app.click(point(px(135.), bottom - px(58.)))?;
    let collapsed_height = app.head_bounds()?.size.height;
    ensure!(
        collapsed_height == height,
        "Show less did not re-clamp: {collapsed_height:?} vs {height:?}"
    );
    ensure!(
        app.view
            .read_with(&app.cx, |v, _| v.list().logical_scroll_top())
            == ListOffset::default(),
        "collapse left the head off-screen"
    );
    app.toggle(request_id)?;
    ensure!(
        app.head_bounds()?.size.height == expanded_height,
        "second Show more failed"
    );
    app.scroll(0, 40.)?;
    app.toggle(request_id)?;
    ensure!(
        app.view
            .read_with(&app.cx, |v, _| v.list().logical_scroll_top().offset_in_item)
            == px(40.),
        "collapse lost a surviving anchor"
    );
    app.scroll(1, 0.)?;
    let viewport = app
        .view
        .read_with(&app.cx, |v, _| v.list().viewport_bounds());
    app.click(point(viewport.center().x, viewport.top() + px(20.)))?;
    ensure!(
        app.view
            .read_with(&app.cx, |v, _| v.list().logical_scroll_top())
            == ListOffset::default(),
        "pinned click did not reveal the real head"
    );

    app.wheel(-100_000.)?;
    app.draw()?;
    ensure!(
        !app.view.read_with(&app.cx, |v, _| v.jump_visible()),
        "bottom shows jump"
    );
    app.wheel(100.)?;
    app.draw()?;
    ensure!(
        app.view.read_with(&app.cx, |v, _| v.jump_visible()),
        "overflow wheel-up did not show jump"
    );
    let viewport = app
        .view
        .read_with(&app.cx, |v, _| v.list().viewport_bounds());
    app.click(point(viewport.center().x, viewport.bottom() - px(29.)))?;
    ensure!(
        app.view
            .read_with(&app.cx, |v, _| v.list().is_following_tail()
                && !v.jump_visible()),
        "jump click did not follow the end"
    );

    // A running, one-line head uses the same exact hand-off.
    let mut running = Scene::new(
        vec![
            sample::user("Short request"),
            sample::assistant(&"Working.\n\n".repeat(80)),
        ],
        true,
    )?;
    running.scroll(0, 0.5)?;
    ensure!(
        running
            .view
            .read_with(&running.cx, |v, _| v.pinned().is_some()),
        "running short head lost pin"
    );
    running.scroll(0, 0.)?;
    ensure!(
        running
            .view
            .read_with(&running.cx, |v, _| v.pinned().is_none()),
        "running short head pins at top"
    );

    let mut short = Scene::new(
        vec![sample::user("Hello"), sample::assistant("All done.")],
        false,
    )?;
    ensure!(
        short
            .view
            .read_with(&short.cx, |v, _| v.list().max_offset_for_scrollbar().y)
            == px(0.),
        "short scene overflows"
    );
    let before = short
        .view
        .read_with(&short.cx, |v, _| v.list().logical_scroll_top());
    let (notifies, _watch) = short.watch();
    for _ in 0..3 {
        short.wheel(120.)?;
        ensure!(
            short
                .view
                .read_with(&short.cx, |v, _| v.list().is_following_tail()
                    && !v.jump_visible()),
            "no-overflow wheel lost follow mode or showed jump"
        );
        ensure!(
            short
                .view
                .read_with(&short.cx, |v, _| v.list().logical_scroll_top())
                == before,
            "no-overflow offset changed"
        );
    }
    ensure!(
        notifies.get() == 0,
        "no-overflow wheel notified {} times",
        notifies.get()
    );
    short.draw()?;
    ensure!(
        short.view.read_with(&short.cx, |v, _| v.pinned().is_none()),
        "no-overflow scene pins"
    );
    short.shot(&dir, "no-overflow-after-wheel")?;
    println!(
        "sticky polish: all pixel, click, clamp and no-overflow checks passed; wheel notifies = {}",
        notifies.get()
    );
    Ok(())
}
