# Consuming GPUI as a library (fleet-rs research)

Source: `references/zed`, HEAD `e38d4ec9809971403cb21cadaaf4cb4edc26c19d`
("Fix active repository selection after removing remote worktrees (#66299)", 2026-11-02). Paths are relative
to that checkout. Host: macOS arm64, Command Line Tools only (no Xcode, no `metal`).

Legend: **[V]** verified (read in source, or compiled/ran in a scratch crate here); **[I]** inferred (not executed).
Scratch crates `hello_{a..e}` live in the session scratchpad (never in the Zed checkout) and depend on the
checkout via `git = "file://.../references/zed", rev = "<HEAD>"`, which resolves like a GitHub git dependency.

---

## 0. TL;DR

1. **Use a git dependency pinned to a rev.** crates.io `gpui` is stale (0.2.2, 2025-10-22, pre-split);
   `gpui_platform`/`gpui_apple` are not on crates.io; the crates.io `gpui_macos` is an unrelated third-party crate. [V]
2. **Entry point today: `gpui_platform::application().run(|cx| ..)`**, not `Application::new()`. [V] `crates/gpui_platform/src/gpui_platform.rs:16`.
3. **No `metal` compiler? Enable `gpui_platform/runtime_shaders`.** Without it the build fails with
   `xcrun: error: unable to find utility "metal"`; with it, it builds and a window opens. Both [V].
4. **A macOS build needs no `[patch]`, rustflags or toolchain pin.** [V] Zed's `async-task` patch is optional;
   `calloop`/`khronos-egl` patches are Linux-only [I].
5. **`gpui`, `gpui_platform`, `gpui_tokio` and support crates are Apache-2.0; every UI-level Zed crate (`ui`, `theme`,
   `markdown`, `terminal`, `editor`) is GPL-3.0-or-later.** Using them makes fleet-rs GPL. [V] Biggest decision here (section 7).
6. `ui`+`theme`+`gpui_tokio` compile standalone (+25 packages). `markdown` (587 crates) and `terminal` (486) are not viable
   dependencies; build our own on `pulldown-cmark` and `alacritty_terminal`. [V]

---

## 1. Dependency story

### 1.1 Crate layout (GPUI is now split)

| Crate | Role | Source |
|---|---|---|
| `gpui` | core: App/Entity/Window/elements/taffy layout/scene. **No platform code**; cannot open a window alone | `crates/gpui/Cargo.toml:2-3` (v0.2.2) |
| `gpui_platform` | `application()` picks the OS backend | `gpui_platform.rs:16,62-93` |
| `gpui_macos` + `gpui_apple` | AppKit glue; Metal renderer, CoreText text, shaders (shared with iOS) | `crates/gpui_macos/`, `crates/gpui_apple/` |
| `gpui_linux` + `gpui_wgpu` | Wayland/X11; wgpu renderer; cosmic-text | `crates/gpui_linux/Cargo.toml:16-47`, `crates/gpui_wgpu/Cargo.toml:30-50` |
| `gpui_windows` | Win32, DirectWrite, Direct3D11 (HLSL) | `crates/gpui_windows/src/`, `Cargo.toml:46` |
| `gpui_tokio` | Tokio bridge (section 2.7) | `crates/gpui_tokio/src/gpui_tokio.rs` |
| `gpui_shared_string`, `gpui_util`, `gpui_macros`, `scheduler`, `collections`, `sum_tree`, `refineable`, `http_client`, `zlog`, `ztracing` | support (14 internal crates under `gpui`) | closure in 1.5 |

[V] All of the above are Apache-2.0. No `blade`/`macos-blade` exists any more (grep of `Cargo.toml`s is empty).
macOS = Metal via `objc2-metal`; Linux = wgpu; Windows = D3D11.

Features [V]:
- `gpui` (`crates/gpui/Cargo.toml:20-60`): `default = ["font-kit","wayland","x11","windows-manifest"]`; opt-in `profiler`
  (frame/task histograms, hang monitor, `:49`), `inspector` (`:36`), `hot-reload` (`:51`), `leak-detection` (`:39`),
  `screen-capture`, `test-support`, `bench-support`. `profiler` is **not** forwarded by `gpui_platform`; enable it on `gpui` directly.
- `gpui_platform` (`crates/gpui_platform/Cargo.toml:15-27`): `font-kit`, `runtime_shaders`, `wayland`, `x11`, `inspector`,
  `screen-capture`, `test-support`, `bench-support`.
- README (`crates/gpui/README.md:15-33`): macOS needs **`font-kit` or no glyphs are drawn** (placeholder text system);
  Linux needs `wayland` and/or `x11`; Windows needs nothing.

### 1.2 crates.io vs git [V]

Queried the crates.io API on 2026-11-02:
- `gpui` newest = `0.2.2` (2025-10-22); its deps are the old monolith (`cocoa`, `metal`, `core-text`, `gpui_collections`),
  predating this tree's split. The in-tree manifest also says `0.2.2`/`publish = true`, so the version is **not** an API signal.
- `gpui_platform`, `gpui_apple`, `gpui_shared_string`, `gpui_tokio` **do not exist** on crates.io. `gpui_macos` there is
  "A complete macOS design system for GPUI Kit" (third party): do not add it.
- `collections`, `sum_tree`, `refineable`, `http_client` are `publish = false` (`crates/collections/Cargo.toml:5`).
- The README's `gpui_platform = { version = "*" }` (`crates/gpui/README.md:9`) does not resolve. **Git is the only option.**

### 1.3 Exact dependency snippet (copy-paste)

```toml
# Cargo.toml of the fleet-rs GUI crate
[dependencies]
gpui = { git = "https://github.com/zed-industries/zed", rev = "e38d4ec9809971403cb21cadaaf4cb4edc26c19d" }
gpui_platform = { git = "https://github.com/zed-industries/zed", rev = "e38d4ec9809971403cb21cadaaf4cb4edc26c19d", features = ["font-kit", "runtime_shaders"] }
gpui_tokio = { git = "https://github.com/zed-industries/zed", rev = "e38d4ec9809971403cb21cadaaf4cb4edc26c19d" }
tokio = { version = "1", features = ["rt-multi-thread", "time", "sync", "net", "io-util"] }
futures = "0.3"
```

Cross-platform [I; only the single-table macOS form above was compiled]: split `gpui_platform` into
`[target.'cfg(target_os = "macos")'.dependencies]` (`font-kit`, `runtime_shaders`) and
`[target.'cfg(any(target_os = "linux", target_os = "freebsd"))'.dependencies]` (`wayland`, `x11`); Windows needs no features.

Measured with this snippet (rustc 1.99.0, M-series) [V]:
- `hello_a`: `cargo check` cold 54 s (incl. git fetch); debug build +26 s; `--release` 35 s; 585 packages; release binary 8.7 MB (debug 42 MB).
- `hello_c` (same, **without** `runtime_shaders`) fails in `gpui_apple`'s build script:
  `metal shader compilation failed: xcrun: error: unable to find utility "metal"`.
- Ran the hello-world binary 6 s: no panic, `open_window(..).unwrap()` ok. `open_window` ~100-115 ms warm (366 ms first run), including
  the runtime Metal compile (not isolated).

### 1.4 `[patch]` and workspace-level settings

Zed root `Cargo.toml:1036-1055` `[patch.crates-io]`:

| Patch | Used by | Needed here? |
|---|---|---|
| `async-task` -> zed-industries fork `015845a1...` (`:1043`) | `gpui`, `scheduler` (`crates/gpui/Cargo.toml:65`) | **Not to compile**: `hello_b` (no patch) `cargo check`ed [V]. Fork's behavioural delta unknown [I]; replicate for parity. |
| `calloop` fork (`:1045`), `khronos-egl` fork (`:1053`) | `gpui_linux` (`:80`), wgpu GLES | Linux only [I] |
| `cpal`, `notify`, `livekit`, `windows-capture`, `crash-context`, `async-process`, `tree-sitter-language` | audio/collab/editor | No |

Suggested fleet-rs root manifest (harmless on macOS):

```toml
[patch.crates-io]
async-task = { git = "https://github.com/zed-industries/async-task.git", rev = "015845a19fc31752c02367567d3b8900a406f9da" }
# Linux builds later:
# calloop = { git = "https://github.com/zed-industries/calloop", rev = "3759371fee14c40066d64777e2a36b6ffcc22590" }
# khronos-egl = { git = "https://github.com/zed-industries/khronos-egl", rev = "42214b36347b108fd9630ca6254b96dde59e04fe" }
```

Other [V]: git deps declared in Zed's workspace manifest (`font-kit` fork `:634`, `wgpu` `:1006`, `oo7`, `scap` `:891`, `reqwest` `:868`)
are followed automatically by Cargo. Zed's `.cargo/config.toml` sets `--cfg tokio_unstable`, `-C symbol-mangling-version=v0` and
`MACOSX_DEPLOYMENT_TARGET=12.0`: **none required**. `rust-toolchain.toml` pins 1.98.1; running `rustc` inside `references/zed`
made rustup auto-install it (checkout unmodified, `git status` clean). We built on 1.99.0. Edition 2024 and `cfg_select!`
(`gpui_platform.rs:63`) mean a recent stable is required. A consumer does not inherit Zed's `Cargo.lock` (resolves fresh); commit
our own and bump the rev deliberately [I].

### 1.5 Dependency weight [V]

Transitive path-dep closure parsed from workspace manifests, plus `cargo tree -e normal,build` (host target):

| Set | Zed-internal crates | Unique crates in tree | Licenses |
|---|---|---|---|
| `gpui` | 14 | - | all Apache-2.0 |
| `gpui`+`gpui_platform` | 22 (other-OS backends cfg-gated) | 313 | all Apache-2.0 |
| + `ui`,`theme`,`gpui_tokio` | +7 (`ui`,`ui_macros`,`theme`,`syntax_theme`,`component`,`icons`,`menu`) | 338 | added 7 are GPL |
| `markdown` | 59 | **587** | 37 GPL |
| `terminal` | 45 | **486** | 26 GPL |
| `terminal_view` / `editor` | 103 / 102 | - | 74 / 73 GPL |

### 1.6 `runtime_shaders` mechanics [V]

- Chain: `gpui_platform/runtime_shaders` -> `gpui_macos/runtime_shaders` -> `gpui_apple/runtime_shaders`
  (`crates/gpui_platform/Cargo.toml:25`, `crates/gpui_macos/Cargo.toml:19`, `crates/gpui_apple/Cargo.toml:19`). Nothing else in the tree enables it.
- `crates/gpui_apple/build.rs:110-125`: with the feature, the script only runs cbindgen (a Rust crate, no CLI) and stitches the header onto
  `src/shaders.metal` into `$OUT_DIR/stitched_shaders.metal`. Without it (`:127-`) it shells out to `xcrun metal` + `xcrun metallib`.
- `crates/gpui_apple/src/metal_renderer.rs:39-42,276-288`: runtime path calls `device.newLibraryWithSource_options_error(..)` when the
  renderer is created; static path `include_bytes!`s `shaders.metallib`.
- Plan [I]: fleet-rs feature `runtime-shaders = ["gpui_platform/runtime_shaders"]`, on locally; CI release builds with full Xcode and the
  feature off to avoid the per-launch compile.

---

## 2. App skeleton

### 2.1 Minimal hello window [V: compiled, ran 6 s]

Adapted from `crates/gpui/examples/hello_world.rs` (wasm font helper removed; macOS uses system fonts via `font-kit`).

```rust
use gpui::{App, Bounds, Context, SharedString, Window, WindowBounds, WindowOptions, div, prelude::*, px, rgb, size};

struct HelloWorld { text: SharedString }

impl Render for HelloWorld {
    fn render(&mut self, _window: &mut Window, _cx: &mut Context<Self>) -> impl IntoElement {
        div().flex().flex_col().gap_3().bg(rgb(0x505050)).size(px(500.0))
            .justify_center().items_center().text_xl().text_color(rgb(0xffffff))
            .child(format!("Hello, {}!", self.text))
    }
}

fn main() {
    gpui_platform::application().run(|cx: &mut App| {
        let bounds = Bounds::centered(None, size(px(500.), px(500.)), cx);
        cx.open_window(
            WindowOptions { window_bounds: Some(WindowBounds::Windowed(bounds)), ..Default::default() },
            |_window, cx| cx.new(|_| HelloWorld { text: "World".into() }),
        ).unwrap();
        cx.activate(true);
    });
}
```

API facts [V]:
- `Application::with_platform` (`crates/gpui/src/app.rs:242`); builders `with_assets` (`:266`), `with_http_client` (`:282`), `with_quit_mode`,
  `with_windowing`; `run(FnOnce(&mut App))` blocks the main thread (`:312`); `run_embedded` (`:340`) for foreign run loops.
  `gpui_platform::application()`/`headless()` (`gpui_platform.rs:16-22`); macOS builds `gpui_macos::MacPlatform::new(headless)` (`:67`).
- `App::open_window(opts, |&mut Window, &mut App| -> Entity<V>)` (`app.rs:1605`). `WindowOptions` (`crates/gpui/src/platform.rs:2602`) has frame
  governors useful to us: `inactive_frame_interval` (default ~30 fps, `:2642,2806`), `low_power_frame_interval`, `thermal_frame_interval`
  (`:2638-2655`). Rendering is dirty-driven, not continuous [I, `window.rs:2504,2591`].
- Assets (SVG icons): implement `AssetSource { load, list }` (`crates/gpui/src/assets.rs:13-19`), pass to `with_assets`. Fonts:
  `cx.text_system().add_fonts(Vec<Cow<'static,[u8]>>)` (`text_system.rs:301`).
- `docs/key_dispatch.md` shows stale `on_action` signatures; real: `on_action<A: Action>(impl Fn(&A, &mut Window, &mut App))`
  (`elements/div.rs:1153`), usually via `cx.listener(Self::method)` (`app/context.rs:241`).

### 2.2 Fleet skeleton: lists + action + keybinding + tokio feed [V: built, ran 6 s alive]

`hello_e`: 5000-row `uniform_list`, follow-tail `list`/`ListState`, actions/keybindings, a tokio producer at 200 Hz, and a UI task that
**coalesces** events into one `notify` per ~16 ms. (`main` is the same shape as 2.1 plus `gpui_tokio::init(cx)`,
`cx.bind_keys([KeyBinding::new("cmd-q", Quit, None), KeyBinding::new("cmd-j", ToggleFollow, None)])`, `cx.on_action(|_: &Quit, cx| cx.quit())`.)

```rust
actions!(fleet, [Quit, ToggleFollow]);
struct SessionRow { name: String, status: u8 }
struct Sessions { rows: Vec<SessionRow>, transcript: ListState }

impl Sessions {
    fn new(cx: &mut Context<Self>) -> Self {
        let rows = (0..5000).map(|i| SessionRow { name: format!("session-{i}"), status: 0 }).collect();
        let transcript = ListState::new(0, ListAlignment::Top, px(1024.));
        transcript.set_follow_mode(gpui::FollowMode::Tail);
        let (tx, mut rx) = futures::channel::mpsc::unbounded::<(usize, u8)>();
        gpui_tokio::Tokio::spawn(cx, async move {            // producer on the tokio pool
            let mut i = 0usize;
            loop {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                if tx.unbounded_send((i % 5000, (i % 4) as u8)).is_err() { break; }
                i += 1;
            }
        }).detach();
        cx.spawn(async move |this, cx| {                      // foreground: drain, ONE notify, sleep one frame
            use futures::StreamExt as _;
            while let Some(first) = rx.next().await {
                let mut batch = vec![first];
                while let Ok(more) = rx.try_recv() { batch.push(more); }
                if this.update(cx, |this, cx| {
                    for (ix, status) in batch { this.rows[ix].status = status; }
                    cx.notify();
                }).is_err() { break; }
                cx.background_executor().timer(std::time::Duration::from_millis(16)).await;
            }
        }).detach();
        Self { rows, transcript }
    }
    // Concrete return type, NOT `Vec<impl IntoElement>` (see gotcha).
    fn render_rows(&mut self, range: Range<usize>, _w: &mut Window, _cx: &mut Context<Self>) -> Vec<Stateful<Div>> {
        range.map(|ix| { let r = &self.rows[ix];
            div().id(ix).px_2().h(px(24.)).child(format!("{} [{}]", r.name, r.status)) }).collect()
    }
}

impl Render for Sessions {
    fn render(&mut self, _w: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        div().size_full().flex()
            .on_action(cx.listener(|this, _: &ToggleFollow, _w, cx| { this.transcript.scroll_to_end(); cx.notify(); }))
            .child(uniform_list("sessions", self.rows.len(), cx.processor(Self::render_rows)).w(px(240.)).h_full())
            .child(list(self.transcript.clone(), |ix, _w, _cx| div().child(format!("msg {ix}")).into_any_element()).flex_1().h_full())
    }
}
```

Gotcha [V]: `fn render_rows(..) -> Vec<impl IntoElement>` passed to `cx.processor(..)` fails ("implementation of `Fn` is not general
enough"; the opaque type captures a lifetime). Return a concrete element type or `Vec<AnyElement>`, or inline the closure as
`crates/gpui/examples/uniform_list.rs:15-40`. `futures` `try_next` is deprecated; use `try_recv`.

### 2.3 Entity / Context model [V]

(`crates/gpui/src/_ownership_and_data_flow.rs`, `docs/contexts.md`)
- `App` owns all state. `cx.new(|cx: &mut Context<T>| ..) -> Entity<T>` is a refcounted handle; access via `entity.read(cx)` /
  `entity.update(cx, |t, cx| ..)`. `Context<T>` derefs to `App` and adds `notify()` (`app/context.rs:216`), `emit()` (`:739`),
  `observe`/`subscribe` (`:63,93`), `listener()` (`:241`), `processor()` (`:255`).
- A **view** is an `Entity<T: Render>`; `render(&mut self, &mut Window, &mut Context<Self>) -> impl IntoElement` runs when dirty.
  `RenderOnce` is for stateless components. Typed events: `EventEmitter<Ev>` + `cx.subscribe`; change signal: `cx.observe`;
  both return a `Subscription` (store or `.detach()`). `WeakEntity<T>::update` returns `Result` (entity may be gone).
  Singletons: `Global` + `cx.set_global` / `cx.global::<G>()` (used by `gpui_tokio`, `theme`).

### 2.4 Actions, keybindings, focus [V]

- Declare `actions!(ns, [A, B])` (`action.rs:24`) or `#[derive(Action)]`. Bind `cx.bind_keys([KeyBinding::new("cmd-q", Quit, None | Some("Ctx"))])`
  (`app.rs:2732`, `keymap/binding.rs:35`). Global handler `cx.on_action(..)` (`app.rs:2751`); tree handler
  `div().key_context("Sessions").on_action(cx.listener(Self::m))`. Programmatic: `window.dispatch_action(Box::new(A), cx)` (`window.rs:2761`).
  Menus: `cx.set_menus` (`app.rs:2902`). JSON keymaps with context predicates use the same machinery (`crates/gpui/src/keymap/`) [I], so no `settings` crate needed.
- Focus: `cx.focus_handle()` (`app.rs:3161`), `.track_focus(&h)` (`elements/div.rs:812`), `window.focus(&h, cx)` (`window.rs:2621`),
  `is_focused`/`contains_focused` (`:507,513`), `focus_next/prev` (`:2655,2666`, `examples/tab_stop.rs`), `trait Focusable` (`:713`),
  `cx.on_focus/on_blur` (`examples/view_example/example_editor.rs:43-49`). `ListState::splice_focusable` keeps a focused row alive offscreen (`list.rs:498`).

### 2.5 Async / threading [V]

(`app.rs:2449`, `app/context.rs:225`, `executor.rs`)
- UI is single-threaded; foreground futures need not be `Send`. `cx.spawn(async move |this: WeakEntity<T>, cx: &mut AsyncApp| ..) -> Task<R>`;
  tasks cancel on drop (`.detach()` or store, e.g. `update_task: Option<Task<()>>`, `sidebar/src/sidebar.rs:2051`); `spawn_in(window, ..)`.
- `cx.background_spawn(fut)` (`gpui.rs:238`) for `Send` work; `background_executor().timer(dur)` (`executor.rs:200`).
- **Other threads -> UI**: `ForegroundExecutor::to_send() -> SendForegroundExecutor` (`executor.rs:318`) enqueues `Send` futures on the main
  thread; or use a channel + foreground drain task (2.2). `cx.defer(..)` runs at end of the effect cycle (`app.rs:2480`).

### 2.6 Tokio (`crates/gpui_tokio`, ~100 lines, Apache-2.0) [V]

- `gpui_tokio::init(cx)` builds a 2-worker runtime global (`gpui_tokio.rs:12-26`); `init_from_handle(cx, handle)` (`:28`) reuses ours (preferred: fleet-rs owns
  the daemon-client runtime). `Tokio::spawn(&cx, fut) -> gpui::Task<Result<R, JoinError>>` (`:55`): **dropping the GPUI Task aborts the tokio task**;
  `spawn_result` flattens `anyhow::Result` (`:77`); `Tokio::handle(cx)` (`:97`).
- GPUI's executor is not tokio-compatible: tokio IO (sockets, reqwest, `tokio::time`) must run on tokio; channels and plain futures run fine on GPUI.
- Pattern for the daemon client [I]: a tokio task owns the stream and decodes events into a `futures::mpsc`/`async_channel`; one foreground task per window
  drains with `try_recv`, applies the batch in one `update`, one `notify()`. Never notify per event.

---

## 3. Big lists and render-storm avoidance

### 3.1 `uniform_list` (fixed height) [V]

`crates/gpui/src/elements/uniform_list.rs`: `uniform_list(id, count, |Range<usize>, &mut Window, &mut App| -> Vec<R>)` (`:22-56`). It measures **one**
item (`item_to_measure_index`, `:43,626,671`) and assumes equal heights, so layout is O(visible) regardless of N. Also `.track_scroll(&UniformListScrollHandle)`
(`:686`), `scroll_to_item(ix, ScrollStrategy)` (`:150`), `.with_decoration(..)` (`:656`). Zed's project panel (thousands of entries):
`project_panel/src/project_panel.rs:7732-7760` `uniform_list("entries", n, cx.processor(|this, range, window, cx| ..))`, scroll handle on the view (`:143,888`);
row data is a flat model, **not** an Entity per row. Use for the fleet session sidebar.

### 3.2 `list` + `ListState` (variable height, chat) [V]

`crates/gpui/src/elements/list.rs`:
- `list(ListState, |ix, &mut Window, &mut App| -> AnyElement)` (`:24`); `ListState` is `Rc<RefCell<..>>` stored on the view (`:54`), a `SumTree` of heights
  (`:19`), so splice is O(log n). `ListState::new(count, ListAlignment::{Top|Bottom}, overdraw)` (`:314`); Zed uses `px(2048.)` for chat
  (`agent_ui/src/conversation_view.rs:1595`) and `px(1000.)` for the sidebar (`sidebar/src/sidebar.rs:967`).
- Mutation: `splice(old_range, new_count)` (`:490`); `reset` (`:355`) wipes measurements/anchor (avoid); `remeasure_items(range)` (`:411`) after a height change
  (streaming) keeping the anchor; `remeasure()` (`:399`) for font changes.
- Scrolling: `scroll_to(ListOffset)`, `scroll_to_end()` (`:592`), `scroll_by` (`:555`), `scroll_to_reveal_item` (`:680`), `bounds_for_item` (`:713`),
  `item_is_above/below_viewport` (`:812,831`), `viewport_bounds` (`:801`), scrollbar hooks (`:745-783`).
- **Tail follow**: `set_follow_mode(FollowMode::Tail)` (`:605`), `is_following_tail` (`:656`), `pause_following_tail` (`:637`); resumes when the user returns to the bottom.
- `set_item_measurement_readiness(|ix, cx| bool)` (`:650`): rows whose async content (markdown parse) is not ready stay provisional so heights do not jump
  (Zed: `conversation_view.rs:1597-1608`). `with_uniform_item_height(h)` (`:347`) / `reset_with_uniform_height` (`:371`) give a cheap scrollbar-size hint; `measure_all()` (`:336`) is slow on the first frame.

### 3.3 Zed patterns to copy [V]

- **Chat transcript** (`agent_ui/src/conversation_view/thread_view.rs:7271-7300`): `list(self.list_state.clone(), cx.processor(|this, ix, w, cx| render_entry(ix, ..)))`.
  Model events map 1:1 to list ops (`conversation_view.rs:1985-2040`): `NewEntry` -> `splice(i..i, 1)`; `EntryUpdated(i)` -> `remeasure_items(i..i+1)` (no splice);
  `EntriesRemoved(r)` -> `splice(r, 0)`. Heavy per-entry state (markdown, editors) lives in a separate `entry_view_state`, synced before the splice.
- **Thread/project sidebar** (closest to fleet's session list, `sidebar/src/sidebar.rs`): `apply_list_state_diff` (`:2096-2122`) computes the common prefix/suffix against
  `previous_shapes` and does **one** `splice` over the changed middle, keeping other rows' cached measurements. Renders at `:8059`; keyboard nav uses `scroll_to_reveal_item` (`:3461,3610`).

### 3.4 Avoiding re-render storms

Mechanics [V]: `cx.notify()` marks the entity and its ancestor views dirty (`window.rs:2478-2492`, early exit if an ancestor is already dirty); dirty views re-run `render`.
Clean views reuse last frame's output **only when embedded as cached views**: `entity.cached(StyleRefinement::default().size_full())` (`view.rs:258`; `AnyView::cached` `:46`),
which needs a definite size. Zed uses it only for dock/pane roots (`workspace/src/dock.rs:1370`, `pane_group.rs:581`). `window.refresh()` ignores caching (`window.rs:2591`).

Rules for fleet (hundreds to thousands of sessions) [I]:
1. **No Entity per sidebar row.** Plain structs in one view-owned `Vec`; the virtualized list renders ~30. Per-row entities only for heavy local state (markdown, editors), created lazily as Zed's `entry_view_state` does.
2. **Coalesce**: daemon events -> one batched mutation -> one `notify()` per frame (2.2).
3. **Notify the narrowest entity.** Split by update rate: `SessionListModel` (structure, rare), `SessionStatusStore` (hot), `TranscriptView` (open session only).
4. **Delta list ops**: `splice` the diff, `remeasure_items` for a streaming row, never `reset` incrementally.
5. **Only the open session streams into the UI.** For the other ~999 update the store/status field; no markdown parse until visible.
6. Frame governors in `WindowOptions` (`platform.rs:2638-2655`); measure with the `profiler` feature (per-view timings, `view.rs:370+`) and the in-scene overlay
   (`crates/gpui/src/debug_overlay.rs:1-20`) [I: present, not run].

---

## 4. Text input

GPUI has **no text field primitive**; Zed's real one is in `editor` (GPL, ~100 crates).

### 4.1 `examples/input.rs` (920 lines) [V read, not run]

Single-line input in the Apache-2.0 tree (safe to copy):
1. Actions (`:18-35`) + bindings (`:765-778`), `key_context("TextInput")` (`:651`).
2. State (`:36-47`): `FocusHandle`, `content: SharedString`, `selected_range` (UTF-8), `selection_reversed`, `marked_range` (IME), cached `ShapedLine` + bounds.
3. **`EntityInputHandler`** (`:288-455`), the OS text-input bridge (IME, dead keys, emoji palette): `text_for_range`, `selected_text_range`, `marked_text_range`,
   `unmark_text`, `replace_text_in_range`, `replace_and_mark_text_in_range`, `bounds_for_range`, `character_index_for_point`. Offsets are **UTF-16**; call
   `window.notify_text_input_changed(&focus_handle)` after edits.
4. Custom `Element` (`:473-645`): `request_layout` (one line), `prepaint` (`window.text_system().shape_line(..)`, cursor/selection quads), `paint`
   (`window.handle_input(&focus_handle, ElementInputHandler::new(bounds, entity), cx)` registers IME, then quads and `line.paint`).
5. Mouse via `ShapedLine::closest_index_for_x`; clipboard via `ClipboardItem`; wiring `window.focus(..)` (`:759-830`).
Missing: blink, scroll, undo, multi-line, word movement.

Better base: `examples/view_example/` (`example_editor.rs` 549 lines, `example_input.rs`, `example_text_area.rs`): an `Editor` entity with blink task
(`example_editor.rs:80-111`), focus/blur subs (`:43-49`) and the same input handler, wrapped by stateless `Input`/`TextArea` (Enter inserts newline). Start the
prompt composer here; consider a rope for big pastes [I].

### 4.2 `ui` / `ui_input` / `theme` [V compile; I runtime]

- `ui` (`crates/ui/Cargo.toml:15-35`) depends on `gpui, gpui_macros, gpui_util, component, icons, menu, theme, ui_macros` + `chrono, documented, itertools, schemars,
  serde, smallvec, strum, web-time`; 21 internal crates (7 GPL); **no `settings`/`editor`/`project`/`workspace`**. `theme` (`Cargo.toml:18-34`): 16 crates.
  A crate using `ui::prelude::*` (`Label`, `Button`, `v_flex`), `theme::ActiveTheme`, `gpui_tokio` **compiles** (`hello_d`, 14 s incremental, +25 packages).
- Runtime needs [I]: `theme::init(LoadThemes::JustBase, cx)` (`crates/theme/src/theme.rs:125`); register a `ThemeSettingsProvider` (`theme_settings_provider.rs:11-35`:
  fonts, sizes, density) via `theme::set_theme_settings_provider`, because `ui` calls `theme::theme_settings(cx)` (`ui/src/utils.rs:32`) which **panics if unset**
  (Zed's impl lives in `theme_settings` -> `settings`, so write our own, ~30 lines); icons need SVGs through `AssetSource`.
- Components (`ui/src/components/`): button, label, list/list_item, tab/tab_bar, modal, popover/context_menu/right_click_menu, tooltip, scrollbar, disclosure, indicator,
  avatar, toggle, divider, banner/callout, notification, data_table, indent_guides, `h_flex`/`v_flex`.
- `ui_input` depends only on `component, gpui, ui`, but its editor is injected: `ERASED_EDITOR_FACTORY: OnceLock<fn(&mut Window,&mut App)->Arc<dyn ErasedEditor>>`
  (`ui_input/src/ui_input.rs:44`), filled by `editor` in Zed. We would implement `ErasedEditor` over our own editor to reuse `InputField` chrome.

---

## 5. Markdown for chat transcripts

[V] `crates/markdown` (14,401 lines). Deps (`markdown/Cargo.toml:19-40`): `gpui, collections, sum_tree, pulldown-cmark, html5ever, markup5ever_rcdom, linkify, base64,
stacksafe` **plus** `language`, `settings`, `theme`, `theme_settings`, `ui`, `util`, `mermaid_render`; `language` drags `lsp`, `tree-sitter` (git), `rope`, `fs`, `git`, `proto`,
`rpc`, wasmtime. 59 internal crates, **587 unique crates**, GPL. Not viable.

Design worth copying: a `Markdown` entity (`markdown.rs:493`) with source + parsed events; `append(&str)` for **streaming** (`:1019`), `reset` (`:1064`); parse via
`pulldown_cmark::Parser::new_ext` (`parser.rs:296,314`) off-thread (hence list measurement readiness, 3.2); draw with a custom `MarkdownElement` (`:1780`) over
`StyledText`/`TextLayout` (`elements/text.rs:391,614`) with selection, links, highlighted code blocks.

Standalone plan [I]: `pulldown-cmark = { version = "0.13", default-features = false }` (Zed's pin, root `Cargo.toml:860`), optional `syntect`/`tree-sitter-highlight` for fences.
Parse in `cx.background_spawn` into `Vec<Block>`; render with `div` + `StyledText::new(text).with_highlights(..)` (`InteractiveText` for links, `text.rs:1014`). One message =
one `ListState` row; `remeasure_items(ix..ix+1)` as it streams; re-parse only the trailing open block. ~1-2k lines. Stopgap: plain-text rows first.

---

## 6. Terminal view (later)

[V] `crates/terminal` (`terminal.rs` 6,464 lines, `alacritty.rs` 1,234) and `crates/terminal_view` (`terminal_element.rs` 3,035, `terminal_view.rs` 3,695). GPL.
- Emulator: `alacritty_terminal` from a Zed fork, git rev `4c129667...` (root `Cargo.toml:537`); upstream is Apache-2.0 on crates.io. API surface in
  `terminal/src/alacritty.rs:6-30`; `terminal.rs` abstracts `Cell/Content/Modes/Cursor` (`:331-415`), so the backend is swappable.
- `terminal/Cargo.toml:20-50` pulls `settings`, `task`, `theme`, `theme_settings`, `release_channel`, `util`, `sysinfo`, `vte`: 45 internal crates, **486 unique crates** incl. `tree-sitter` and wasmtime. Not viable as-is.
- Rendering worth copying (`terminal_element.rs`): `layout_grid` (`:438`) coalesces cells into `BatchedTextRun`s (`:97`) and `LayoutRect` backgrounds (`:231,271`), so a 200x60 grid is
  hundreds of draw ops, not 12,000 glyph quads; custom `Element` (`:1102`); `TerminalInputHandler` (`:1764`) for IME.
- Plan [I]: depend on `alacritty_terminal` directly and write a ~1.5-2.5k line element modelled on the above. PTYs live in the daemon, so feed daemon byte streams into a
  local `Term` via `vte` `Processor::advance` and skip `tty`/`EventLoop`. Keep one `Term` per *visible* session only.

---

## 7. License implications (decision: MIT, 2026-11-12) [V]

Apache-2.0: `gpui*`, `scheduler`, `collections`, `sum_tree`, `refineable`, `http_client`, `util`, `zlog`, `ztracing`, `gpui_tokio`. GPL-3.0-or-later: `ui`, `ui_macros`, `ui_input`,
`theme`, `syntax_theme`, `component`, `icons`, `menu`, `markdown`, `terminal`, `terminal_view`, `editor` (e.g. `crates/ui/Cargo.toml:6`); root has `LICENSE-APACHE` and `LICENSE-GPL`.
Linking any GPL crate makes the distributed binary GPL-3.0-or-later. Fleet-rs
is MIT licensed as of 2026-11-12, so it uses only `gpui`, `gpui_platform`, and
`gpui_tokio` from this set and supplies its own components/theme (~2-4k lines).
This follows the earlier recommendation [I]: **start Apache-only** (graph stays
~313 crates, decoupled from Zed UI churn); Zed's GPL crates remain unused.

---

## 8. Risks and unverified items

- GPUI is pre-1.0 with frequent breaking changes (`crates/gpui/README.md:7`): bump the rev deliberately, keep a smoke test (`cargo check` + run the 2.2 sample) [I].
- Runtime shader compile is inside the ~100 ms warm window-open; split unmeasured. Measure cold start; use full-Xcode CI for release.
- Visual correctness not inspected (only "no panic for 6 s"); add a screenshot check.
- Not compiled: Linux/Windows targets, `profiler`, `ui` without a `ThemeSettingsProvider` (expected panic [I]), `ErasedEditor` integration, the multi-table Cargo form in 1.3.
- Resolved through `file://` to the same commit, not HTTPS from github.com; it should be identical, but the commit must stay reachable upstream (on `main` today).
- `gpui_tokio::init` uses 2 workers; for thousands of daemon streams use `init_from_handle` with a runtime we size.

## 9. Suggested first milestones [I]

1. GUI crate with the 1.3 snippet; run the 2.2 sample; screenshot. 2. Enable `profiler`, measure frames at 5k rows and 200 events/s. 3. Sidebar (`uniform_list` + flat model +
batched updates) and transcript (`ListState`, tail-follow, plain text). 4. Prompt composer from `view_example` Editor. 5. Own markdown, then terminal.
