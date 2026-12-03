//! The typeahead's state machine: when it is open, what it lists, where the
//! highlight is, and what accepting a row edits. Pure, so the whole keyboard
//! model is a unit test.
//!
//! The owner calls [`Menu::sync`] with the input's text and caret whenever
//! either may have changed (it is idempotent and cheap: a scan of at most 200
//! characters, and a search only when the query changed), then reads
//! [`Menu::view`] to paint and feeds keys to [`Menu::press`].
//!
//! Behavior follows Canopy's composer menu:
//!
//! * Browsing (an empty query) lists the whole set alphabetically; a typed
//!   query lists the ranked matches, capped at 8 rows and 5 per group, with a
//!   `Show all N` row as one more highlightable position after the rows.
//! * Moving past either end wraps. Typing returns the highlight to the first
//!   row. The highlight is always on a row (never nowhere) so Enter and Tab
//!   have something to accept.
//! * Escape closes the menu for *this* match: the same query stays closed, any
//!   other keystroke re-opens it, and so does leaving and coming back.
//! * Enter accepts; Tab accepts too, except on `Show all`, where Tab does
//!   nothing (it never expands) and Enter expands.
//! * With nothing listed, the keys are not the menu's: Enter sends, arrows
//!   move the caret.

use std::ops::Range;
use std::sync::Arc;

use compact_str::CompactString;
use fleet_core::commands::{CommandInfo, CommandSyntax, SessionCommands};

use super::rank::{Candidate, Index, Limits, limit_results};
use super::trigger::{Trigger, find_trigger};

/// A session's commands with the search index built once per revision.
#[derive(Debug)]
pub struct CommandSet {
    set: SessionCommands,
    index: Index,
}

impl CommandSet {
    /// Indexes `set` (O(n) once; every keystroke after that searches the
    /// prebuilt index).
    #[must_use]
    pub fn new(set: SessionCommands) -> Arc<Self> {
        let index = Index::new(set.commands.iter().map(|c| Candidate {
            name: &c.name,
            description: &c.description,
            ..Candidate::default()
        }));
        Arc::new(Self { set, index })
    }

    /// The daemon's revision of this set.
    #[must_use]
    pub const fn rev(&self) -> u64 {
        self.set.rev
    }

    /// Whether the harness has reported (or a sibling session did).
    #[must_use]
    pub const fn loaded(&self) -> bool {
        self.set.loaded
    }

    /// How an invocation is spelled.
    #[must_use]
    pub const fn syntax(&self) -> CommandSyntax {
        self.set.syntax
    }

    /// The entries, alphabetically.
    #[must_use]
    pub fn commands(&self) -> &[CommandInfo] {
        &self.set.commands
    }

    /// Whether there are no entries.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.set.commands.is_empty()
    }

    /// The entry at `ix`.
    #[must_use]
    pub fn get(&self, ix: u32) -> Option<&CommandInfo> {
        self.set.commands.get(ix as usize)
    }
}

/// What [`Menu::sync`] needs to know.
#[derive(Debug, Clone, Copy)]
pub struct Input<'a> {
    /// The input's text.
    pub text: &'a str,
    /// The caret, as a byte offset.
    pub caret: usize,
    /// Whether the selection is collapsed (a selection never triggers).
    pub collapsed: bool,
    /// Whether the input takes text at all (not blocked or disabled).
    pub enabled: bool,
    /// Whether the input has the keyboard. A list is a completion of the field
    /// being typed in: it goes when the caret does (a shortcut, another
    /// surface), and comes back with it.
    pub focused: bool,
    /// The session's commands, if the daemon sent any.
    pub set: Option<&'a Arc<CommandSet>>,
    /// Whether an empty, unloaded set is still expected to arrive.
    pub discovering: bool,
}

/// What the menu body shows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Body {
    /// Rows to choose from.
    Rows,
    /// Nothing yet: the harness has not reported its commands.
    Discovering,
    /// Nothing matches the query.
    NoMatch,
    /// The set is loaded and has no entries at all.
    NoCommands,
}

/// A key the menu understands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Key {
    /// Highlight the next row (wraps).
    Next,
    /// Highlight the previous row (wraps).
    Prev,
    /// Enter: accept the highlighted row, or expand `Show all`.
    Enter,
    /// Tab: accept the highlighted row; never expands `Show all`.
    Tab,
    /// Escape: close for this match.
    Escape,
}

/// The text edit accepting a row makes: replace `range` with `text` (the
/// caret then sits after it).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Edit {
    /// What to replace: the trigger and its query (and one space right after
    /// it, so `/re| now` becomes `/review now`, not `/review  now`).
    pub range: Range<usize>,
    /// The insertion: the harness's sigil, the name and a space.
    pub text: String,
}

/// What a key did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Outcome {
    /// Not the menu's: let the input have the key.
    Ignored,
    /// Consumed; repaint.
    Handled,
    /// Consumed; apply this edit to the input.
    Edit(Edit),
}

/// What to paint.
#[derive(Debug, Clone, Copy)]
pub struct View<'a> {
    /// What the body shows.
    pub body: Body,
    /// The listed entries (indices into [`CommandSet::commands`]).
    pub rows: &'a [u32],
    /// The highlighted position: `rows.len()` is the `Show all` row.
    pub position: usize,
    /// Rows left out by the cap: `Some(total)` renders `Show all {total}`.
    pub show_all: Option<usize>,
    /// Whether to head the list ("Skills and commands"): browsing only.
    pub heading: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Match {
    /// Where the sigil is.
    start: usize,
    /// Everything after it up to the caret.
    query: String,
}

#[derive(Debug)]
struct Open {
    trigger: Trigger,
    key: Match,
    syntax: CommandSyntax,
    body: Body,
}

/// The typeahead state. See the module docs.
#[derive(Debug, Default)]
pub struct Menu {
    open: Option<Open>,
    dismissed: Option<Match>,
    /// Ranked rows of the current query.
    results: Vec<u32>,
    /// Rows listed (the cap applied).
    shown: Vec<u32>,
    hidden: usize,
    typed: bool,
    expanded: bool,
    position: usize,
    /// The revision `results` were computed against.
    rev: u64,
    /// The set `results` and `shown` index into, so a new revision can find
    /// the highlighted command again by name.
    set: Option<Arc<CommandSet>>,
}

impl Menu {
    /// A closed menu.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Whether the menu is showing.
    #[must_use]
    pub const fn is_open(&self) -> bool {
        self.open.is_some()
    }

    /// Whether there are rows to move over (the arrows, Enter and Tab are the
    /// menu's only then).
    #[must_use]
    pub const fn has_rows(&self) -> bool {
        self.open.is_some() && !self.shown.is_empty()
    }

    /// What to paint, or `None` when closed.
    #[must_use]
    pub fn view(&self) -> Option<View<'_>> {
        let open = self.open.as_ref()?;
        Some(View {
            body: open.body,
            rows: &self.shown,
            position: self.position,
            show_all: (self.hidden > 0).then_some(self.results.len()),
            heading: !self.typed,
        })
    }

    /// The highlighted entry's index, if a row is highlighted.
    #[must_use]
    pub fn highlighted(&self) -> Option<u32> {
        self.open.as_ref()?;
        self.shown.get(self.position).copied()
    }

    /// Brings the menu up to date with the input. Call whenever the text, the
    /// caret, the selection or the command set may have changed.
    pub fn sync(&mut self, input: Input<'_>) {
        let Some(set) = input
            .set
            .filter(|_| input.enabled && input.collapsed && input.focused)
        else {
            self.close(true);
            return;
        };
        let Some(trigger) = find_trigger(input.text, input.caret, set.syntax()) else {
            self.close(true);
            return;
        };
        let key = Match {
            start: trigger.range.start,
            query: trigger.query(input.text).to_owned(),
        };
        if self.dismissed.as_ref() == Some(&key) {
            self.close(false);
            return;
        }
        // A set that has nothing and is not coming: no menu.
        if set.is_empty() && !set.loaded() && !input.discovering {
            self.close(false);
            return;
        }
        let unchanged = self.open.as_ref().is_some_and(|o| o.key == key) && self.rev == set.rev();
        if !unchanged {
            let same_query = self.open.as_ref().is_some_and(|o| o.key == key);
            // The command under the highlight, by name: a new revision of
            // the set re-indexes everything, so the same position may be a
            // different command.
            let anchor: Option<CompactString> = same_query
                .then(|| self.highlighted_name())
                .flatten()
                .cloned();
            self.rev = set.rev();
            self.typed = is_typed(&key.query);
            if !same_query {
                self.expanded = false;
                self.position = 0;
            }
            set.index.search(&key.query, &mut self.results);
            self.set = Some(Arc::clone(set));
            self.cap();
            if let Some(name) = anchor {
                self.position = self
                    .shown
                    .iter()
                    .position(|&row| set.get(row).is_some_and(|c| c.name == name))
                    .unwrap_or(0);
            }
        }
        let body = if !self.shown.is_empty() {
            Body::Rows
        } else if set.is_empty() {
            if set.loaded() {
                Body::NoCommands
            } else {
                Body::Discovering
            }
        } else {
            Body::NoMatch
        };
        self.open = Some(Open {
            syntax: set.syntax(),
            body,
            key,
            trigger,
        });
        self.clamp();
    }

    /// The name of the highlighted command, in the set the rows index into.
    fn highlighted_name(&self) -> Option<&CompactString> {
        let row = *self.shown.get(self.position)?;
        Some(&self.set.as_ref()?.get(row)?.name)
    }

    fn close(&mut self, forget_dismissal: bool) {
        self.open = None;
        self.set = None;
        self.shown.clear();
        self.results.clear();
        self.hidden = 0;
        self.expanded = false;
        self.position = 0;
        if forget_dismissal {
            self.dismissed = None;
        }
    }

    /// Applies the cap to `results` into `shown`.
    fn cap(&mut self) {
        if self.typed && !self.expanded {
            self.hidden = limit_results(&self.results, |_| 0u8, Limits::default(), &mut self.shown);
        } else {
            self.shown.clear();
            self.shown.extend_from_slice(&self.results);
            self.hidden = 0;
        }
    }

    const fn positions(&self) -> usize {
        self.shown.len() + (self.hidden > 0) as usize
    }

    fn clamp(&mut self) {
        self.position = self.position.min(self.positions().saturating_sub(1));
    }

    /// Moves the highlight to `position` (the pointer is over that row).
    /// Returns whether it moved (a pointer moving within one row changes
    /// nothing, so nothing repaints).
    pub fn hover(&mut self, position: usize) -> bool {
        let moves = self.open.is_some() && position < self.positions() && position != self.position;
        if moves {
            self.position = position;
        }
        moves
    }

    /// The highlighted position (a row, or `Show all` after the rows).
    #[must_use]
    pub const fn position(&self) -> usize {
        self.position
    }

    /// Handles a key. `text` is the input's current text (the edit's range
    /// refers to it) and `set` the set the menu was synced against.
    pub fn press(&mut self, key: Key, text: &str, set: &CommandSet) -> Outcome {
        if self.open.is_none() {
            return Outcome::Ignored;
        }
        if key == Key::Escape {
            self.dismissed = self.open.as_ref().map(|o| o.key.clone());
            self.close(false);
            return Outcome::Handled;
        }
        let positions = self.positions();
        if positions == 0 {
            return Outcome::Ignored;
        }
        match key {
            Key::Next => {
                self.position = (self.position + 1) % positions;
                Outcome::Handled
            }
            Key::Prev => {
                self.position = (self.position + positions - 1) % positions;
                Outcome::Handled
            }
            Key::Enter | Key::Tab => self.choose(self.position, key == Key::Enter, text, set),
            Key::Escape => Outcome::Ignored,
        }
    }

    /// Chooses the row at `position` as a click does (a click on `Show all`
    /// expands it).
    pub fn click(&mut self, position: usize, text: &str, set: &CommandSet) -> Outcome {
        if self.open.is_none() || position >= self.positions() {
            return Outcome::Ignored;
        }
        self.position = position;
        self.choose(position, true, text, set)
    }

    fn choose(&mut self, position: usize, expand: bool, text: &str, set: &CommandSet) -> Outcome {
        let Some(open) = &self.open else {
            return Outcome::Ignored;
        };
        let Some(&row) = self.shown.get(position) else {
            // `Show all`.
            if expand {
                let first_hidden = self.shown.len();
                self.expanded = true;
                self.cap();
                self.position = first_hidden.min(self.positions().saturating_sub(1));
            }
            return Outcome::Handled;
        };
        let Some(command) = set.get(row) else {
            return Outcome::Ignored;
        };
        Outcome::Edit(edit_for(&open.trigger, open.syntax, text, command))
    }
}

/// Whether `query` is a search (not the bare trigger): Canopy's
/// `normalizeSearchText(query).length > 0`.
fn is_typed(query: &str) -> bool {
    let query = query.trim();
    let query = query.strip_prefix(['/', '$']).unwrap_or(query);
    !query.trim().is_empty()
}

/// What accepting `command` at `trigger` does to `text`.
fn edit_for(trigger: &Trigger, syntax: CommandSyntax, text: &str, command: &CommandInfo) -> Edit {
    let mut range = trigger.range.clone();
    // The insertion ends in a space; swallow one that is already there.
    if text
        .get(range.end..)
        .is_some_and(|rest| rest.starts_with(' '))
    {
        range.end += 1;
    }
    let mut inserted = String::with_capacity(command.name.len() + 2);
    inserted.push(syntax.sigil());
    inserted.push_str(&command.name);
    inserted.push(' ');
    Edit {
        range,
        text: inserted,
    }
}

#[cfg(test)]
mod tests {
    use fleet_core::SessionId;
    use fleet_core::commands::CommandKind;

    use super::*;

    fn set_of(names: &[&str], syntax: CommandSyntax, loaded: bool) -> Arc<CommandSet> {
        CommandSet::new(SessionCommands {
            session: SessionId::new(),
            project: None,
            rev: 1,
            loaded,
            syntax,
            commands: names
                .iter()
                .map(|n| CommandInfo::new(*n, CommandKind::Command).described(format!("does {n}")))
                .collect(),
            truncated: false,
        })
    }

    fn open_menu(text: &str, set: &Arc<CommandSet>) -> Menu {
        let mut menu = Menu::new();
        sync(&mut menu, text, text.len(), set);
        menu
    }

    fn sync(menu: &mut Menu, text: &str, caret: usize, set: &Arc<CommandSet>) {
        menu.sync(Input {
            text,
            caret,
            collapsed: true,
            enabled: true,
            focused: true,
            set: Some(set),
            discovering: false,
        });
    }

    fn rows(menu: &Menu, set: &CommandSet) -> Vec<String> {
        menu.view()
            .map(|v| {
                v.rows
                    .iter()
                    .map(|&r| set.get(r).unwrap().name.to_string())
                    .collect()
            })
            .unwrap_or_default()
    }

    fn many(n: usize) -> Vec<String> {
        (0..n).map(|i| format!("cmd{i:02}")).collect()
    }

    #[test]
    fn a_bare_trigger_browses_the_whole_set_alphabetically_under_a_heading() {
        let set = set_of(&["compact", "init", "review"], CommandSyntax::Slash, true);
        let menu = open_menu("/", &set);
        let view = menu.view().unwrap();
        assert_eq!(view.body, Body::Rows);
        assert!(view.heading);
        assert_eq!(view.show_all, None);
        assert_eq!(rows(&menu, &set), ["compact", "init", "review"]);
        assert_eq!(menu.highlighted(), Some(0));
    }

    #[test]
    fn browsing_is_not_capped_but_a_typed_search_is() {
        let names = many(30);
        let refs: Vec<&str> = names.iter().map(String::as_str).collect();
        let set = set_of(&refs, CommandSyntax::Slash, true);
        let menu = open_menu("/", &set);
        assert_eq!(menu.view().unwrap().rows.len(), 30);
        // `cmd` matches all 30: the typed view shows 5 (one group) and Show all 30.
        let menu = open_menu("/cmd", &set);
        let view = menu.view().unwrap();
        assert!(!view.heading, "a search is one flat list");
        assert_eq!(view.rows.len(), 5);
        assert_eq!(view.show_all, Some(30));
    }

    #[test]
    fn typing_filters_and_returns_the_highlight_to_the_first_row() {
        let set = set_of(
            &["review", "reveal", "init", "compact"],
            CommandSyntax::Slash,
            true,
        );
        let mut menu = open_menu("/", &set);
        menu.press(Key::Next, "/", &set);
        assert_eq!(menu.view().unwrap().position, 1);
        sync(&mut menu, "/rev", 4, &set);
        assert_eq!(menu.view().unwrap().position, 0);
        let listed = rows(&menu, &set);
        assert!(listed.contains(&"review".to_owned()) && listed.contains(&"reveal".to_owned()));
        assert!(!listed.contains(&"init".to_owned()));
        // Syncing again with nothing changed keeps the highlight.
        menu.press(Key::Next, "/rev", &set);
        sync(&mut menu, "/rev", 4, &set);
        assert_eq!(menu.view().unwrap().position, 1);
    }

    #[test]
    fn arrows_wrap_in_both_directions() {
        let set = set_of(&["a", "b", "c"], CommandSyntax::Slash, true);
        let mut menu = open_menu("/", &set);
        assert_eq!(menu.press(Key::Prev, "/", &set), Outcome::Handled);
        assert_eq!(menu.view().unwrap().position, 2);
        assert_eq!(menu.press(Key::Next, "/", &set), Outcome::Handled);
        assert_eq!(menu.view().unwrap().position, 0);
    }

    #[test]
    fn show_all_is_one_more_position_enter_expands_it_and_tab_does_not() {
        let names = many(12);
        let refs: Vec<&str> = names.iter().map(String::as_str).collect();
        let set = set_of(&refs, CommandSyntax::Slash, true);
        let mut menu = open_menu("/cmd", &set);
        assert_eq!(menu.view().unwrap().rows.len(), 5);
        // Up from the first row wraps onto Show all.
        menu.press(Key::Prev, "/cmd", &set);
        assert_eq!(menu.view().unwrap().position, 5);
        // Tab on Show all is consumed and does nothing.
        assert_eq!(menu.press(Key::Tab, "/cmd", &set), Outcome::Handled);
        assert_eq!(menu.view().unwrap().rows.len(), 5);
        // Enter expands and highlights the first row that was hidden.
        assert_eq!(menu.press(Key::Enter, "/cmd", &set), Outcome::Handled);
        let view = menu.view().unwrap();
        assert_eq!(view.rows.len(), 12);
        assert_eq!(view.show_all, None);
        assert_eq!(view.position, 5);
        // Typing another character collapses it again.
        sync(&mut menu, "/cmd0", 5, &set);
        assert!(menu.view().unwrap().rows.len() <= 8);
    }

    #[test]
    fn enter_and_tab_accept_the_highlighted_row() {
        let set = set_of(&["compact", "init", "review"], CommandSyntax::Slash, true);
        let mut menu = open_menu("/", &set);
        menu.press(Key::Next, "/", &set);
        let edit = match menu.press(Key::Enter, "/", &set) {
            Outcome::Edit(edit) => edit,
            other => panic!("{other:?}"),
        };
        assert_eq!(edit.range, 0..1);
        assert_eq!(edit.text, "/init ");
        assert!(matches!(menu.press(Key::Tab, "/", &set), Outcome::Edit(_)));
    }

    #[test]
    fn codex_accepts_both_triggers_and_always_inserts_dollar() {
        let set = set_of(&["review"], CommandSyntax::Dollar, true);
        for typed in ["/rev", "$rev"] {
            let mut menu = open_menu(typed, &set);
            let Outcome::Edit(edit) = menu.press(Key::Enter, typed, &set) else {
                panic!("{typed}");
            };
            assert_eq!(edit.range, 0..4, "{typed}");
            assert_eq!(edit.text, "$review ", "{typed}");
        }
        // Claude: `$` does not open it; `/` inserts `/`.
        let claude = set_of(&["review"], CommandSyntax::Slash, true);
        assert!(!open_menu("$rev", &claude).is_open());
        let mut menu = open_menu("/rev", &claude);
        let Outcome::Edit(edit) = menu.press(Key::Enter, "/rev", &claude) else {
            panic!();
        };
        assert_eq!(edit.text, "/review ");
    }

    #[test]
    fn the_edit_replaces_only_the_trigger_and_its_query() {
        let set = set_of(&["review"], CommandSyntax::Slash, true);
        let text = "please /rev and more";
        let mut menu = Menu::new();
        sync(&mut menu, text, "please /rev".len(), &set);
        let Outcome::Edit(edit) = menu.press(Key::Enter, text, &set) else {
            panic!();
        };
        // The space after the query is swallowed so the result has one space.
        assert_eq!(&text[edit.range.clone()], "/rev ");
        let mut out = text.to_owned();
        out.replace_range(edit.range, &edit.text);
        assert_eq!(out, "please /review and more");
        // Without a following space, nothing extra is replaced.
        let text = "(/rev)";
        sync(&mut menu, text, "(/rev".len(), &set);
        let Outcome::Edit(edit) = menu.press(Key::Enter, text, &set) else {
            panic!();
        };
        let mut out = text.to_owned();
        out.replace_range(edit.range, &edit.text);
        assert_eq!(out, "(/review )");
    }

    #[test]
    fn escape_closes_for_this_match_and_typing_reopens_it() {
        let set = set_of(&["review", "reveal"], CommandSyntax::Slash, true);
        let mut menu = open_menu("/re", &set);
        assert_eq!(menu.press(Key::Escape, "/re", &set), Outcome::Handled);
        assert!(!menu.is_open());
        // The same text stays closed however often it is synced.
        sync(&mut menu, "/re", 3, &set);
        assert!(!menu.is_open());
        // Another character is a different match.
        sync(&mut menu, "/rev", 4, &set);
        assert!(menu.is_open());
        // Escape again, then leave the trigger and return: open again.
        menu.press(Key::Escape, "/rev", &set);
        sync(&mut menu, "/rev x", 6, &set);
        assert!(!menu.is_open());
        sync(&mut menu, "/rev", 4, &set);
        assert!(menu.is_open());
    }

    #[test]
    fn backspacing_past_the_trigger_closes_it() {
        let set = set_of(&["review"], CommandSyntax::Slash, true);
        let mut menu = open_menu("/r", &set);
        assert!(menu.is_open());
        sync(&mut menu, "/", 1, &set);
        assert!(menu.is_open());
        sync(&mut menu, "", 0, &set);
        assert!(!menu.is_open());
    }

    #[test]
    fn with_nothing_listed_the_keys_are_not_the_menus() {
        let set = set_of(&["review"], CommandSyntax::Slash, true);
        let mut menu = open_menu("/zzzz", &set);
        let view = menu.view().unwrap();
        assert_eq!(view.body, Body::NoMatch);
        assert_eq!(view.rows, &[] as &[u32]);
        assert!(!menu.has_rows());
        for key in [Key::Next, Key::Prev, Key::Enter, Key::Tab] {
            assert_eq!(menu.press(key, "/zzzz", &set), Outcome::Ignored, "{key:?}");
        }
        // Escape still closes it.
        assert_eq!(menu.press(Key::Escape, "/zzzz", &set), Outcome::Handled);
        assert!(!menu.is_open());
    }

    #[test]
    fn an_unloaded_set_says_it_is_discovering_and_a_loaded_empty_one_says_so() {
        let unloaded = set_of(&[], CommandSyntax::Slash, false);
        let mut menu = Menu::new();
        menu.sync(Input {
            text: "/",
            caret: 1,
            collapsed: true,
            enabled: true,
            focused: true,
            set: Some(&unloaded),
            discovering: true,
        });
        assert_eq!(menu.view().unwrap().body, Body::Discovering);
        // Past the grace period nothing is expected: no menu at all.
        menu.sync(Input {
            text: "/",
            caret: 1,
            collapsed: true,
            enabled: true,
            focused: true,
            set: Some(&unloaded),
            discovering: false,
        });
        assert!(!menu.is_open());
        let empty = set_of(&[], CommandSyntax::Slash, true);
        let menu = open_menu("/", &empty);
        assert_eq!(menu.view().unwrap().body, Body::NoCommands);
    }

    #[test]
    fn a_new_revision_refreshes_the_rows_and_keeps_the_query() {
        let set = set_of(&["review"], CommandSyntax::Slash, true);
        let mut menu = open_menu("/re", &set);
        assert_eq!(rows(&menu, &set), ["review"]);
        let updated = CommandSet::new(SessionCommands {
            rev: 2,
            ..SessionCommands {
                session: SessionId::new(),
                project: None,
                rev: 2,
                loaded: true,
                syntax: CommandSyntax::Slash,
                commands: vec![
                    CommandInfo::new("reload", CommandKind::Command),
                    CommandInfo::new("review", CommandKind::Command),
                ],
                truncated: false,
            }
        });
        sync(&mut menu, "/re", 3, &updated);
        assert_eq!(rows(&menu, &updated).len(), 2);
    }

    #[test]
    fn a_selection_or_a_disabled_input_never_triggers() {
        let set = set_of(&["review"], CommandSyntax::Slash, true);
        let mut menu = Menu::new();
        menu.sync(Input {
            text: "/rev",
            caret: 4,
            collapsed: false,
            enabled: true,
            focused: true,
            set: Some(&set),
            discovering: false,
        });
        assert!(!menu.is_open());
        menu.sync(Input {
            text: "/rev",
            caret: 4,
            collapsed: true,
            enabled: false,
            focused: true,
            set: Some(&set),
            discovering: false,
        });
        assert!(!menu.is_open());
        menu.sync(Input {
            text: "/rev",
            caret: 4,
            collapsed: true,
            enabled: true,
            focused: true,
            set: None,
            discovering: false,
        });
        assert!(!menu.is_open());
    }

    #[test]
    fn hover_moves_the_highlight_and_a_click_accepts_that_row() {
        let set = set_of(&["compact", "init", "review"], CommandSyntax::Slash, true);
        let mut menu = open_menu("/", &set);
        assert!(menu.hover(2));
        assert_eq!(menu.highlighted(), Some(2));
        assert!(!menu.hover(2), "already there");
        assert!(!menu.hover(99), "no such row");
        assert_eq!(menu.highlighted(), Some(2));
        let Outcome::Edit(edit) = menu.click(1, "/", &set) else {
            panic!();
        };
        assert_eq!(edit.text, "/init ");
    }

    #[test]
    fn multibyte_queries_and_edits_stay_on_character_boundaries() {
        let set = set_of(&["café-helper", "naïve"], CommandSyntax::Slash, true);
        let text = "日本語 /café";
        let mut menu = Menu::new();
        sync(&mut menu, text, text.len(), &set);
        assert_eq!(rows(&menu, &set), ["café-helper"]);
        let Outcome::Edit(edit) = menu.press(Key::Enter, text, &set) else {
            panic!();
        };
        let mut out = text.to_owned();
        out.replace_range(edit.range, &edit.text);
        assert_eq!(out, "日本語 /café-helper ");
    }

    fn set_at(names: &[&str], rev: u64) -> Arc<CommandSet> {
        CommandSet::new(SessionCommands {
            session: SessionId::new(),
            project: None,
            rev,
            loaded: true,
            syntax: CommandSyntax::Slash,
            commands: names
                .iter()
                .map(|n| CommandInfo::new(*n, CommandKind::Command))
                .collect(),
            truncated: false,
        })
    }

    fn highlighted_name(menu: &Menu, set: &CommandSet) -> Option<String> {
        menu.highlighted()
            .and_then(|row| set.get(row))
            .map(|c| c.name.to_string())
    }

    #[test]
    fn a_new_revision_keeps_the_highlight_on_the_same_command_not_the_same_position() {
        let old = set_at(&["compact", "init", "review"], 1);
        let mut menu = open_menu("/", &old);
        menu.press(Key::Next, "/", &old);
        menu.press(Key::Next, "/", &old);
        assert_eq!(highlighted_name(&menu, &old).as_deref(), Some("review"));

        // Commands arrive ahead of it: same query, new revision.
        let grown = set_at(&["alpha", "beta", "compact", "init", "review"], 2);
        sync(&mut menu, "/", 1, &grown);
        assert_eq!(highlighted_name(&menu, &grown).as_deref(), Some("review"));
        assert_eq!(menu.position(), 4);

        // The highlighted command went away: back to the first row.
        let shrunk = set_at(&["alpha", "init"], 3);
        sync(&mut menu, "/", 1, &shrunk);
        assert_eq!(menu.position(), 0);
        assert_eq!(highlighted_name(&menu, &shrunk).as_deref(), Some("alpha"));
    }

    #[test]
    fn the_list_goes_when_the_input_loses_the_keyboard_and_comes_back_with_it() {
        let set = set_of(&["compact", "init"], CommandSyntax::Slash, true);
        let mut menu = open_menu("/", &set);
        assert!(menu.is_open());
        let unfocused = Input {
            text: "/",
            caret: 1,
            collapsed: true,
            enabled: true,
            focused: false,
            set: Some(&set),
            discovering: false,
        };
        menu.sync(unfocused);
        assert!(!menu.is_open(), "focus went to the sidebar");
        menu.sync(Input {
            focused: true,
            ..unfocused
        });
        assert!(menu.is_open(), "focus came back");
        // Escape's dismissal does not outlive leaving and coming back.
        menu.press(Key::Escape, "/", &set);
        assert!(!menu.is_open());
        menu.sync(unfocused);
        menu.sync(Input {
            focused: true,
            ..unfocused
        });
        assert!(menu.is_open());
    }
}
