use std::time::{Duration, Instant};

use deepanvil_core::config::VimInsertEscapeSequence;
use ratatui::style::{Modifier, Style};
use ratatui::widgets::Block;
use ratatui_textarea::{CursorMove, DataCursor, Input, Key, TextArea};

use crate::composer_textarea::{composer_input, move_composer_cursor};
use crate::theme::Theme;
use crate::vim_command::{
    VimCommand, VimCommandParser, VimCommandResolution, VimMotion, VimRegisterSelector,
    VimVisualCommand, VimVisualResolution,
};

const MAX_VIM_PASTE_BYTES: usize = 1024 * 1024;
const VIM_INSERT_ESCAPE_WINDOW: Duration = Duration::from_millis(500);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct PendingInsertEscape {
    character: char,
    deadline: Instant,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum PendingInsertEscapeFlow {
    NoPending,
    Flushed,
    Consumed,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum VimRegisterKind {
    Characterwise,
    Linewise,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct VimRegisterValue {
    text: String,
    kind: VimRegisterKind,
}

#[derive(Clone, Debug)]
struct VimRegisterBank {
    unnamed: Option<VimRegisterValue>,
    named: [Option<VimRegisterValue>; 26],
    /// How many times a register was written.
    writes: u64,
}

impl Default for VimRegisterBank {
    fn default() -> Self {
        Self {
            unnamed: None,
            named: std::array::from_fn(|_| None),
            writes: 0,
        }
    }
}

impl VimRegisterBank {
    fn read(&self, selector: VimRegisterSelector) -> Option<&VimRegisterValue> {
        match selector {
            VimRegisterSelector::Unnamed => self.unnamed.as_ref(),
            VimRegisterSelector::Named(index) => {
                self.named.get(index as usize).and_then(Option::as_ref)
            }
        }
    }

    fn write(&mut self, selector: VimRegisterSelector, value: VimRegisterValue) {
        self.writes = self.writes.wrapping_add(1);
        self.unnamed = Some(value.clone());
        if let VimRegisterSelector::Named(index) = selector
            && let Some(slot) = self.named.get_mut(index as usize)
        {
            *slot = Some(value);
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
struct VimCommandOutcome {
    redraw: bool,
    text_changed: bool,
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum RepeatableChange {
    DeleteChars {
        count: usize,
        register: VimRegisterSelector,
    },
    DeleteToEnd {
        register: VimRegisterSelector,
    },
    DeleteLines {
        count: usize,
        register: VimRegisterSelector,
    },
    Paste {
        count: usize,
        register: VimRegisterSelector,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum VimTranscriptSearchIntent {
    Open,
    Next,
    Previous,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum VimMode {
    Insert,
    Normal,
    Visual,
}

#[derive(Clone, Debug)]
pub struct VimState {
    pub enabled: bool,
    pub mode: VimMode,
    parser: VimCommandParser,
    registers: VimRegisterBank,
    last_change: Option<RepeatableChange>,
    insert_escape: Option<VimInsertEscapeSequence>,
    pending_insert_escape: Option<PendingInsertEscape>,
}

impl VimState {
    pub fn new(enabled: bool) -> Self {
        Self::with_insert_escape(enabled, None)
    }

    pub fn with_insert_escape(
        enabled: bool,
        insert_escape: Option<VimInsertEscapeSequence>,
    ) -> Self {
        Self {
            enabled,
            mode: if enabled {
                VimMode::Normal
            } else {
                VimMode::Insert
            },
            parser: VimCommandParser::default(),
            registers: VimRegisterBank::default(),
            last_change: None,
            insert_escape,
            pending_insert_escape: None,
        }
    }

    /// The text each register holds.
    pub(crate) fn register_texts(&self) -> impl Iterator<Item = &str> {
        self.registers
            .unnamed
            .iter()
            .chain(self.registers.named.iter().flatten())
            .map(|value| value.text.as_str())
    }

    /// The first key of the insert escape, while the next key has yet to tell
    /// what it is, with when it stops waiting: each such key's own.
    pub(crate) fn held_key(&self) -> Option<(char, Instant)> {
        self.pending_insert_escape
            .map(|pending| (pending.character, pending.deadline))
    }

    /// How many times a register was written, and what the last write put
    /// in: each write puts it in the unnamed register too.
    pub(crate) fn register_writes(&self) -> (u64, Option<&str>) {
        (
            self.registers.writes,
            self.registers
                .unnamed
                .as_ref()
                .map(|value| value.text.as_str()),
        )
    }

    /// Label for the status bar; `None` when vim mode is off.
    pub fn status_label(&self) -> Option<&'static str> {
        if !self.enabled {
            return None;
        }
        Some(match self.mode {
            VimMode::Insert => "INSERT",
            VimMode::Normal => "NORMAL",
            VimMode::Visual => "VISUAL",
        })
    }

    /// The composer has no block any more: the rules and prompt are drawn by
    /// `ui::render_composer`. Only the cursor style follows the vim mode.
    pub fn configure_textarea(&self, textarea: &mut TextArea<'_>, theme: &Theme) {
        textarea.set_block(Block::default());
        let cursor_color = match self.mode {
            VimMode::Insert => theme.border,
            VimMode::Normal => theme.warning,
            VimMode::Visual => theme.approval,
        };
        textarea.set_cursor_style(
            Style::default()
                .fg(cursor_color)
                .add_modifier(Modifier::REVERSED),
        );
    }

    pub(crate) fn transcript_search_intent(
        &self,
        key: crossterm::event::KeyCode,
    ) -> Option<VimTranscriptSearchIntent> {
        if !self.enabled || self.mode != VimMode::Normal {
            return None;
        }
        match key {
            crossterm::event::KeyCode::Char('/') => Some(VimTranscriptSearchIntent::Open),
            crossterm::event::KeyCode::Char('n') => Some(VimTranscriptSearchIntent::Next),
            crossterm::event::KeyCode::Char('N') => Some(VimTranscriptSearchIntent::Previous),
            _ => None,
        }
    }

    pub fn reset_insert(&mut self, textarea: &mut TextArea<'_>, theme: &Theme) {
        self.flush_pending_insert_escape(textarea);
        self.cancel_pending_command();
        self.mode = if self.enabled {
            VimMode::Normal
        } else {
            VimMode::Insert
        };
        textarea.cancel_selection();
        self.configure_textarea(textarea, theme);
    }

    pub fn handle(&mut self, input: Input, textarea: &mut TextArea<'_>, theme: &Theme) -> bool {
        self.handle_at(input, textarea, theme, Instant::now())
    }

    pub fn handle_at(
        &mut self,
        input: Input,
        textarea: &mut TextArea<'_>,
        theme: &Theme,
        now: Instant,
    ) -> bool {
        if !self.enabled {
            return composer_input(textarea, input);
        }

        let changed = match self.mode {
            VimMode::Insert => self.handle_insert_at(input, textarea, now),
            VimMode::Normal | VimMode::Visual => self.handle_command(input, textarea),
        };
        self.configure_textarea(textarea, theme);
        changed
    }

    pub(crate) fn cancel_pending_command(&mut self) {
        self.parser.reset();
    }

    pub(crate) fn resolve_pending_insert_escape(
        &mut self,
        input: &Input,
        now: Instant,
        textarea: &mut TextArea<'_>,
    ) -> PendingInsertEscapeFlow {
        let Some(pending) = self.pending_insert_escape.take() else {
            return PendingInsertEscapeFlow::NoPending;
        };
        if self.mode == VimMode::Insert
            && now <= pending.deadline
            && !input.ctrl
            && !input.alt
            && self
                .insert_escape
                .as_ref()
                .is_some_and(|sequence| input.key == Key::Char(sequence.second()))
        {
            self.mode = VimMode::Normal;
            textarea.cancel_selection();
            return PendingInsertEscapeFlow::Consumed;
        }
        textarea.insert_char(pending.character);
        PendingInsertEscapeFlow::Flushed
    }

    pub(crate) fn flush_pending_insert_escape(&mut self, textarea: &mut TextArea<'_>) -> bool {
        let Some(pending) = self.pending_insert_escape.take() else {
            return false;
        };
        textarea.insert_char(pending.character);
        true
    }

    pub(crate) fn flush_expired_insert_escape(
        &mut self,
        now: Instant,
        textarea: &mut TextArea<'_>,
    ) -> bool {
        if self
            .pending_insert_escape
            .is_some_and(|pending| now > pending.deadline)
        {
            return self.flush_pending_insert_escape(textarea);
        }
        false
    }

    fn handle_insert_at(
        &mut self,
        input: Input,
        textarea: &mut TextArea<'_>,
        now: Instant,
    ) -> bool {
        match self.resolve_pending_insert_escape(&input, now, textarea) {
            PendingInsertEscapeFlow::Consumed => return true,
            PendingInsertEscapeFlow::Flushed | PendingInsertEscapeFlow::NoPending => {}
        }

        if input.key == Key::Esc {
            self.cancel_pending_command();
            self.mode = VimMode::Normal;
            textarea.cancel_selection();
            return true;
        }

        if !input.ctrl
            && !input.alt
            && let Some(sequence) = self.insert_escape.as_ref()
            && input.key == Key::Char(sequence.first())
        {
            self.pending_insert_escape = Some(PendingInsertEscape {
                character: sequence.first(),
                deadline: now + VIM_INSERT_ESCAPE_WINDOW,
            });
            return true;
        }
        composer_input(textarea, input)
    }

    fn handle_command(&mut self, input: Input, textarea: &mut TextArea<'_>) -> bool {
        if input.key == Key::Esc {
            self.cancel_pending_command();
            self.mode = VimMode::Normal;
            textarea.cancel_selection();
            return true;
        }

        let outcome = match self.mode {
            VimMode::Normal => self.handle_normal(input, textarea),
            VimMode::Visual => self.handle_visual(input, textarea),
            VimMode::Insert => unreachable!(),
        };
        outcome.redraw
    }

    fn handle_normal(&mut self, input: Input, textarea: &mut TextArea<'_>) -> VimCommandOutcome {
        match self.parser.resolve_normal(input.clone()) {
            VimCommandResolution::Pending | VimCommandResolution::Consumed => {
                return VimCommandOutcome::default();
            }
            VimCommandResolution::Execute(command) => {
                return self.execute_command(command, textarea);
            }
            VimCommandResolution::Unhandled => {}
        }

        let redraw = match input {
            Input {
                key: Key::Char('^'),
                ..
            } => move_cursor(textarea, CursorMove::Head, false),
            Input {
                key: Key::Char('$'),
                ..
            } => move_cursor(textarea, CursorMove::End, false),
            Input {
                key: Key::Char('i'),
                ..
            } => {
                textarea.cancel_selection();
                self.mode = VimMode::Insert;
                true
            }
            Input {
                key: Key::Char('a'),
                ..
            } => {
                textarea.cancel_selection();
                move_composer_cursor(textarea, CursorMove::Forward, None);
                self.mode = VimMode::Insert;
                true
            }
            Input {
                key: Key::Char('A'),
                ..
            } => {
                textarea.cancel_selection();
                textarea.move_cursor(CursorMove::End);
                self.mode = VimMode::Insert;
                true
            }
            Input {
                key: Key::Char('o'),
                ..
            } => {
                textarea.cancel_selection();
                textarea.move_cursor(CursorMove::End);
                textarea.insert_newline();
                self.mode = VimMode::Insert;
                true
            }
            Input {
                key: Key::Char('O'),
                ..
            } => {
                textarea.cancel_selection();
                textarea.move_cursor(CursorMove::Head);
                textarea.insert_newline();
                textarea.move_cursor(CursorMove::Up);
                self.mode = VimMode::Insert;
                true
            }
            Input {
                key: Key::Char('v'),
                ..
            } => {
                textarea.start_selection();
                self.mode = VimMode::Visual;
                true
            }
            Input {
                key: Key::Char('u'),
                ctrl: false,
                ..
            } => textarea.undo(),
            Input {
                key: Key::Char('r'),
                ctrl: true,
                ..
            } => textarea.redo(),
            _ => false,
        };
        VimCommandOutcome {
            redraw,
            text_changed: false,
        }
    }

    fn handle_visual(&mut self, input: Input, textarea: &mut TextArea<'_>) -> VimCommandOutcome {
        match self.parser.resolve_visual(input.clone()) {
            VimVisualResolution::Pending | VimVisualResolution::Consumed => {
                return VimCommandOutcome::default();
            }
            VimVisualResolution::Execute(command) => {
                let (register, change, delete) = match command {
                    VimVisualCommand::Yank(register) => (register, false, false),
                    VimVisualCommand::Delete(register) => (register, false, true),
                    VimVisualCommand::Change(register) => (register, true, true),
                };
                let has_selection = textarea
                    .selection_range()
                    .is_some_and(|(start, end)| start != end);
                let changed = if !has_selection {
                    false
                } else if delete {
                    textarea.cut()
                } else {
                    textarea.copy();
                    false
                };
                if has_selection {
                    let text = textarea.yank_text();
                    if !text.is_empty() {
                        self.registers.write(
                            register,
                            VimRegisterValue {
                                text,
                                kind: VimRegisterKind::Characterwise,
                            },
                        );
                    }
                }
                textarea.cancel_selection();
                self.mode = if change {
                    VimMode::Insert
                } else {
                    VimMode::Normal
                };
                return VimCommandOutcome {
                    redraw: true,
                    text_changed: changed,
                };
            }
            VimVisualResolution::Unhandled => {}
        }

        let redraw = match input {
            Input {
                key: Key::Char('h'),
                ..
            } => move_cursor(textarea, CursorMove::Back, true),
            Input {
                key: Key::Char('j'),
                ..
            } => move_cursor(textarea, CursorMove::Down, true),
            Input {
                key: Key::Char('k'),
                ..
            } => move_cursor(textarea, CursorMove::Up, true),
            Input {
                key: Key::Char('l'),
                ..
            } => move_cursor(textarea, CursorMove::Forward, true),
            Input {
                key: Key::Char('w'),
                ..
            } => move_cursor(textarea, CursorMove::WordForward, true),
            Input {
                key: Key::Char('e'),
                ..
            } => move_cursor(textarea, CursorMove::WordEnd, true),
            Input {
                key: Key::Char('b'),
                ctrl: false,
                ..
            } => move_cursor(textarea, CursorMove::WordBack, true),
            Input {
                key: Key::Char('^'),
                ..
            } => move_cursor(textarea, CursorMove::Head, true),
            Input {
                key: Key::Char('$'),
                ..
            } => move_cursor(textarea, CursorMove::End, true),
            Input {
                key: Key::Char('v'),
                ..
            } => {
                textarea.cancel_selection();
                self.mode = VimMode::Normal;
                true
            }
            _ => false,
        };
        VimCommandOutcome {
            redraw,
            text_changed: false,
        }
    }

    fn execute_command(
        &mut self,
        command: VimCommand,
        textarea: &mut TextArea<'_>,
    ) -> VimCommandOutcome {
        if let VimCommand::Repeat { count } = command {
            return self.repeat_change(textarea, count);
        }
        let repeatable = repeatable_change(&command);
        let outcome = self.execute_command_without_repeat(command, textarea);
        if outcome.text_changed
            && let Some(change) = repeatable
        {
            self.last_change = Some(change);
        }
        outcome
    }

    fn execute_command_without_repeat(
        &mut self,
        command: VimCommand,
        textarea: &mut TextArea<'_>,
    ) -> VimCommandOutcome {
        match command {
            VimCommand::Motion { motion, count } => VimCommandOutcome {
                redraw: execute_motion(textarea, motion, count, false),
                text_changed: false,
            },
            VimCommand::GotoLine { one_based } => {
                match one_based {
                    Some(line) => move_to_row_head(textarea, line.saturating_sub(1)),
                    None => textarea.move_cursor(CursorMove::Bottom),
                }
                VimCommandOutcome {
                    redraw: true,
                    text_changed: false,
                }
            }
            VimCommand::DeleteChars { count, register } => {
                let deleted = delete_chars(textarea, count);
                if let Some(text) = deleted {
                    self.registers.write(
                        register,
                        VimRegisterValue {
                            text,
                            kind: VimRegisterKind::Characterwise,
                        },
                    );
                    VimCommandOutcome {
                        redraw: true,
                        text_changed: true,
                    }
                } else {
                    VimCommandOutcome::default()
                }
            }
            VimCommand::DeleteToEnd { register } => {
                let deleted = delete_to_end(textarea);
                if let Some(text) = deleted.as_ref() {
                    self.registers.write(
                        register,
                        VimRegisterValue {
                            text: text.clone(),
                            kind: VimRegisterKind::Characterwise,
                        },
                    );
                }
                VimCommandOutcome {
                    redraw: deleted.is_some(),
                    text_changed: deleted.is_some(),
                }
            }
            VimCommand::ChangeToEnd { register } => {
                let deleted = delete_to_end(textarea);
                if let Some(text) = deleted.as_ref() {
                    self.registers.write(
                        register,
                        VimRegisterValue {
                            text: text.clone(),
                            kind: VimRegisterKind::Characterwise,
                        },
                    );
                }
                textarea.cancel_selection();
                self.mode = VimMode::Insert;
                VimCommandOutcome {
                    redraw: true,
                    text_changed: deleted.is_some(),
                }
            }
            VimCommand::DeleteLines { count, register } => {
                let deleted = delete_lines(textarea, count);
                if let Some(text) = deleted {
                    self.registers.write(
                        register,
                        VimRegisterValue {
                            text,
                            kind: VimRegisterKind::Linewise,
                        },
                    );
                    VimCommandOutcome {
                        redraw: true,
                        text_changed: true,
                    }
                } else {
                    VimCommandOutcome::default()
                }
            }
            VimCommand::YankLines { count, register } => {
                self.registers.write(
                    register,
                    VimRegisterValue {
                        text: yank_lines(textarea, count),
                        kind: VimRegisterKind::Linewise,
                    },
                );
                VimCommandOutcome {
                    redraw: true,
                    text_changed: false,
                }
            }
            VimCommand::Paste { count, register } => {
                let changed = self
                    .registers
                    .read(register)
                    .cloned()
                    .is_some_and(|value| paste_register(textarea, &value, count));
                VimCommandOutcome {
                    redraw: changed,
                    text_changed: changed,
                }
            }
            VimCommand::Repeat { .. } => {
                unreachable!("repeat is handled by execute_command")
            }
        }
    }

    fn repeat_change(
        &mut self,
        textarea: &mut TextArea<'_>,
        multiplier: usize,
    ) -> VimCommandOutcome {
        let Some(change) = self.last_change.clone() else {
            return VimCommandOutcome::default();
        };
        match change {
            RepeatableChange::DeleteChars { count, register } => self
                .execute_command_without_repeat(
                    VimCommand::DeleteChars {
                        count: multiplied_count(count, multiplier),
                        register,
                    },
                    textarea,
                ),
            RepeatableChange::DeleteToEnd { register } => {
                let mut outcome = VimCommandOutcome::default();
                for _ in 0..multiplier.min(crate::vim_command::MAX_VIM_COUNT) {
                    let next = self.execute_command_without_repeat(
                        VimCommand::DeleteToEnd { register },
                        textarea,
                    );
                    outcome.redraw |= next.redraw;
                    outcome.text_changed |= next.text_changed;
                    if !next.text_changed {
                        break;
                    }
                }
                outcome
            }
            RepeatableChange::DeleteLines { count, register } => self
                .execute_command_without_repeat(
                    VimCommand::DeleteLines {
                        count: multiplied_count(count, multiplier),
                        register,
                    },
                    textarea,
                ),
            RepeatableChange::Paste { count, register } => self.execute_command_without_repeat(
                VimCommand::Paste {
                    count: multiplied_count(count, multiplier),
                    register,
                },
                textarea,
            ),
        }
    }
}

fn repeatable_change(command: &VimCommand) -> Option<RepeatableChange> {
    match *command {
        VimCommand::DeleteChars { count, register } => {
            Some(RepeatableChange::DeleteChars { count, register })
        }
        VimCommand::DeleteToEnd { register } => Some(RepeatableChange::DeleteToEnd { register }),
        VimCommand::DeleteLines { count, register } => {
            Some(RepeatableChange::DeleteLines { count, register })
        }
        VimCommand::Paste { count, register } => Some(RepeatableChange::Paste { count, register }),
        _ => None,
    }
}

fn multiplied_count(base: usize, multiplier: usize) -> usize {
    base.saturating_mul(multiplier)
        .min(crate::vim_command::MAX_VIM_COUNT)
}

fn move_to_line_head(textarea: &mut TextArea<'_>) {
    textarea.move_cursor(CursorMove::Head);
}

fn move_to_line_end(textarea: &mut TextArea<'_>) {
    textarea.move_cursor(CursorMove::End);
}

fn move_to_row_head(textarea: &mut TextArea<'_>, row: usize) {
    textarea.move_cursor(CursorMove::Top);
    for _ in 0..row.min(textarea.lines().len().saturating_sub(1)) {
        textarea.move_cursor(CursorMove::Down);
    }
    move_to_line_head(textarea);
}

fn execute_motion(
    textarea: &mut TextArea<'_>,
    motion: VimMotion,
    count: usize,
    visual: bool,
) -> bool {
    if motion == VimMotion::LineHead {
        if visual && textarea.selection_range().is_none() {
            textarea.start_selection();
        }
        move_to_line_head(textarea);
        return true;
    }
    let movement = match motion {
        VimMotion::Back => CursorMove::Back,
        VimMotion::Down => CursorMove::Down,
        VimMotion::Up => CursorMove::Up,
        VimMotion::Forward => CursorMove::Forward,
        VimMotion::WordForward => CursorMove::WordForward,
        VimMotion::WordEnd => CursorMove::WordEnd,
        VimMotion::WordBack => CursorMove::WordBack,
        VimMotion::LineHead => unreachable!(),
    };
    for _ in 0..count {
        move_cursor(textarea, movement, visual);
    }
    true
}

fn selected_line_text(textarea: &TextArea<'_>, count: usize) -> (usize, String) {
    let start = textarea.cursor().0;
    let available = textarea.lines().len().saturating_sub(start);
    let count = count.max(1).min(available);
