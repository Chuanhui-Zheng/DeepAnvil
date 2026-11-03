use crossterm::event::{KeyCode, KeyEvent, KeyEventKind, KeyModifiers};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ShortcutScope {
    Global,
    Editor,
    Idle,
    Running,
    Approval,
    ImageViewer,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ShortcutHint {
    pub scope: ShortcutScope,
    pub keys: &'static str,
    pub action: &'static str,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ResolvedShortcutHint {
    pub scope: ShortcutScope,
    pub keys: &'static str,
    pub action: &'static str,
    pub has_registered_binding: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ShortcutContext {
    Global,
    Editor,
    Idle,
    Running,
    Approval,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ShortcutAction {
    Global(GlobalShortcut),
    Editor(EditorShortcut),
    Idle(IdleShortcut),
    Running(RunningShortcut),
    Approval(ApprovalShortcut),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct KeyBinding {
    key: KeyCode,
    modifiers: KeyModifiers,
}

impl KeyBinding {
    pub const fn new(key: KeyCode, modifiers: KeyModifiers) -> Self {
        Self { key, modifiers }
    }

    pub fn is_press(&self, event: KeyEvent) -> bool {
        if !matches!(event.kind, KeyEventKind::Press | KeyEventKind::Repeat) {
            return false;
        }

        normalize_key_parts(self.key, self.modifiers)
            == normalize_key_parts(event.code, event.modifiers)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum GlobalShortcut {
    Cancel,
    SearchConversations,
    ToggleSideConversation,
    ToggleConsole,
    OpenTranscriptSearch,
    ToggleShortcuts,
    ScrollBottom,
    ScrollTop,
    ClearScreen,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum EditorShortcut {
    MoveLeft,
    MoveRight,
    MoveUp,
    MoveDown,
    MoveWordLeft,
    MoveWordRight,
    MoveLineStart,
    MoveLineEnd,
    DeleteBackward,
    DeleteForward,
    DeleteBackwardWord,
    DeleteForwardWord,
    ClearInput,
    DeleteToLineEnd,
    Yank,
    VimEscape,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum IdleShortcut {
    Submit,
    Newline,
    EditLatestQueued,
    HistoryPrevious,
    HistoryNext,
    ScrollUp,
    ScrollDown,
    PageUp,
    PageDown,
    HalfPageUp,
    HalfPageDown,
    Backtrack,
    ExpandToolOutput,
    ExpandAll,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RunningShortcut {
    BackgroundCurrentTurn,
    Interrupt,
    SubmitNow,
    SubmitQueued,
    Newline,
    EditLatestQueued,
    ScrollUp,
    ScrollDown,
    PageUp,
    PageDown,
    HalfPageUp,
    HalfPageDown,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ApprovalShortcut {
    SelectAllow,
    SelectDeny,
    ToggleSelection,
    Confirm,
    Approve,
    Deny,
    PreviewPageUp,
    PreviewPageDown,
}

const GLOBAL_BINDINGS: &[(GlobalShortcut, KeyBinding)] = &[
    (
        GlobalShortcut::Cancel,
        KeyBinding::new(KeyCode::Char('c'), KeyModifiers::CONTROL),
    ),
    (
        GlobalShortcut::OpenTranscriptSearch,
        KeyBinding::new(KeyCode::Char('f'), KeyModifiers::CONTROL),
    ),
    (
        GlobalShortcut::SearchConversations,
        KeyBinding::new(KeyCode::Char('s'), KeyModifiers::CONTROL),
    ),
    (
        GlobalShortcut::ToggleSideConversation,
        KeyBinding::new(KeyCode::Char('/'), KeyModifiers::CONTROL),
    ),
    (
        GlobalShortcut::ToggleConsole,
        KeyBinding::new(KeyCode::Char('t'), KeyModifiers::CONTROL),
    ),
    (
        GlobalShortcut::ToggleShortcuts,
        KeyBinding::new(KeyCode::F(1), KeyModifiers::NONE),
    ),
    (
        GlobalShortcut::ToggleShortcuts,
        KeyBinding::new(KeyCode::Char('k'), KeyModifiers::CONTROL),
    ),
    (
        GlobalShortcut::ToggleShortcuts,
        KeyBinding::new(KeyCode::Char('?'), KeyModifiers::NONE),
    ),
    (
        GlobalShortcut::ScrollBottom,
        KeyBinding::new(KeyCode::End, KeyModifiers::CONTROL),
    ),
    (
        GlobalShortcut::ScrollTop,
        KeyBinding::new(KeyCode::Home, KeyModifiers::CONTROL),
    ),
    (
        GlobalShortcut::ClearScreen,
        KeyBinding::new(KeyCode::Char('l'), KeyModifiers::CONTROL),
    ),
];

const EDITOR_BINDINGS: &[(EditorShortcut, KeyBinding)] = &[
    (
        EditorShortcut::MoveLeft,
        KeyBinding::new(KeyCode::Left, KeyModifiers::NONE),
    ),
    (
        EditorShortcut::MoveLeft,
        KeyBinding::new(KeyCode::Char('b'), KeyModifiers::CONTROL),
    ),
    (
        EditorShortcut::MoveRight,
        KeyBinding::new(KeyCode::Right, KeyModifiers::NONE),
    ),
    (
        EditorShortcut::MoveRight,
        KeyBinding::new(KeyCode::Char('f'), KeyModifiers::CONTROL),
    ),
    (
        EditorShortcut::MoveUp,
        KeyBinding::new(KeyCode::Up, KeyModifiers::NONE),
    ),
    (
        EditorShortcut::MoveUp,
        KeyBinding::new(KeyCode::Char('p'), KeyModifiers::CONTROL),
    ),
    (
        EditorShortcut::MoveDown,
        KeyBinding::new(KeyCode::Down, KeyModifiers::NONE),
    ),
    (
        EditorShortcut::MoveDown,
        KeyBinding::new(KeyCode::Char('n'), KeyModifiers::CONTROL),
    ),
    (
        EditorShortcut::MoveWordLeft,
        KeyBinding::new(KeyCode::Char('b'), KeyModifiers::ALT),
    ),
    (
        EditorShortcut::MoveWordLeft,
        KeyBinding::new(KeyCode::Left, KeyModifiers::ALT),
    ),
    (
        EditorShortcut::MoveWordLeft,
        KeyBinding::new(KeyCode::Left, KeyModifiers::CONTROL),
    ),
    (
        EditorShortcut::MoveWordRight,
        KeyBinding::new(KeyCode::Char('f'), KeyModifiers::ALT),
    ),
    (
        EditorShortcut::MoveWordRight,
        KeyBinding::new(KeyCode::Right, KeyModifiers::ALT),
    ),
    (
        EditorShortcut::MoveWordRight,
        KeyBinding::new(KeyCode::Right, KeyModifiers::CONTROL),
    ),
    (
        EditorShortcut::MoveLineStart,
        KeyBinding::new(KeyCode::Home, KeyModifiers::NONE),
    ),
    (
        EditorShortcut::MoveLineStart,
        KeyBinding::new(KeyCode::Char('a'), KeyModifiers::CONTROL),
    ),
    (
        EditorShortcut::MoveLineEnd,
        KeyBinding::new(KeyCode::End, KeyModifiers::NONE),
    ),
    (
        EditorShortcut::MoveLineEnd,
        KeyBinding::new(KeyCode::Char('e'), KeyModifiers::CONTROL),
    ),
    (
        EditorShortcut::DeleteBackward,
        KeyBinding::new(KeyCode::Backspace, KeyModifiers::NONE),
    ),
    (
        EditorShortcut::DeleteBackward,
        KeyBinding::new(KeyCode::Char('h'), KeyModifiers::CONTROL),
    ),
    (
        EditorShortcut::DeleteForward,
        KeyBinding::new(KeyCode::Delete, KeyModifiers::NONE),
    ),
    (
        EditorShortcut::DeleteForward,
        KeyBinding::new(KeyCode::Char('d'), KeyModifiers::CONTROL),
    ),
    (
        EditorShortcut::DeleteBackwardWord,
        KeyBinding::new(KeyCode::Char('w'), KeyModifiers::CONTROL),
    ),
    (
        EditorShortcut::DeleteBackwardWord,
        KeyBinding::new(KeyCode::Backspace, KeyModifiers::ALT),
    ),
    (
        EditorShortcut::DeleteBackwardWord,
        KeyBinding::new(KeyCode::Backspace, KeyModifiers::CONTROL),
    ),
    (
        EditorShortcut::DeleteForwardWord,
        KeyBinding::new(KeyCode::Char('d'), KeyModifiers::ALT),
    ),
    (
        EditorShortcut::DeleteForwardWord,
        KeyBinding::new(KeyCode::Delete, KeyModifiers::ALT),
    ),
    (
        EditorShortcut::DeleteForwardWord,
        KeyBinding::new(KeyCode::Delete, KeyModifiers::CONTROL),
    ),
    (
        EditorShortcut::ClearInput,
        KeyBinding::new(KeyCode::Char('u'), KeyModifiers::CONTROL),
    ),
    (
        EditorShortcut::DeleteToLineEnd,
        KeyBinding::new(KeyCode::Char('k'), KeyModifiers::CONTROL),
    ),
    (
        EditorShortcut::Yank,
        KeyBinding::new(KeyCode::Char('y'), KeyModifiers::CONTROL),
    ),
    (
        EditorShortcut::VimEscape,
        KeyBinding::new(KeyCode::Esc, KeyModifiers::NONE),
    ),
];

const IDLE_BINDINGS: &[(IdleShortcut, KeyBinding)] = &[
    (
        IdleShortcut::Submit,
        KeyBinding::new(KeyCode::Enter, KeyModifiers::NONE),
    ),
    (
        IdleShortcut::Newline,
        KeyBinding::new(KeyCode::Enter, KeyModifiers::SHIFT),
    ),
    (
        IdleShortcut::Newline,
        KeyBinding::new(KeyCode::Enter, KeyModifiers::ALT),
    ),
    (
        IdleShortcut::Newline,
        KeyBinding::new(KeyCode::Char('j'), KeyModifiers::CONTROL),
    ),
    (
        IdleShortcut::EditLatestQueued,
        KeyBinding::new(KeyCode::Up, KeyModifiers::ALT),
    ),
    (
        IdleShortcut::HistoryPrevious,
        KeyBinding::new(KeyCode::Char('p'), KeyModifiers::CONTROL),
    ),
    (
        IdleShortcut::HistoryNext,
        KeyBinding::new(KeyCode::Char('n'), KeyModifiers::CONTROL),
    ),
    (
        IdleShortcut::HistoryPrevious,
        KeyBinding::new(KeyCode::Up, KeyModifiers::NONE),
    ),
    (
        IdleShortcut::HistoryNext,
        KeyBinding::new(KeyCode::Down, KeyModifiers::NONE),
    ),
    (
        IdleShortcut::PageUp,
        KeyBinding::new(KeyCode::PageUp, KeyModifiers::NONE),
    ),
    (
        IdleShortcut::PageDown,
        KeyBinding::new(KeyCode::PageDown, KeyModifiers::NONE),
    ),
    (
        IdleShortcut::HalfPageUp,
        KeyBinding::new(KeyCode::Char('u'), KeyModifiers::CONTROL),
    ),
    (
        IdleShortcut::HalfPageDown,
        KeyBinding::new(KeyCode::Char('d'), KeyModifiers::CONTROL),
    ),
    (
        IdleShortcut::Backtrack,
        KeyBinding::new(KeyCode::Esc, KeyModifiers::NONE),
    ),
    // Not printable keys: `e`/`E` swallowed the first letter of a message
    // whenever a row could expand.
    (
        IdleShortcut::ExpandToolOutput,
        KeyBinding::new(KeyCode::Char('o'), KeyModifiers::CONTROL),
    ),
    (
        IdleShortcut::ExpandAll,
        KeyBinding::new(
            KeyCode::Char('o'),
            KeyModifiers::CONTROL.union(KeyModifiers::SHIFT),
        ),
    ),
];

const RUNNING_BINDINGS: &[(RunningShortcut, KeyBinding)] = &[
    (
        RunningShortcut::BackgroundCurrentTurn,
        KeyBinding::new(KeyCode::Char('b'), KeyModifiers::CONTROL),
    ),
    (
        RunningShortcut::Interrupt,
        KeyBinding::new(KeyCode::Esc, KeyModifiers::NONE),
    ),
    (
        RunningShortcut::Interrupt,
        KeyBinding::new(KeyCode::Char('g'), KeyModifiers::CONTROL),
    ),
    (
        RunningShortcut::SubmitNow,
        KeyBinding::new(KeyCode::Enter, KeyModifiers::CONTROL),
    ),
    (
        RunningShortcut::SubmitQueued,
        KeyBinding::new(KeyCode::Enter, KeyModifiers::NONE),
    ),
    (
        RunningShortcut::Newline,
        KeyBinding::new(KeyCode::Enter, KeyModifiers::SHIFT),
    ),
    (
        RunningShortcut::Newline,
        KeyBinding::new(KeyCode::Enter, KeyModifiers::ALT),
    ),
    (
        RunningShortcut::Newline,
        KeyBinding::new(KeyCode::Char('j'), KeyModifiers::CONTROL),
    ),
    (
        RunningShortcut::EditLatestQueued,
        KeyBinding::new(KeyCode::Up, KeyModifiers::ALT),
    ),
    (
        RunningShortcut::ScrollUp,
        KeyBinding::new(KeyCode::Up, KeyModifiers::NONE),
    ),
    (
        RunningShortcut::ScrollDown,
        KeyBinding::new(KeyCode::Down, KeyModifiers::NONE),
    ),
    (
        RunningShortcut::PageUp,
        KeyBinding::new(KeyCode::PageUp, KeyModifiers::NONE),
    ),
    (
        RunningShortcut::PageDown,
        KeyBinding::new(KeyCode::PageDown, KeyModifiers::NONE),
    ),
    (
        RunningShortcut::HalfPageUp,
        KeyBinding::new(KeyCode::Char('u'), KeyModifiers::CONTROL),
    ),
    (
        RunningShortcut::HalfPageDown,
        KeyBinding::new(KeyCode::Char('d'), KeyModifiers::CONTROL),
    ),
];

const APPROVAL_BINDINGS: &[(ApprovalShortcut, KeyBinding)] = &[
    (
        ApprovalShortcut::SelectAllow,
        KeyBinding::new(KeyCode::Up, KeyModifiers::NONE),
    ),
    (
        ApprovalShortcut::SelectAllow,
        KeyBinding::new(KeyCode::Char('k'), KeyModifiers::NONE),
    ),
    (
        ApprovalShortcut::SelectDeny,
        KeyBinding::new(KeyCode::Down, KeyModifiers::NONE),
    ),
    (
        ApprovalShortcut::SelectDeny,
        KeyBinding::new(KeyCode::Char('j'), KeyModifiers::NONE),
    ),
    (
        ApprovalShortcut::ToggleSelection,
        KeyBinding::new(KeyCode::Tab, KeyModifiers::NONE),
    ),
    (
        ApprovalShortcut::ToggleSelection,
        KeyBinding::new(KeyCode::BackTab, KeyModifiers::NONE),
    ),
    (
        ApprovalShortcut::ToggleSelection,
        KeyBinding::new(KeyCode::BackTab, KeyModifiers::SHIFT),
    ),
    (
        ApprovalShortcut::Confirm,
        KeyBinding::new(KeyCode::Enter, KeyModifiers::NONE),
    ),
    (
        ApprovalShortcut::Approve,
        KeyBinding::new(KeyCode::Char('y'), KeyModifiers::NONE),
    ),
    (
        ApprovalShortcut::Approve,
        KeyBinding::new(KeyCode::Char('a'), KeyModifiers::NONE),
    ),
    (
        ApprovalShortcut::Deny,
        KeyBinding::new(KeyCode::Char('n'), KeyModifiers::NONE),
    ),
    (
        ApprovalShortcut::Deny,
        KeyBinding::new(KeyCode::Char('d'), KeyModifiers::NONE),
    ),
    (
        ApprovalShortcut::Deny,
        KeyBinding::new(KeyCode::Esc, KeyModifiers::NONE),
    ),
    (
        ApprovalShortcut::PreviewPageUp,
        KeyBinding::new(KeyCode::PageUp, KeyModifiers::NONE),
    ),
    (
        ApprovalShortcut::PreviewPageDown,
        KeyBinding::new(KeyCode::PageDown, KeyModifiers::NONE),
    ),
];

pub fn resolve_shortcut(context: ShortcutContext, event: KeyEvent) -> Option<ShortcutAction> {
    match context {
        ShortcutContext::Global => global_shortcut(event).map(ShortcutAction::Global),
        ShortcutContext::Editor => editor_shortcut(event).map(ShortcutAction::Editor),
        ShortcutContext::Idle => idle_shortcut(event).map(ShortcutAction::Idle),
        ShortcutContext::Running => running_shortcut(event).map(ShortcutAction::Running),
        ShortcutContext::Approval => approval_shortcut(event).map(ShortcutAction::Approval),
    }
}

pub fn global_shortcut(event: KeyEvent) -> Option<GlobalShortcut> {
    match_binding(event, GLOBAL_BINDINGS)
}

pub fn editor_shortcut(event: KeyEvent) -> Option<EditorShortcut> {
    match_binding(event, EDITOR_BINDINGS)
}

pub fn idle_shortcut(event: KeyEvent) -> Option<IdleShortcut> {
    match_binding(event, IDLE_BINDINGS)
}

pub fn running_shortcut(event: KeyEvent) -> Option<RunningShortcut> {
    match_binding(event, RUNNING_BINDINGS)
}

pub fn approval_shortcut(event: KeyEvent) -> Option<ApprovalShortcut> {
    match_binding(event, APPROVAL_BINDINGS)
}

pub fn shortcut_hints() -> impl Iterator<Item = ResolvedShortcutHint> {
    SHORTCUT_HINTS.iter().map(|hint| ResolvedShortcutHint {
        scope: hint.scope,
        keys: hint.keys,
        action: hint.action,
        has_registered_binding: scope_has_registered_binding(hint.scope),
    })
}

pub const SHORTCUT_HINTS: &[ShortcutHint] = &[
    ShortcutHint {
        scope: ShortcutScope::Global,
        keys: "ctrl+/",
        action: "open or return from side conversation",
    },
    ShortcutHint {
        scope: ShortcutScope::Global,
        keys: "ctrl+t",
        action: "open or close the console",
    },
    ShortcutHint {
        scope: ShortcutScope::Global,
        keys: "ctrl+f",
        action: "find in transcript when input is empty",
    },
    ShortcutHint {
        scope: ShortcutScope::Global,
        keys: "ctrl+s",
        action: "search conversations",
    },
    ShortcutHint {
        scope: ShortcutScope::Global,
        keys: "? / F1 / ctrl+k",
        action: "show this help (input must be empty)",
    },
    ShortcutHint {
        scope: ShortcutScope::Global,
        keys: "ctrl+c",
        action: "cancel and quit",
    },
    ShortcutHint {
        scope: ShortcutScope::Global,
        keys: "ctrl+home/end",
        action: "jump to top or bottom",
    },
    ShortcutHint {
        scope: ShortcutScope::Global,
        keys: "ctrl+l",
        action: "clear screen",
    },
    ShortcutHint {
        scope: ShortcutScope::Global,
        keys: "shift+tab",
        action: "cycle approval mode",
    },
    ShortcutHint {
        scope: ShortcutScope::Editor,
        keys: "ctrl+a/e",
        action: "move to line start or end",
    },
    ShortcutHint {
        scope: ShortcutScope::Editor,
        keys: "ctrl+b/f / alt+b/f",
        action: "move by character or word",
    },
    ShortcutHint {
        scope: ShortcutScope::Editor,
        keys: "ctrl+w/d/k/u",
        action: "delete word, character, line end, or clear input",
    },
    ShortcutHint {
        scope: ShortcutScope::Editor,
        keys: "ctrl+v / win alt+v",
        action: "attach image from clipboard",
    },
    ShortcutHint {
        scope: ShortcutScope::Editor,
        keys: "enter on image",
        action: "open image preview",
    },
    ShortcutHint {
        scope: ShortcutScope::ImageViewer,
        keys: "+/- · arrows · 0",
        action: "zoom, pan, or fit image",
    },
    ShortcutHint {
        scope: ShortcutScope::Idle,
        keys: "enter",
        action: "send message",
    },
    ShortcutHint {
        scope: ShortcutScope::Idle,
        keys: "alt+enter / shift+enter",
        action: "insert newline",
    },
    ShortcutHint {
        scope: ShortcutScope::Idle,
        keys: "alt+up",
        action: "edit latest queued message",
    },
    ShortcutHint {
        scope: ShortcutScope::Idle,
        keys: "up/down / ctrl+p/ctrl+n",
        action: "history when empty; otherwise edit input",
    },
    ShortcutHint {
        scope: ShortcutScope::Idle,
        keys: "pgup/pgdn",
        action: "scroll one page",
    },
    ShortcutHint {
        scope: ShortcutScope::Idle,
        keys: "ctrl+u",
        action: "clear input, or scroll half page when empty",
    },
    ShortcutHint {
        scope: ShortcutScope::Idle,
        keys: "ctrl+d",
        action: "delete forward, or scroll when input is empty",
    },
    ShortcutHint {
        scope: ShortcutScope::Idle,
        keys: "esc",
        action: "clear draft (up restores it); else backtrack",
    },
    ShortcutHint {
        scope: ShortcutScope::Idle,
        keys: "ctrl+o · ctrl+shift+o",
        action: "expand latest tool output · expand all",
    },
    ShortcutHint {
        scope: ShortcutScope::Running,
        keys: "ctrl+b",
        action: "move left, or background when input is empty",
    },
    ShortcutHint {
        scope: ShortcutScope::Running,
        keys: "esc / ctrl+g",
        action: "interrupt current turn",
    },
    ShortcutHint {
        scope: ShortcutScope::Running,
        keys: "enter",
        action: "queue follow-up",
    },
    ShortcutHint {
        scope: ShortcutScope::Running,
        keys: "ctrl+enter",
        action: "send now: the running turn reads it after its current step (needs a terminal with the kitty keyboard protocol)",
    },
    ShortcutHint {
        scope: ShortcutScope::Running,
        keys: "alt+enter / shift+enter",
        action: "insert newline",
    },
    ShortcutHint {
