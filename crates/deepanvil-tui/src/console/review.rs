mod editor;
mod git;
mod hunks;
mod keys;
mod render;

#[cfg(test)]
mod actions_tests;
#[cfg(test)]
mod push_tests;

use ratatui::text::Line;
use std::path::{Component, Path};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

#[cfg(test)]
use crate::theme::Theme;
#[cfg(test)]
use crossterm::event::{KeyCode, KeyEvent, KeyEventKind, KeyModifiers};

use crate::command_surface::{
    ConfirmAction, ConfirmRequest, FormField, FormFieldKind, SurfaceForm,
};
use crate::protocol::TuiEvent;
use crate::types::AppState;
use crate::workspace_status::GitIdentity;
pub(crate) use editor::EditorCommand;
pub use git::ReviewDiff;
use git::{git, read_diff, read_snapshot};
pub(super) use keys::comment_key;
pub(crate) use keys::{
    drop_pending_comment, editor_finished, escape, handle_key, reject_side_comment, scroll,
    take_returned_comment,
};
pub(crate) use render::render_review;

#[derive(Clone, Debug)]
pub struct ReviewSnapshot {
    pub(crate) branch: Option<GitIdentity>,
    pub(crate) files: Vec<ReviewFile>,
    commit_scope: Option<Result<git::CommitScope, String>>,
    push: Result<PushTarget, String>,
    workspace_root: Option<Arc<git::WorkspaceRoot>>,
    pub(crate) more_files: usize,
    pub(crate) partial_status: bool,
    pub(crate) partial_stats: bool,
    pub(crate) insertions: usize,
    pub(crate) deletions: usize,
}

#[derive(Clone, Debug)]
struct PushTarget {
    tip: String,
    remote: String,
    branch: String,
    destination: String,
    ahead: Option<usize>,
    fetch_url: Option<String>,
    up_to_date: bool,
    upstream: String,
    urls: Vec<String>,
}

pub(crate) struct PushConfirmation {
    target: PushTarget,
    root: Option<Arc<git::WorkspaceRoot>>,
    instance: u64,
    conversation: u64,
    workspace: String,
}

#[derive(Clone, Debug)]
pub(crate) struct ReviewFile {
    pub path: String,
    pub status: ReviewStatus,
    pub staged: bool,
    pub insertions: usize,
    pub deletions: usize,
    pub binary: bool,
    unreadable: bool,
    valid_path: bool,
    workspace_root: Option<Arc<git::WorkspaceRoot>>,
    previous_path: Option<String>,
}

impl ReviewFile {
    fn can_write(&self) -> bool {
        fn relative(path: &str) -> bool {
            !path.is_empty()
                && Path::new(path)
                    .components()
                    .all(|part| matches!(part, Component::Normal(_)))
        }
        self.valid_path
            && relative(&self.path)
            && (self.status != ReviewStatus::Renamed
                || self.previous_path.as_deref().is_some_and(relative))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ReviewStatus {
    Modified,
    Added,
    Deleted,
    Renamed,
    Copied,
    Unmerged,
    Untracked,
}

impl ReviewStatus {
    fn from_status(code: u8) -> Self {
        match code {
            b'R' => Self::Renamed,
            b'C' => Self::Copied,
            b'A' => Self::Added,
            b'D' => Self::Deleted,
            _ => Self::Modified,
        }
    }

    fn letter(self) -> char {
        match self {
            Self::Modified => 'M',
            Self::Added => 'A',
            Self::Deleted => 'D',
            Self::Renamed => 'R',
            Self::Copied => 'C',
            Self::Unmerged => 'U',
            Self::Untracked => '?',
        }
    }
}

#[derive(Default)]
pub(crate) enum ReviewState {
    #[default]
    NotLoaded,
    Loading,
    NotARepository,
    Ready(Box<ReviewSnapshot>),
    Failed(String),
}

#[derive(Default)]
pub(crate) struct Review {
    pub state: ReviewState,
    instance: ReviewInstance,
    conversation: u64,
    pub last_stats: Option<(usize, usize, bool)>,
    selected: usize,
    list_scroll: usize,
    diff: Option<DiffView>,
    snapshot_requested: bool,
    refreshing_after_write: bool,
    pending: Option<u64>,
    preparation: Option<PendingPreparation>,
    page_height: usize,
    notice: Option<Result<String, String>>,
    commit: Option<CommitForm>,
    pending_comment: Option<PendingComment>,
    deadlines: git::Deadlines,
    #[cfg(test)]
    fixture_diff: Option<String>,
    #[cfg(test)]
    prepare_git: Option<TestGitRunner>,
}

#[cfg(test)]
type TestGitRunner =
    Box<dyn FnMut(&Path, &[&str]) -> std::io::Result<crate::git_command::GitCommandResult> + Send>;

const REFRESH_NOTICE: &str = "Refreshing Review…";

const WAIT_NOTICE: &str = "Wait for the current git command to finish.";

#[derive(Clone, Copy, PartialEq, Eq)]
enum WriteReadiness {
    Ready,
    Working,
    Refreshing,
}

impl WriteReadiness {
    fn notice(self) -> Option<&'static str> {
        match self {
            Self::Ready => None,
            Self::Working => Some(WAIT_NOTICE),
            Self::Refreshing => Some(REFRESH_NOTICE),
        }
    }
}

struct CommitForm {
    form: SurfaceForm,
    scope: git::CommitScope,
    scope_scroll: usize,
    root: Option<Arc<git::WorkspaceRoot>>,
    error: Option<String>,
    error_scroll: usize,
}

enum PrepareAction {
    Push,
    Commit {
        displayed: git::CommitTarget,
        message: String,
    },
}

struct PendingPreparation {
    token: u64,
    workspace: String,
    root: Option<Arc<git::WorkspaceRoot>>,
    cancelled: Arc<AtomicBool>,
}

impl Drop for PendingPreparation {
    fn drop(&mut self) {
        self.cancelled.store(true, Ordering::Relaxed);
    }
}

#[derive(Clone, Debug)]
pub struct PreparedReviewAction(PreparedAction);

#[derive(Clone, Debug)]
enum PreparedAction {
    Push(PushTarget),
    Commit {
        target: git::CommitTarget,
        message: String,
    },
}

impl CommitForm {
    fn new(root: Option<Arc<git::WorkspaceRoot>>, scope: git::CommitScope) -> Self {
        Self {
            root,
            scope,
            scope_scroll: 0,
            error: None,
            error_scroll: 0,
            form: SurfaceForm {
                title: "Commit staged changes".into(),
                fields: vec![FormField {
                    label: "Message".into(),
                    kind: FormFieldKind::Text {
                        value: String::new(),
                        placeholder: "Commit summary".into(),
                        masked: false,
                    },
                }],
                focus: 0,
            },
        }
    }

    fn message(&self) -> &String {
        let FormFieldKind::Text { value, .. } = &self.form.fields[0].kind else {
            unreachable!("commit message field is text")
        };
        value
    }

    fn message_mut(&mut self) -> &mut String {
        let FormFieldKind::Text { value, .. } = &mut self.form.fields[0].kind else {
            unreachable!("commit message field is text")
        };
        value
    }

    fn set_error(&mut self, error: String) {
        self.error = Some(error);
        self.error_scroll = 0;
    }
}

enum ReviewWrite {
    Stage {
        file: ReviewFile,
    },
    Unstage {
        file: ReviewFile,
    },
    StageHunk {
        file: ReviewFile,
        patch: git::HunkAction,
    },
    UnstageHunk {
        file: ReviewFile,
        patch: git::HunkAction,
    },
    Push {
        root: Option<Arc<git::WorkspaceRoot>>,
        target: PushTarget,
    },
    Commit {
        root: Option<Arc<git::WorkspaceRoot>>,
        target: git::CommitTarget,
        message: String,
    },
}

impl ReviewWrite {
    fn root(&self) -> Option<&git::WorkspaceRoot> {
        match self {
            Self::Stage { file }
            | Self::Unstage { file }
            | Self::StageHunk { file, .. }
            | Self::UnstageHunk { file, .. } => file.workspace_root.as_deref(),
            Self::Commit { root, .. } | Self::Push { root, .. } => root.as_deref(),
        }
    }
}

struct DiffView {
    file: ReviewFile,
    result: Option<Result<ReviewDiff, String>>,
    lines: Option<Vec<Line<'static>>>,
    width: u16,
    hunks: Vec<hunks::HunkPosition>,
    hunk_rows: Vec<usize>,
    selected_hunk: usize,
    jump_to_hunk: bool,
    scroll: usize,
    requested: bool,
    refreshing: bool,
}

impl DiffView {
    fn pending(file: ReviewFile) -> Self {
        Self {
            file,
            result: None,
            lines: None,
            width: 0,
            hunks: Vec::new(),
            hunk_rows: Vec::new(),
            selected_hunk: 0,
            jump_to_hunk: false,
            scroll: 0,
            requested: true,
            refreshing: false,
        }
    }

    fn show_diff_result(&mut self, result: Result<ReviewDiff, String>) {
        self.hunks = result
            .as_ref()
            .map_or_else(|_| Vec::new(), |text| hunks::positions(text));
        self.result = Some(result);
        self.selected_hunk = self.selected_hunk.min(self.hunks.len().saturating_sub(1));
        self.lines = None;
        self.hunk_rows.clear();
    }

    fn selected_hunk(&self, page: usize) -> Option<&hunks::HunkPosition> {
        let hunk = self.hunks.get(self.selected_hunk)?;
        (!self.refreshing
            && (self.jump_to_hunk
                || self.hunk_rows.get(self.selected_hunk).is_none_or(|&row| {
                    (self.scroll..self.scroll.saturating_add(page)).contains(&row)
                })))
        .then_some(hunk)
    }

    fn can_write(&self, page: usize) -> bool {
        self.file.can_write()
            && self
                .result
                .as_ref()
                .and_then(|result| result.as_ref().ok())
                .is_some_and(ReviewDiff::can_stage)
            && self.selected_hunk(page).is_some()
    }
}

static NEXT_REVIEW_ID: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

#[derive(PartialEq, Eq)]
struct ReviewInstance(u64);

impl Default for ReviewInstance {
    fn default() -> Self {
        Self(NEXT_REVIEW_ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed))
    }
}

pub(crate) struct PendingWrite {
    token: u64,
    instance: u64,
    conversation: u64,
    workspace: String,
    git_dir: Option<std::path::PathBuf>,
    cancel: Option<(Arc<std::sync::atomic::AtomicBool>, &'static str)>,
}

impl PendingWrite {
    #[cfg(test)]
    pub(crate) fn for_test() -> Self {
        Self {
            token: 1,
            instance: 1,
            conversation: 1,
            workspace: String::new(),
            git_dir: None,
            cancel: None,
        }
    }

    pub(super) fn status(&self) -> Option<&'static str> {
        self.cancel.as_ref().map(|(_, status)| *status)
    }
}

pub(crate) fn conversation_changed(state: &mut AppState) {
    if let Some(console) = &mut state.console {
        let review = &mut console.review;
        review.conversation = review.conversation.wrapping_add(1);
        review.preparation = None;
        review.commit = None;
        review.clear_notice();
    }
}

pub(crate) fn workspace_changed(state: &mut AppState) {
    if state
        .confirm
        .take_if(|confirm| matches!(confirm.action, ConfirmAction::GitPush(_)))
        .is_some()
    {
        state.confirm_visible = false;
        state.confirm_body_scroll = 0;
    }
    if let Some(console) = &mut state.console {
        // The old worker may still finish. Its token no longer belongs to this Review.
        console.review = Review::default();
        if console.details_tab == super::DetailsTab::Review {
            refresh(state);
        }
    }
}

pub(crate) fn refresh(state: &mut AppState) {
    if let Some(console) = state.console.as_mut() {
        console.review.snapshot_requested = true;
        start_work(state);
    }
}

fn start_work(state: &mut AppState) {
    #[cfg(test)]
    if !TEST_WORKER.get() {
        return;
    }
    if state.review_work.is_some() || state.review_write.is_some() {
        return;
    }
    let Some(review) = state.console.as_mut().map(|console| &mut console.review) else {
        return;
    };
    let Some(events) = state.console_event_tx.clone() else {
        return;
    };
    let file = review
        .diff
        .as_mut()
        .filter(|diff| diff.requested)
        .map(|diff| {
            diff.requested = false;
            diff.file.clone()
        });
    if file.is_none() {
        if !std::mem::take(&mut review.snapshot_requested) {
            return;
        }
        if !matches!(review.state, ReviewState::Ready(_)) {
            review.state = ReviewState::Loading;
        }
    }
    let token = NEXT_REVIEW_ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let workspace = state.workspace_path.clone();
    let diff_request = file.is_some();
    match std::thread::Builder::new()
        .name("deepanvil-tui-review".into())
        .spawn(move || {
            let workspace = Path::new(&workspace);
            let event = match file {
                Some(file) => TuiEvent::ReviewDiffLoaded {
                    token,
                    result: read_diff(workspace, &file, git),
                    path: file.path,
                },
                None => TuiEvent::ReviewLoaded {
                    token,
                    result: read_snapshot(workspace, git).map(|snapshot| snapshot.map(Box::new)),
                },
            };
            let _ = events.send(event);
        }) {
        Ok(_) => {
            state.review_work = Some(token);
            review.pending = Some(token);
        }
        Err(error) => {
            let error = format!("Could not start working-tree review: {error}");
            if diff_request {
                if let Some(diff) = review.diff.as_mut() {
                    diff.show_diff_result(Err(error));
                }
            } else {
                review.state = ReviewState::Failed(error);
            }
        }
    }
}

pub(crate) fn apply_snapshot(
    state: &mut AppState,
    token: u64,
    result: Result<Option<Box<ReviewSnapshot>>, String>,
) {
    if state.review_work != Some(token) {
        return;
    }
    state.review_work = None;
    if let Some(review) = state.console.as_mut().map(|console| &mut console.review)
        && review.pending.take() == Some(token)
    {
        review.refreshing_after_write = false;
        if let Some(form) = &mut review.commit
            && form.error.as_deref() == Some(REFRESH_NOTICE)
        {
            form.error = None;
        }
        let refreshing_diff = review
            .diff
            .take_if(|diff| diff.refreshing && !review.snapshot_requested);
        match result {
            Ok(Some(snapshot)) => {
                let selected_file = match &review.state {
                    ReviewState::Ready(previous) => previous.files.get(review.selected),
                    _ => None,
                };
                review.selected = selected_file
                    .and_then(|selected| matching_file(&snapshot.files, selected))
                    .unwrap_or_else(|| review.selected.min(snapshot.files.len().saturating_sub(1)));
                if let Some(diff) = refreshing_diff
                    && let Some(index) = same_group(&snapshot.files, &diff.file)
                {
                    review.selected = index;
                    review.diff = Some(DiffView {
                        selected_hunk: diff.selected_hunk,
                        jump_to_hunk: diff.selected_hunk > 0,
                        ..DiffView::pending(snapshot.files[index].clone())
                    });
                }
                state.workspace_git.clone_from(&snapshot.branch);
                review.last_stats = Some((
                    snapshot.insertions,
                    snapshot.deletions,
                    snapshot.partial_stats,
                ));
                review.state = ReviewState::Ready(snapshot);
            }
            Ok(None) => {
                state.workspace_git = None;
                review.last_stats = None;
                review.state = ReviewState::NotARepository;
            }
            Err(error) => review.state = ReviewState::Failed(error),
        }
    }
    start_work(state);
}

fn same_group(files: &[ReviewFile], previous: &ReviewFile) -> Option<usize> {
    files
        .iter()
        .position(|file| file.path == previous.path && file.staged == previous.staged)
}

fn matching_file(files: &[ReviewFile], previous: &ReviewFile) -> Option<usize> {
    same_group(files, previous).or_else(|| files.iter().position(|file| file.path == previous.path))
}

pub(crate) fn apply_diff(
    state: &mut AppState,
    token: u64,
    path: &str,
    result: Result<ReviewDiff, String>,
) {
    if state.review_work != Some(token) {
        return;
    }
    state.review_work = None;
    if let Some(review) = state.console.as_mut().map(|console| &mut console.review)
        && review.pending.take() == Some(token)
        && let Some(diff) = review
            .diff
            .as_mut()
            .filter(|diff| diff.file.path == path && !diff.requested && !diff.refreshing)
    {
        diff.show_diff_result(result);
    }
    start_work(state);
}

fn request_push(state: &mut AppState) {
    let review = &mut state.console.as_mut().unwrap().review;
    let ReviewState::Ready(snapshot) = &review.state else {
        return;
    };
    let root = snapshot.workspace_root.clone();
    #[cfg(test)]
    if !TEST_WORKER.get() {
        match snapshot.push.clone() {
            Ok(target) => show_push_confirmation(state, root, target),
            Err(error) => review.notice = Some(Err(error)),
        }
        return;
    }
    start_preparation(state, root, PrepareAction::Push);
}

fn start_preparation(
    state: &mut AppState,
    root: Option<Arc<git::WorkspaceRoot>>,
    action: PrepareAction,
) {
    let Some(events) = state.console_event_tx.clone() else {
        return;
    };
    let review = &mut state.console.as_mut().unwrap().review;
    let token = NEXT_REVIEW_ID.fetch_add(1, Ordering::Relaxed);
    let workspace = state.workspace_path.clone();
    let cancelled = Arc::new(AtomicBool::new(false));
    let pending = PendingPreparation {
        token,
        workspace: workspace.clone(),
        root: root.clone(),
        cancelled: Arc::clone(&cancelled),
    };
    #[cfg(test)]
    let mut test_runner = review.prepare_git.take();
    match std::thread::Builder::new()
        .name("deepanvil-tui-review-prepare".into())
        .spawn(move || {
            let workspace = Path::new(&workspace);
            let run = |path: &Path, args: &[&str]| {
                #[cfg(test)]
                if let Some(run) = &mut test_runner {
                    return run(path, args);
                }
                git::preparation_query(path, args, &cancelled)
            };
            let result = match action {
                PrepareAction::Push => {
                    git::read_push_target(workspace, run).map(PreparedAction::Push)
                }
                PrepareAction::Commit { displayed, message } => {
                    git::commit_target(workspace, root.as_deref(), displayed, run)
                        .map(|target| PreparedAction::Commit { target, message })
                }
            };
            let _ = events.send(TuiEvent::ReviewPrepared {
                token,
                result: result.map(PreparedReviewAction),
            });
        }) {
        Ok(_) => review.preparation = Some(pending),
        Err(error) => review.finish_write(Err(format!("Could not start Git: {error}"))),
    }
}

pub(crate) fn apply_preparation(
    state: &mut AppState,
    token: u64,
    result: Result<PreparedReviewAction, String>,
) {
    let Some(review) = state.console.as_mut().map(|console| &mut console.review) else {
        return;
    };
    let Some(pending) = review.preparation.take_if(|pending| pending.token == token) else {
        return;
    };
    if pending.workspace != state.workspace_path {
        return;
    }
    match result {
        Ok(PreparedReviewAction(PreparedAction::Push(target))) => {
            show_push_confirmation(state, pending.root.clone(), target);
        }
        Ok(PreparedReviewAction(PreparedAction::Commit { target, message })) => {
            start_write(
                state,
                ReviewWrite::Commit {
                    root: pending.root.clone(),
                    target,
                    message,
                },
            );
        }
        Err(error) => review.finish_write(Err(error)),
    }
}

fn show_push_confirmation(
    state: &mut AppState,
    root: Option<Arc<git::WorkspaceRoot>>,
    target: PushTarget,
) {
