//! Offer the default home migration before interactive startup opens the home.

use std::io::{self, IsTerminal, Write};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, mpsc};
use std::time::Duration;

use crossterm::event::{self, Event, KeyCode, KeyEvent, KeyEventKind, KeyModifiers};
use crossterm::{cursor, queue, terminal};
use deepanvil_core::brand::{
    COMMAND_NAME, invoked_as_legacy_command, launched_command_name, launched_through_npm_bridge,
};
use deepanvil_platform::shell::executable_on_path;
use deepanvil_runtime::command::migrate::{
    clash_lines, conflict_message, display_error, display_migration_error, display_path,
    failure_guidance,
};
use deepanvil_runtime::home_migration::{
    self, MigrationDirection, MigrationError, MigrationEvent, MigrationPaths, MigrationReport,
    MigrationStatus, MigrationStep, PendingShape, RunningProcess, step_label,
};
use deepanvil_runtime::update_check::{
    UpdateAction, UpdateRunOutcome, current_update_action, run_update,
};
use unicode_width::UnicodeWidthStr;

use crate::cli::RawModeGuard;
use crate::shortcuts::fold_ascii_letter;

const QUIT: i32 = 130;
const PRESS_ENTER: &str = "Press Enter to start DeepAnvil.";
const QUITTING: &str = "Finishing the migration, then quitting. Press Ctrl+C again to stop now; the next start finishes it.";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum OfferChoice {
    MigrateNow,
    RemindLater,
    DontAskAgain,
}

impl OfferChoice {
    const ALL: [Self; 3] = [Self::MigrateNow, Self::RemindLater, Self::DontAskAgain];

    fn label(self, command: &str) -> String {
        match self {
            Self::MigrateNow => "Migrate now".into(),
            Self::RemindLater => "Remind me next time".into(),
            Self::DontAskAgain => format!("Don't ask again (run `{command} migrate` any time)"),
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
enum OfferKey {
    Move(OfferChoice),
    Choose(OfferChoice),
    Quit,
    Ignore,
}

fn offer_key(highlighted: OfferChoice, key: KeyEvent) -> OfferKey {
    use OfferChoice::*;
    use OfferKey::*;

    if key.kind == KeyEventKind::Release {
        return Ignore;
    }
    if is_quit_key(key) {
        return Quit;
    }
    if !key_modifiers_allow_plain_input(key) {
        return Ignore;
    }
    match fold_ascii_letter(key.code) {
        KeyCode::Up | KeyCode::Char('k') => Move(match highlighted {
            MigrateNow => DontAskAgain,
            RemindLater => MigrateNow,
            DontAskAgain => RemindLater,
        }),
        KeyCode::Down | KeyCode::Char('j') => Move(match highlighted {
            MigrateNow => RemindLater,
            RemindLater => DontAskAgain,
            DontAskAgain => MigrateNow,
        }),
        KeyCode::Char('1') => Choose(MigrateNow),
        KeyCode::Char('2') | KeyCode::Esc => Choose(RemindLater),
        KeyCode::Char('3') => Choose(DontAskAgain),
        KeyCode::Enter => Choose(highlighted),
        _ => Ignore,
    }
}

fn is_quit_key(key: KeyEvent) -> bool {
    key.kind != KeyEventKind::Release
        && key.modifiers == KeyModifiers::CONTROL
        && matches!(fold_ascii_letter(key.code), KeyCode::Char('c' | 'd'))
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum StepState {
    Waiting,
    Running { done: u64, total: u64 },
    Done,
    Skipped,
    Failed,
}

struct ProgressView {
    steps: Vec<(MigrationStep, StepState)>,
    include_npm_switch: bool,
    npm_switch: StepState,
    warnings: Vec<String>,
    resume: Option<MigrationDirection>,
    quitting: bool,
    merge_clashes: Vec<deepanvil_runtime::home_migration::MergeClash>,
    merge_backups: Vec<std::path::PathBuf>,
    planned_backup: Option<std::path::PathBuf>,
}

impl ProgressView {
    fn new(
        include_npm_switch: bool,
        steps: Vec<MigrationStep>,
        resume: Option<MigrationDirection>,
    ) -> Self {
        Self {
            steps: steps
                .into_iter()
                .map(|step| (step, StepState::Waiting))
                .collect(),
            include_npm_switch,
            npm_switch: StepState::Waiting,
            warnings: Vec::new(),
            resume,
            quitting: false,
            merge_clashes: Vec::new(),
            merge_backups: Vec::new(),
            planned_backup: None,
        }
    }

    fn apply(&mut self, event: &MigrationEvent) {
        let (step, next) = match event {
            MigrationEvent::StepStarted(step) => (*step, StepState::Running { done: 0, total: 0 }),
            MigrationEvent::Progress { step, done, total } => (
                *step,
                StepState::Running {
                    done: *done,
                    total: *total,
                },
            ),
            MigrationEvent::StepFinished(step) => (*step, StepState::Done),
            MigrationEvent::Warning { step, message } => {
                self.warnings.push(message.clone());
                if *step != MigrationStep::LinkLegacy {
                    return;
                }
                (*step, StepState::Failed)
            }
        };
        if let Some((_, state)) = self.steps.iter_mut().find(|(row, state)| {
            *row == step && !matches!(state, StepState::Done | StepState::Skipped)
        }) && *state != StepState::Failed
        {
            *state = next;
        } else if let MigrationEvent::StepStarted(step) = event {
            self.steps.push((*step, next));
        }
    }

    fn finish(&mut self) {
        for (_, state) in &mut self.steps {
            match state {
                StepState::Waiting => *state = StepState::Skipped,
                StepState::Running { .. } => *state = StepState::Failed,
                _ => {}
            }
        }
        self.npm_switch = StepState::Skipped;
    }

    fn is_rollback(&self) -> bool {
        self.resume == Some(MigrationDirection::Rollback)
    }
}

fn write_offer(
    out: &mut impl Write,
    from: &Path,
    to: &Path,
    shape: PendingShape,
    highlighted: OfferChoice,
    command: &str,
) -> io::Result<()> {
    let account_home = account_home(from, to);
    let from_display = display_path(account_home, from);
    let to_display = display_path(account_home, to);
    write!(out, "DeepAnvil is now DeepAnvil.\r\n")?;
    match shape {
        PendingShape::Stray => write!(
            out,
            "{to_display} already contains files. Merge them with the DeepAnvil data in {from_display}?\r\nThe DeepAnvil files take precedence. Clashing files go into a backup folder.\r\n"
        )?,
        PendingShape::DeepAnvilHome => write!(
            out,
            "An older DeepAnvil left data in {from_display}. Merge it into {to_display}?\r\nThe DeepAnvil files take precedence. Clashing files go into a backup folder.\r\n"
        )?,
        PendingShape::Absent | PendingShape::Empty => write!(
            out,
            "Your DeepAnvil data in {from_display} (settings, sessions, history, tasks, goals, memory)\r\ncan move to {to_display}.\r\n"
        )?,
    }
    write!(
        out,
        "{from_display} stays as a link so older versions still find your data.\r\n\r\n"
    )?;
    for (index, choice) in OfferChoice::ALL.into_iter().enumerate() {
        let marker = if choice == highlighted { '>' } else { ' ' };
        write!(out, "{marker} {}. {}\r\n", index + 1, choice.label(command))?;
    }
    write!(out, "\r\nUse Up/Down or j/k, then Enter")
}

fn write_progress(
    out: &mut impl Write,
    from: &Path,
    to: &Path,
    view: &ProgressView,
) -> io::Result<()> {
    let account_home = account_home(from, to);
    let (from, to) = if view.is_rollback() {
        (to, from)
    } else {
        (from, to)
    };
    match view.resume {
        None => write!(
            out,
            "Migrating {} -> {}",
            display_path(account_home, from),
            display_path(account_home, to)
        )?,
        Some(MigrationDirection::Forward) => write!(out, "Finishing the migration")?,
        Some(MigrationDirection::Rollback) => write!(out, "Finishing the rollback")?,
    }
    for (step, state) in &view.steps {
        if view.include_npm_switch && *step == MigrationStep::Finish {
            write_step(
                out,
                "Switch npm package to @deepanvil-agent/deepanvil",
                &view.npm_switch,
            )?;
        }
        write_step(out, step_label(*step), state)?;
    }
    for warning in &view.warnings {
        write!(out, "\r\nWarning: {}", display_error(account_home, warning))?;
    }
    if !view.is_rollback()
        && let Some(backup) = &view.planned_backup
    {
        write!(
            out,
            "\r\nBack up remaining entries in {}.",
            display_path(account_home, backup)
        )?;
    }
    for line in clash_lines(account_home, &view.merge_clashes, 20) {
        write!(out, "\r\n{line}")?;
    }
    for backup in &view.merge_backups {
        let path = display_path(account_home, backup);
        if view.is_rollback() {
            write!(out, "\r\nMerge backup left untouched at {path}.")?;
        } else {
            write!(out, "\r\nMerge backup at {path}.")?;
        }
    }
    if view.quitting {
        write!(out, "\r\n{QUITTING}")?;
    }
    Ok(())
}

fn write_step(out: &mut impl Write, label: &str, state: &StepState) -> io::Result<()> {
    let marker = match state {
        StepState::Waiting => " ",
        StepState::Running { .. } => "▸",
        StepState::Done => "✓",
        StepState::Skipped => "-",
        StepState::Failed => "✗",
    };
    write!(out, "\r\n  {marker} {label}")?;
    if let StepState::Running { done, total } = state
        && *total > 0
    {
        write!(out, "  {}  {done}/{total}", progress_bar(*done, *total, 20))?;
    }
    Ok(())
}

fn write_blocked(out: &mut impl Write, processes: &[RunningProcess]) -> io::Result<()> {
    write!(out, "Can't migrate while these are running:")?;
    for process in format_running_processes(processes) {
        write!(out, "\r\n  {process}")?;
    }
    write!(
        out,
        "\r\nQuit them, then press r to retry or l to do it later."
    )
}

fn format_running_processes(processes: &[RunningProcess]) -> Vec<String> {
    processes
        .iter()
        .map(|process| format!("{}  {}", process.pid, process.display_name()))
        .collect()
}

fn write_failed(
    out: &mut impl Write,
    error: &MigrationError,
    from: &Path,
    to: &Path,
) -> io::Result<()> {
    write!(
        out,
        "Migration failed: {}",
        display_migration_error(account_home(from, to), error)
    )
}

fn plain_key(key: KeyEvent, code: KeyCode) -> bool {
    key.kind != KeyEventKind::Release
        && key_modifiers_allow_plain_input(key)
        && fold_ascii_letter(key.code) == fold_ascii_letter(code)
}

fn key_modifiers_allow_plain_input(key: KeyEvent) -> bool {
    // Crossterm's Windows parser retains Shift on character events, and Caps
    // Lock letters arrive uppercase. Apply the same rules to both forms.
    match key.code {
        KeyCode::Char(_) => key.modifiers.difference(KeyModifiers::SHIFT).is_empty(),
        _ => key.modifiers.is_empty(),
    }
}

fn failure_screen_key(key: KeyEvent) -> bool {
    is_quit_key(key) || plain_key(key, KeyCode::Enter) || plain_key(key, KeyCode::Char('q'))
}

fn failure_screen_continuation(key: KeyEvent) -> Option<i32> {
    (plain_key(key, KeyCode::Char('q')) || is_quit_key(key)).then_some(1)
}

fn blocked_screen_key(key: KeyEvent) -> bool {
    is_quit_key(key) || plain_key(key, KeyCode::Char('r')) || plain_key(key, KeyCode::Char('l'))
}

fn progress_bar(done: u64, total: u64, width: usize) -> String {
    let filled = if total == 0 {
        0
    } else {
        // Round to the nearest cell so the display matches the visible fraction.
        let done = u128::from(done.min(total));
        let total = u128::from(total);
        ((done * width as u128 + total / 2) / total) as usize
    };
    format!("[{}{}]", "█".repeat(filled), "░".repeat(width - filled))
}

fn account_home<'a>(from: &'a Path, to: &'a Path) -> &'a Path {
    // The engine returns two sibling paths directly under the account home.
    from.parent().or_else(|| to.parent()).unwrap_or(from)
}

/// Return an exit code to stop startup, or `None` to open the interactive TUI.
pub fn run_before_launch(app_version: &str) -> Option<i32> {
    if !io::stdin().is_terminal() || !io::stdout().is_terminal() {
        return None;
    }
    crate::stdio_guard::clear_stdio_nonblocking();
    let legacy = invoked_as_legacy_command();
    if legacy && io::stderr().is_terminal() {
        let bridge = launched_through_npm_bridge();
        let path = std::env::var_os("PATH");
        let pathext = std::env::var_os("PATHEXT");
        let note = legacy_launch_note(
            bridge,
            executable_on_path(COMMAND_NAME, path.as_deref(), pathext.as_deref()),
        );
        eprintln!("{note}");
    }
    let status = home_migration::migration_status();
    if io::stderr().is_terminal()
        && let Some(note) = conflict_launch_note(launched_command_name(), &status)
    {
        eprintln!("{note}");
    }
    let (paths, shape, resume) = match status {
        MigrationStatus::Pending(paths, shape) => (paths, Some(shape), None),
        MigrationStatus::Incomplete { paths, direction } => (paths, None, Some(direction)),
        _ => return None,
    };

    #[cfg(unix)]
    let _signals = crate::cli::quit_before_the_tui_on_termination_signals();
    let mut prompt = Prompt::new(io::stdout(), terminal_event, true);
    prompt.warnings = Box::new(io::stderr());
    let switch_npm = matches!(
        current_update_action(),
        UpdateAction::SwitchNpmPackage { .. }
    );
    let worker = MigrationWorker::new(list_migration_processes);
    run_prompt(
        prompt,
        &worker,
        |prompt, worker| {
            interact(
                &paths,
                shape,
                resume,
                app_version,
                prompt,
                switch_npm,
                worker,
            )
        },
        |error| {
            eprintln!(
                "warning: migration prompt: {}",
                display_error(account_home(&paths.from, &paths.to), error)
            );
        },
    )
}

fn list_migration_processes() -> io::Result<Vec<(u32, String)>> {
    #[cfg(all(debug_assertions, unix))]
    // PTY contracts use a temporary home and a fixture process table.
    if let Some(table) = std::env::var_os("DEEPANVIL_TEST_MIGRATION_PROCESS_TABLE") {
        return serde_json::from_slice(&std::fs::read(table)?).map_err(io::Error::other);
    }
    home_migration::list_system_processes()
}

fn run_prompt(
    mut prompt: Prompt<'_>,
    worker: &MigrationWorker,
    interact: impl FnOnce(&mut Prompt<'_>, &MigrationWorker) -> io::Result<Option<i32>>,
    warn: impl FnOnce(io::Error),
) -> Option<i32> {
    let result = prompt
        .enter_raw_mode()
        .and_then(|()| interact(&mut prompt, worker));
    match result {
        Ok(code) => code,
        Err(error) => {
            // Do not start the TUI while a migration worker may still change the home.
            let exit_code = worker.is_running().then_some(1);
            let _ = prompt.leave_raw_mode();
            drop(prompt);
            warn(error);
            exit_code
        }
    }
}

struct MigrationWorker {
    list: home_migration::ProcessLister,
    // A panic leaves this set, so a disconnected worker exits with code 1.
    running: Arc<AtomicBool>,
}

impl MigrationWorker {
    fn new(list: home_migration::ProcessLister) -> Self {
        Self {
            list,
            running: Arc::new(AtomicBool::new(false)),
        }
    }

    fn is_running(&self) -> bool {
        self.running.load(Ordering::Acquire)
    }
}

fn terminal_event(timeout: Option<Duration>) -> io::Result<Option<Event>> {
    if let Some(timeout) = timeout
        && !event::poll(timeout)?
    {
        return Ok(None);
    }
    event::read().map(Some)
}

fn conflict_launch_note(command: &str, status: &MigrationStatus) -> Option<String> {
    let MigrationStatus::Conflict(paths) = status else {
        return None;
    };
    Some(format!("note: {}", conflict_message(command, paths)))
}

fn legacy_launch_note(bridge: bool, deepanvil_on_path: bool) -> String {
    if deepanvil_on_path {
        "note: DeepAnvil is now DeepAnvil. `deepanvil` keeps working through 0.6.x; use `deepanvil` from now on."
            .into()
    } else if bridge {
        format!(
            "note: DeepAnvil is now DeepAnvil. `deepanvil` keeps working through 0.6.x; to switch to `deepanvil`, run {}.",
            UpdateAction::SwitchNpmPackage { spec: "0.6".into() }.command_display()
        )
    } else {
        "note: DeepAnvil is now DeepAnvil. `deepanvil` keeps working through 0.6.x; reinstall with the DeepAnvil installer (https://github.com/Chuanhui-Zheng/deepanvil) to get `deepanvil`."
            .into()
    }
}

fn interact(
    paths: &MigrationPaths,
    shape: Option<PendingShape>,
    resume: Option<MigrationDirection>,
    app_version: &str,
    prompt: &mut Prompt<'_>,
    switch_npm: bool,
    worker: &MigrationWorker,
) -> io::Result<Option<i32>> {
    let MigrationPaths { from, to } = paths;
    if let Some(shape) = shape {
        match read_offer(prompt, paths, shape)? {
            None => {
                prompt.leave_raw_mode()?;
                return Ok(Some(QUIT));
            }
            Some(OfferChoice::RemindLater) => {
                prompt.leave_raw_mode()?;
                return Ok(None);
            }
            Some(OfferChoice::DontAskAgain) => {
                prompt.leave_raw_mode()?;
                if let Err(error) = home_migration::dismiss(paths) {
                    let _ = write_dismissal_warning(
                        &mut prompt.warnings,
                        account_home(from, to),
                        from,
                        &error,
                    );
                }
                return Ok(None);
            }
            Some(OfferChoice::MigrateNow) => {}
        }
    }

    let switch_npm = switch_npm && resume != Some(MigrationDirection::Rollback);
    loop {
        let preparation = match home_migration::migration_preparation(paths) {
            Ok(preparation) => preparation,
            Err(error) => {
                let view = ProgressView::new(switch_npm, Vec::new(), resume);
                let migration_error = home_migration::plan_error(
                    resume.unwrap_or(MigrationDirection::Forward),
                    error,
                );
                return wait_after_failure(prompt, paths, &view, &migration_error);
            }
        };
        let planned_backup = preparation.backup;
        let mut view = ProgressView::new(switch_npm, preparation.steps, resume);
        view.planned_backup = planned_backup.clone();
        let Some(result) =
            run_migration(prompt, paths, &mut view, planned_backup.as_deref(), worker)?
        else {
            prompt.leave_raw_mode()?;
            writeln!(
                prompt.out,
                "Stopped. The next start finishes the migration."
            )?;
            return Ok(Some(QUIT));
        };
        view.finish();
        view.planned_backup = None;
        if view.quitting {
            view.quitting = false;
            let status = home_migration::migration_status_in(account_home(from, to), &|_| None);
            prompt.draw(|out| write_progress(out, from, to, &view))?;
            prompt.leave_raw_mode()?;
            write_quit_outcome(
                &mut prompt.out,
                result,
                account_home(from, to),
                view.is_rollback(),
                &status,
            )?;
            return Ok(Some(QUIT));
        }
        match result {
            Ok(report) => {
                view.merge_clashes = report.merge_clashes;
                view.merge_backups = report.merge_backups;
                return finish_migration(prompt, paths, &mut view, app_version, run_update);
            }
            Err(MigrationError::Running(processes)) => {
                let key =
                    prompt.read_key(|out| write_blocked(out, &processes), blocked_screen_key)?;
                if plain_key(key, KeyCode::Char('r')) {
                    continue;
                }
                prompt.leave_raw_mode()?;
                return Ok(is_quit_key(key).then_some(QUIT));
            }
            Err(error) => return wait_after_failure(prompt, paths, &view, &error),
        }
    }
}

fn write_dismissal_warning(
    out: &mut impl Write,
    account_home: &Path,
    legacy_home: &Path,
    error: &io::Error,
) -> io::Result<()> {
    let (path, cause) = home_migration::path_error_details(error).unwrap_or((legacy_home, error));
    let path = display_path(account_home, path);
    let detail = match cause.get_ref().and_then(|error| error.downcast_ref()) {
        Some(deepanvil_platform::PlatformError::InvalidPathIdentity { reason, .. }) => reason.clone(),
        _ => cause.to_string(),
    };
    writeln!(
        out,
        "warning: DeepAnvil couldn't save the \"Don't ask again\" choice at {path}: {detail}. The prompt will show again at the next launch."
    )
}

fn wait_after_failure(
    prompt: &mut Prompt,
    paths: &MigrationPaths,
    view: &ProgressView,
    error: &MigrationError,
) -> io::Result<Option<i32>> {
    let MigrationPaths { from, to } = paths;
    let account = account_home(from, to);
    let homes = [from, to]
        .into_iter()
        .filter(|path| path.symlink_metadata().is_ok_and(|entry| entry.is_dir()))
        .map(|path| display_path(account, path))
        .collect::<Vec<_>>();
    let status = home_migration::migration_status_in(account, &|_| None);
    let guidance = failure_guidance(
        launched_command_name(),
        account,
        &status,
        view.resume.unwrap_or(MigrationDirection::Forward),
        Some(error),
    );
    let key = prompt.read_key(
        |out| write_failure_screen(out, paths, view, error, &homes, &guidance),
        failure_screen_key,
    )?;
    prompt.leave_raw_mode()?;
    Ok(failure_screen_continuation(key))
}

fn write_failure_screen(
    out: &mut impl Write,
    paths: &MigrationPaths,
    view: &ProgressView,
    error: &MigrationError,
    homes: &[String],
    guidance: &str,
) -> io::Result<()> {
    let MigrationPaths { from, to } = paths;
    write_progress(out, from, to, view)?;
    write!(out, "\r\n\r\n")?;
    write_failed(out, error, from, to)?;
    if homes.is_empty() {
        write!(out, "\r\nData directory could not be located.")?;
    } else {
        write!(out, "\r\nData is in {}.", homes.join(" and "))?;
    }
    write!(
        out,
        "\r\n{guidance}\r\nPress Enter to continue or q to quit."
    )
}

fn read_offer(
    prompt: &mut Prompt,
    paths: &MigrationPaths,
    shape: PendingShape,
) -> io::Result<Option<OfferChoice>> {
    let mut highlighted = OfferChoice::MigrateNow;
    let draw = |prompt: &mut Prompt, highlighted| {
        prompt.draw(|out| {
            write_offer(
                out,
                &paths.from,
                &paths.to,
                shape,
                highlighted,
                launched_command_name(),
            )
        })
    };
    draw(prompt, highlighted)?;
    loop {
        match (prompt.keys)(None)? {
            Some(Event::Key(key)) => match offer_key(highlighted, key) {
                OfferKey::Move(next) => {
                    highlighted = next;
                    draw(prompt, highlighted)?;
                }
                OfferKey::Ignore => {}
                OfferKey::Choose(choice) => return Ok(Some(choice)),
                OfferKey::Quit => return Ok(None),
            },
            Some(Event::Resize(..)) => draw(prompt, highlighted)?,
            _ => {}
        }
    }
}

type MigrationResult = Result<MigrationReport, MigrationError>;

enum WorkerMessage {
    Event(MigrationEvent),
    Finished(MigrationResult),
}

fn run_migration(
    prompt: &mut Prompt<'_>,
    paths: &MigrationPaths,
    view: &mut ProgressView,
    backup: Option<&Path>,
    worker: &MigrationWorker,
) -> io::Result<Option<MigrationResult>> {
    let draw = |prompt: &mut Prompt, view: &ProgressView| {
        prompt.draw(|out| write_progress(out, &paths.from, &paths.to, view))
    };
    draw(prompt, view)?;
    let (sender, receiver) = mpsc::channel();
    let worker_paths = paths.clone();
    let worker_backup = backup.map(Path::to_path_buf);
    let list = worker.list;
    let worker_state = Arc::clone(&worker.running);
    worker.running.store(true, Ordering::Release);
    let worker_thread = std::thread::Builder::new()
        .name("home-migration".into())
        .spawn(move || {
            let result = home_migration::migrate_with_backup(
                &worker_paths,
                list,
                worker_backup.as_deref(),
                &mut |event| {
                    let _ = sender.send(WorkerMessage::Event(event));
                },
            );
            worker_state.store(false, Ordering::Release);
            let _ = sender.send(WorkerMessage::Finished(result));
        });
    if let Err(error) = worker_thread {
        worker.running.store(false, Ordering::Release);
        return Err(error);
    }
    loop {
        let mut received_update = false;
        loop {
            match receiver.try_recv() {
                Ok(WorkerMessage::Event(event)) => {
                    view.apply(&event);
                    received_update = true;
                }
                Ok(WorkerMessage::Finished(result)) => return Ok(Some(result)),
                Err(mpsc::TryRecvError::Empty) => break,
                Err(mpsc::TryRecvError::Disconnected) => {
                    return Err(io::Error::other("migration worker stopped unexpectedly"));
                }
            }
        }
        if received_update {
            draw(prompt, view)?;
        }
        if let Some(event) = (prompt.keys)(Some(Duration::from_millis(25)))? {
            match event {
                Event::Resize(..) => draw(prompt, view)?,
                Event::Key(key) if is_quit_key(key) => {
                    if view.quitting {
                        return Ok(None);
                    }
                    view.quitting = true;
                    draw(prompt, view)?;
                }
                _ => {}
            }
        }
    }
}

fn write_quit_outcome(
    out: &mut impl Write,
    result: MigrationResult,
    account_home: &Path,
    rollback: bool,
    status: &MigrationStatus,
) -> io::Result<()> {
    match result {
        Ok(report) if rollback => {
            writeln!(out, "Rollback finished.")?;
            for line in clash_lines(account_home, &report.merge_clashes, 20) {
                writeln!(out, "{line}")?;
            }
            for backup in report.merge_backups {
                writeln!(
                    out,
                    "Merge backup left untouched at {}.",
                    display_path(account_home, &backup)
                )?;
            }
            Ok(())
        }
        Ok(report) => {
            writeln!(out, "Migration finished.")?;
            for line in clash_lines(account_home, &report.merge_clashes, 20) {
                writeln!(out, "{line}")?;
            }
            for backup in report.merge_backups {
                writeln!(
                    out,
                    "Merge backup at {}.",
                    display_path(account_home, &backup)
                )?;
            }
            Ok(())
        }
        Err(MigrationError::Running(processes)) => {
            writeln!(
                out,
                "Can't migrate while these are running: {}",
                format_running_processes(&processes).join(", ")
            )
        }
        Err(error) => {
