//! In-place migration of the default DeepAnvil home to DeepAnvil.

mod merge;
mod processes;
mod rewrite;

use std::ffi::OsString;
use std::fmt;
use std::fs::{self, Metadata};
use std::io;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use deepanvil_core::brand::{HOME_DIR_NAME, LEGACY_HOME_DIR_NAME};
use deepanvil_core::home::{home_override_with, is_deepanvil_home};
use deepanvil_platform::fs::{AtomicWritePolicy, atomic_write_private, move_file_for_cleanup};
use serde::{Deserialize, Serialize};

use self::processes::product_processes;
use self::rewrite::{
    count_session_rows, count_task_files, index_paths_are_regular, rewrite_session_index,
    rewrite_task_sessions,
};

#[cfg(any(test, feature = "test-utils"))]
pub use merge::set_test_backup_stamps;
pub use merge::{MergePlan, MergeWinner, completed_clashes};
pub use processes::list_system_processes;

pub const JOURNAL_FILE: &str = ".deepanvil-migration.json";
pub use deepanvil_core::home::{HOME_MARKER_FILE, MARKER_FILE};
pub const DISMISSED_FILE: &str = ".deepanvil-migration-dismissed";

#[derive(Clone, Debug)]
pub struct MigrationPaths {
    pub from: PathBuf,
    pub to: PathBuf,
}

impl MigrationPaths {
    pub(crate) fn in_account(account_home: &Path) -> Self {
        Self {
            from: account_home.join(LEGACY_HOME_DIR_NAME),
            to: account_home.join(HOME_DIR_NAME),
        }
    }
}

#[derive(Debug)]
pub enum MigrationStatus {
    NotNeeded,
    Pending(MigrationPaths, PendingShape),
    Dismissed(MigrationPaths, PendingShape),
    /// A migration or rollback stopped part-way; running it again finishes it.
    Incomplete {
        paths: MigrationPaths,
        direction: MigrationDirection,
    },
    /// Both the legacy home and a conflicting entry at the DeepAnvil home exist.
    Conflict(MigrationPaths),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PendingShape {
    Absent,
    Empty,
    Stray,
    DeepAnvilHome,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum MigrationDirection {
    Forward,
    Rollback,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MigrationStep {
    PlanMigration,
    CheckProcesses,
    MergeHomes,
    BackupMerge,
    MoveHome,
    LinkLegacy,
    RewriteSessionIndex,
    RewriteTaskSessions,
    Finish,
}

#[derive(Debug)]
pub enum MigrationEvent {
    StepStarted(MigrationStep),
    Progress {
        step: MigrationStep,
        done: u64,
        total: u64,
    },
    StepFinished(MigrationStep),
    Warning {
        step: MigrationStep,
        message: String,
    },
}

#[derive(Debug)]
pub struct RunningProcess {
    pub pid: u32,
    pub name: String,
}

impl RunningProcess {
    pub fn display_name(&self) -> String {
        let basename = self.name.rsplit(['/', '\\']).next().unwrap_or(&self.name);
        let stem = basename
            .rsplit_once('.')
            .filter(|(_, extension)| extension.eq_ignore_ascii_case("exe"))
            .map_or(basename, |(stem, _)| stem);
        if stem
            .to_ascii_lowercase()
            .starts_with(crate::tasks::SUBAGENT_WORKER_PROCESS_PREFIX)
        {
            format!(
                "DeepAnvil background subagent worker {}",
                &stem[crate::tasks::SUBAGENT_WORKER_PROCESS_PREFIX.len()..]
            )
        } else {
            self.name.clone()
        }
    }
}

#[derive(Debug, Default)]
pub struct MigrationReport {
    pub sessions_rewritten: u64,
    pub task_files_rewritten: u64,
    /// Whether the legacy link is in place when this operation completes.
    pub linked_legacy: bool,
    pub warnings: Vec<String>,
    pub merge_clashes: Vec<MergeClash>,
    pub merge_backups: Vec<PathBuf>,
}

#[derive(Debug, Clone)]
pub struct MergeClash {
    pub relative_path: PathBuf,
    pub backup_path: PathBuf,
}

#[derive(Debug)]
pub struct MigrationPlan {
    pub paths: MigrationPaths,
    pub sessions_to_rewrite: u64,
    pub task_files_to_rewrite: u64,
    pub warnings: Vec<String>,
    pub merge: Option<MergePlan>,
    pub steps: Vec<MigrationStep>,
}

#[derive(Debug)]
pub enum MigrationError {
    Running(Vec<RunningProcess>),
    Conflict(PathBuf),
    NotMigrated,
    Io {
        step: MigrationStep,
        error: io::Error,
    },
    PathIo {
        step: MigrationStep,
        path: PathBuf,
        error: io::Error,
    },
    PlanIo {
        step: MigrationStep,
        path: PathBuf,
        error: io::Error,
        direction: MigrationDirection,
    },
}

#[derive(Debug)]
struct PlanPathError {
    step: MigrationStep,
    path: PathBuf,
    source: io::Error,
}

impl fmt::Display for PlanPathError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{} at {}: {}",
            step_label(self.step),
            self.path.display(),
            self.source
        )
    }
}

impl std::error::Error for PlanPathError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.source)
    }
}

#[derive(Debug)]
pub(crate) struct JournalMismatch {
    from: PathBuf,
    to: PathBuf,
}

impl JournalMismatch {
    fn format_with_paths(&self, display_path: impl Fn(&Path) -> String) -> String {
        format!(
            "records a migration from {} to {} for a different account",
            display_path(&self.from),
            display_path(&self.to)
        )
    }
}

impl fmt::Display for JournalMismatch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.format_with_paths(|path| path.display().to_string()))
    }
}

impl std::error::Error for JournalMismatch {}

pub(crate) fn journal_mismatch(error: &io::Error) -> Option<&JournalMismatch> {
    error.get_ref()?.downcast_ref()
}

impl fmt::Display for MigrationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.format_with_paths(|path| path.display().to_string()))
    }
}

impl MigrationError {
    pub(crate) fn format_with_paths(&self, display_path: impl Fn(&Path) -> String) -> String {
        match self {
            Self::Running(processes) => {
                let count = processes.len() as u64;
                let suffix = crate::command::migrate::plural_suffix(count);
                let verb = if count == 1 { "is" } else { "are" };
                let noun = if suffix.is_empty() {
                    "process"
                } else {
                    "processes"
                };
                format!("{count} DeepAnvil or DeepAnvil {noun} {verb} running")
            }
            Self::Conflict(path) => format!(
                "migration conflicts with an existing entry at {}",
                display_path(path)
            ),
            Self::NotMigrated => "the DeepAnvil home has not been migrated".into(),
            Self::Io { step, error } => {
                format!("{}: {error}", step_label(*step))
            }
            Self::PathIo { step, path, error }
            | Self::PlanIo {
                step, path, error, ..
            } => {
                let detail = journal_mismatch(error).map_or_else(
                    || error.to_string(),
                    |mismatch| mismatch.format_with_paths(&display_path),
                );
                format!("{} at {}: {detail}", step_label(*step), display_path(path))
            }
        }
    }
}

impl std::error::Error for MigrationError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io { error, .. } | Self::PathIo { error, .. } | Self::PlanIo { error, .. } => {
                Some(error)
            }
            _ => None,
        }
    }
}

pub type ProcessLister = fn() -> io::Result<Vec<(u32, String)>>;

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Journal {
    from: PathBuf,
    to: PathBuf,
    direction: MigrationDirection,
    started_at_ms: u64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    merges: Vec<merge::JournalMerge>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    historical_merges: Vec<merge::JournalMerge>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Marker<'a> {
    #[serde(flatten)]
    journal: &'a Journal,
    state: &'static str,
    migrated_at_ms: u64,
}

#[cfg(not(test))]
pub fn migration_status() -> MigrationStatus {
    dirs::home_dir().map_or(MigrationStatus::NotNeeded, |account| {
        migration_status_in(&account, &|name| std::env::var_os(name))
    })
}

#[cfg(test)]
pub fn migration_status() -> MigrationStatus {
    MigrationStatus::NotNeeded
}

pub fn migration_status_in(
    account_home: &Path,
    env: &dyn Fn(&str) -> Option<OsString>,
) -> MigrationStatus {
    if home_override_with(env).is_some() {
        return MigrationStatus::NotNeeded;
    }
    let paths = MigrationPaths::in_account(account_home);
    if let Ok(Some((_, journal))) = locate_journal(&paths) {
        return MigrationStatus::Incomplete {
            paths,
            direction: journal.direction,
        };
    }
    if !real_directory(&paths.from) {
        return MigrationStatus::NotNeeded;
    }
    let shape = match pending_shape(&paths) {
        Ok(Some(shape)) => shape,
        _ => return MigrationStatus::Conflict(paths),
    };
    if paths.from.join(DISMISSED_FILE).is_file() {
        MigrationStatus::Dismissed(paths, shape)
    } else {
        MigrationStatus::Pending(paths, shape)
    }
}

fn pending_shape(paths: &MigrationPaths) -> io::Result<Option<PendingShape>> {
    let shape = match optional(paths.to.symlink_metadata())? {
        None => PendingShape::Absent,
        Some(entry) if is_deepanvil_home(&paths.to) => {
            if entry.is_symlink() {
                let current = paths.to.canonicalize()?;
                let legacy = paths.from.canonicalize()?;
                if current.starts_with(&legacy) || legacy.starts_with(&current) {
                    return Ok(None);
                }
            }
            PendingShape::DeepAnvilHome
        }
        Some(entry) if entry.is_dir() => {
            if fs::read_dir(&paths.to)?.next().transpose()?.is_none() {
                PendingShape::Empty
            } else {
                PendingShape::Stray
            }
        }
        Some(_) => return Ok(None),
    };
    Ok(Some(shape))
}

fn real_directory(path: &Path) -> bool {
    path.symlink_metadata().is_ok_and(|entry| entry.is_dir())
}

pub fn plan(paths: &MigrationPaths) -> io::Result<MigrationPlan> {
    let located = locate_journal(paths)?;
    let (home, merge, steps) = forward_plan(paths, located.as_ref())?;
    plan_for(paths, home, merge, steps)
}

fn forward_plan<'a>(
    paths: &'a MigrationPaths,
    located: Option<&'a (PathBuf, Journal)>,
) -> io::Result<(&'a Path, Option<MergePlan>, Vec<MigrationStep>)> {
    let merge = merge::plan(paths, located)?;
    let home = match located {
        Some((home, _)) => home,
        None if is_deepanvil_home(&paths.to) || !real_directory(&paths.from) => &paths.to,
        None => &paths.from,
    };
    let start = merge
        .as_ref()
        .map_or(home.as_path(), |merge| merge.winner.homes(paths).0);
    let steps = planned_steps(
        MigrationDirection::Forward,
        start != paths.to,
        merge.as_ref(),
    );
    Ok((home, merge, steps))
}

pub(crate) fn plan_rollback(paths: &MigrationPaths) -> io::Result<MigrationPlan> {
    let reverse = MigrationPaths {
        from: paths.to.clone(),
        to: paths.from.clone(),
    };
    let located = locate_journal(paths)?;
    let home = located.as_ref().map_or(&paths.to, |(home, _)| home);
    let steps = planned_steps(MigrationDirection::Rollback, home != &reverse.to, None);
    plan_for(&reverse, home, None, steps)
}

/// Steps for the direction the migration engine will run on the next attempt.
pub fn migration_steps(paths: &MigrationPaths) -> io::Result<Vec<MigrationStep>> {
    Ok(migration_preparation(paths)?.steps)
}

#[derive(Debug)]
pub struct MigrationPreparation {
    pub steps: Vec<MigrationStep>,
    pub backup: Option<PathBuf>,
}

pub fn migration_preparation(paths: &MigrationPaths) -> io::Result<MigrationPreparation> {
    let located = locate_journal(paths)?;
    match &located {
        Some((home, journal)) if journal.direction == MigrationDirection::Rollback => {
            Ok(MigrationPreparation {
                steps: planned_steps(journal.direction, home != &journal.to, None),
                backup: None,
            })
        }
        _ => {
            let (_, merge, steps) = forward_plan(paths, located.as_ref())?;
            Ok(MigrationPreparation {
                steps,
                backup: merge.and_then(|merge| merge.backup),
            })
        }
    }
}

pub fn plan_error(direction: MigrationDirection, error: io::Error) -> MigrationError {
    match error.downcast::<PlanPathError>() {
        Ok(PlanPathError { step, path, source }) => MigrationError::PlanIo {
            step,
            path,
            error: source,
            direction,
        },
        Err(error) => MigrationError::Io {
            step: MigrationStep::PlanMigration,
            error,
        },
    }
}

fn planned_steps(
    direction: MigrationDirection,
    move_home: bool,
    merge: Option<&MergePlan>,
) -> Vec<MigrationStep> {
    use MigrationStep::*;
    let mut steps = vec![CheckProcesses];
    if let Some(merge) = merge {
        steps.extend_from_slice(&merge.steps);
    }
    if move_home {
        steps.push(MoveHome);
    }
    if direction == MigrationDirection::Forward {
        steps.push(LinkLegacy);
    }
    steps.extend([RewriteSessionIndex, RewriteTaskSessions, Finish]);
    steps
}

fn plan_for(
    paths: &MigrationPaths,
    home: &Path,
    merge: Option<MergePlan>,
    steps: Vec<MigrationStep>,
) -> io::Result<MigrationPlan> {
    let (mut tasks, mut warnings) = count_task_files(home, &paths.from, &paths.to)?;
    let mut sessions = count_session_rows(home, &paths.from)?;
    if let Some(merge) = &merge
        && let Some(loser) = &merge.loser
    {
        let (extra_tasks, extra_warnings) = count_task_files(loser, &paths.from, &paths.to)?;
        tasks += extra_tasks;
        warnings.extend(extra_warnings);
        if !merge.keep_index {
            sessions += count_session_rows(loser, &paths.from)?;
        }
    }
    Ok(MigrationPlan {
        paths: paths.clone(),
        sessions_to_rewrite: sessions,
        task_files_to_rewrite: tasks,
        warnings,
        merge,
        steps,
    })
}

pub fn dismiss(paths: &MigrationPaths) -> io::Result<()> {
    if !paths.from.symlink_metadata()?.is_dir() {
        return Err(io::Error::new(
            io::ErrorKind::NotADirectory,
            "the legacy home is not a real directory",
        ));
    }
    let dismissal = paths.from.join(DISMISSED_FILE);
    if dismissal.is_file() {
        return Ok(());
    }
    write_private(MigrationStep::PlanMigration, &dismissal, b"")
}

/// Return the recorded path and underlying cause of a migration I/O error.
pub fn path_error_details(error: &io::Error) -> Option<(&Path, &io::Error)> {
    let error = error.get_ref()?.downcast_ref::<PlanPathError>()?;
    Some((&error.path, &error.source))
}

/// Move the default home forward, or finish the direction recorded in a journal.
pub fn migrate(
    paths: &MigrationPaths,
    list: ProcessLister,
    on_event: &mut dyn FnMut(MigrationEvent),
) -> Result<MigrationReport, MigrationError> {
    migrate_with_backup(paths, list, None, on_event)
}

pub fn migrate_with_backup(
    paths: &MigrationPaths,
    list: ProcessLister,
    backup: Option<&Path>,
    on_event: &mut dyn FnMut(MigrationEvent),
) -> Result<MigrationReport, MigrationError> {
    check_processes(list, on_event)?;
    move_home_after_check(
        paths,
        MigrationDirection::Forward,
        backup,
        on_event,
        |from, to| fs::rename(from, to),
    )
}

pub fn rollback(
    account_home: &Path,
    list: ProcessLister,
    on_event: &mut dyn FnMut(MigrationEvent),
) -> Result<MigrationReport, MigrationError> {
    move_home(
        &MigrationPaths::in_account(account_home),
        MigrationDirection::Rollback,
        list,
        on_event,
    )
}

/// After a finished migration (`to/MARKER_FILE` exists), recreate a missing
/// legacy link and rewrite any session or task paths still recorded under `from`.
pub fn repair(
    paths: &MigrationPaths,
    list: ProcessLister,
    on_event: &mut dyn FnMut(MigrationEvent),
) -> Result<MigrationReport, MigrationError> {
    check_processes(list, on_event)?;
    require_marker(&paths.to, MigrationStep::LinkLegacy)?;
    let mut report = MigrationReport::default();
    link_legacy(paths, &mut report, on_event);
    rewrite_home(&paths.from, &paths.to, false, &mut report, on_event)?;
    Ok(report)
}

fn move_home(
    paths: &MigrationPaths,
    requested: MigrationDirection,
    list: ProcessLister,
    on_event: &mut dyn FnMut(MigrationEvent),
) -> Result<MigrationReport, MigrationError> {
    check_processes(list, on_event)?;
    move_home_after_check(paths, requested, None, on_event, |from, to| {
        fs::rename(from, to)
    })
}

fn move_home_after_check(
    paths: &MigrationPaths,
    requested: MigrationDirection,
    proposed_backup: Option<&Path>,
    on_event: &mut dyn FnMut(MigrationEvent),
    rename_home: impl FnOnce(&Path, &Path) -> io::Result<()>,
) -> Result<MigrationReport, MigrationError> {
    let step = MigrationStep::MoveHome;
    let journal = locate_journal(paths).map_err(|error| plan_error(requested, error))?;
    let (mut journal, mut location) = match journal {
        Some((_, journal))
            if requested == MigrationDirection::Rollback
                && journal.direction == MigrationDirection::Forward =>
        {
            return Err(MigrationError::NotMigrated);
        }
        Some((location, journal)) => (journal, location),
        None => {
            let (from, to) = match requested {
                MigrationDirection::Forward => (&paths.from, &paths.to),
                MigrationDirection::Rollback => (&paths.to, &paths.from),
            };
            let mut merges = Vec::new();
            let mut historical_merges = Vec::new();
            if requested == MigrationDirection::Rollback {
                require_marker(from, step)?;
                merges = merge::read_completed(from).map_err(|error| step_error(step, error))?;
            } else if real_directory(from) {
                historical_merges =
                    merge::read_dismissal(from).map_err(|error| step_error(step, error))?;
            }
            (
                Journal {
                    from: from.clone(),
                    to: to.clone(),
                    direction: requested,
                    started_at_ms: now_ms(),
                    merges,
                    historical_merges,
                },
                from.clone(),
            )
        }
    };
    if journal.direction == MigrationDirection::Forward {
        if let Some(obstruction) = forward_obstruction_at(paths, &location)? {
            return Err(MigrationError::Conflict(obstruction));
        }
        merge::run(
            paths,
            &mut journal,
            &mut location,
            proposed_backup,
            on_event,
        )?;
    }
    if location != journal.to {
        on_event(MigrationEvent::StepStarted(step));
        move_directory(&journal, rename_home)?;
        on_event(MigrationEvent::StepFinished(step));
    } else if journal.direction == MigrationDirection::Forward
        && let Some(entry) = optional(paths.from.symlink_metadata())
            .map_err(|error| path_io(step, &paths.from, error))?
        && !is_link_to(&paths.from, &paths.to, &entry)
            .map_err(|error| path_io(step, &paths.from, error))?
    {
        return Err(MigrationError::Conflict(paths.from.clone()));
    }
    let mut report = MigrationReport::default();
    if journal.direction == MigrationDirection::Forward {
        link_legacy(paths, &mut report, on_event);
    }
    rewrite_home(
        &journal.from,
        &journal.to,
        journal.direction == MigrationDirection::Forward && !journal.merges.is_empty(),
        &mut report,
        on_event,
    )?;
    run_step(MigrationStep::Finish, on_event, |_| finish(&journal))?;
    report.merge_clashes = merge::run_clashes(&journal);
    report.merge_backups = merge::run_backups(&journal);
    report.warnings.extend(merge::run_warnings(&journal));
    Ok(report)
}

pub(crate) fn forward_obstruction(paths: &MigrationPaths) -> Option<PathBuf> {
    let (location, journal) = locate_journal(paths).ok().flatten()?;
    if journal.direction != MigrationDirection::Forward {
        return None;
    }
    forward_obstruction_at(paths, &location).ok().flatten()
}

fn forward_obstruction_at(
    paths: &MigrationPaths,
    location: &Path,
) -> Result<Option<PathBuf>, MigrationError> {
    let step = MigrationStep::MoveHome;
    if location == paths.to {
        let map_io = |error| path_io(step, &paths.from, error);
        let Some(entry) = optional(paths.from.symlink_metadata()).map_err(map_io)? else {
            return Ok(None);
        };
        if !entry.is_dir() && !is_link_to(&paths.from, &paths.to, &entry).map_err(map_io)? {
            return Ok(Some(paths.from.clone()));
        }
    } else if real_directory(&paths.from)
        && pending_shape(paths)
            .map_err(|error| path_io(step, &paths.to, error))?
            .is_none()
    {
        return Ok(Some(paths.to.clone()));
    }
    Ok(None)
}

fn move_directory(
    journal: &Journal,
    rename_home: impl FnOnce(&Path, &Path) -> io::Result<()>,
) -> Result<(), MigrationError> {
    let step = MigrationStep::MoveHome;
    let from = &journal.from;
    let to = &journal.to;
    let target_error = |error| path_io(step, to, error);
    if !optional(from.symlink_metadata())
        .map_err(|error| path_io(step, from, error))?
        .is_some_and(|entry| entry.is_dir())
    {
        return Err(MigrationError::NotMigrated);
    }
    let destination = destination_metadata(to).map_err(target_error)?;
    if let Some(Destination::Entry(entry)) = &destination
        && (journal.direction != MigrationDirection::Rollback
            || !is_link_to(to, from, entry).map_err(target_error)?)
    {
        return Err(MigrationError::Conflict(to.clone()));
    }
    // Write the journal before removing the destination link or empty directory.
    let marker = from.join(HOME_MARKER_FILE);
    let marker_existed = optional(marker.symlink_metadata())
        .map_err(|error| path_io(step, &marker, error))?
        .is_some();
    if journal.direction == MigrationDirection::Forward {
        write_private(step, &marker, b"").map_err(|error| step_error(step, error))?;
    }
    write_journal(from, journal, step).map_err(|error| step_error(step, error))?;
    match destination {
        Some(Destination::EmptyDirectory) => fs::remove_dir(to).map_err(target_error)?,
        Some(Destination::Entry(entry)) => remove_legacy_link(to, &entry).map_err(target_error)?,
        None => {}
    }
    if let Err(error) = rename_home(from, to) {
        if journal.direction == MigrationDirection::Forward {
            if journal.merges.is_empty() {
                let _ = fs::remove_file(from.join(JOURNAL_FILE));
            }
            if !marker_existed {
                let _ = fs::remove_file(from.join(HOME_MARKER_FILE));
            }
        }
        return Err(step_error(step, merge::rename_error(step, from, to, error)));
    }
    #[cfg(unix)]
    {
        let parent = to.parent().unwrap_or_else(|| Path::new("."));
        sync_directory(parent).map_err(|error| path_io(step, parent, error))?;
    }
    Ok(())
}

fn check_processes(
    list: ProcessLister,
    on_event: &mut dyn FnMut(MigrationEvent),
) -> Result<(), MigrationError> {
    let step = MigrationStep::CheckProcesses;
    on_event(MigrationEvent::StepStarted(step));
    let processes = product_processes(
        list().map_err(|error| step_error(step, error))?,
        std::process::id(),
    );
    if !processes.is_empty() {
        return Err(MigrationError::Running(processes));
    }
    on_event(MigrationEvent::StepFinished(step));
    Ok(())
}

fn link_legacy(
    paths: &MigrationPaths,
    report: &mut MigrationReport,
    on_event: &mut dyn FnMut(MigrationEvent),
) {
    let step = MigrationStep::LinkLegacy;
    on_event(MigrationEvent::StepStarted(step));
    match ensure_legacy_link(paths) {
        Ok(()) => report.linked_legacy = true,
        Err(error) => {
            let warning = format!(
                "could not link {} to {}: {error}",
                paths.from.display(),
                paths.to.display()
            );
            on_event(MigrationEvent::Warning {
                step,
                message: warning.clone(),
            });
            report.warnings.push(warning);
        }
    }
    on_event(MigrationEvent::StepFinished(step));
}

fn rewrite_home(
    from: &Path,
    to: &Path,
    rebuild: bool,
    report: &mut MigrationReport,
    on_event: &mut dyn FnMut(MigrationEvent),
) -> Result<(), MigrationError> {
    report.sessions_rewritten =
        run_step(MigrationStep::RewriteSessionIndex, on_event, |progress| {
            let rewritten = rewrite_session_index(to, from, to, rebuild, progress)?;
            if rebuild && index_paths_are_regular(to)? {
                let index = to.join(crate::thread_store::session_index::DATABASE_FILENAME);
                crate::thread_store::session_index::backfill(to, false)
                    .map_err(at_path(MigrationStep::RewriteSessionIndex, &index))?;
            }
            Ok(rewritten)
        })?;
    let mut warnings = Vec::new();
    let result = run_step(MigrationStep::RewriteTaskSessions, on_event, |progress| {
        rewrite_task_sessions(to, from, to, progress, &mut |warning| {
            warnings.push(warning)
        })
    });
    for warning in warnings {
        on_event(MigrationEvent::Warning {
            step: MigrationStep::RewriteTaskSessions,
            message: warning.clone(),
        });
        report.warnings.push(warning);
    }
    report.task_files_rewritten = result?;
    Ok(())
}

fn run_step<T>(
    step: MigrationStep,
    on_event: &mut dyn FnMut(MigrationEvent),
    run: impl FnOnce(&mut dyn FnMut(u64, u64)) -> io::Result<T>,
) -> Result<T, MigrationError> {
    on_event(MigrationEvent::StepStarted(step));
    let result = run(&mut |done, total| on_event(MigrationEvent::Progress { step, done, total }))
        .map_err(|error| step_error(step, error))?;
    on_event(MigrationEvent::StepFinished(step));
    Ok(result)
}

fn finish(journal: &Journal) -> io::Result<()> {
    let file = journal.to.join(JOURNAL_FILE);
    let marker = journal.to.join(MARKER_FILE);
    let home_marker = journal.to.join(HOME_MARKER_FILE);
    let dismissal = journal.to.join(DISMISSED_FILE);
    let step = MigrationStep::Finish;
    match journal.direction {
        MigrationDirection::Forward => {
            optional(fs::remove_file(&dismissal)).map_err(at_path(step, &dismissal))?;
            write_private(step, &home_marker, b"")?;
            let mut completed_journal = journal.clone();
            for merge in &mut completed_journal.merges {
                if let Some(backup) = &merge.backup
                    && let Ok(relative) = backup.strip_prefix(&journal.from)
                {
                    merge.backup = Some(journal.to.join(relative));
                }
            }
            for merge in &mut completed_journal.historical_merges {
                if let Some(backup) = &merge.backup
                    && let Ok(relative) = backup.strip_prefix(&journal.from)
                {
                    merge.backup = Some(journal.to.join(relative));
                }
            }
            let complete = Marker {
                journal: &completed_journal,
                state: "done",
                migrated_at_ms: now_ms(),
            };
            write_private(step, &file, &serde_json::to_vec(&complete)?)?;
            move_file_for_cleanup(&file, &marker).map_err(|error| {
                at_path(step, read_only_parent(&marker, &error).unwrap_or(&marker))(error)
            })
        }
        MigrationDirection::Rollback => {
            optional(fs::remove_file(&marker)).map_err(at_path(step, &marker))?;
            optional(fs::remove_file(&home_marker)).map_err(at_path(step, &home_marker))?;
            let mut rollback_journal = journal.clone();
            for merge in &mut rollback_journal.merges {
                if let Some(backup) = &merge.backup
                    && let Ok(relative) = backup.strip_prefix(&journal.from)
                {
                    merge.backup = Some(journal.to.join(relative));
                }
            }
            for merge in &mut rollback_journal.historical_merges {
                if let Some(backup) = &merge.backup
                    && let Ok(relative) = backup.strip_prefix(&journal.from)
                {
                    merge.backup = Some(journal.to.join(relative));
                }
            }
            let saved = if journal.merges.is_empty() {
                Vec::new()
            } else {
                serde_json::to_vec(&rollback_journal)?
            };
            write_private(step, &dismissal, &saved)?;
            // Keep the journal discoverable until the rollback has finished.
            fs::remove_file(&file).map_err(at_path(step, &file))?;
            #[cfg(unix)]
            sync_directory(&journal.to).map_err(at_path(step, &journal.to))?;
            Ok(())
        }
    }
}

fn write_journal(home: &Path, journal: &Journal, step: MigrationStep) -> io::Result<()> {
    let file = home.join(JOURNAL_FILE);
    write_private(step, &file, &serde_json::to_vec(journal)?)
}

fn locate_journal(paths: &MigrationPaths) -> io::Result<Option<(PathBuf, Journal)>> {
    // Prefer the destination. A forward journal there can coexist with a
    // recreated legacy directory and with files from that older installation.
    let mut invalid = None;
    for home in [&paths.to, &paths.from] {
        if !(real_directory(home) || home == &paths.to && is_deepanvil_home(home)) {
            continue;
        }
        let file = home.join(JOURNAL_FILE);
        let Some(metadata) = optional(file.symlink_metadata())
            .map_err(at_path(MigrationStep::PlanMigration, &file))?
        else {
            continue;
        };
        let result = if metadata.is_file() {
            fs::read(&file)
                .and_then(|contents| {
                    serde_json::from_slice::<Journal>(&contents).map_err(io::Error::other)
                })
                .map_err(at_path(MigrationStep::PlanMigration, &file))
        } else {
            Err(at_path(MigrationStep::PlanMigration, &file)(
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "migration journal is not a regular file",
                ),
            ))
        };
        let journal = match result {
            Ok(journal) => journal,
            Err(error) => {
                let other = if home == &paths.to {
                    &paths.from
                } else {
                    &paths.to
                };
                if !real_directory(other)
                    || deepanvil_core::home::default_home_in(
                        paths.to.parent().unwrap_or_else(|| Path::new(".")),
                    ) == *home
                {
                    invalid = Some(error);
                }
                continue;
            }
        };
        let (from, to) = match journal.direction {
            MigrationDirection::Forward => (&paths.from, &paths.to),
            MigrationDirection::Rollback => (&paths.to, &paths.from),
        };
        if journal.from == *from && journal.to == *to {
            return Ok(Some((home.clone(), journal)));
        }
        invalid = Some(at_path(MigrationStep::PlanMigration, &file)(
            io::Error::new(
                io::ErrorKind::InvalidData,
                JournalMismatch {
                    from: journal.from,
                    to: journal.to,
                },
            ),
        ));
    }
    invalid.map_or(Ok(None), Err)
}

fn at_path(step: MigrationStep, path: &Path) -> impl FnOnce(io::Error) -> io::Error + '_ {
    move |source| {
        if source
            .get_ref()
            .is_some_and(|error| error.is::<PlanPathError>())
