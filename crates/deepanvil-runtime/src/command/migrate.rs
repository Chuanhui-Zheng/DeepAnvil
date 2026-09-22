//! The CLI for moving, repairing, or rolling back the default home.

use std::ffi::OsString;
use std::fs;
use std::io::{self, BufRead, IsTerminal, Write};
use std::path::{Path, PathBuf};

use chrono::{DateTime, Local, Utc};
use deepanvil_core::home::{default_home_in, home_override_with};
use serde::Deserialize;

use crate::home_migration::{
    self, MARKER_FILE, MergeClash, MigrationDirection, MigrationError, MigrationEvent,
    MigrationPaths, MigrationPlan, MigrationReport, MigrationStatus, MigrationStep, ProcessLister,
    step_label,
};

#[derive(Clone, Copy, Debug, Default)]
pub struct MigrateRequest {
    pub yes: bool,
    pub dry_run: bool,
    pub rollback: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct MigrateTerminals {
    pub stdin_is_terminal: bool,
    pub stdout_is_terminal: bool,
}

pub fn run(request: MigrateRequest) -> i32 {
    let Some(account_home) = dirs::home_dir() else {
        eprintln!("Cannot resolve the account home.");
        return 1;
    };
    let stdin = io::stdin();
    run_in(
        &account_home,
        &|name| std::env::var_os(name),
        request,
        home_migration::list_system_processes,
        MigrateTerminals {
            stdin_is_terminal: stdin.is_terminal(),
            stdout_is_terminal: io::stdout().is_terminal(),
        },
        &mut stdin.lock(),
        &mut io::stdout().lock(),
    )
}

pub fn run_in(
    account_home: &Path,
    env: &dyn Fn(&str) -> Option<OsString>,
    request: MigrateRequest,
    list: ProcessLister,
    terminals: MigrateTerminals,
    input: &mut dyn BufRead,
    out: &mut dyn Write,
) -> i32 {
    match run_with_io(account_home, env, request, list, terminals, input, out) {
        Ok(code) => code,
        Err(error) => {
            let direction = if request.rollback {
                MigrationDirection::Rollback
            } else {
                MigrationDirection::Forward
            };
            let _ = write_failure(out, account_home, env, direction, &error);
            1
        }
    }
}

fn run_with_io(
    account_home: &Path,
    env: &dyn Fn(&str) -> Option<OsString>,
    request: MigrateRequest,
    list: ProcessLister,
    terminals: MigrateTerminals,
    input: &mut dyn BufRead,
    out: &mut dyn Write,
) -> io::Result<i32> {
    use MigrationDirection::{Forward, Rollback};
    use MigrationStatus::{Conflict, Dismissed, Incomplete, NotNeeded, Pending};

    if let Some((name, home)) = home_override_with(env) {
        if request.rollback {
            if home.join(MARKER_FILE).is_file() {
                writeln!(out, "Unset {name} before rolling back the default home.")?;
            } else {
                nothing_to_roll_back(out, account_home, &home)?;
            }
            return Ok(1);
        }
        nothing_to_migrate(out, account_home, &home)?;
        return Ok(0);
    }

    let (paths, operation) = match home_migration::migration_status_in(account_home, env) {
        Incomplete {
            paths,
            direction: Forward,
        } if request.rollback => {
            writeln!(
                out,
                "{}",
                incomplete_rollback_message(deepanvil_core::brand::launched_command_name(), &paths)
            )?;
            return Ok(1);
        }
        Incomplete { paths, direction } => (paths, Operation::Move(direction)),
        Conflict(paths) => {
            if request.rollback && !paths.to.join(MARKER_FILE).is_file() {
                nothing_to_roll_back(out, account_home, &default_home_in(account_home))?;
            } else {
                writeln!(
                    out,
                    "Cannot migrate: {}",
                    conflict_message(deepanvil_core::brand::launched_command_name(), &paths)
                )?;
            }
            return Ok(1);
        }
        Pending(paths, _) | Dismissed(paths, _) if !request.rollback => {
            (paths, Operation::Move(Forward))
        }
        Pending(_paths, home_migration::PendingShape::DeepAnvilHome)
        | Dismissed(_paths, home_migration::PendingShape::DeepAnvilHome)
            if request.rollback =>
        {
            let command = deepanvil_core::brand::launched_command_name();
            writeln!(
                out,
                "An older DeepAnvil left data in ~/.deepanvil. Run `{command} migrate` to merge it into ~/.deepanvil first, then `{command} migrate --rollback` to move everything back.",
            )?;
            return Ok(1);
        }
        Pending(..) | Dismissed(..) | NotNeeded => {
            let home = default_home_in(account_home);
            if !home.join(MARKER_FILE).is_file() {
                if request.rollback {
                    nothing_to_roll_back(out, account_home, &home)?;
                    return Ok(1);
                }
                nothing_to_migrate(out, account_home, &home)?;
                return Ok(0);
            }
            let operation = if request.rollback {
                Operation::Move(Rollback)
            } else {
                Operation::Repair
            };
            (default_paths(account_home), operation)
        }
    };

    let direction = operation.direction();
    let plan = match operation {
        Operation::Move(Rollback) => home_migration::plan_rollback(&paths),
        Operation::Move(Forward) | Operation::Repair => home_migration::plan(&paths),
    };
    let plan = match plan {
        Ok(plan) => plan,
        Err(error) => {
            let migration_error = home_migration::plan_error(direction, error);
            write_failure(out, account_home, env, direction, &migration_error)?;
            return Ok(1);
        }
    };
    let linked = matches!(operation, Operation::Repair) && legacy_link_in_place(&paths);
    if linked && plan.sessions_to_rewrite == 0 && plan.task_files_to_rewrite == 0 {
        let date = migration_date(&paths.to)?;
        nothing_to_migrate(out, account_home, &paths.to)?;
        writeln!(out, "Migrated from ~/.deepanvil on {date}.")?;
        for warning in &plan.warnings {
            writeln!(out, "Warning: {}", display_error(account_home, warning))?;
        }
        return Ok(0);
    }

    operation.write_plan(account_home, &plan, linked, out)?;
    if request.dry_run {
        return Ok(0);
    }
    if !request.yes {
        if !terminals.stdin_is_terminal {
            writeln!(out, "Use --yes to proceed when stdin is not a terminal.")?;
            return Ok(2);
        }
        write!(out, "Proceed? [y/N] ")?;
        out.flush()?;
        let mut line = String::new();
        input.read_line(&mut line)?;
        writeln!(out)?;
        if !(line.trim().eq_ignore_ascii_case("y") || line.trim().eq_ignore_ascii_case("yes")) {
            writeln!(out, "Cancelled.")?;
            return Ok(0);
        }
    }
    out.flush()?;

    let mut progress = Progress {
        account_home,
        steps: operation.steps(&plan),
        next_step: 0,
        step_number: None,
        counts: (0, 0),
        step_warned: false,
        plan_warnings_remaining: plan.warnings.len(),
        stdout_is_terminal: terminals.stdout_is_terminal,
        out,
        result: Ok(()),
    };
    let mut on_event = |event| progress.on_event(event);
    let result = match operation {
        Operation::Move(Rollback) if request.rollback => {
            home_migration::rollback(account_home, list, &mut on_event)
        }
        Operation::Move(_) => home_migration::migrate_with_backup(
            &paths,
            list,
            plan.merge
                .as_ref()
                .and_then(|merge| merge.backup.as_deref()),
            &mut on_event,
        ),
        Operation::Repair => home_migration::repair(&paths, list, &mut on_event),
    };
    progress.result?;
    match result {
        Ok(report) => {
            operation.write_report(account_home, &report, linked, out)?;
            for line in clash_lines(account_home, &report.merge_clashes, usize::MAX) {
                writeln!(out, "{line}")?;
            }
            Ok(0)
        }
        Err(MigrationError::Running(processes)) => {
            writeln!(out, "Can't migrate while these are running:")?;
            for process in processes {
                writeln!(
                    out,
                    "  {}  {}",
                    process.pid,
                    display_path(account_home, Path::new(&process.display_name()))
                )?;
            }
            writeln!(out, "Quit them, then retry.")?;
            Ok(3)
        }
        Err(MigrationError::NotMigrated) if request.rollback => {
            nothing_to_roll_back(out, account_home, &paths.to)?;
            Ok(1)
        }
        Err(error) => {
            write_failure(out, account_home, env, direction, &error)?;
            Ok(1)
        }
    }
}

fn write_failure(
    out: &mut dyn Write,
    account_home: &Path,
    env: &dyn Fn(&str) -> Option<OsString>,
    direction: MigrationDirection,
    error: &(dyn std::error::Error + 'static),
) -> io::Result<()> {
    let status = home_migration::migration_status_in(account_home, env);
    let migration_error = error.downcast_ref::<MigrationError>();
    let guidance = failure_guidance(
        deepanvil_core::brand::launched_command_name(),
        account_home,
        &status,
        direction,
        migration_error,
    );
    let failure = migration_error.map_or_else(
        || display_error(account_home, error),
        |error| display_migration_error(account_home, error),
    );
    writeln!(out, "Migration failed: {failure}\n{guidance}")
}

#[derive(Clone, Copy)]
enum Operation {
    Move(MigrationDirection),
    Repair,
}

impl Operation {
    fn direction(self) -> MigrationDirection {
        match self {
            Self::Move(direction) => direction,
            Self::Repair => MigrationDirection::Forward,
        }
    }

    fn steps(self, plan: &MigrationPlan) -> &[MigrationStep] {
        use MigrationStep::*;
        match self {
            Self::Move(_) => &plan.steps,
            Self::Repair => &[
                CheckProcesses,
                LinkLegacy,
                RewriteSessionIndex,
                RewriteTaskSessions,
            ],
        }
    }

    fn write_plan(
        self,
        account_home: &Path,
        plan: &MigrationPlan,
        linked: bool,
        out: &mut dyn Write,
    ) -> io::Result<()> {
        let from = display_path(account_home, &plan.paths.from);
        let to = display_path(account_home, &plan.paths.to);
        let sessions = plan.sessions_to_rewrite;
        let tasks = plan.task_files_to_rewrite;
        let rows_suffix = plural_suffix(sessions);
        let files_suffix = plural_suffix(tasks);
        match self {
            Self::Move(direction) => {
                if let Some(merge) = &plan.merge {
                    let (winner, loser) = merge.winner.homes(&plan.paths);
                    writeln!(
                        out,
                        "Merge {} into {}. {} {} in, {} {}.",
                        display_path(account_home, loser),
                        display_path(account_home, winner),
                        merge.entries,
                        if merge.entries == 1 {
                            "entry moves"
                        } else {
                            "entries move"
                        },
                        merge.clashes,
                        if merge.clashes == 1 {
                            "clash"
                        } else {
                            "clashes"
                        }
                    )?;
                    if let Some(backup) = &merge.backup {
                        writeln!(
                            out,
                            "Back up remaining entries in {}.",
                            display_path(account_home, backup)
                        )?;
                    }
                }
                if !plan.steps.contains(&MigrationStep::MoveHome) {
                    write!(
                        out,
                        "Keep {to} and rewrite {sessions} session index row{rows_suffix} and {tasks} task file{files_suffix}"
                    )?;
                } else {
                    write!(
                        out,
                        "Move {from} to {to} (rename, no copy); rewrite {sessions} session index row{rows_suffix} and {tasks} task file{files_suffix}"
                    )?;
                }
                if direction == MigrationDirection::Forward {
                    write!(out, "; link {from} to {to}")?;
                }
                writeln!(out)?;
            }
            Self::Repair => {
                write!(
                    out,
                    "Repair {to}: rewrite {sessions} session index row{rows_suffix} and {tasks} task file{files_suffix}"
                )?;
                if !linked {
                    write!(out, "; restore the link from {from} to {to}")?;
                }
                writeln!(out)?;
            }
        }
        for warning in &plan.warnings {
            writeln!(out, "Warning: {}", display_error(account_home, warning))?;
        }
        Ok(())
    }

    fn write_report(
        self,
        account_home: &Path,
        report: &MigrationReport,
        was_linked: bool,
        out: &mut dyn Write,
    ) -> io::Result<()> {
        match self {
            Self::Move(MigrationDirection::Forward) => {
                writeln!(out, "Migration complete.")?;
                for backup in &report.merge_backups {
                    writeln!(
                        out,
                        "Merge backup at {}.",
                        display_path(account_home, backup)
                    )?;
                }
            }
            Self::Move(MigrationDirection::Rollback) => {
                writeln!(out, "Rollback complete.")?;
                for backup in &report.merge_backups {
                    writeln!(
                        out,
                        "Merge backup left untouched at {}.",
                        display_path(account_home, backup)
                    )?;
                }
                return Ok(());
            }
            Self::Repair => {
                writeln!(
                    out,
                    "Repair complete: rewrote {} session index row{} and {} task file{}.",
                    report.sessions_rewritten,
                    plural_suffix(report.sessions_rewritten),
                    report.task_files_rewritten,
                    plural_suffix(report.task_files_rewritten)
                )?;
                if report.linked_legacy && !was_linked {
                    writeln!(out, "Legacy link is in place.")?;
                }
            }
        }
        if !report.linked_legacy {
            writeln!(
                out,
                "{}",
                link_missing_message(deepanvil_core::brand::launched_command_name())
            )?;
        }
        Ok(())
    }
}

pub(crate) fn plural_suffix(count: u64) -> &'static str {
    if count == 1 { "" } else { "s" }
}

struct Progress<'a> {
    account_home: &'a Path,
    steps: &'a [MigrationStep],
    next_step: usize,
    step_number: Option<usize>,
    counts: (u64, u64),
    step_warned: bool,
    plan_warnings_remaining: usize,
    stdout_is_terminal: bool,
    out: &'a mut dyn Write,
    result: io::Result<()>,
}

impl Progress<'_> {
    fn on_event(&mut self, event: MigrationEvent) {
        if self.result.is_ok() {
            self.result = self.write_event(event).and_then(|()| self.out.flush());
        }
    }

    fn write_event(&mut self, event: MigrationEvent) -> io::Result<()> {
        use MigrationStep::*;

        let prefix = self.step_number.map_or_else(String::new, |number| {
            format!("[{number}/{}] ", self.steps.len())
        });
        match event {
            MigrationEvent::StepStarted(step) => {
                self.step_number = if self.steps.get(self.next_step) == Some(&step) {
                    self.next_step += 1;
                    Some(self.next_step)
                } else {
                    // A new stray home can appear after the plan was shown.
                    None
                };
                self.counts = (0, 0);
                self.step_warned = false;
                Ok(())
            }
            MigrationEvent::Progress { step, done, total } => {
                self.counts = (done, total);
                if self.stdout_is_terminal && done < total {
                    let label = step_label(step);
                    writeln!(self.out, "{prefix}{label}… {done}/{total}")?;
                }
                Ok(())
            }
            MigrationEvent::StepFinished(step) => {
                let label = step_label(step);
                // The link warning means the link wasn't made. A skipped task file is nonfatal.
                let outcome = if self.step_warned {
                    "not done (see the warning above)"
                } else {
                    "ok"
                };
                write!(self.out, "{prefix}{label}… {outcome}")?;
                if matches!(step, RewriteSessionIndex | RewriteTaskSessions) {
                    let (done, total) = self.counts;
                    write!(self.out, " ({done}/{total})")?;
                }
                writeln!(self.out)
            }
            MigrationEvent::Warning { step, message } => {
                if step == RewriteTaskSessions && self.plan_warnings_remaining > 0 {
                    self.plan_warnings_remaining -= 1;
                    return Ok(());
                }
                self.step_warned = step == LinkLegacy;
                writeln!(
                    self.out,
                    "Warning: {}",
                    display_error(self.account_home, message)
                )
            }
        }
    }
}

fn incomplete_rollback_message(command: &str, paths: &MigrationPaths) -> String {
    format!(
        "A migration stopped part-way. {}",
        incomplete_guidance(command, paths, MigrationDirection::Forward)
    )
}

fn link_missing_message(command: &str) -> String {
    format!(
        "~/.deepanvil is not linked to ~/.deepanvil, so DeepAnvil 0.5.x won't find your data. Resolve the warning above, then run `{} migrate` again.",
        command
    )
}

pub(crate) fn default_paths(account_home: &Path) -> MigrationPaths {
    MigrationPaths::in_account(account_home)
}

pub fn conflict_message(command: &str, paths: &MigrationPaths) -> String {
    let account = paths.to.parent().unwrap_or_else(|| Path::new("."));
    let cause = match paths.to.symlink_metadata() {
        Ok(metadata) if metadata.file_type().is_symlink() => "an unsupported link",
        Ok(metadata) if metadata.is_file() => "a file",
        Ok(_) => "an inaccessible directory",
        Err(_) => "an inaccessible entry",
    };
    format!(
        "{} is blocked by {cause}. With DeepAnvil closed, {} and run `{command} migrate`. Your DeepAnvil data is in {}.",
        display_path(account, &paths.to),
        if cause == "an inaccessible directory" {
            "fix its permissions"
        } else {
            "move the blocking entry to a safe location"
        },
        display_path(account, &paths.from)
    )
}

pub fn failure_guidance(
    command: &str,
    account_home: &Path,
    status: &MigrationStatus,
    direction: MigrationDirection,
    error: Option<&MigrationError>,
) -> String {
    let direction = match error {
        Some(MigrationError::PlanIo { direction, .. }) => *direction,
        _ => direction,
    };
    let retry_command = match direction {
        MigrationDirection::Forward => format!("{command} migrate"),
        MigrationDirection::Rollback => format!("{command} migrate --rollback"),
    };
    let in_progress = matches!(status, MigrationStatus::Incomplete { .. });
    if let Some(MigrationError::PlanIo { path, error, .. }) = error {
        let path = display_path(account_home, path);
        if home_migration::journal_mismatch(error).is_some() {
            return format!(
                "If no migration for this account is in progress, move {path} aside, then run `{retry_command}`."
            );
        }
        return io_guidance(error, &path, &retry_command, in_progress);
    }
    if let Some(MigrationError::PathIo { path, error, .. }) = error {
        let path = display_path(account_home, path);
        return io_guidance(error, &path, &retry_command, in_progress);
    }
    if let Some(MigrationError::Conflict(path)) = error {
        let paths = status_paths(status);
        if path == &paths.from
            && matches!(
                status,
                MigrationStatus::Pending(_, home_migration::PendingShape::DeepAnvilHome)
                    | MigrationStatus::Dismissed(_, home_migration::PendingShape::DeepAnvilHome)
                    | MigrationStatus::Incomplete {
                        direction: MigrationDirection::Forward,
                        ..
                    }
            )
            && can_merge_older_home(&paths)
        {
            return format!(
                "Run `{command} migrate` to merge the older DeepAnvil data into ~/.deepanvil before retrying."
            );
        }
        if path == &paths.to
            && paths
                .to
                .symlink_metadata()
                .is_ok_and(|metadata| metadata.is_dir())
        {
            return "Fix the permissions on the DeepAnvil home before retrying.".into();
        }
        return format!(
            "With DeepAnvil closed, move the entry at {} to a safe location, then retry.",
            display_path(account_home, path)
        );
    }
    if matches!(error, Some(MigrationError::Io { error, .. }) if error.kind() == io::ErrorKind::InvalidData)
    {
        return "Correct the invalid migration data named above before retrying.".into();
    }
    if matches!(error, Some(MigrationError::Io { .. }))
        && (in_progress || direction == MigrationDirection::Rollback)
    {
        let continuation = if in_progress { " to continue" } else { "" };
        return format!("Resolve the error above, then run `{retry_command}`{continuation}.");
    }
    match status {
        MigrationStatus::Pending(_, _) | MigrationStatus::Dismissed(_, _) => format!(
            "Close programs that use either home, resolve the error above, then run `{command} migrate`."
        ),
        MigrationStatus::Incomplete { paths, direction } => {
            incomplete_guidance(command, paths, *direction)
        }
        MigrationStatus::Conflict(paths) => conflict_message(command, paths),
        MigrationStatus::NotNeeded => "Resolve the error above before retrying.".into(),
    }
}

fn io_guidance(error: &io::Error, path: &str, command: &str, in_progress: bool) -> String {
    let continuation = if in_progress { " to continue" } else { "" };
    #[cfg(windows)]
    {
        let code = error.raw_os_error().or_else(|| {
            match error
                .get_ref()?
                .downcast_ref::<deepanvil_platform::PlatformError>()?
            {
                deepanvil_platform::PlatformError::Io { raw_os_error, .. } => *raw_os_error,
                _ => None,
            }
        });
        let close_programs = windows_close_programs_guidance();
        match code {
            Some(32 | 33) => {
                return format!("{close_programs}, then run `{command}`{continuation}.");
            }
            Some(5) => {
                return format!(
                    "{close_programs}, or fix the permissions of {path}, then run `{command}`{continuation}."
                );
            }
            _ => {}
        }
    }
    match error.kind() {
        io::ErrorKind::PermissionDenied => {
            format!("Fix the permissions of {path}, then run `{command}`.")
        }
        _ => format!("Resolve the error above at {path}, then run `{command}`{continuation}."),
    }
}

#[cfg(any(windows, test))]
fn windows_close_programs_guidance() -> &'static str {
    "Close every DeepAnvil or DeepAnvil window, including any running as administrator, and any other program that uses files in the DeepAnvil or DeepAnvil home"
