use std::ffi::OsString;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use deepanvil_core::config::AdditionalWorkingDirectory;
use deepanvil_runtime::history::create_meta;
use deepanvil_runtime::home_migration::{
    DISMISSED_FILE, HOME_MARKER_FILE, JOURNAL_FILE, MARKER_FILE, MigrationDirection,
    MigrationError, MigrationEvent, MigrationPaths, MigrationStatus, MigrationStep, PendingShape,
    dismiss, list_system_processes, migrate, migration_status_in, plan, repair, rollback,
};
use deepanvil_runtime::thread_store::SessionWriter;
use rusqlite::Connection;
use serde_json::{Value, json};

const SESSION_FILE: &str = "sessions/2026/12/01/s1.jsonl";
const TASKS_FILE: &str = "task-sessions/s1/tasks.json";
const CONTINUATION_FILE: &str = "task-sessions/s1/continuations/c1.json";

fn no_processes() -> io::Result<Vec<(u32, String)>> {
    Ok(vec![])
}

fn an_deepanvil_is_running() -> io::Result<Vec<(u32, String)>> {
    Ok(vec![(4182, "deepanvil".into())])
}

fn no_env(_: &str) -> Option<OsString> {
    None
}

fn account_home() -> tempfile::TempDir {
    let target = Path::new(env!("CARGO_MANIFEST_DIR"))
        .ancestors()
        .nth(2)
        .unwrap()
        .join("target");
    tempfile::tempdir_in(target).unwrap()
}

#[cfg(unix)]
struct DirectoryModeGuard {
    directory: fs::File,
    original: fs::Permissions,
}

#[cfg(unix)]
impl DirectoryModeGuard {
    fn new(path: &Path) -> Self {
        let directory = fs::File::open(path).unwrap();
        let original = directory.metadata().unwrap().permissions();
        Self {
            directory,
            original,
        }
    }

    fn set_mode(&self, mode: u32) {
        use std::os::unix::fs::PermissionsExt;

        self.directory
            .set_permissions(fs::Permissions::from_mode(mode))
            .unwrap();
    }
}

#[cfg(unix)]
impl Drop for DirectoryModeGuard {
    fn drop(&mut self) {
        let _ = self.directory.set_permissions(self.original.clone());
    }
}

fn paths_in(account: &Path) -> MigrationPaths {
    MigrationPaths {
        from: account.join(".deepanvil"),
        to: account.join(".deepanvil"),
    }
}

fn write_file(home: &Path, relative: &str, contents: &[u8]) {
    let file = home.join(relative);
    fs::create_dir_all(file.parent().unwrap()).unwrap();
    fs::write(file, contents).unwrap();
}

fn add_session(home: &Path, relative: &str, id: &str) {
    let cwd = home.join("workspace");
    let mut meta = create_meta(&cwd, "deepseek", None, "Example session");
    meta.session_id = id.into();
    meta.additional_working_directories = vec![AdditionalWorkingDirectory {
        path: home.join("additional"),
        source: "explicit".into(),
    }];
    let mut record = serde_json::to_value(meta).unwrap();
    record["type"] = json!("session.meta");
    write_file(home, relative, format!("{record}\n").as_bytes());
    // Opening the session for append invokes the production index initializer and upsert.
    SessionWriter::append_to_existing(home.join(relative)).unwrap();
}

fn task(home: &Path) -> Value {
    let path = home.join("operations/turn_1.children.json");
    json!({
        "budget_reservation": { "path": path },
        "subagent_launch_intent": {
            "cwd": home.join("workspace"),
            "request": { "budget_reservation": { "path": path } }
        },
        "error": format!("{} is locked by another process", home.join("task-sessions/s1").display())
    })
}

fn fixture(account: &Path) -> MigrationPaths {
    let paths = paths_in(account);
    write_file(&paths.from, "config.toml", b"# fixture\n");
    write_file(&paths.from, "history.jsonl", b"\"prompt\"\n");
    add_session(&paths.from, SESSION_FILE, "s1");
    write_file(
        &paths.from,
        TASKS_FILE,
        json!({"task-1": task(&paths.from)}).to_string().as_bytes(),
    );
    write_file(
        &paths.from,
        CONTINUATION_FILE,
        json!({"message": format!("Look at {}", paths.from.join("config.toml").display())})
            .to_string()
            .as_bytes(),
    );
    paths
}

fn session(home: &Path, id: &str) -> (PathBuf, Value) {
    let db = Connection::open(home.join("sessions-index.sqlite3")).unwrap();
    db.query_row(
        "SELECT path, summary_json FROM sessions WHERE session_id = ?1",
        [id],
        |row| {
            let path: String = row.get(0)?;
            let summary: String = row.get(1)?;
            Ok((PathBuf::from(path), serde_json::from_str(&summary).unwrap()))
        },
    )
    .unwrap()
}

fn read_json(path: &Path) -> Value {
    serde_json::from_slice(&fs::read(path).unwrap()).unwrap()
}

fn assert_paths_match(actual: &MigrationPaths, expected: &MigrationPaths) {
    assert_eq!(actual.from, expected.from);
    assert_eq!(actual.to, expected.to);
}

fn assert_working_directories(summary: &Value, task: &Value, legacy: &Path) {
    let cwd = json!(legacy.join("workspace"));
    assert_eq!(summary["cwd"], cwd);
    assert_eq!(summary["runtime_workspace_roots"], json!([cwd]));
    assert_eq!(
        summary["additional_working_directories"][0]["path"],
        json!(legacy.join("additional"))
    );
    assert_eq!(task["subagent_launch_intent"]["cwd"], cwd);
}

fn write_journal(account: &Path, home: &Path, direction: MigrationDirection) {
    let paths = paths_in(account);
    let (from, to) = match direction {
        MigrationDirection::Forward => (paths.from, paths.to),
        MigrationDirection::Rollback => (paths.to, paths.from),
    };
    write_file(
        home,
        JOURNAL_FILE,
        json!({ "from": from, "to": to, "direction": direction, "startedAtMs": 1 })
            .to_string()
            .as_bytes(),
    );
}

#[test]
fn pending_until_migrated_then_not_needed() {
    let account = account_home();
    let paths = fixture(account.path());
    let MigrationStatus::Pending(pending, PendingShape::Absent) =
        migration_status_in(account.path(), &no_env)
    else {
        panic!("expected pending migration");
    };
    assert_paths_match(&pending, &paths);
    migrate(&paths, no_processes, &mut |_| {}).unwrap();
    assert!(matches!(
        migration_status_in(account.path(), &no_env),
        MigrationStatus::NotNeeded
    ));
}

#[test]
fn migrate_moves_links_rewrites_and_marks() {
    let account = account_home();
    let paths = fixture(account.path());
    dismiss(&paths).unwrap();
    let config = fs::read(paths.from.join("config.toml")).unwrap();
    let history = fs::read(paths.from.join("history.jsonl")).unwrap();
    let transcript = fs::read(paths.from.join(SESSION_FILE)).unwrap();
    let old_task = read_json(&paths.from.join(TASKS_FILE));
    let continuation = fs::read(paths.from.join(CONTINUATION_FILE)).unwrap();
    let mut events = Vec::new();
    let report = migrate(&paths, no_processes, &mut |event| events.push(event)).unwrap();
    assert!(
        report.warnings.is_empty(),
        "migration warnings: {:?}",
        report.warnings
    );

    assert_eq!(fs::read(paths.to.join("config.toml")).unwrap(), config);
    assert_eq!(fs::read(paths.to.join("history.jsonl")).unwrap(), history);
    assert_eq!(fs::read(paths.to.join(SESSION_FILE)).unwrap(), transcript);
    assert!(paths.from.symlink_metadata().unwrap().is_symlink());
    #[cfg(unix)]
    assert_eq!(fs::read_link(&paths.from).unwrap(), Path::new(".deepanvil"));
    assert_eq!(fs::read(paths.from.join("config.toml")).unwrap(), config);

    let (path, summary) = session(&paths.to, "s1");
    assert_eq!(path, paths.to.join(SESSION_FILE));
    assert_eq!(summary["path"], json!(path));
    let new_task = read_json(&paths.to.join(TASKS_FILE));
    let reservation = json!(paths.to.join("operations/turn_1.children.json"));
    assert_eq!(
        new_task["task-1"]["budget_reservation"]["path"],
        reservation
    );
    assert_eq!(
        new_task["task-1"]["subagent_launch_intent"]["request"]["budget_reservation"]["path"],
        reservation
    );
    assert_eq!(new_task["task-1"]["error"], old_task["task-1"]["error"]);
    assert_working_directories(&summary, &new_task["task-1"], &paths.from);
    assert_eq!(
        fs::read(paths.to.join(CONTINUATION_FILE)).unwrap(),
        continuation
    );
    let marker = read_json(&paths.to.join(MARKER_FILE));
    assert_eq!(marker["state"], "done");
    assert!(marker["migratedAtMs"].as_u64().unwrap() >= marker["startedAtMs"].as_u64().unwrap());
    assert!(!paths.to.join(JOURNAL_FILE).exists());
    assert!(paths.to.join(HOME_MARKER_FILE).is_file());
    assert!(!paths.to.join(DISMISSED_FILE).exists());
    assert_eq!(
        (report.sessions_rewritten, report.task_files_rewritten),
        (1, 1)
    );
    assert!(report.linked_legacy);
    assert!(report.warnings.is_empty());

    use MigrationStep::*;
    let mut completed_steps = Vec::new();
    let mut active_step = None;
    for event in events {
        match event {
            MigrationEvent::StepStarted(step) => assert!(active_step.replace(step).is_none()),
            MigrationEvent::StepFinished(step) => {
                assert_eq!(active_step.take(), Some(step));
                completed_steps.push(step);
            }
            MigrationEvent::Progress { step, done, total } => {
                assert_eq!(active_step, Some(step));
                assert_eq!((done, total), (1, 1));
            }
            MigrationEvent::Warning { .. } => panic!("unexpected warning"),
        }
    }
    assert_eq!(
        completed_steps,
        [
            CheckProcesses,
            MoveHome,
            LinkLegacy,
            RewriteSessionIndex,
            RewriteTaskSessions,
            Finish
        ]
    );
    let counts = plan(&paths).unwrap();
    assert_eq!(
        (counts.sessions_to_rewrite, counts.task_files_to_rewrite),
        (0, 0)
    );
}

#[test]
fn running_process_blocks_and_changes_nothing() {
    let account = account_home();
    let paths = fixture(account.path());
    let error = migrate(&paths, an_deepanvil_is_running, &mut |_| {}).unwrap_err();
    let MigrationError::Running(processes) = error else {
        panic!("expected running process, got {error:?}");
    };
    assert_eq!(processes.len(), 1);
    assert_eq!(
        (processes[0].pid, processes[0].name.as_str()),
        (4182, "deepanvil")
    );
    assert!(paths.from.symlink_metadata().unwrap().is_dir());
    assert!(!paths.from.join(JOURNAL_FILE).exists());
    assert!(!paths.to.exists());
}

#[test]
fn interrupted_migration_is_incomplete_and_finishes_on_rerun() {
    let account = account_home();
    let paths = fixture(account.path());
    fs::rename(&paths.from, &paths.to).unwrap();
    write_journal(account.path(), &paths.to, MigrationDirection::Forward);
    let MigrationStatus::Incomplete {
        paths: pending,
        direction: MigrationDirection::Forward,
    } = migration_status_in(account.path(), &no_env)
    else {
        panic!("expected an incomplete forward migration");
    };
    assert_paths_match(&pending, &paths);
    let counts = plan(&paths).unwrap();
    assert_eq!(
        (counts.sessions_to_rewrite, counts.task_files_to_rewrite),
        (1, 1)
    );
    let report = migrate(&paths, no_processes, &mut |_| {}).unwrap();
    assert_eq!(
        (report.sessions_rewritten, report.task_files_rewritten),
        (1, 1)
    );
    assert_eq!(read_json(&paths.to.join(MARKER_FILE))["startedAtMs"], 1);
    assert!(!paths.to.join(JOURNAL_FILE).exists());
    assert_eq!(session(&paths.to, "s1").0, paths.to.join(SESSION_FILE));
}

#[test]
fn a_forward_journal_before_the_move_is_resumable() {
    let account = account_home();
    let paths = fixture(account.path());
    write_journal(account.path(), &paths.from, MigrationDirection::Forward);
    assert!(matches!(
        migration_status_in(account.path(), &no_env),
        MigrationStatus::Incomplete {
            direction: MigrationDirection::Forward,
            ..
        }
    ));
    migrate(&paths, no_processes, &mut |_| {}).unwrap();
    assert_eq!(read_json(&paths.to.join(MARKER_FILE))["startedAtMs"], 1);
}

#[cfg(unix)]
#[test]
fn a_failed_forward_rename_removes_the_source_journal() {
    if unsafe { libc::geteuid() } == 0 {
        return;
    }
    for dismissed in [false, true] {
        let account = account_home();
        let paths = paths_in(account.path());
        fs::create_dir(&paths.from).unwrap();
        if dismissed {
            dismiss(&paths).unwrap();
        }
        let permissions = DirectoryModeGuard::new(account.path());
        permissions.set_mode(0o500);
        let result = migrate(&paths, no_processes, &mut |_| {});
        drop(permissions);
        let error = result.unwrap_err();
        assert!(matches!(
            &error,
            MigrationError::PathIo {
                step: MigrationStep::MoveHome,
                path,
                ..
            } if path == account.path()
        ));
        assert!(error.to_string().starts_with("Move home at "));
        assert!(!paths.from.join(JOURNAL_FILE).exists());
        assert!(!paths.from.join(HOME_MARKER_FILE).exists());
        assert!(matches!(
            (dismissed, migration_status_in(account.path(), &no_env)),
            (false, MigrationStatus::Pending(..)) | (true, MigrationStatus::Dismissed(..))
        ));
    }
}

#[test]
fn an_unparseable_task_file_is_skipped_with_a_warning() {
    let account = account_home();
    let paths = fixture(account.path());
    let source = paths
        .from
        .join("task-sessions")
        .join("bad")
        .join("tasks.json");
    fs::create_dir_all(source.parent().unwrap()).unwrap();
    fs::write(&source, b"not json").unwrap();
    let destination = paths
        .to
        .join("task-sessions")
        .join("bad")
        .join("tasks.json");
    let planned = plan(&paths).unwrap();
    assert_eq!(planned.task_files_to_rewrite, 1);
    assert_eq!(planned.warnings.len(), 1);
    let expected_source = ordinary_path(&source);
    assert!(
        planned.warnings[0].contains(&expected_source),
        "warning: {:?}\nexpected: {expected_source}",
        planned.warnings
    );
    let mut events = Vec::new();
    let report = migrate(&paths, no_processes, &mut |event| events.push(event)).unwrap();
    assert_eq!(report.task_files_rewritten, 1);
    let expected_destination = ordinary_path(&destination);
    assert!(
        events.iter().any(|event| matches!(event, MigrationEvent::Warning { step: MigrationStep::RewriteTaskSessions, message } if message.contains(&expected_destination))),
        "events: {events:?}\nexpected: {expected_destination}"
    );
}

fn ordinary_path(path: &Path) -> String {
    let text = path.to_string_lossy().into_owned();
    #[cfg(windows)]
    {
        text.replace("\\\\?\\UNC\\", "\\\\").replace("\\\\?\\", "")
    }
    #[cfg(not(windows))]
    {
        text
    }
}

#[test]
fn interrupted_migration_preserves_a_recreated_legacy_home() {
    let account = account_home();
    let paths = fixture(account.path());
    fs::rename(&paths.from, &paths.to).unwrap();
    write_journal(account.path(), &paths.to, MigrationDirection::Forward);
    write_file(&paths.from, "config.toml", b"created by an older DeepAnvil");

    write_file(&paths.from, "older-only", b"older data");
    let report = migrate(&paths, no_processes, &mut |_| {}).unwrap();
    assert_eq!(
        fs::read(paths.to.join("config.toml")).unwrap(),
        b"# fixture\n"
    );
    assert_eq!(
        fs::read(&report.merge_clashes[0].backup_path).unwrap(),
        b"created by an older DeepAnvil"
    );
    assert_eq!(
        report.merge_clashes[0].relative_path,
        Path::new("config.toml")
    );
    assert_eq!(
        fs::read(paths.to.join("older-only")).unwrap(),
        b"older data"
    );
    assert!(report.linked_legacy);
    assert!(paths.to.join(MARKER_FILE).exists());
    assert!(!paths.to.join(JOURNAL_FILE).exists());
}

#[cfg(unix)]
#[test]
fn rollback_preserves_a_legacy_link_to_another_home() {
    let account = account_home();
    let paths = fixture(account.path());
    migrate(&paths, no_processes, &mut |_| {}).unwrap();
    remove_legacy_link(&paths.from);
    let other = account.path().join("another-home");
    fs::create_dir(&other).unwrap();
    platform_link_legacy_to(&other, &paths.from);

    assert!(matches!(
        rollback(account.path(), no_processes, &mut |_| {}),
        Err(MigrationError::Conflict(path)) if path == paths.from
    ));
    assert_eq!(fs::read_link(&paths.from).unwrap(), other);
    assert!(paths.to.join(MARKER_FILE).exists());
    assert!(!paths.to.join(JOURNAL_FILE).exists());
}

#[cfg(unix)]
fn platform_link_legacy_to(target: &Path, link: &Path) {
    std::os::unix::fs::symlink(target, link).unwrap();
}

#[test]
fn rollback_restores_the_deepanvil_home() {
    let account = account_home();
    let paths = fixture(account.path());
    let original = session(&paths.from, "s1");
    let task = read_json(&paths.from.join(TASKS_FILE));
    migrate(&paths, no_processes, &mut |_| {}).unwrap();
    let report = rollback(account.path(), no_processes, &mut |_| {}).unwrap();
    assert_eq!(
        (report.sessions_rewritten, report.task_files_rewritten),
        (1, 1)
    );
    assert!(!report.linked_legacy);
    assert!(paths.from.symlink_metadata().unwrap().is_dir());
    assert_eq!(session(&paths.from, "s1"), original);
    assert_eq!(read_json(&paths.from.join(TASKS_FILE)), task);
    assert!(!paths.to.exists());
    assert!(!paths.from.join(JOURNAL_FILE).exists());
    assert!(!paths.from.join(MARKER_FILE).exists());
    assert!(paths.from.join(DISMISSED_FILE).exists());
    assert!(matches!(
        migration_status_in(account.path(), &no_env),
        MigrationStatus::Dismissed(..)
    ));
}

#[test]
fn interrupted_rollback_is_incomplete_and_finishes_on_rerun() {
    let account = account_home();
    let paths = fixture(account.path());
    migrate(&paths, no_processes, &mut |_| {}).unwrap();
    remove_legacy_link(&paths.from);
    fs::rename(&paths.to, &paths.from).unwrap();
    write_journal(account.path(), &paths.from, MigrationDirection::Rollback);
    let MigrationStatus::Incomplete {
        paths: pending,
        direction: MigrationDirection::Rollback,
    } = migration_status_in(account.path(), &no_env)
    else {
        panic!("expected an incomplete rollback");
    };
    assert_paths_match(&pending, &paths);
    let report = migrate(&paths, no_processes, &mut |_| {}).unwrap();
    assert_eq!(
        (report.sessions_rewritten, report.task_files_rewritten),
        (1, 1)
    );
    assert_eq!(session(&paths.from, "s1").0, paths.from.join(SESSION_FILE));
    assert!(matches!(
        migration_status_in(account.path(), &no_env),
        MigrationStatus::Dismissed(..)
    ));
}

#[test]
fn blank_deepanvil_home_still_allows_default_home_migration() {
    let account = account_home();
    fs::create_dir(account.path().join(".deepanvil")).unwrap();
    for blank in ["", "  "] {
        let env = |name: &str| match name {
            "DEEPANVIL_HOME" => Some(blank.into()),
            "DEEPANVIL_HOME" => Some("/x".into()),
            _ => None,
        };
        assert!(matches!(
            migration_status_in(account.path(), &env),
            MigrationStatus::Pending(..)
        ));
    }
}

#[test]
fn env_homes_never_need_migration() {
    let account = account_home();
    let paths = paths_in(account.path());
    fs::create_dir(&paths.from).unwrap();
    for key in ["DEEPANVIL_HOME", "DEEPANVIL_HOME"] {
        let env =
            |name: &str| (name == key).then(|| account.path().join("override").into_os_string());
        assert!(matches!(
            migration_status_in(account.path(), &env),
            MigrationStatus::NotNeeded
        ));
    }
    assert!(matches!(
        migration_status_in(account.path(), &|_| Some(OsString::new())),
        MigrationStatus::Pending(..)
    ));
}

#[test]
fn pending_and_dismissed_keep_each_destination_shape() {
    for shape in [
        PendingShape::Absent,
        PendingShape::Empty,
        PendingShape::Stray,
        PendingShape::DeepAnvilHome,
    ] {
        let account = account_home();
        let paths = paths_in(account.path());
        fs::create_dir(&paths.from).unwrap();
        match shape {
            PendingShape::Absent => {}
            PendingShape::Empty => fs::create_dir(&paths.to).unwrap(),
            PendingShape::Stray => write_file(&paths.to, "config.toml", b"stray"),
            PendingShape::DeepAnvilHome => write_file(&paths.to, HOME_MARKER_FILE, b""),
        }
        assert!(
            matches!(migration_status_in(account.path(), &no_env), MigrationStatus::Pending(_, actual) if actual == shape)
        );
        dismiss(&paths).unwrap();
        assert!(
            matches!(migration_status_in(account.path(), &no_env), MigrationStatus::Dismissed(_, actual) if actual == shape)
        );
    }
}

#[test]
fn a_file_at_deepanvil_is_a_conflict_and_migrate_refuses() {
    let account = account_home();
    let paths = paths_in(account.path());
    write_file(&paths.from, "config.toml", b"old");
    fs::write(&paths.to, b"obstruction").unwrap();
    let MigrationStatus::Conflict(conflict) = migration_status_in(account.path(), &no_env) else {
        panic!("expected a conflict");
    };
    assert_paths_match(&conflict, &paths);
    assert!(
        matches!(migrate(&paths, no_processes, &mut |_| {}), Err(MigrationError::Conflict(path)) if path == paths.to)
    );
    assert!(!paths.from.join(JOURNAL_FILE).exists());
    assert_eq!(fs::read(paths.from.join("config.toml")).unwrap(), b"old");
    assert_eq!(fs::read(&paths.to).unwrap(), b"obstruction");
}

#[cfg(unix)]
#[test]
fn broken_links_and_links_to_files_are_conflicts() {
    let account = account_home();
    let paths = paths_in(account.path());
    fs::create_dir(&paths.from).unwrap();
    let target = account.path().join("target-file");
    platform_link_legacy_to(&target, &paths.to);
    for broken in [true, false] {
        if !broken {
            fs::write(&target, b"file").unwrap();
        }
        assert!(matches!(
            migration_status_in(account.path(), &no_env),
            MigrationStatus::Conflict(_)
        ));
        assert!(
            matches!(migrate(&paths, no_processes, &mut |_| {}), Err(MigrationError::Conflict(path)) if path == paths.to)
        );
    }
}

#[cfg(unix)]
#[test]
fn a_legacy_symlink_to_external_data_is_not_a_migration_candidate() {
    let account = account_home();
    let paths = paths_in(account.path());
    let external = account.path().join("dotfiles/deepanvil-home");
    fs::create_dir_all(&external).unwrap();
    platform_link_legacy_to(&external, &paths.from);
    assert!(matches!(
        migration_status_in(account.path(), &no_env),
        MigrationStatus::NotNeeded
    ));
    let report =
        deepanvil_runtime::diagnostics::check_home_migration_in(account.path(), &no_env, "deepanvil");
    assert!(
        report
            .detail
            .contains("~/.deepanvil links to ~/dotfiles/deepanvil-home")
    );
    assert!(
        report
            .detail
            .contains("Set DEEPANVIL_HOME or move the folder to switch")
    );
}

#[cfg(unix)]
#[test]
fn the_compatibility_link_is_not_an_external_legacy_home() {
    let account = account_home();
    let paths = fixture(account.path());
    migrate(&paths, no_processes, &mut |_| {}).unwrap();
    assert!(matches!(
        migration_status_in(account.path(), &no_env),
        MigrationStatus::NotNeeded
