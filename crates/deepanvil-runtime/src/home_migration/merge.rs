use std::collections::BTreeMap;
use std::collections::BTreeSet;
#[cfg(any(test, feature = "test-utils"))]
use std::collections::{HashMap, VecDeque};
use std::ffi::{OsStr, OsString};
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
#[cfg(any(test, feature = "test-utils"))]
use std::sync::{LazyLock, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use deepanvil_platform::fs::{FileIdentity, file_identity, rename_noreplace, same_volume};
use serde::{Deserialize, Serialize};

use super::{
    DISMISSED_FILE, HOME_MARKER_FILE, JOURNAL_FILE, Journal, MARKER_FILE, MergeClash,
    MigrationDirection, MigrationError, MigrationEvent, MigrationPaths, MigrationReport,
    MigrationStep, at_path, optional, path_io, read_only_parent, real_directory, run_step,
    step_error, write_journal,
};
use crate::thread_store::session_index::DATABASE_FILENAME;
use MigrationStep::{BackupMerge, MergeHomes};

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum MergeWinner {
    DeepAnvil,
    DeepAnvil,
}

impl MergeWinner {
    pub fn homes(self, paths: &MigrationPaths) -> (&Path, &Path) {
        match self {
            Self::DeepAnvil => (&paths.from, &paths.to),
            Self::DeepAnvil => (&paths.to, &paths.from),
        }
    }
}

#[derive(Debug)]
pub struct MergePlan {
    pub winner: MergeWinner,
    pub entries: u64,
    pub clashes: u64,
    pub backup: Option<PathBuf>,
    pub(super) loser: Option<PathBuf>,
    pub(super) keep_index: bool,
    pub(super) steps: Vec<MigrationStep>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct JournalMerge {
    pub(super) winner: MergeWinner,
    pub(super) keep_index: bool,
    /// A selected path is persisted before any rename of the loser directory.
    pub(super) backup: Option<PathBuf>,
    pub(super) clashes: Vec<PathBuf>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    loser_identity: Option<FileIdentity>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    moving_database: Option<DatabaseMove>,
    pub(super) walked: bool,
    pub(super) complete: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    warnings: Vec<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct DatabaseMove {
    base: PathBuf,
    companions: Vec<PathBuf>,
    identity: FileIdentity,
}

impl JournalMerge {
    fn active(journal: &Journal) -> Option<&Self> {
        journal.merges.last().filter(|merge| !merge.complete)
    }
}

fn new_winner(
    paths: &MigrationPaths,
    location: Option<&Path>,
    journal: Option<&Journal>,
) -> io::Result<Option<MergeWinner>> {
    if !real_directory(&paths.from) || !paths.to.is_dir() {
        return Ok(None);
    }
    let already_merging_into_deepanvil = location == Some(paths.from.as_path())
        && journal
            .and_then(|journal| journal.merges.last())
            .is_some_and(|merge| merge.winner == MergeWinner::DeepAnvil);
    let winner = if location == Some(paths.to.as_path())
        || (!already_merging_into_deepanvil && deepanvil_core::home::is_deepanvil_home(&paths.to))
    {
        MergeWinner::DeepAnvil
    } else if real_directory(&paths.to) && directory_has_entries(&paths.to, MergeHomes)? {
        MergeWinner::DeepAnvil
    } else {
        return Ok(None);
    };
    Ok(Some(winner))
}

pub(super) fn plan(
    paths: &MigrationPaths,
    located: Option<&(PathBuf, Journal)>,
) -> io::Result<Option<MergePlan>> {
    let (location, active) = match located {
        Some((_, journal)) if journal.direction == MigrationDirection::Rollback => return Ok(None),
        Some((location, journal)) => (Some(location.as_path()), JournalMerge::active(journal)),
        None => (None, None),
    };
    let winner = match active {
        Some(merge) => merge.winner,
        None => match new_winner(paths, location, located.map(|(_, journal)| journal))? {
            Some(winner) => winner,
            None => return Ok(None),
        },
    };
    let (winner_home, loser) = winner.homes(paths);
    let mut inventory = Inventory::default();
    let has_loser = merge_metadata(loser, MergeHomes)?.is_some_and(|entry| entry.is_dir());
    if !has_loser && active.is_none() {
        return Ok(None);
    }
    let keep_index = active.map_or_else(|| both_indexes(winner_home, loser), |m| m.keep_index);
    let mut steps = Vec::new();
    if !active.is_some_and(|merge| merge.walked) {
        steps.push(MigrationStep::MergeHomes);
    }
    steps.push(MigrationStep::BackupMerge);
    let recreated = match active {
        Some(merge) if merge.walked && has_loser => {
            leftover_was_recreated(loser, merge, file_identity)?
        }
        _ => false,
    };
    if recreated {
        steps.extend([MigrationStep::MergeHomes, MigrationStep::BackupMerge]);
    }
    if has_loser && (!active.is_some_and(|merge| merge.walked) || recreated) {
        let mut walk = Walk::new(loser, winner_home, keep_index, None);
        walk.directory(Path::new(""))?;
        inventory = walk.inventory;
    }
    let backup = match active {
        Some(_) if recreated && inventory.remainder => Some(choose_backup(winner_home)?),
        Some(merge) if merge.walked => merge.backup.clone(),
        Some(merge) if merge.backup.is_some() => merge.backup.clone(),
        _ if inventory.remainder => Some(choose_backup(winner_home)?),
        _ => None,
    };
    Ok(Some(MergePlan {
        winner,
        entries: inventory.entries,
        clashes: active
            .filter(|merge| merge.walked)
            .map_or(0, |merge| merge.clashes.len())
            .saturating_add(inventory.clashes.len()) as u64,
        backup,
        loser: has_loser.then(|| loser.to_path_buf()),
        keep_index,
        steps,
    }))
}

pub(super) fn run(
    paths: &MigrationPaths,
    journal: &mut Journal,
    location: &mut PathBuf,
    proposed_backup: Option<&Path>,
    on_event: &mut dyn FnMut(MigrationEvent),
) -> Result<(), MigrationError> {
    run_with_volume_check(
        paths,
        journal,
        location,
        proposed_backup,
        on_event,
        same_volume,
        rename_noreplace,
    )
}

fn run_with_volume_check(
    paths: &MigrationPaths,
    journal: &mut Journal,
    location: &mut PathBuf,
    proposed_backup: Option<&Path>,
    on_event: &mut dyn FnMut(MigrationEvent),
    same_volume: impl Fn(&Path, &Path) -> io::Result<bool>,
    probe_rename: impl Fn(&Path, &Path) -> io::Result<()>,
) -> Result<(), MigrationError> {
    let prepare = MergeHomes;
    let mut proposed_backup = proposed_backup;
    let mut previous_no_progress: Option<(PathBuf, FileIdentity)> = None;
    loop {
        if JournalMerge::active(journal).is_none() {
            let winner = new_winner(paths, Some(location), Some(journal))
                .map_err(|e| step_error(prepare, e))?;
            let Some(winner) = winner else {
                return Ok(());
            };
            let (home, loser) = winner.homes(paths);
            if let Some((previous_loser, previous_identity)) = &previous_no_progress
                && previous_loser == loser
                && real_directory(loser)
                && file_identity(loser).map_err(|error| path_io(BackupMerge, loser, error))?
                    == *previous_identity
            {
                return Err(MigrationError::PathIo {
                    step: MigrationStep::BackupMerge,
                    path: loser.to_path_buf(),
                    error: io::Error::other("merge made no progress"),
                });
            }
            // A top-level link may name the other home or one of its ancestors.
            let canonical = home
                .canonicalize()
                .map_err(|error| path_io(prepare, home, error))?;
            let other = loser
                .canonicalize()
                .map_err(|error| path_io(prepare, loser, error))?;
            if canonical.starts_with(&other) || other.starts_with(&canonical) {
                return Err(MigrationError::Conflict(paths.to.clone()));
            }
            if !same_volume(home, loser).map_err(|error| path_io(prepare, loser, error))? {
                return Err(MigrationError::Io {
                    step: prepare,
                    error: cross_device_error(),
                });
            }
            remove_stale_probes(home).map_err(|error| step_error(prepare, error))?;
            remove_stale_probes(loser).map_err(|error| step_error(prepare, error))?;
            let suffix = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_or(0, |duration| duration.as_nanos());
            let probe = loser.join(format!(
                ".deepanvil-migration-probe-{}-{suffix}",
                std::process::id()
            ));
            let probe_target = home.join(probe.file_name().expect("probe name"));
            create_probe(&probe).map_err(|error| path_io(prepare, loser, error))?;
            let probe_result = probe_rename(&probe, &probe_target);
            if let Err(error) = probe_result {
                let _ = fs::remove_file(&probe);
                if is_cross_device(&error) {
                    return Err(MigrationError::Io {
                        step: prepare,
                        error: cross_device_error(),
                    });
                }
                let path = read_only_parent(&probe, &error)
                    .or_else(|| read_only_parent(&probe_target, &error))
                    .unwrap_or(loser);
                return Err(path_io(prepare, path, error));
            }
            fs::remove_file(&probe_target).map_err(|error| path_io(prepare, home, error))?;
            let keep_index = both_indexes(home, loser);
            let previous = if winner == MergeWinner::DeepAnvil && location != home {
                read_completed(home).map_err(|e| step_error(prepare, e))?
            } else {
                Vec::new()
            };
            journal.historical_merges.extend(previous);
            let backup = match proposed_backup.take().map(Path::to_path_buf) {
                Some(path)
                    if optional(path.symlink_metadata())
                        .map_err(|error| path_io(prepare, &path, error))?
                        .is_none() =>
                {
                    Some(path)
                }
                Some(_) => Some(choose_backup(home).map_err(|e| step_error(prepare, e))?),
                None => None,
            };
            journal.merges.push(JournalMerge {
                winner,
                keep_index,
                backup,
                clashes: Vec::new(),
                loser_identity: None,
                moving_database: None,
                walked: false,
                complete: false,
                warnings: Vec::new(),
            });
            *location = home.to_path_buf();
            write_journal(location, journal, prepare).map_err(|e| step_error(prepare, e))?;
        }
        if let Some(merge) = JournalMerge::active(journal)
            && !merge.walked
            && merge.backup.is_none()
            && proposed_backup.is_some()
        {
            let (home, _) = merge.winner.homes(paths);
            let planned = proposed_backup.take().unwrap().to_path_buf();
            let backup = match optional(planned.symlink_metadata())
                .map_err(|error| path_io(prepare, &planned, error))?
            {
                None => planned,
                Some(_) => choose_backup(home).map_err(|error| step_error(prepare, error))?,
            };
            journal.merges.last_mut().unwrap().backup = Some(backup);
            write_journal(location, journal, prepare)
                .map_err(|error| step_error(prepare, error))?;
        }
        let merge = journal.merges.last().expect("active merge");
        let (home, loser) = merge.winner.homes(paths);
        let walked_this_run = !merge.walked;
        if walked_this_run {
            run_step(prepare, on_event, |_| {
                if let Some(group) = journal.merges.last().unwrap().moving_database.clone() {
                    complete_database_move(loser, home, &group)?;
                    journal.merges.last_mut().unwrap().moving_database = None;
                    write_journal(location, journal, prepare)?;
                }
                let keep_index = journal.merges.last().unwrap().keep_index;
                let mut walk = Walk::new(loser, home, keep_index, Some((location, journal)));
                walk.directory(Path::new(""))?;
                walk.sync()?;
                let inventory = walk.inventory;
                let merge = journal.merges.last_mut().unwrap();
                merge.clashes = inventory.clashes;
                merge.clashes.sort_unstable();
                merge.backup = if inventory.remainder {
                    match merge.backup.clone() {
                        Some(path) if merge_metadata(&path, MergeHomes)?.is_none() => Some(path),
                        _ => Some(choose_backup(home)?),
                    }
                } else {
                    None
                };
                if let Some(backup) = &merge.backup {
                    ensure_backup_directory(backup.parent().expect("backup parent"))?;
                }
                merge.loser_identity =
                    Some(file_identity(loser).map_err(at_path(MergeHomes, loser))?);
                merge.walked = true;
                write_journal(location, journal, prepare)
            })?;
        }
        let warning = run_step(MigrationStep::BackupMerge, on_event, |_| {
            let merge = journal.merges.last().unwrap();
            let warning = if leftover_was_recreated(loser, merge, file_identity)? {
                // The loop will walk the new directory and give it its own record.
                None
            } else {
                if let Some(backup) = &merge.backup
                    && real_directory(loser)
                    && merge_metadata(backup, BackupMerge)?.is_some()
                {
                    journal.merges.last_mut().unwrap().backup = Some(choose_backup(home)?);
                    write_journal(location, journal, BackupMerge)?;
                }
                let backup = journal.merges.last().unwrap().backup.as_deref();
                finish_loser(loser, backup)?
            };
            if let Some(warning) = &warning {
                journal
                    .merges
                    .last_mut()
                    .unwrap()
                    .warnings
                    .push(warning.clone());
            }
            journal.merges.last_mut().unwrap().complete = true;
            write_journal(location, journal, BackupMerge)?;
            Ok(warning)
        })?;
        if let Some(message) = warning {
            on_event(MigrationEvent::Warning {
                step: MigrationStep::BackupMerge,
                message,
            });
        }
        let merge = journal.merges.last().expect("completed merge");
        if walked_this_run && merge.backup.is_none() && real_directory(loser) {
            let identity =
                file_identity(loser).map_err(|error| path_io(BackupMerge, loser, error))?;
            previous_no_progress = Some((loser.to_path_buf(), identity));
        } else {
            previous_no_progress = None;
        }
    }
}

fn cross_device_error() -> io::Error {
    io::Error::new(
        io::ErrorKind::CrossesDevices,
        "the two homes are on different devices; move them to the same device before migrating",
    )
}

fn is_cross_device(error: &io::Error) -> bool {
    if error.kind() == io::ErrorKind::CrossesDevices {
        return true;
    }
    #[cfg(unix)]
    if error.raw_os_error() == Some(libc::EXDEV) {
        return true;
    }
    #[cfg(windows)]
    if error.raw_os_error() == Some(17) {
        return true;
    }
    false
}

const PROBE_PREFIX: &str = ".deepanvil-migration-probe-";

fn create_probe(path: &Path) -> io::Result<()> {
    fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
        .map(|_| ())
}

fn remove_stale_probes(home: &Path) -> io::Result<()> {
    let Some(entries) = optional(fs::read_dir(home)).map_err(at_path(MergeHomes, home))? else {
        return Ok(());
    };
    for entry in entries {
        let entry = entry.map_err(at_path(MergeHomes, home))?;
        if entry
            .file_name()
            .to_string_lossy()
            .starts_with(PROBE_PREFIX)
        {
            let path = entry.path();
            let metadata = path.symlink_metadata().map_err(at_path(MergeHomes, home))?;
            if metadata.is_dir() {
                fs::remove_dir_all(&path).map_err(at_path(MergeHomes, home))?;
            } else {
                fs::remove_file(&path).map_err(at_path(MergeHomes, home))?;
            }
        }
    }
    Ok(())
}

fn merge_metadata(path: &Path, step: MigrationStep) -> io::Result<Option<fs::Metadata>> {
    optional(path.symlink_metadata()).map_err(at_path(step, path))
}

fn directory_has_entries(path: &Path, step: MigrationStep) -> io::Result<bool> {
    Ok(fs::read_dir(path)
        .map_err(at_path(step, path))?
        .next()
        .transpose()
        .map_err(at_path(step, path))?
        .is_some())
}

fn leftover_was_recreated(
    loser: &Path,
    merge: &JournalMerge,
    identity_at: impl FnOnce(&Path) -> io::Result<FileIdentity>,
) -> io::Result<bool> {
    if !merge_metadata(loser, BackupMerge)?.is_some_and(|entry| entry.is_dir()) {
        return Ok(false);
    }
    let Some(backup) = &merge.backup else {
        return directory_has_entries(loser, BackupMerge);
    };
    if !merge_metadata(backup, BackupMerge)?.is_some_and(|entry| entry.is_dir()) {
        return Ok(false);
    }
    if let Some(identity) = merge.loser_identity {
        return Ok(identity_at(backup).map_err(at_path(BackupMerge, backup))? == identity);
    }
    // For an older journal, preserve the backup and walk the source again.
    // Any clashes absent from the recorded backup will be reported by the new walk.
    Ok(true)
}

fn finish_loser(loser: &Path, backup: Option<&Path>) -> io::Result<Option<String>> {
    let source = merge_metadata(loser, BackupMerge)?;
    let Some(source) = source else {
        if let Some(backup) = backup
            && !merge_metadata(backup, BackupMerge)?.is_some_and(|entry| entry.is_dir())
        {
            return Ok(Some(format!(
                "merge source and recorded backup are both missing: {}",
                backup.display()
            )));
        }
        return Ok(None);
    };
    if !source.is_dir() {
        return Err(at_path(BackupMerge, loser)(io::Error::new(
            io::ErrorKind::NotADirectory,
            "the merge source is no longer a real directory",
        )));
    }
    if let Some(backup) = backup {
        let parent = backup.parent().expect("backup parent");
        ensure_backup_directory(parent)?;
        if merge_metadata(backup, BackupMerge)?.is_some() {
            return Err(at_path(BackupMerge, backup)(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "merge backup path was taken",
            )));
        }
        rename_noreplace(loser, backup)
            .map_err(|error| rename_error(BackupMerge, loser, backup, error))?;
        #[cfg(unix)]
        super::sync_directory(parent).map_err(at_path(BackupMerge, parent))?;
    } else {
        fs::remove_dir(loser).map_err(at_path(BackupMerge, loser))?;
    }
    #[cfg(unix)]
    if merge_metadata(loser, BackupMerge)?.is_none() {
        let parent = loser.parent().unwrap_or_else(|| Path::new("."));
        super::sync_directory(parent).map_err(at_path(BackupMerge, parent))?;
    }
    Ok(None)
}

#[derive(Default)]
struct Inventory {
    entries: u64,
    clashes: Vec<PathBuf>,
    remainder: bool,
}

struct Walk<'a> {
    loser: &'a Path,
    winner: &'a Path,
    keep_index: bool,
    journal: Option<(&'a Path, &'a mut Journal)>,
    inventory: Inventory,
    changed: BTreeSet<PathBuf>,
}

impl<'a> Walk<'a> {
    fn new(
        loser: &'a Path,
        winner: &'a Path,
        keep_index: bool,
        journal: Option<(&'a Path, &'a mut Journal)>,
    ) -> Self {
        Self {
            loser,
            winner,
            keep_index,
            journal,
            inventory: Inventory::default(),
            changed: BTreeSet::new(),
        }
    }

    fn directory(&mut self, relative: &Path) -> io::Result<()> {
        let source = self.loser.join(relative);
        let mut entries = Vec::new();
        let mut companions: BTreeMap<OsString, Vec<OsString>> = BTreeMap::new();
        let directory_entries = fs::read_dir(&source).map_err(at_path(MergeHomes, &source))?;
        for entry in directory_entries {
            let entry = entry.map_err(at_path(MergeHomes, &source))?;
            let name = entry.file_name();
            if relative.as_os_str().is_empty() && name.to_string_lossy().starts_with(PROBE_PREFIX) {
                continue;
            }
            let metadata = entry
                .metadata()
                .map_err(at_path(MergeHomes, &entry.path()))?;
            if metadata.is_file()
                && let Some(base) = companion_base_name(&name)
            {
                companions.entry(base.into()).or_default().push(name);
                continue;
            }
            let entry_path = entry.path();
            entries.push((
                name,
                entry
                    .file_type()
                    .map_err(at_path(MergeHomes, &entry_path))?,
            ));
        }
        for (name, kind) in entries {
            let rel = relative.join(&name);
            let group: Vec<_> = companions
                .remove(&name)
                .unwrap_or_default()
                .into_iter()
                .map(|name| relative.join(name))
                .collect();
            self.entry(&source, &rel, kind, group)?;
        }
        for name in companions.into_values().flatten() {
            self.clash(relative.join(name));
        }
        Ok(())
    }

    fn sync(&self) -> io::Result<()> {
        #[cfg(unix)]
        self.sync_with(super::sync_directory)?;
        #[cfg(not(unix))]
        let _ = self;
        Ok(())
    }

    #[cfg(unix)]
    fn sync_with(&self, mut sync_directory: impl FnMut(&Path) -> io::Result<()>) -> io::Result<()> {
        for directory in &self.changed {
            if directory.is_dir() {
                sync_directory(directory).map_err(at_path(MergeHomes, directory))?;
            }
        }
        Ok(())
    }

    fn entry(
        &mut self,
        source: &Path,
        relative: &Path,
        kind: fs::FileType,
        mut companions: Vec<PathBuf>,
    ) -> io::Result<()> {
        let name = relative.file_name().expect("entry name");
        let path = source.join(name);
        let target = self.winner.join(relative);
        let root = relative
            .parent()
            .is_some_and(|parent| parent.as_os_str().is_empty());
        if root
            && [JOURNAL_FILE, MARKER_FILE, HOME_MARKER_FILE, DISMISSED_FILE]
                .contains(&name.to_str().unwrap_or_default())
        {
            self.inventory.remainder = true;
            for companion in companions {
                self.clash(companion);
            }
            return Ok(());
        }
        if !kind.is_file() {
            for companion in companions.drain(..) {
                self.clash(companion);
            }
        }
        let existing = merge_metadata(&target, MergeHomes)?;
        if kind.is_dir() && existing.as_ref().is_none_or(fs::Metadata::is_dir) {
            if existing.is_none() {
                // If a subtree cannot be read, preserve it with one rename.
                let has_orphan = has_orphan_companion(&path).unwrap_or(false);
                if !has_orphan {
                    if self.journal.is_some() {
                        if move_entry(&path, &target)? {
                            self.changed.insert(source.to_path_buf());
                            self.changed.insert(target.parent().unwrap().to_path_buf());
                        } else {
                            self.clash(relative.to_path_buf());
                        }
                    }
                    self.inventory.entries += 1;
                    return Ok(());
                }
                if self.journal.is_some() {
                    create_directory_like(&path, &target)?;
                    self.changed.insert(source.to_path_buf());
                    self.changed.insert(target.parent().unwrap().to_path_buf());
                }
                self.inventory.entries += 1;
            }
            self.directory(relative)?;
            if self.journal.is_some() && !directory_has_entries(&path, MergeHomes)? {
                fs::remove_dir(&path).map_err(at_path(MergeHomes, &path))?;
                self.changed.insert(source.to_path_buf());
            }
        } else if existing.is_some()
            || root && self.keep_index && name == DATABASE_FILENAME
            || (kind.is_file()
                && (winner_has_companions(&target)? || winner_has_any(self.winner, &companions)?))
        {
            self.clash(relative.to_path_buf());
            for companion in companions {
                self.clash(companion);
            }
        } else if companions.is_empty() {
            if self.journal.is_none() || move_entry(&path, &target)? {
                if self.journal.is_some() {
                    self.changed.insert(source.to_path_buf());
                    self.changed.insert(target.parent().unwrap().to_path_buf());
                }
                self.inventory.entries += 1;
            } else {
                self.clash(relative.to_path_buf());
            }
        } else {
            self.database(relative, &path, companions)?;
        }
        Ok(())
    }

    fn database(
        &mut self,
        relative: &Path,
        path: &Path,
        companions: Vec<PathBuf>,
    ) -> io::Result<()> {
        let Some((location, journal)) = &mut self.journal else {
            self.inventory.entries += 1 + companions.len() as u64;
            return Ok(());
        };
        if companions
            .iter()
            .any(|relative| self.winner.join(relative).symlink_metadata().is_ok())
        {
            self.clash(relative.to_path_buf());
            for companion in companions {
                self.clash(companion);
            }
            return Ok(());
        }
        let group = DatabaseMove {
            base: relative.to_path_buf(),
            companions,
            identity: file_identity(path).map_err(at_path(MergeHomes, path))?,
        };
        journal.merges.last_mut().unwrap().moving_database = Some(group.clone());
        write_journal(location, journal, MergeHomes)?;
        complete_database_move(self.loser, self.winner, &group)?;
        self.changed.insert(path.parent().unwrap().to_path_buf());
        self.changed
            .insert(self.winner.join(relative).parent().unwrap().to_path_buf());
        journal.merges.last_mut().unwrap().moving_database = None;
        write_journal(location, journal, MergeHomes)?;
        for rel in std::iter::once(group.base).chain(group.companions) {
            if merge_metadata(&self.loser.join(&rel), MergeHomes)?.is_some() {
                self.clash(rel);
            } else {
                self.inventory.entries += 1;
            }
        }
        Ok(())
    }

    fn clash(&mut self, relative: PathBuf) {
        self.inventory.remainder = true;
        self.inventory.clashes.push(relative);
    }
}

fn complete_database_move(loser: &Path, winner: &Path, group: &DatabaseMove) -> io::Result<()> {
    let source = loser.join(&group.base);
    let target = winner.join(&group.base);
    if let Some(entry) = merge_metadata(&source, MergeHomes)? {
        if !entry.is_file()
            || file_identity(&source).map_err(at_path(MergeHomes, &source))? != group.identity
            || winner_has_companions(&target)?
            || !move_entry(&source, &target)?
        {
            return Ok(());
        }
    } else if merge_metadata(&target, MergeHomes)?.is_none_or(|entry| !entry.is_file())
        || file_identity(&target).map_err(at_path(MergeHomes, &target))? != group.identity
    {
        return Ok(());
    }
    // The recorded identity establishes that this is the base we moved, even
    // when an interruption occurred before moving its companions.
    for relative in &group.companions {
        let source = loser.join(relative);
        if merge_metadata(&source, MergeHomes)?.is_some() {
            move_entry(&source, &winner.join(relative))?;
        }
    }
    Ok(())
}

fn move_entry(source: &Path, target: &Path) -> io::Result<bool> {
    match rename_noreplace(source, target) {
        Ok(()) => Ok(true),
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => Ok(false),
        Err(error) => Err(rename_error(MergeHomes, source, target, error)),
    }
}

pub(super) fn rename_error(
    step: MigrationStep,
    source: &Path,
    target: &Path,
    error: io::Error,
) -> io::Error {
    // A rename needs write access to both containing directories.
    let path = read_only_parent(source, &error)
        .or_else(|| read_only_parent(target, &error))
        .unwrap_or(source);
    at_path(step, path)(error)
}

const COMPANION_SUFFIXES: [&str; 3] = ["-wal", "-shm", "-journal"];

fn companion_base_name(name: &OsStr) -> Option<&str> {
    let text = name.to_str()?;
    COMPANION_SUFFIXES
        .iter()
        .find_map(|suffix| text.strip_suffix(suffix))
}

fn has_orphan_companion(directory: &Path) -> io::Result<bool> {
    for entry in fs::read_dir(directory)? {
        let entry = entry?;
        let metadata = entry.metadata()?;
        if metadata.is_dir() {
            if has_orphan_companion(&entry.path())? {
                return Ok(true);
            }
        } else if metadata.is_file()
            && companion_base_name(&entry.file_name()).is_some_and(|base| {
                !directory
                    .join(base)
                    .symlink_metadata()
                    .is_ok_and(|meta| meta.is_file())
            })
        {
            return Ok(true);
        }
    }
    Ok(false)
}

#[cfg(unix)]
fn create_directory_like(source: &Path, target: &Path) -> io::Result<()> {
    use std::os::unix::fs::DirBuilderExt;
    use std::os::unix::fs::PermissionsExt;
    let mode = source
        .metadata()
        .map_err(at_path(MergeHomes, source))?
        .permissions()
        .mode()
        & 0o7777;
    let mut builder = fs::DirBuilder::new();
    builder.mode(mode);
    builder.create(target).map_err(|error| {
        let path = read_only_parent(target, &error).unwrap_or(target);
        at_path(MergeHomes, path)(error)
    })
}

#[cfg(not(unix))]
fn create_directory_like(_source: &Path, target: &Path) -> io::Result<()> {
