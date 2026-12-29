//! The one place that decides where DeepAnvil keeps its own files.
//!
//! The home holds configuration, folder trust, credentials, sessions, task
//! sessions, goals, memory and caches. [`deepanvil_home`] uses the per-thread
//! override first, then `DEEPANVIL_HOME`, then the account default `~/.deepanvil`.
//! Project-local files never influence it.
//!
//! When there is no override or environment setting, test runs use a
//! process-private temporary home. These homes live in `<temp dir>/deepanvil-th`,
//! and each process that creates one there removes those last changed more
//! than a day ago. This applies in this crate's own `cfg(test)` and in builds
//! with `test-utils` while running under cargo or nextest.

use std::cell::RefCell;
use std::ffi::OsString;
use std::path::{Path, PathBuf};

use deepanvil_platform::fs::{AtomicWritePolicy, atomic_write_private};

/// The marker written into a home created by DeepAnvil.
pub const HOME_MARKER_FILE: &str = ".deepanvil-home";

/// The environment variable that names the DeepAnvil home.
pub const DEEPANVIL_HOME_ENV: &str = "DEEPANVIL_HOME";

// Test-support override machinery. The deepanvil-runtime test harness installs
// per-thread home overrides here instead of mutating the environment (the
// process-wide `DEEPANVIL_HOME` stays on the isolated test home), so a test and the
// hosts it spawns resolve a private home while every other test keeps
// resolving the process-wide one. Production code never installs these.
thread_local! {
    static TEST_DEEPANVIL_HOME: RefCell<Option<PathBuf>> = const { RefCell::new(None) };
    static HOST_DEEPANVIL_HOME: RefCell<Option<PathBuf>> = const { RefCell::new(None) };
}

#[doc(hidden)]
pub fn install_test_deepanvil_home(home: Option<PathBuf>) {
    TEST_DEEPANVIL_HOME.with(|cell| *cell.borrow_mut() = home);
}

#[doc(hidden)]
pub fn install_host_deepanvil_home(home: Option<PathBuf>) {
    HOST_DEEPANVIL_HOME.with(|cell| *cell.borrow_mut() = home);
}

#[doc(hidden)]
pub fn current_test_deepanvil_home() -> Option<PathBuf> {
    TEST_DEEPANVIL_HOME.with(|cell| cell.borrow().clone())
}

/// The effective per-thread override (host override first, then test
/// override), as consulted by [`deepanvil_home`] and the deepanvil-runtime test harness.
#[doc(hidden)]
pub fn current_deepanvil_home_override() -> Option<PathBuf> {
    HOST_DEEPANVIL_HOME
        .with(|cell| cell.borrow().clone())
        .or_else(current_test_deepanvil_home)
}

/// Resolve the user-owned home without creating it. Use the per-thread
/// override, the environment, then the account default. Test runs use the
/// process's temporary home as their fallback.
pub fn deepanvil_home() -> Option<PathBuf> {
    current_deepanvil_home_override()
        .or_else(home_from_environment)
        .or_else(default_deepanvil_home)
}

/// Resolve the explicit home override. A set, blank `DEEPANVIL_HOME` means that no
/// override is active.
pub fn home_override_with(
    get: impl Fn(&str) -> Option<OsString>,
) -> Option<(&'static str, PathBuf)> {
    let value = get(DEEPANVIL_HOME_ENV)?;
    value
        .to_str()
        .is_none_or(|text| !text.trim().is_empty())
        .then(|| (DEEPANVIL_HOME_ENV, PathBuf::from(value)))
}

fn home_from_environment() -> Option<PathBuf> {
    home_override_with(|name| std::env::var_os(name)).map(|(_, path)| path)
}

/// Resolve the default home for an account: `~/.deepanvil`.
pub fn default_home_in(account_home: &Path) -> PathBuf {
    account_home.join(crate::brand::HOME_DIR_NAME)
}

/// Whether a path is a marked DeepAnvil home. Broken links and files do not count.
pub fn is_deepanvil_home(path: &Path) -> bool {
    path.is_dir() && path.join(HOME_MARKER_FILE).is_file()
}

/// Claim a fresh default home for DeepAnvil. This is intentionally idempotent.
pub fn claim_startup_home() -> std::io::Result<()> {
    #[cfg(any(test, feature = "test-utils"))]
    if cfg!(test) || std::env::var_os(CARGO_MANIFEST_DIR_ENV).is_some() {
        return Ok(());
    }
    if current_deepanvil_home_override().is_none()
        && let Some(account) = dirs::home_dir()
    {
        claim_default_home_in(&account, |name| std::env::var_os(name))?;
    }
    Ok(())
}

fn claim_default_home_in(
    account_home: &Path,
    env: impl Fn(&str) -> Option<OsString>,
) -> std::io::Result<bool> {
    if home_override_with(env).is_some() {
        return Ok(false);
    }
    let home = account_home.join(crate::brand::HOME_DIR_NAME);
    if home.join(HOME_MARKER_FILE).is_file() {
        return Ok(false);
    }
    std::fs::create_dir_all(&home)?;
    atomic_write_private(
        &home.join(HOME_MARKER_FILE),
        b"",
        AtomicWritePolicy::ReplaceDestination,
    )
    .map_err(std::io::Error::other)?;
    Ok(true)
}

#[cfg(not(any(test, feature = "test-utils")))]
fn user_default_home() -> Option<PathBuf> {
    dirs::home_dir().map(|account| default_home_in(&account))
}

/// Resolve the user-level `.agents` directory for skill discovery. Test runs use
/// their scoped DeepAnvil home or a process-private fallback instead of the account home.
pub fn user_agents_home() -> Option<PathBuf> {
    #[cfg(any(test, feature = "test-utils"))]
    if cfg!(test) || std::env::var_os(CARGO_MANIFEST_DIR_ENV).is_some() {
        return Some(
            current_deepanvil_home_override()
                .unwrap_or_else(|| process_temp_home().to_path_buf())
                .join(".agents"),
        );
    }
    dirs::home_dir().map(|home| home.join(".agents"))
}

#[cfg(not(any(test, feature = "test-utils")))]
fn default_deepanvil_home() -> Option<PathBuf> {
    user_default_home()
}

/// deepanvil-core's own unit tests always get the process's temporary home.
#[cfg(test)]
fn default_deepanvil_home() -> Option<PathBuf> {
    Some(adopt_process_temp_home())
}

#[cfg(all(feature = "test-utils", not(test)))]
fn default_deepanvil_home() -> Option<PathBuf> {
    test_utils_default_home(dirs::home_dir().as_deref())
}

/// Set by cargo and nextest for every test process they launch, and inherited
/// by whatever those processes spawn.
#[cfg(any(test, feature = "test-utils"))]
const CARGO_MANIFEST_DIR_ENV: &str = "CARGO_MANIFEST_DIR";

/// Clears an inherited `DEEPANVIL_HOME` for an in-process test that temporarily
/// sets `DEEPANVIL_HOME`, restoring the caller's environment when dropped.
#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub struct TestDeepAnvilHomeGuard {
    original: Option<std::ffi::OsString>,
}

#[cfg(any(test, feature = "test-utils"))]
impl TestDeepAnvilHomeGuard {
    pub fn clear() -> Self {
        let original = std::env::var_os(DEEPANVIL_HOME_ENV);
        unsafe { std::env::remove_var(DEEPANVIL_HOME_ENV) };
        Self { original }
    }
}

#[cfg(any(test, feature = "test-utils"))]
impl Drop for TestDeepAnvilHomeGuard {
    fn drop(&mut self) {
        unsafe {
            match self.original.take() {
                Some(value) => std::env::set_var(DEEPANVIL_HOME_ENV, value),
                None => std::env::remove_var(DEEPANVIL_HOME_ENV),
            }
        }
    }
}

/// What a `test-utils` build falls back to when nothing names a home: the
/// process's temporary home, but only while cargo or nextest is running it.
#[cfg(all(feature = "test-utils", not(test)))]
fn test_utils_default_home(account_home: Option<&Path>) -> Option<PathBuf> {
    if std::env::var_os(CARGO_MANIFEST_DIR_ENV).is_some() {
        Some(adopt_process_temp_home())
    } else {
        account_home.map(default_home_in)
    }
}

/// Makes the process's temporary home this process's `DEEPANVIL_HOME`, so child
/// processes land in the same directory rather than creating their own. A
/// home named while the temporary one was made stays.
#[cfg(any(test, feature = "test-utils"))]
fn adopt_process_temp_home() -> PathBuf {
    static ADOPTING: std::sync::Mutex<()> = std::sync::Mutex::new(());

    let home = process_temp_home();
    let _adopting = ADOPTING
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if home_from_environment().is_none() {
        // edition 2024: set_var is unsafe. Only reached while `DEEPANVIL_HOME`
        // names no home, and always with the same value.
        unsafe {
            std::env::set_var(DEEPANVIL_HOME_ENV, home);
        }
    }
    home.to_path_buf()
}

/// The temporary home every test build in this process falls back to. It is
/// created on first use, inside `<temp dir>/deepanvil-th`, and this process
/// never removes it: a detached child may still be writing to it when this one
/// exits. Instead, the first use in each process removes some of the homes
/// there that were last changed more than a day ago.
#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub fn process_temp_home() -> &'static std::path::Path {
    use std::sync::OnceLock;

    static HOME: OnceLock<tempfile::TempDir> = OnceLock::new();
    HOME.get_or_init(|| {
        let mut builder = tempfile::Builder::new();
        builder.prefix(TEST_HOME_PREFIX);
        let group = std::env::temp_dir().join(TEST_HOME_GROUP);
        std::fs::create_dir_all(&group)
            .and_then(|()| builder.tempdir_in(&group))
            .inspect(|_| prune_stale_test_homes(&group, TEST_HOME_PREFIX))
            .or_else(|_| builder.tempdir())
            .expect("create the process-wide test DeepAnvil home")
    })
    .path()
}

#[cfg(any(test, feature = "test-utils"))]
const TEST_HOME_GROUP: &str = "deepanvil-th";

#[cfg(any(test, feature = "test-utils"))]
const TEST_HOME_PREFIX: &str = "h-";

#[cfg(any(test, feature = "test-utils"))]
const MAX_PRUNED_TEST_HOMES: usize = 32;

#[cfg(any(test, feature = "test-utils"))]
const STALE_TEST_HOME_AGE: std::time::Duration = std::time::Duration::from_secs(24 * 60 * 60);

#[cfg(any(test, feature = "test-utils"))]
fn prune_stale_test_homes(group: &std::path::Path, prefix: &str) {
    let Ok(entries) = std::fs::read_dir(group) else {
        return;
    };
    let now = std::time::SystemTime::now();
    let mut pruned = 0;
    for entry in entries.flatten() {
        if pruned == MAX_PRUNED_TEST_HOMES {
            break;
        }
        if !entry
            .file_name()
            .to_str()
            .is_some_and(|name| name.starts_with(prefix))
        {
            continue;
        }
        let Ok(metadata) = entry.metadata() else {
            continue;
        };
        let stale = metadata.is_dir()
            && metadata
                .modified()
                .ok()
                .and_then(|modified| now.duration_since(modified).ok())
                .is_some_and(|age| age > STALE_TEST_HOME_AGE);
        if stale {
            let _ = std::fs::remove_dir_all(entry.path());
            pruned += 1;
        }
    }
}

/// Serializes the deepanvil-core tests that change the process-wide `DEEPANVIL_HOME`.
#[cfg(test)]
pub(crate) static ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

#[cfg(test)]
mod tests {
    use super::*;
    use std::ffi::OsString;

    fn os(value: &str) -> Option<OsString> {
        Some(OsString::from(value))
    }

    #[test]
    fn home_override_reads_deepanvil_home_and_ignores_blank_values() {
        let get = |name: &str| (name == "DEEPANVIL_HOME").then(|| os("/tmp/custom")).flatten();
        assert_eq!(
            home_override_with(get),
            Some(("DEEPANVIL_HOME", PathBuf::from("/tmp/custom")))
        );
        let blank = |name: &str| (name == "DEEPANVIL_HOME").then(|| os("   ")).flatten();
        assert_eq!(home_override_with(blank), None);
        let unset = |_name: &str| None;
        assert_eq!(home_override_with(unset), None);
    }

    #[test]
    fn default_home_is_the_deepanvil_directory() {
        assert_eq!(
            default_home_in(Path::new("/home/tester")),
            PathBuf::from("/home/tester/.deepanvil")
        );
    }

    #[test]
    fn claiming_the_startup_home_is_idempotent_and_respects_an_override() {
        let account = tempfile::tempdir().unwrap();
        assert!(claim_default_home_in(account.path(), |_| None).unwrap());
        assert!(is_deepanvil_home(&default_home_in(account.path())));
        assert!(!claim_default_home_in(account.path(), |_| None).unwrap());
        let other = tempfile::tempdir().unwrap();
        let env = |name: &str| {
            (name == "DEEPANVIL_HOME")
                .then(|| os("/tmp/elsewhere"))
                .flatten()
        };
        assert!(!claim_default_home_in(other.path(), env).unwrap());
        assert!(!other.path().join(".deepanvil").exists());
    }

    #[test]
    fn thread_local_override_wins_over_the_environment() {
        let first = tempfile::tempdir().unwrap();
        let second = tempfile::tempdir().unwrap();
        assert_eq!(current_deepanvil_home_override(), None);
        install_test_deepanvil_home(Some(first.path().to_path_buf()));
        assert_eq!(current_test_deepanvil_home(), Some(first.path().to_path_buf()));
        install_host_deepanvil_home(Some(second.path().to_path_buf()));
        assert_eq!(
            current_deepanvil_home_override(),
            Some(second.path().to_path_buf())
        );
        install_host_deepanvil_home(None);
        install_test_deepanvil_home(None);
        assert_eq!(current_deepanvil_home_override(), None);
    }
}
