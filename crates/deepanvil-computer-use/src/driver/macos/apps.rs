use std::collections::HashMap;
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

use block2::RcBlock;
use objc2::rc::Retained;
use objc2_app_kit::{
    NSApplicationActivationPolicy, NSRunningApplication, NSWorkspace, NSWorkspaceOpenConfiguration,
};
use objc2_application_services::AXError;
use objc2_core_graphics::CGPreflightScreenCaptureAccess;
use objc2_foundation::{NSArray, NSBundle, NSError, NSString, NSURL};
use objc2_screen_capture_kit::SCShareableContent;

use super::windows::{AxWindowFacts, CaptureWindowFacts, usable_windows};
use super::{ax::AxElement, error};
use crate::protocol::{AppInfo, DriverError, ErrorKind, WindowInfo};

fn info_string(bundle: &NSBundle, key: &str) -> Option<String> {
    bundle
        .objectForInfoDictionaryKey(&NSString::from_str(key))?
        .downcast::<NSString>()
        .ok()
        .map(|value| value.to_string())
}

fn running_info(app: &NSRunningApplication) -> Option<AppInfo> {
    let bundle = app
        .bundleURL()
        .and_then(|url| NSBundle::bundleWithURL(&url));
    Some(AppInfo {
        bundle_id: app.bundleIdentifier()?.to_string(),
        name: app
            .localizedName()
            .map(|name| name.to_string())
            .unwrap_or_default(),
        pid: Some(app.processIdentifier()),
        category: bundle
            .as_ref()
            .and_then(|bundle| info_string(bundle, "LSApplicationCategoryType")),
        windows: vec![],
    })
}

struct CapturedApps {
    windows: HashMap<i32, Vec<CaptureWindowFacts>>,
    owners: Vec<AppInfo>,
}

fn windows(timeout: Duration) -> Result<CapturedApps, DriverError> {
    if !CGPreflightScreenCaptureAccess() {
        return Err(error(
            ErrorKind::PermissionMissing,
            "Enable Screen Recording for your terminal in System Settings > Privacy & Security; you may need to restart the terminal",
        ));
    }
    let (sender, receiver) = mpsc::sync_channel(1);
    let completion = RcBlock::new(
        move |content: *mut SCShareableContent, failure: *mut NSError| {
            let result = unsafe {
                if let Some(failure) = failure.as_ref() {
                    Err(error(
                        ErrorKind::Failed,
                        format!("Could not list windows: {}", failure.localizedDescription()),
                    ))
                } else if let Some(content) = content.as_ref() {
                    let mut windows: HashMap<i32, Vec<CaptureWindowFacts>> = HashMap::new();
                    let mut owners = HashMap::new();
                    for window in content.windows() {
                        if window.windowLayer() == 0
                            && let Some(app) = window.owningApplication()
                        {
                            let bundle_id = app.bundleIdentifier().to_string();
                            if !bundle_id.is_empty() {
                                owners.entry(app.processID()).or_insert_with(|| AppInfo {
                                    bundle_id,
                                    name: app.applicationName().to_string(),
                                    pid: Some(app.processID()),
                                    category: None,
                                    windows: vec![],
                                });
                            }
                            let frame = window.frame();
                            windows
                                .entry(app.processID())
                                .or_default()
                                .push(CaptureWindowFacts {
                                    id: window.windowID(),
                                    title: window
                                        .title()
                                        .map(|title| title.to_string())
                                        .unwrap_or_default(),
                                    frame: [
                                        frame.origin.x,
                                        frame.origin.y,
                                        frame.size.width,
                                        frame.size.height,
                                    ],
                                    on_screen: window.isOnScreen(),
                                });
                        }
                    }
                    for values in windows.values_mut() {
                        values.sort_by_key(|window| window.id);
                    }
                    Ok(CapturedApps {
                        windows,
                        owners: owners.into_values().collect(),
                    })
                } else {
                    Err(error(
                        ErrorKind::Failed,
                        "Window listing returned no content",
                    ))
                }
            };
            let _ = sender.send(result);
        },
    );
    unsafe {
        SCShareableContent::getShareableContentWithCompletionHandler(&completion);
    }
    receiver
        .recv_timeout(timeout)
        .map_err(|_| error(ErrorKind::Failed, "Window listing timed out"))?
}

fn merge_apps(
    running: Vec<AppInfo>,
    mut capture: HashMap<i32, Vec<CaptureWindowFacts>>,
    mut ax_facts: impl FnMut(i32) -> Option<Vec<AxWindowFacts>>,
) -> Vec<AppInfo> {
    let mut apps: Vec<_> = running
        .into_iter()
        .map(|mut app| {
            app.windows = app
                .pid
                .and_then(|pid| capture.remove(&pid).map(|windows| (pid, windows)))
                .map(|(pid, windows)| usable_windows(&windows, ax_facts(pid).as_deref()))
                .unwrap_or_default();
            app
        })
        .collect();
    apps.sort_by(|a, b| a.bundle_id.cmp(&b.bundle_id).then(a.pid.cmp(&b.pid)));
    apps
}

/// The whole listing's accessibility budget, and each app's share of it. An
/// app that does not answer in time keeps the visible document-sized rule.
const LIST_AX_BUDGET: Duration = Duration::from_secs(2);
const APP_AX_TIMEOUT_SECS: f32 = 0.25;

fn running_apps() -> Vec<AppInfo> {
    NSWorkspace::sharedWorkspace()
        .runningApplications()
        .iter()
        .filter(|app| app.activationPolicy() == NSApplicationActivationPolicy::Regular)
        .filter_map(|app| running_info(&app))
        .collect()
}

fn list_with_timeout(timeout: Duration, verify_windows: bool) -> Result<Vec<AppInfo>, DriverError> {
    let capture = windows(timeout)?;
    let running = running_apps();
    let ax_deadline = Instant::now() + LIST_AX_BUDGET.min(timeout);
    Ok(merge_apps(running, capture.windows, |pid| {
        verify_windows
            .then(|| ax_window_facts(pid, ax_deadline))
            .flatten()
    }))
}

/// This app's share of what is left of the listing budget; None once it is spent.
fn share_of(deadline: Instant) -> Option<f32> {
    let remaining = deadline.checked_duration_since(Instant::now())?;
    (!remaining.is_zero()).then(|| remaining.as_secs_f32().min(APP_AX_TIMEOUT_SECS))
}

/// Reads windows while the budget lasts; an app that runs out falls back to
/// the visible document-sized rule (None) instead of extending the listing.
fn read_within<W>(
    deadline: Instant,
    windows: impl IntoIterator<Item = W>,
    mut read: impl FnMut(W, f32) -> Option<AxWindowFacts>,
) -> Option<Vec<AxWindowFacts>> {
    windows
        .into_iter()
        .map(|window| read(window, share_of(deadline)?))
        .collect()
}

fn with_timeout(element: &AxElement, seconds: f32) -> Option<()> {
    (unsafe { element.0.set_messaging_timeout(seconds) } == AXError::Success).then_some(())
}

fn ax_window_facts(pid: i32, deadline: Instant) -> Option<Vec<AxWindowFacts>> {
    let application = AxElement::application(pid).ok()?;
    with_timeout(&application, share_of(deadline)?)?;
    let windows = application.elements("AXWindows").ok()?;
    read_within(deadline, windows, |window, timeout| {
        // Every read gets only what is left, so slow answers cannot add up.
        with_timeout(&window, timeout)?;
        let id = window.window_id();
        with_timeout(&window, share_of(deadline)?)?;
        let frame = window.position_size().ok()?;
        with_timeout(&window, share_of(deadline)?)?;
        let subrole = window.attribute_string("AXSubrole").ok().flatten();
        with_timeout(&window, share_of(deadline)?)?;
        let minimized = window
            .attribute_bool("AXMinimized")
            .ok()
            .flatten()
            .unwrap_or(false);
        Some(AxWindowFacts {
            id,
            frame,
            subrole,
            minimized,
        })
    })
}

fn wait_for_launch(
    receiver: mpsc::Receiver<Result<i32, DriverError>>,
    deadline: Instant,
) -> Result<i32, DriverError> {
    receiver
        .recv_timeout(deadline.saturating_duration_since(Instant::now()))
        .map_err(|_| error(ErrorKind::Failed, "App launch timed out"))?
}

/// Resolution only needs identities, so it skips the accessibility check.
pub(super) fn list() -> Result<Vec<AppInfo>, DriverError> {
    list_with_timeout(Duration::from_secs(30), false)
}

/// What `list_apps` shows the model: windows observe and act can use.
pub(super) fn list_verified() -> Result<Vec<AppInfo>, DriverError> {
    list_with_timeout(Duration::from_secs(30), true)
}

/// Every running app's windows by id and title, unfiltered and without
/// accessibility reads: who owns which window, off-screen and minimized ones
/// included, for telling the user's windows from DeepAnvil's.
pub(super) fn snapshot() -> Result<Vec<AppInfo>, DriverError> {
    let capture = windows(Duration::from_secs(10))?;
    let running = NSWorkspace::sharedWorkspace()
        .runningApplications()
        .iter()
        .filter_map(|app| running_info(&app))
        .collect();
    Ok(snapshot_apps(running, capture.windows, capture.owners))
}

fn snapshot_apps(
    mut running: Vec<AppInfo>,
    mut capture: HashMap<i32, Vec<CaptureWindowFacts>>,
    owners: Vec<AppInfo>,
) -> Vec<AppInfo> {
    // Some window owners are absent from NSWorkspace. CaptureKit's bundle id
    // still attributes their windows, including off-screen tray-app windows.
    for owner in owners {
        if !running.iter().any(|app| app.pid == owner.pid) {
            running.push(owner);
        }
    }
    let mut apps: Vec<_> = running
        .into_iter()
        .map(|mut app| {
            app.windows = app
                .pid
                .and_then(|pid| capture.remove(&pid))
                .unwrap_or_default()
                .into_iter()
                .map(|window| WindowInfo {
                    id: window.id,
                    title: window.title,
                    minimized: false,
                })
                .collect();
            app
        })
        .collect();
    apps.sort_by(|a, b| a.bundle_id.cmp(&b.bundle_id).then(a.pid.cmp(&b.pid)));
    apps
}

/// Observe/act receive an already approved bundle ID; names cannot widen it.
pub(super) fn resolve_approved(bundle_id: &str) -> Result<AppInfo, DriverError> {
    resolve_approved_from_apps(bundle_id, list()?)
}

fn resolve_approved_from_apps(bundle_id: &str, apps: Vec<AppInfo>) -> Result<AppInfo, DriverError> {
    let candidates: Vec<_> = apps
        .iter()
        .filter(|app| app.bundle_id == bundle_id)
        .collect();
    select_instance(
        bundle_id,
        candidates,
        NSWorkspace::sharedWorkspace()
            .frontmostApplication()
            .map(|app| app.processIdentifier()),
    )?
    .cloned()
    .ok_or_else(|| {
        error(
            ErrorKind::AppNotFound,
            format!("App not found: {bundle_id}"),
        )
    })
}

fn looks_like_bundle_id(name: &str) -> bool {
    name.contains('.')
        && name.split('.').all(|part| {
            !part.is_empty()
                && part
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
        })
}

fn require_bundle_identity(input: &str, app: &AppInfo) -> Result<(), DriverError> {
    if input != app.bundle_id {
        return Err(error(
            ErrorKind::AppNotFound,
            format!(
                "Requested bundle ID {input:?} resolved to {:?}; refusing a different app",
                app.bundle_id
            ),
        ));
    }
    Ok(())
}

fn running_name_matches(
    app: &AppInfo,
    name: &str,
    roots: &[std::path::PathBuf],
) -> Result<bool, DriverError> {
    if !looks_like_bundle_id(name) && app.name.to_lowercase() == name.to_lowercase() {
        return Ok(true);
    }
    let url = app
        .pid
        .and_then(NSRunningApplication::runningApplicationWithProcessIdentifier)
        .and_then(|running| running.bundleURL())
        .or_else(|| {
            NSWorkspace::sharedWorkspace()
                .URLForApplicationWithBundleIdentifier(&NSString::from_str(&app.bundle_id))
        });
    let bundle = match url.and_then(|url| NSBundle::bundleWithURL(&url)) {
        Some(bundle) => Some(bundle),
        None => find_installed_bundle(&app.bundle_id, roots)?,
    };
    let Some(bundle) = bundle else {
        return Ok(false);
    };
    if bundle
        .bundleIdentifier()
        .is_none_or(|id| id.to_string() != app.bundle_id)
    {
        return Ok(false);
    }
    Ok(bundle_name_matches(
        &bundle,
        name,
        !looks_like_bundle_id(name),
    ))
}

fn bundle_folder_matches(bundle: &NSBundle, name: &str) -> bool {
    bundle.bundleURL().path().is_some_and(|path| {
        std::path::Path::new(&path.to_string())
            .file_stem()
            .and_then(|stem| stem.to_str())
            .is_some_and(|stem| stem.to_lowercase() == name.to_lowercase())
    })
}

fn bundle_name_matches(bundle: &NSBundle, name: &str, include_display_name: bool) -> bool {
    // infoDictionary is intentionally non-localized.
    let raw_name = bundle
        .infoDictionary()
        .and_then(|info| info.objectForKey(&NSString::from_str("CFBundleName")))
        .and_then(|value| value.downcast::<NSString>().ok())
        .map(|value| value.to_string());
    let raw_name = raw_name.filter(|raw| !raw.is_empty());
    let display_name = info_string(bundle, "CFBundleDisplayName").filter(|name| !name.is_empty());
    if raw_name
        .as_ref()
        .is_some_and(|raw| raw.to_lowercase() == name.to_lowercase())
        || (include_display_name
            && display_name
                .as_ref()
                .is_some_and(|display| display.to_lowercase() == name.to_lowercase()))
    {
        return true;
    }
    if looks_like_bundle_id(name) && (raw_name.is_some() || display_name.is_some()) {
        return false;
    }
    bundle_folder_matches(bundle, name)
}

fn application_roots() -> Vec<std::path::PathBuf> {
    let mut roots = vec![
        "/Applications".into(),
        "/System/Applications".into(),
        "/System/Applications/Utilities".into(),
    ];
    if let Some(home) = std::env::var_os("HOME") {
        roots.push(std::path::PathBuf::from(home).join("Applications"));
    }
    roots
}

fn installed_info(bundle: &NSBundle, fallback_name: &str) -> Option<AppInfo> {
    let bundle_id = bundle.bundleIdentifier()?.to_string();
    if bundle_id.is_empty() {
        return None;
    }
    Some(AppInfo {
        bundle_id,
        name: info_string(bundle, "CFBundleDisplayName")
            .or_else(|| info_string(bundle, "CFBundleName"))
            .unwrap_or_else(|| fallback_name.into()),
        pid: None,
        category: info_string(bundle, "LSApplicationCategoryType"),
        windows: vec![],
    })
}

/// Resolve exact IDs before folded IDs; folded variants are distinct identities.
fn select_identity<'a>(
    name: &str,
    apps: impl IntoIterator<Item = &'a AppInfo>,
) -> Result<Option<&'a AppInfo>, DriverError> {
    let apps: Vec<_> = apps.into_iter().collect();
    let exact: Vec<_> = apps
        .iter()
        .copied()
        .filter(|app| app.bundle_id == name)
        .collect();
    let candidates = if exact.is_empty() {
        apps.into_iter()
            .filter(|app| app.bundle_id.eq_ignore_ascii_case(name))
            .collect()
    } else {
        exact
    };
    select_instance(
        name,
        candidates,
        NSWorkspace::sharedWorkspace()
            .frontmostApplication()
            .map(|app| app.processIdentifier()),
    )
}

fn select_instance<'a>(
    name: &str,
    candidates: Vec<&'a AppInfo>,
    frontmost: Option<i32>,
) -> Result<Option<&'a AppInfo>, DriverError> {
    let Some(first) = candidates.first().copied() else {
        return Ok(None);
    };
    if candidates
        .iter()
        .any(|app| app.bundle_id != first.bundle_id)
    {
        return Err(DriverError {
            kind: ErrorKind::AppAmbiguous,
            message: format!("More than one app matches {name}; use its exact bundle ID"),
            candidates: candidates.into_iter().cloned().collect(),
        });
    }
    Ok(Some(
        candidates
            .into_iter()
            .find(|app| app.pid.is_some() && app.pid == frontmost)
            .unwrap_or(first),
    ))
}

fn installed_bundles(roots: &[std::path::PathBuf]) -> Vec<(AppInfo, Retained<NSBundle>)> {
    let mut candidates = vec![];
    for root in roots {
        let Ok(entries) = std::fs::read_dir(root) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if !path.is_dir()
                || !path
                    .extension()
                    .and_then(|e| e.to_str())
                    .is_some_and(|e| e.eq_ignore_ascii_case("app"))
            {
                continue;
            }
            let Some(stem) = path.file_stem().and_then(|s| s.to_str()) else {
                continue;
            };
            let url = NSURL::fileURLWithPath(&NSString::from_str(&path.to_string_lossy()));
            let Some(bundle) = NSBundle::bundleWithURL(&url) else {
                continue;
            };
            let Some(info) = installed_info(&bundle, stem) else {
                continue;
            };
            candidates.push((info, bundle));
        }
    }
    candidates.sort_by(|(a, _), (b, _)| a.bundle_id.cmp(&b.bundle_id));
    candidates.dedup_by(|a, b| a.0.bundle_id == b.0.bundle_id);
    candidates
}

fn find_installed_bundle(
    name: &str,
    roots: &[std::path::PathBuf],
) -> Result<Option<Retained<NSBundle>>, DriverError> {
    let mut candidates = installed_bundles(roots);
    if let Some(identity) = select_identity(name, candidates.iter().map(|(app, _)| app))? {
        let id = identity.bundle_id.clone();
        return Ok(candidates
            .into_iter()
            .find(|(app, _)| app.bundle_id == id)
            .map(|(_, bundle)| bundle));
    }
    candidates.retain(|(_, bundle)| bundle_name_matches(bundle, name, true));
    if candidates.len() > 1 {
        return Err(DriverError {
            kind: ErrorKind::AppAmbiguous,
            message: format!("More than one app is named {name}; use a bundle ID"),
            candidates: candidates.into_iter().map(|(info, _)| info).collect(),
        });
    }
    Ok(candidates.pop().map(|(_, bundle)| bundle))
}

/// Read-only native resolver seam: no app listing, launch, AX or HID delivery.
#[cfg(feature = "test-utils")]
pub fn test_resolve_app_from_roots(
    name: &str,
    allow_not_running: bool,
    roots: &[std::path::PathBuf],
) -> Result<AppInfo, DriverError> {
    resolve_with_apps(name, allow_not_running, vec![], roots)
}

pub(super) fn resolve(name: &str, allow_not_running: bool) -> Result<AppInfo, DriverError> {
    resolve_with_apps(name, allow_not_running, list()?, &application_roots())
}

fn installed_identities(name: &str, roots: &[std::path::PathBuf]) -> Vec<AppInfo> {
    let mut candidates: Vec<_> = installed_bundles(roots)
        .into_iter()
        .map(|(info, _)| info)
        .filter(|info| info.bundle_id.eq_ignore_ascii_case(name))
        .collect();
    if let Some(url) = NSWorkspace::sharedWorkspace()
        .URLForApplicationWithBundleIdentifier(&NSString::from_str(name))
        && let Some(bundle) = NSBundle::bundleWithURL(&url)
        && let Some(info) = installed_info(&bundle, name)
        && info.bundle_id.eq_ignore_ascii_case(name)
        && !candidates
            .iter()
            .any(|candidate| candidate.bundle_id == info.bundle_id)
    {
        candidates.push(info);
    }
    candidates
}

fn resolve_with_apps(
    name: &str,
    allow_not_running: bool,
    apps: Vec<AppInfo>,
    roots: &[std::path::PathBuf],
) -> Result<AppInfo, DriverError> {
    if let Some(app) = select_identity(name, apps.iter().filter(|app| app.bundle_id == name))? {
        return Ok(app.clone());
    }
    // Installed exact identities must win over a case-folded running impostor,
    // including resolve(..., false): a quit installed app cannot become another app.
    let mut identities = apps.clone();
    for installed in installed_identities(name, roots) {
        if !identities
            .iter()
            .any(|app| app.bundle_id == installed.bundle_id)
        {
            identities.push(installed);
        }
    }
    if let Some(app) = select_identity(name, &identities)? {
        if app.pid.is_some() || allow_not_running {
            return Ok(app.clone());
        }
        return Err(error(
            ErrorKind::AppNotFound,
            format!("App is installed but not running: {}", app.bundle_id),
        ));
    }
    let mut candidates = vec![];
    for app in apps {
        if running_name_matches(&app, name, roots)? {
            candidates.push(app);
        }
    }
    if let Some(app) = select_instance(
        name,
        candidates.iter().collect(),
        NSWorkspace::sharedWorkspace()
            .frontmostApplication()
            .map(|app| app.processIdentifier()),
    )? {
        return Ok(app.clone());
    }
    if allow_not_running
        && let Some(bundle) = find_installed_bundle(name, roots)?
        && let Some(info) = installed_info(&bundle, name)
    {
        return Ok(info); // The bundle's own name was checked by the finder.
    }
    Err(error(
        ErrorKind::AppNotFound,
        format!("App not found: {name}"),
    ))
}

fn wait_for_accessibility_window(pid: i32, launch_deadline: Instant) -> bool {
    let deadline = launch_deadline.min(Instant::now() + Duration::from_secs(10));
    let Ok(application) = AxElement::application(pid) else {
        return false;
    };
    let remaining = deadline.saturating_duration_since(Instant::now());
    if remaining.is_zero() {
        return false;
    }
    // Enable the same accessibility support as observe before polling Electron.
    // This handle belongs only to launch; observe gets its usual 2 s timeout.
    if unsafe {
        application
            .0
            .set_messaging_timeout(remaining.as_secs_f32().min(2.0))
    } != AXError::Success
    {
        return false;
    }
    let _ = application.set_bool("AXManualAccessibility", true);
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return false;
        }
        // Bound even the final native call by the remaining launch/window budget.
        if unsafe {
            application
                .0
                .set_messaging_timeout(remaining.as_secs_f32().min(2.0))
        } == AXError::Success
            && application
                .elements("AXWindows")
                .is_ok_and(|windows| !windows.is_empty())
        {
            return true;
        }
        thread::sleep(
            Duration::from_millis(100).min(deadline.saturating_duration_since(Instant::now())),
        );
    }
}

fn find_exact_launch_bundle(
    bundle_id: &str,
    roots: &[std::path::PathBuf],
    running_url: Option<Retained<NSURL>>,
) -> Result<Option<Retained<NSBundle>>, DriverError> {
    if let Some(bundle) = running_url
        .and_then(|url| NSBundle::bundleWithURL(&url))
        .filter(|bundle| {
            bundle
                .bundleIdentifier()
                .is_some_and(|id| id.to_string() == bundle_id)
        })
    {
        return Ok(Some(bundle));
    }
    if let Some((_, bundle)) = installed_bundles(roots)
        .into_iter()
        .find(|(info, _)| info.bundle_id == bundle_id)
    {
        return Ok(Some(bundle));
    }
    Ok(NSWorkspace::sharedWorkspace()
        .URLForApplicationWithBundleIdentifier(&NSString::from_str(bundle_id))
        .and_then(|url| NSBundle::bundleWithURL(&url))
        .filter(|bundle| {
            bundle
                .bundleIdentifier()
                .is_some_and(|id| id.to_string() == bundle_id)
        }))
}

pub(super) fn launch(name: &str, open: &[String]) -> Result<AppInfo, DriverError> {
    let deadline = Instant::now() + Duration::from_secs(60);
    // This is an approved canonical ID. Resolve names only before approval.
    let workspace = NSWorkspace::sharedWorkspace();
    let is_approved = |app: &NSRunningApplication| {
        app.bundleIdentifier()
            .is_some_and(|id| id.to_string() == name)
    };
    let running_url = workspace
        .frontmostApplication()
        .filter(|app| is_approved(app))
        .or_else(|| {
            workspace
                .runningApplications()
                .iter()
                .find(|app| is_approved(app))
        })
        .and_then(|app| app.bundleURL());
    let bundle =
        find_exact_launch_bundle(name, &application_roots(), running_url)?.ok_or_else(|| {
            error(
                ErrorKind::AppNotFound,
                format!("Approved app not found: {name}"),
            )
        })?;
    let app = installed_info(&bundle, name).ok_or_else(|| {
        error(
            ErrorKind::AppNotFound,
            "The approved application has no bundle identity",
        )
    })?;
    require_bundle_identity(name, &app)?;
    let url = bundle.bundleURL();
    let configuration = NSWorkspaceOpenConfiguration::configuration();
    configuration.setActivates(false);
    configuration.setPromptsUserIfNeeded(false);
    configuration.setAddsToRecentItems(false);
    let (sender, receiver) = mpsc::sync_channel(1);
    let completion = RcBlock::new(
        move |app: *mut NSRunningApplication, failure: *mut NSError| {
            let result = unsafe {
                if let Some(failure) = failure.as_ref() {
                    Err(error(
                        ErrorKind::Failed,
                        format!("Could not launch app: {}", failure.localizedDescription()),
                    ))
                } else if let Some(app) = app.as_ref() {
                    Ok(app.processIdentifier())
                } else {
                    Err(error(
                        ErrorKind::Failed,
                        "App launch returned no application",
                    ))
                }
            };
            let _ = sender.send(result);
        },
    );
    if open.is_empty() {
        workspace.openApplicationAtURL_configuration_completionHandler(
            &url,
            &configuration,
            Some(&completion),
        );
    } else {
        let urls: Vec<Retained<NSURL>> = open
            .iter()
            .map(|value| {
                let text = NSString::from_str(value);
                match NSURL::URLWithString(&text) {
                    Some(url) if url.scheme().is_some() => Ok(url),
                    _ if !value.contains("://") => Ok(NSURL::fileURLWithPath(&text)),
                    _ => Err(error(ErrorKind::Failed, format!("Invalid URL: {value}"))),
                }
            })
            .collect::<Result<_, _>>()?;
        workspace.openURLs_withApplicationAtURL_configuration_completionHandler(
            &NSArray::from_retained_slice(&urls),
            &url,
            &configuration,
            Some(&completion),
        );
    }
    let launched_pid = wait_for_launch(receiver, deadline)?;
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(error(ErrorKind::Failed, "App launch timed out"));
        }
        if let Some(app) = list_with_timeout(remaining, false)?
            .into_iter()
            .find(|candidate| {
                candidate.bundle_id == app.bundle_id && candidate.pid == Some(launched_pid)
            })
        {
            if wait_for_accessibility_window(launched_pid, deadline) {
                // The first capture listing can precede the now-readable window.
                let remaining = deadline.saturating_duration_since(Instant::now());
                if !remaining.is_zero()
                    && let Some(refreshed) =
                        list_with_timeout(remaining, true)?
                            .into_iter()
                            .find(|candidate| {
                                candidate.pid == Some(launched_pid)
                                    && candidate.bundle_id == app.bundle_id
                            })
                {
                    return Ok(refreshed);
                }
            }
            // Windowless apps still launch successfully after the bounded wait.
            return Ok(app);
        }
        thread::sleep(Duration::from_millis(100).min(remaining));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_window_snapshot_keeps_every_window_unfiltered() {
        let app = |pid: i32| AppInfo {
            bundle_id: format!("dev.deepanvil.{pid}"),
            name: pid.to_string(),
            pid: Some(pid),
            category: None,
            windows: vec![],
        };
        let facts = |id: u32, frame: [f64; 4], on_screen: bool| CaptureWindowFacts {
            id,
            title: format!("w{id}"),
            frame,
            on_screen,
        };
        // A document, an off-screen (minimized) one and a small helper all count.
        let snapshot = snapshot_apps(
            vec![app(2), app(1)],
            HashMap::from([
                (
                    2,
                    vec![
                        facts(9, [0.0, 0.0, 800.0, 600.0], true),
                        facts(10, [0.0, 0.0, 800.0, 600.0], false),
                        facts(11, [0.0, 0.0, 20.0, 10.0], true),
                    ],
                ),
                (3, vec![facts(12, [5000.0, 5000.0, 800.0, 600.0], false)]),
            ]),
            // A non-regular tray app missing from the regular running list;
            // ScreenCaptureKit still identifies its off-screen layer-0 window.
            vec![
                AppInfo {
                    name: "Tray app".into(),
                    ..app(3)
                },
                app(2),
            ],
        );
        assert_eq!(
            snapshot.iter().map(|app| app.pid).collect::<Vec<_>>(),
            vec![Some(1), Some(2), Some(3)]
        );
        assert!(snapshot[0].windows.is_empty());
        assert_eq!(
            snapshot[2].windows,
            vec![WindowInfo {
                id: 12,
                title: "w12".into(),
                minimized: false,
            }]
        );
        assert_eq!(
            snapshot[1]
                .windows
                .iter()
                .map(|window| window.id)
                .collect::<Vec<_>>(),
            vec![9, 10, 11]
        );
    }
