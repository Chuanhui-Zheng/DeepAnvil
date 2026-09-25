//! Read-only diagnostics shared by the CLI and first-run surfaces.
//!
//! The doctor command reports local facts. It does not start MCP, provision
//! sandbox capabilities, or mutate configuration/trust state, and it contacts
//! the provider only when asked to (`--online`), with one free `GET /models`
//! that checks the API key.

use std::ffi::OsString;
use std::fmt::Write as _;
use std::fs;
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::time::Duration;

use deepanvil_core::brand::launched_command_name;
#[cfg(not(windows))]
use deepanvil_core::capability::{EnforcementState, SandboxEnforcementDecision};
use deepanvil_core::config::file::{self, ConfigOverrides, FileConfig};
use deepanvil_core::config::folder_trust::{self, TrustLevel};
use deepanvil_core::config::toml_text::crlf_to_lf;
use deepanvil_core::home::{default_home_in, home_override_with};
use deepanvil_platform::host::HostPlatform;
use deepanvil_provider::key_check::{self, KeyCheck};
use serde::Serialize;

use crate::command::migrate::{
    clash_lines, conflict_message, default_paths, display_error, display_path, incomplete_guidance,
    legacy_link_in_place, migration_date, plural_suffix,
};
use crate::home_migration::{self, MARKER_FILE, MigrationStatus, PendingShape};

pub const DOCTOR_SCHEMA_VERSION: u32 = 1;
pub const CANONICAL_PACKAGE: &str = "@deepanvil-agent/deepanvil";
pub const CANONICAL_WEBSITE: &str = "https://chuanhui-zheng.github.io/DeepAnvil";

/// The check `--online` adds.
const CREDENTIALS_ONLINE: &str = "credentials-online";
/// How long `--online` waits for the provider.
const ONLINE_CHECK_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum DiagnosticStatus {
    Pass,
    Warn,
    Fail,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DiagnosticCheck {
    pub id: String,
    pub status: DiagnosticStatus,
    pub detail: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub remediation: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DiagnosticCwd {
    pub requested: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub canonical: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DiagnosticReport {
    pub schema_version: u32,
    pub package: &'static str,
    pub website: &'static str,
    pub version: String,
    pub platform: String,
    pub cwd: DiagnosticCwd,
    pub checks: Vec<DiagnosticCheck>,
}

impl DiagnosticReport {
    pub fn exit_code(&self) -> i32 {
        if self
            .checks
            .iter()
            .any(|check| check.status == DiagnosticStatus::Fail)
        {
            1
        } else {
            0
        }
    }

    pub fn to_json(&self) -> Result<String, serde_json::Error> {
        serde_json::to_string_pretty(self)
    }

    pub fn to_text(&self) -> String {
        let mut output = String::new();
        let _ = writeln!(output, "DeepAnvil doctor {}", self.version);
        let _ = writeln!(output, "Package: {}", self.package);
        let _ = writeln!(output, "Website: {}", self.website);
        let _ = writeln!(output, "Platform: {}", self.platform);
        let _ = writeln!(output, "CWD: {}", self.cwd.requested);
        if let Some(canonical) = &self.cwd.canonical {
            let _ = writeln!(output, "Canonical CWD: {canonical}");
        }
        for check in &self.checks {
            let marker = match check.status {
                DiagnosticStatus::Pass => "PASS",
                DiagnosticStatus::Warn => "WARN",
                DiagnosticStatus::Fail => "FAIL",
            };
            let _ = writeln!(output, "[{marker}] {}: {}", check.id, check.detail);
            if let Some(remediation) = &check.remediation {
                let _ = writeln!(output, "      remedy: {remediation}");
            }
        }
        output
    }
}

#[derive(Clone, Debug, Default)]
pub struct DoctorOptions {
    pub cwd: Option<PathBuf>,
    /// Also ask the provider whether it accepts the API key.
    pub online: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DoctorOutputFormat {
    Json,
    Text,
}

#[derive(Clone, Debug)]
pub struct DoctorRequest {
    pub cwd: Option<PathBuf>,
    pub format: DoctorOutputFormat,
    pub app_version: String,
    /// Also ask the provider whether it accepts the API key.
    pub online: bool,
}

/// Render one read-only diagnostic report to stdout. Diagnostics are
/// intentionally never emitted to stderr because callers can parse one
/// complete text or JSON report without mixing it with progress output.
pub fn run(request: DoctorRequest) -> i32 {
    let report = collect_doctor_with_version(
        DoctorOptions {
            cwd: request.cwd,
            online: request.online,
        },
        request.app_version,
    );
    let output = match request.format {
        DoctorOutputFormat::Json => match report.to_json() {
            Ok(json) => format!("{json}\n"),
            Err(error) => {
                // Serialization only contains owned scalar fields; still make
                // an unexpected failure explicit without falling into TUI.
                format!(
                    "{{\"schemaVersion\":1,\"error\":{}}}\n",
                    json_string(&error.to_string())
                )
            }
        },
        DoctorOutputFormat::Text => report.to_text(),
    };
    let mut stdout = std::io::stdout().lock();
    if stdout.write_all(output.as_bytes()).is_err() || stdout.flush().is_err() {
        return 1;
    }
    report.exit_code()
}

pub fn collect_doctor(options: DoctorOptions) -> DiagnosticReport {
    collect_doctor_with_version(options, env!("CARGO_PKG_VERSION"))
}

pub fn collect_doctor_with_version(
    options: DoctorOptions,
    version: impl Into<String>,
) -> DiagnosticReport {
    let requested = options
        .cwd
        .unwrap_or_else(|| std::env::current_dir().unwrap_or_else(|_| PathBuf::from(".")));
    let canonical = requested.canonicalize().ok();
    let cwd = DiagnosticCwd {
        requested: requested.to_string_lossy().into_owned(),
        canonical: canonical
            .as_ref()
            .map(|path| path.to_string_lossy().into_owned()),
    };
    let effective_cwd = canonical.as_deref().unwrap_or(&requested);

    let mut checks = Vec::new();
    let config_check = check_config(effective_cwd);
    let config_is_usable = config_check.status != DiagnosticStatus::Fail;
    checks.push(config_check);
    checks.push(check_credentials(config_is_usable));
    if options.online {
        checks.push(check_credentials_online(effective_cwd, config_is_usable));
    }
    checks.push(check_model(effective_cwd, config_is_usable));
    checks.push(check_pricing(effective_cwd, config_is_usable));
    checks.push(check_folder_trust(effective_cwd));
    #[cfg(not(test))]
    checks.push(check_home_migration());
    checks.push(check_sandbox(effective_cwd));

    DiagnosticReport {
        schema_version: DOCTOR_SCHEMA_VERSION,
        package: CANONICAL_PACKAGE,
        website: CANONICAL_WEBSITE,
        version: version.into(),
        platform: HostPlatform::current().to_string(),
        cwd,
        checks,
    }
}

fn check_config(cwd: &Path) -> DiagnosticCheck {
    let path = file::user_config_path();
    let Some(path) = path else {
        return fail_check(
            "config",
            "cannot resolve the DeepAnvil configuration directory",
            Some("set DEEPANVIL_HOME to a writable configuration directory"),
        );
    };
    let source = path.to_string_lossy();
    if path.exists() {
        match fs::read_to_string(&path).and_then(|content| {
            toml::from_str::<FileConfig>(&crlf_to_lf(&content))
                .map(|_| ())
                .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidData, error))
        }) {
            Ok(()) => pass_check("config", format!("{source} (valid)")),
            Err(_) => fail_check(
                "config",
                format!("{source} has invalid TOML"),
                Some(&format!(
                    "fix the TOML syntax, then rerun `{} doctor`",
                    launched_command_name()
                )),
            ),
        }
    } else {
        let detail = if file::project_config_path(cwd).exists() {
            format!(
                "{source} not found; project config exists but is loaded only for trusted folders"
            )
        } else {
            format!("{source} not found (built-in defaults are active)")
        };
        warn_check("config", detail, None)
    }
}

fn check_credentials(config_is_usable: bool) -> DiagnosticCheck {
    check_credentials_with(config_is_usable, |name| std::env::var_os(name))
}

fn check_credentials_with(
    config_is_usable: bool,
    get_env: impl Fn(&str) -> Option<OsString>,
) -> DiagnosticCheck {
    for name in ["DEEPANVIL_API_KEY", "DEEPANVIL_API_KEY", "DEEPSEEK_API_KEY"] {
        if let Some(value) = get_env(name).and_then(|value| value.into_string().ok()) {
            if value.trim().is_empty() {
                return fail_check(
                    "credentials",
                    format!("{name} is set but empty and takes precedence over other credentials"),
                    Some("set a usable key or unset the empty variable"),
                );
            }
            return pass_check("credentials", format!("configured via {name}"));
        }
    }
    if let Some(path) = file::auth_path()
        && path.exists()
    {
        let has_key = fs::read_to_string(&path)
            .ok()
            .and_then(|content| serde_json::from_str::<serde_json::Value>(&content).ok())
            .and_then(|value| {
                value
                    .get("DEEPSEEK_API_KEY")
                    .and_then(serde_json::Value::as_str)
                    .map(|value| !value.trim().is_empty())
            })
            .unwrap_or(false);
        match has_key {
            true => {
                return pass_check("credentials", format!("configured via {}", path.display()));
            }
            false => {
                return fail_check(
                    "credentials",
                    format!(
                        "{} exists but has no usable DEEPSEEK_API_KEY",
                        path.display()
                    ),
                    Some("set DEEPANVIL_API_KEY or add DEEPSEEK_API_KEY to auth.json"),
                );
            }
        }
    }
    if config_is_usable
        && let Some(path) = file::user_config_path()
        && let Ok(content) = fs::read_to_string(&path)
        && let Ok(config) = toml::from_str::<FileConfig>(&crlf_to_lf(&content))
        && config.api_key.is_some_and(|value| !value.trim().is_empty())
    {
        return pass_check("credentials", format!("configured via {}", path.display()));
    }
    fail_check(
        "credentials",
        "no API key configured",
        Some("set DEEPANVIL_API_KEY or DEEPSEEK_API_KEY"),
    )
}

/// Whether the provider accepts the API key, from one `GET /models`: the
/// list uses no model and is not billed. Only `--online` runs it.
fn check_credentials_online(cwd: &Path, config_is_usable: bool) -> DiagnosticCheck {
    if !config_is_usable {
        return warn_check(
            CREDENTIALS_ONLINE,
            "not evaluated because the configuration is invalid",
            Some(&format!(
                "fix the config check first, then rerun `{} doctor --online`",
                launched_command_name()
            )),
        );
    }
    match file::load_effective_config(cwd, ConfigOverrides::default()) {
        Ok(config) => credentials_online_check_for(&config),
        Err(error) => warn_check(
            CREDENTIALS_ONLINE,
            format!("not evaluated: cannot resolve effective configuration: {error}"),
            Some(&format!(
                "fix configuration errors, then rerun `{} doctor --online`",
                launched_command_name()
            )),
        ),
    }
}

/// The online key check with the key and endpoint `config` gives the
/// provider.
fn credentials_online_check_for(config: &FileConfig) -> DiagnosticCheck {
    let Some(api_key) = config
        .api_key
        .as_deref()
        .filter(|key| !key.trim().is_empty())
    else {
        return warn_check(
            CREDENTIALS_ONLINE,
            "skipped: no API key configured",
            Some(&format!(
                "set DEEPANVIL_API_KEY or DEEPSEEK_API_KEY, then rerun `{} doctor --online`",
                launched_command_name()
            )),
        );
    };
    let base_url = config.base_url.as_deref();
    key_check_result(
        &key_check::models_url(base_url),
        key_check::check_api_key(base_url, api_key, ONLINE_CHECK_TIMEOUT),
        launched_command_name(),
    )
}

fn key_check_result(url: &str, outcome: KeyCheck, command: &str) -> DiagnosticCheck {
    match outcome {
        KeyCheck::Valid => pass_check(CREDENTIALS_ONLINE, format!("{url} accepted the API key")),
        // A 403 can come from the account, a firewall, a region block or a
        // gateway in between, so it does not send a good key away.
        KeyCheck::Rejected(403) => fail_check(
            CREDENTIALS_ONLINE,
            format!(
                "{url} refused the request (HTTP 403): the account may lack access, or a firewall, region block or gateway refused it"
            ),
            Some(&format!(
                "check the key's account and any proxy or gateway in between, then rerun `{command} doctor --online`"
            )),
        ),
        KeyCheck::Rejected(status) => fail_check(
            CREDENTIALS_ONLINE,
            format!("{url} rejected the API key (HTTP {status})"),
            Some(&format!(
                "replace the key (DEEPANVIL_API_KEY, DEEPANVIL_API_KEY, DEEPSEEK_API_KEY, api_key in config.toml, or auth.json), then rerun `{command} doctor --online`"
            )),
        ),
        KeyCheck::Unexpected(status) => warn_check(
            CREDENTIALS_ONLINE,
            format!("{url} answered HTTP {status}, which does not tell whether the key works"),
            Some(&format!(
                "the endpoint may not serve /models; if it does, rerun `{command} doctor --online` later"
            )),
        ),
        KeyCheck::Unreachable(reason) => warn_check(
            CREDENTIALS_ONLINE,
            format!("cannot reach {url}: {reason}"),
            Some(&format!(
                "check the network, any proxy and base_url, then rerun `{command} doctor --online`"
            )),
        ),
    }
}

fn check_model(cwd: &Path, config_is_usable: bool) -> DiagnosticCheck {
    if !config_is_usable {
        return warn_check(
            "model",
            "not evaluated because the configuration is invalid",
            Some(&format!(
                "fix the config check first, then rerun `{} doctor`",
                launched_command_name()
            )),
        );
    }
    match file::load_effective_config(cwd, ConfigOverrides::default()) {
        Ok(config) => {
            let model = config.model.as_deref().unwrap_or("auto");
            let configured_base_url = config
                .base_url
                .as_deref()
                .map(str::trim)
                .filter(|url| !url.is_empty());
            let base_url = configured_base_url.unwrap_or("https://api.deepseek.com");
            let detail = if configured_base_url.is_some() {
                format!(
                    "{model}; endpoint {base_url} (custom; third-party endpoints usually do not support /beta strict tools)"
                )
            } else {
                format!("{model}; endpoint {base_url}")
            };
            pass_check("model", detail)
        }
        Err(error) => fail_check(
            "model",
            format!("cannot resolve effective configuration: {error}"),
            Some(&format!(
                "fix configuration errors, then rerun `{} doctor`",
                launched_command_name()
            )),
        ),
    }
}

/// Which prices cost estimates use and whether they refresh. Read-only: it
/// never fetches or writes the cache.
fn check_pricing(cwd: &Path, config_is_usable: bool) -> DiagnosticCheck {
    use crate::pricing::book::{self, PriceSource};

    let now = chrono::Utc::now();
    let cache = book::cache_path().and_then(|path| book::read_cache(&path, now));
    let source = match book::merge(cache.as_ref()).source {
        PriceSource::Builtin { as_of } => format!("built-in prices as of {as_of}"),
        PriceSource::Fetched { source, fetched_at } => format!(
            "{source} prices fetched {}",
            fetched_at.to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
        ),
    };
    let refresh = if !config_is_usable {
        "refresh not evaluated"
    } else if file::load_effective_config(cwd, ConfigOverrides::default())
        .map(|config| config.pricing.refresh)
        .unwrap_or(true)
    {
        "daily refresh on"
    } else {
        "refresh off"
    };
    let tier = if crate::pricing::rates::is_peak(now) {
        "peak"
    } else {
        "off-peak"
    };
    pass_check(
        "pricing",
        format!("{source}; {refresh}; DeepSeek {tier} hours now"),
    )
}

fn check_folder_trust(cwd: &Path) -> DiagnosticCheck {
    match folder_trust::trust_level(cwd) {
        Some(TrustLevel::Trusted) => {
            pass_check("folder-trust", format!("{} is trusted", cwd.display()))
        }
        Some(TrustLevel::Untrusted) => fail_check(
            "folder-trust",
            format!(
                "{} is explicitly untrusted; restricted runs remain fail-closed",
                cwd.display()
            ),
            Some(&format!(
                "run `{} trust add --cwd <PATH>` only after reviewing the folder",
                launched_command_name()
            )),
        ),
        None => warn_check(
            "folder-trust",
            format!(
                "{} has no trust decision; treated as untrusted",
                cwd.display()
            ),
            Some(&format!(
                "run `{} trust add --cwd <PATH>` only after reviewing the folder",
                launched_command_name()
            )),
        ),
    }
}

const HOME_MIGRATION: &str = "home-migration";

#[cfg(not(test))]
fn check_home_migration() -> DiagnosticCheck {
    let env = |name: &str| std::env::var_os(name);
    if let Some(account_home) = dirs::home_dir() {
        check_home_migration_in(&account_home, &env, launched_command_name())
    } else if let Some((name, home)) = home_override_with(env) {
        pass_check(
            HOME_MIGRATION,
            format!("home {} (set by {name})", home.display()),
        )
    } else {
        warn_check(HOME_MIGRATION, "cannot resolve the account home", None)
    }
}

pub fn check_home_migration_in(
    account_home: &Path,
    env: &dyn Fn(&str) -> Option<OsString>,
    command: &str,
) -> DiagnosticCheck {
    if let Some((name, home)) = home_override_with(env) {
        let home = display_path(account_home, &home);
        return pass_check(HOME_MIGRATION, format!("home {home} (set by {name})"));
    }
    let home = default_home_in(account_home);
    let paths = default_paths(account_home);
    let mut check = match home_migration::migration_status_in(account_home, env) {
        MigrationStatus::Pending(_, shape) | MigrationStatus::Dismissed(_, shape) => {
            let action = match shape {
                PendingShape::Absent | PendingShape::Empty => "DeepAnvil data is still in ~/.deepanvil",
                PendingShape::Stray => {
                    "Merge files from ~/.deepanvil into the DeepAnvil home before it moves to ~/.deepanvil"
                }
                PendingShape::DeepAnvilHome => {
                    "Merge data left by an older DeepAnvil into the DeepAnvil home at ~/.deepanvil"
                }
            };
            warn_check(
                HOME_MIGRATION,
                format!("{action}; run `{command} migrate`"),
                None,
            )
        }
        MigrationStatus::Incomplete { paths, direction } => fail_check(
            HOME_MIGRATION,
            format!(
                "A migration stopped part-way. {}",
                incomplete_guidance(command, &paths, direction)
            ),
            None,
        ),
        MigrationStatus::Conflict(paths) => {
            warn_check(HOME_MIGRATION, conflict_message(command, &paths), None)
        }
        MigrationStatus::NotNeeded
            if home == paths.from
                && deepanvil_core::home::is_external_legacy_home(&paths.from, &paths.to) =>
        {
            let target = paths
                .from
                .canonicalize()
                .map(|path| display_path(account_home, &path))
                .unwrap_or_else(|_| display_path(account_home, &paths.from));
            pass_check(
                HOME_MIGRATION,
                format!(
                    "~/.deepanvil links to {target}. DeepAnvil keeps using it. Set DEEPANVIL_HOME or move the folder to switch."
                ),
            )
        }
        MigrationStatus::NotNeeded if home.join(MARKER_FILE).is_file() => {
            check_completed_migration(account_home, &paths, &home, command)
        }
        MigrationStatus::NotNeeded => pass_check(
            HOME_MIGRATION,
            format!("home {}", display_path(account_home, &home)),
        ),
    };
    if let Ok(clashes) = home_migration::completed_clashes(&home) {
        for line in clash_lines(account_home, &clashes, 20) {
            check.detail.push('\n');
            check.detail.push_str(&line);
        }
    }
    check
}

fn check_completed_migration(
    account_home: &Path,
    paths: &home_migration::MigrationPaths,
    home: &Path,
    command: &str,
) -> DiagnosticCheck {
    if !legacy_link_in_place(paths) {
        return warn_check(
            HOME_MIGRATION,
            format!(
                "~/.deepanvil link is missing; DeepAnvil 0.5.x will not find your data. Run `{command} migrate` to recreate it"
            ),
            None,
        );
    }
    let mut check = match migration_date(home) {
        Ok(date) => pass_check(HOME_MIGRATION, format!("migrated from ~/.deepanvil on {date}")),
        Err(_) => warn_check(
            HOME_MIGRATION,
            "cannot read the migration date from the home marker",
            None,
        ),
    };
    match home_migration::plan(paths) {
        Ok(plan) if plan.sessions_to_rewrite > 0 => warn_check(
            HOME_MIGRATION,
            format!(
                "{} session{} {} recorded through ~/.deepanvil by an older DeepAnvil; run `{command} migrate` to update the recorded paths",
                plan.sessions_to_rewrite,
                plural_suffix(plan.sessions_to_rewrite),
                if plan.sessions_to_rewrite == 1 {
                    "was"
                } else {
                    "were"
                }
            ),
            None,
        ),
