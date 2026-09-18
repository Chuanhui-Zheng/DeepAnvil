//! Product names. DeepAnvil was called DeepAnvil before 0.6.0. Every legacy name stays
//! readable through 0.6.x, so an DeepAnvil install keeps working until it migrates.

use std::ffi::{OsStr, OsString};
use std::path::Path;

pub const PRODUCT_NAME: &str = "DeepAnvil";
pub const LEGACY_PRODUCT_NAME: &str = "DeepAnvil";
pub const COMMAND_NAME: &str = "deepanvil";
pub const LEGACY_COMMAND_NAME: &str = "deepanvil";
pub const HOME_DIR_NAME: &str = ".deepanvil";
pub const LEGACY_HOME_DIR_NAME: &str = ".deepanvil";
pub const PROJECT_DIR_NAME: &str = ".deepanvil";
pub const LEGACY_PROJECT_DIR_NAME: &str = ".deepanvil";
pub const NPM_PACKAGE: &str = "@deepanvil-agent/deepanvil";
pub const LEGACY_NPM_PACKAGE: &str = "@deepanvil-agent/deepanvil";
pub const GITHUB_REPO: &str = "Chuanhui-Zheng/deepanvil";
pub const SITE_URL: &str = "https://chuanhui-zheng.github.io/DeepAnvil";

pub const DEEPANVIL_INVOKED_AS_ENV: &str = "DEEPANVIL_INVOKED_AS";
pub const DEEPANVIL_NPM_BRIDGE_ENV: &str = "DEEPANVIL_NPM_BRIDGE";
pub const DEEPANVIL_NPM_BRIDGE_ENV: &str = "DEEPANVIL_NPM_BRIDGE";
pub const DEEPANVIL_MANAGED_BY_NPM_ENV: &str = "DEEPANVIL_MANAGED_BY_NPM";
pub const DEEPANVIL_MANAGED_BY_NPM_ENV: &str = "DEEPANVIL_MANAGED_BY_NPM";

const ENV_PREFIX: &str = "DEEPANVIL_";
const LEGACY_ENV_PREFIX: &str = "DEEPANVIL_";

pub fn env_name(suffix: &str) -> String {
    format!("{ENV_PREFIX}{suffix}")
}

pub fn legacy_env_name(suffix: &str) -> String {
    format!("{LEGACY_ENV_PREFIX}{suffix}")
}

/// `DEEPANVIL_<suffix>` when it is set (even to an empty value), else `DEEPANVIL_<suffix>`.
pub fn env_var_os_with(suffix: &str, get: impl Fn(&str) -> Option<OsString>) -> Option<OsString> {
    get(&env_name(suffix)).or_else(|| get(&legacy_env_name(suffix)))
}

pub fn env_var_os(suffix: &str) -> Option<OsString> {
    env_var_os_with(suffix, |name| std::env::var_os(name))
}

pub fn env_var(suffix: &str) -> Option<String> {
    env_var_os(suffix).and_then(|value| value.into_string().ok())
}

/// Both names a child process gets for one variable, new name first.
pub fn child_env_names(suffix: &str) -> [String; 2] {
    [env_name(suffix), legacy_env_name(suffix)]
}

/// Whether this process was started as `deepanvil`: through the npm bridge, which
/// sets `DEEPANVIL_INVOKED_AS=deepanvil`, or through the `deepanvil` link or copy the
/// installers put beside `deepanvil`.
pub fn invoked_as_legacy_command_with(argv0: Option<&OsStr>, invoked_as: Option<OsString>) -> bool {
    if let Some(name) = invoked_as {
        return name == LEGACY_COMMAND_NAME;
    }
    argv0
        .and_then(|arg| Path::new(arg).file_stem())
        .is_some_and(|stem| legacy_command_stem_matches(stem, cfg!(windows)))
}

fn legacy_command_stem_matches(stem: &OsStr, windows: bool) -> bool {
    if windows {
        stem.eq_ignore_ascii_case(OsStr::new(LEGACY_COMMAND_NAME))
    } else {
        stem == LEGACY_COMMAND_NAME
    }
}

pub fn invoked_as_legacy_command() -> bool {
    let argv0 = std::env::args_os().next();
    invoked_as_legacy_command_with(argv0.as_deref(), std::env::var_os(DEEPANVIL_INVOKED_AS_ENV))
}

pub fn launched_command_name() -> &'static str {
    if invoked_as_legacy_command() {
        LEGACY_COMMAND_NAME
    } else {
        COMMAND_NAME
    }
}

/// An exact `NPM_BRIDGE=1` marker identifies the legacy npm bridge because the
/// bridge writes the value `1`. A set `DEEPANVIL_NPM_BRIDGE`, even empty or `0`,
/// takes precedence and prevents falling back to `DEEPANVIL_NPM_BRIDGE`.
/// Package management is checked separately before selecting an npm update action.
pub fn launched_through_npm_bridge() -> bool {
    launched_through_npm_bridge_with(|name| std::env::var_os(name))
}

pub fn launched_through_npm_bridge_with(get_env: impl Fn(&str) -> Option<OsString>) -> bool {
    get_env(DEEPANVIL_NPM_BRIDGE_ENV)
        .or_else(|| get_env(DEEPANVIL_NPM_BRIDGE_ENV))
        .is_some_and(|value| value == "1")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::ffi::{OsStr, OsString};

    fn env(pairs: &'static [(&'static str, &'static str)]) -> impl Fn(&str) -> Option<OsString> {
        move |name| {
            pairs
                .iter()
                .find(|(key, _)| *key == name)
                .map(|(_, value)| OsString::from(value))
        }
    }

    #[test]
    fn deepanvil_name_wins_over_the_legacy_name() {
        let get = env(&[("DEEPANVIL_MODEL", "new"), ("DEEPANVIL_MODEL", "old")]);
        assert_eq!(env_var_os_with("MODEL", get), Some(OsString::from("new")));
    }

    #[test]
    fn legacy_name_is_read_when_the_new_one_is_unset() {
        let get = env(&[("DEEPANVIL_MODEL", "old")]);
        assert_eq!(env_var_os_with("MODEL", get), Some(OsString::from("old")));
    }

    #[test]
    fn an_empty_deepanvil_value_still_wins() {
        let get = env(&[("DEEPANVIL_SHELL", ""), ("DEEPANVIL_SHELL", "/bin/zsh")]);
        assert_eq!(env_var_os_with("SHELL", get), Some(OsString::new()));
    }

    #[test]
    fn children_get_both_names() {
        assert_eq!(
            child_env_names("HOOK_EVENT"),
            [
                "DEEPANVIL_HOOK_EVENT".to_string(),
                "DEEPANVIL_HOOK_EVENT".to_string()
            ]
        );
    }

    #[test]
    fn npm_bridge_marker_requires_exact_one_and_respects_brand_precedence() {
        assert!(launched_through_npm_bridge_with(env(&[(
            DEEPANVIL_NPM_BRIDGE_ENV,
            "1"
        )])));
        assert!(launched_through_npm_bridge_with(env(&[(
            DEEPANVIL_NPM_BRIDGE_ENV,
            "1"
        )])));
        assert!(!launched_through_npm_bridge_with(env(&[(
            DEEPANVIL_NPM_BRIDGE_ENV,
            "true"
        )])));
        assert!(!launched_through_npm_bridge_with(env(&[
            (DEEPANVIL_NPM_BRIDGE_ENV, ""),
            (DEEPANVIL_NPM_BRIDGE_ENV, "1"),
        ])));
    }

    #[test]
    fn legacy_invocation_comes_from_the_bridge_flag_or_argv0() {
        assert!(invoked_as_legacy_command_with(
            Some(OsStr::new("node")),
            Some("deepanvil".into())
        ));
        assert!(!invoked_as_legacy_command_with(
            Some(OsStr::new("/x/deepanvil")),
            Some("deepanvil".into())
        ));
        #[cfg(unix)]
        {
            assert!(invoked_as_legacy_command_with(
                Some(OsStr::new("/usr/local/bin/deepanvil")),
                None
            ));
            assert!(!invoked_as_legacy_command_with(
                Some(OsStr::new("/usr/local/bin/deepanvil")),
                None
            ));
        }
        #[cfg(windows)]
        {
            assert!(invoked_as_legacy_command_with(
                Some(OsStr::new(r"C:\bin\deepanvil.exe")),
                None
            ));
            assert!(!invoked_as_legacy_command_with(
                Some(OsStr::new(r"C:\bin\deepanvil.exe")),
                None
            ));
            assert!(invoked_as_legacy_command_with(
                Some(OsStr::new(r"C:\bin\DEEPANVIL.EXE")),
                None
            ));
        }
    }

    #[test]
    fn legacy_command_stem_comparison_models_windows_case_folding() {
        assert!(legacy_command_stem_matches(OsStr::new("deepanvil"), false));
        assert!(!legacy_command_stem_matches(OsStr::new("DEEPANVIL"), false));
        assert!(legacy_command_stem_matches(OsStr::new("DEEPANVIL"), true));
        assert!(!legacy_command_stem_matches(OsStr::new("deepanvil"), true));
    }
}
