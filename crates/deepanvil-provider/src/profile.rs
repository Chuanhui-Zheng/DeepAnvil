//! Provider presets and endpoint/model resolution for the remote HTTP
//! transports.
//!
//! DeepSeek keeps its native wire contract. OpenCode Console uses the console
//! Chat Completions gateway with a stable `x-opencode-session` header, and
//! `openai-compatible` accepts any endpoint that implements the standard Chat
//! Completions API.

use std::sync::OnceLock;

use deepanvil_core::config::ProviderKind;
use deepanvil_core::model::{AUTO_MODEL, FLASH_MODEL};

pub const DEEPSEEK_BASE_URL: &str = "https://api.deepseek.com";
pub const OPENCODE_CONSOLE_BASE_URL: &str = "https://opencode.ai/inference";
pub const OPENCODE_CONSOLE_GO_BASE_URL: &str = "https://opencode.ai/inference/go";
/// Paid OpenCode Models DeepSeek model used when a Console user leaves the
/// model unset or selects `auto`.
pub const OPENCODE_CONSOLE_DEFAULT_MODEL: &str = "deepseek-v4.1-flash";

/// The default base URL for a provider, when it has one.
pub fn default_base_url(kind: ProviderKind) -> Option<&'static str> {
    match kind {
        ProviderKind::DeepSeek | ProviderKind::DeepSeekFixture | ProviderKind::Mock => {
            Some(DEEPSEEK_BASE_URL)
        }
        ProviderKind::OpenCodeConsole => Some(OPENCODE_CONSOLE_BASE_URL),
        ProviderKind::OpenCodeConsoleGo => Some(OPENCODE_CONSOLE_GO_BASE_URL),
        ProviderKind::OpenAiCompatible => None,
    }
}

/// A configured, non-empty base URL or the provider preset's default.
pub fn effective_base_url(kind: ProviderKind, configured: Option<&str>) -> Option<String> {
    configured
        .map(str::trim)
        .filter(|url| !url.is_empty())
        .map(|url| url.trim_end_matches('/').to_string())
        .or_else(|| default_base_url(kind).map(str::to_string))
}

/// The effective model ID sent on the wire.
pub fn effective_model(kind: ProviderKind, configured: Option<&str>) -> Result<String, String> {
    let configured = configured
        .map(str::trim)
        .filter(|model| !model.is_empty() && *model != AUTO_MODEL);
    let configured = match kind {
        ProviderKind::OpenCodeConsole | ProviderKind::OpenCodeConsoleGo => {
            configured.map(|model| {
                if model == FLASH_MODEL {
                    OPENCODE_CONSOLE_DEFAULT_MODEL
                } else {
                    model
                }
            })
        }
        _ => configured,
    };
    if let Some(model) = configured {
        return Ok(model.to_string());
    }
    match kind {
        ProviderKind::DeepSeek | ProviderKind::DeepSeekFixture | ProviderKind::Mock => {
            Ok(FLASH_MODEL.to_string())
        }
        ProviderKind::OpenCodeConsole | ProviderKind::OpenCodeConsoleGo => {
            Ok(OPENCODE_CONSOLE_DEFAULT_MODEL.to_string())
        }
        ProviderKind::OpenAiCompatible => Err(
            "the openai-compatible provider requires a model (set --model, DEEPANVIL_MODEL, or model in config.toml)"
                .to_string(),
        ),
    }
}

fn trim_chat_endpoint(base: &str) -> &str {
    let base = base.trim().trim_end_matches('/');
    base.strip_suffix("/chat/completions").unwrap_or(base)
}

/// The Chat Completions endpoint for `kind` and an optional configured base
/// URL. Console presets append `/openai/v1/chat/completions`; generic
/// OpenAI-compatible bases append only `/chat/completions`.
pub fn chat_completions_url(
    kind: ProviderKind,
    configured: Option<&str>,
) -> Result<String, String> {
    let base = effective_base_url(kind, configured).ok_or_else(|| {
        "the openai-compatible provider requires a base URL (set --base-url, DEEPANVIL_BASE_URL, or base_url in config.toml)"
            .to_string()
    })?;
    let base = trim_chat_endpoint(&base);
    match kind {
        ProviderKind::DeepSeek | ProviderKind::DeepSeekFixture | ProviderKind::Mock => {
            Ok(format!("{base}/chat/completions"))
        }
        ProviderKind::OpenCodeConsole | ProviderKind::OpenCodeConsoleGo => {
            if base.ends_with("/openai/v1") {
                Ok(format!("{base}/chat/completions"))
            } else {
                Ok(format!("{base}/openai/v1/chat/completions"))
            }
        }
        ProviderKind::OpenAiCompatible => {
            if base.ends_with("/chat/completions") {
                Ok(base.to_string())
            } else {
                Ok(format!("{base}/chat/completions"))
            }
        }
    }
}

/// The models-list URL for `doctor --online` and API-key checks. OpenCode
/// Console publishes its inference model lists at `/v1/models` under each
/// base (pay-as-you-go or Go); generic endpoints use `/models` under the
/// configured base.
pub fn models_url(kind: ProviderKind, configured: Option<&str>) -> Result<String, String> {
    let base = effective_base_url(kind, configured).ok_or_else(|| {
        "the openai-compatible provider requires a base URL to check its models".to_string()
    })?;
    let base = trim_chat_endpoint(&base);
    let base = base.trim_end_matches('/');
    match kind {
        ProviderKind::DeepSeek | ProviderKind::DeepSeekFixture | ProviderKind::Mock => {
            // DeepSeek serves `/models` only at its origin, even when requests
            // target `/beta`; custom compatible bases keep `/models` after
            // their path (the OpenAI-compatible layout).
            if let Ok(mut url) = reqwest::Url::parse(base)
                && url
                    .host_str()
                    .is_some_and(|host| host.eq_ignore_ascii_case("api.deepseek.com"))
            {
                url.set_path("/models");
                url.set_query(None);
                url.set_fragment(None);
                return Ok(url.into());
            }
            Ok(format!("{base}/models"))
        }
        ProviderKind::OpenCodeConsole | ProviderKind::OpenCodeConsoleGo => {
            if base.ends_with("/models") {
                Ok(base.to_string())
            } else if let Some(root) = base.strip_suffix("/openai/v1") {
                Ok(format!("{root}/v1/models"))
            } else if base.ends_with("/v1") {
                Ok(format!("{base}/models"))
            } else {
                Ok(format!("{base}/v1/models"))
            }
        }
        ProviderKind::OpenAiCompatible => {
            if base.ends_with("/models") {
                Ok(base.to_string())
            } else {
                Ok(format!("{base}/models"))
            }
        }
    }
}

/// DeepAnvil exposes only DeepSeek models in provider checklists and the
/// model window. Match model IDs case-insensitively for the "deepseek" token.
pub fn is_deepseek_model(model_id: &str) -> bool {
    model_id.to_lowercase().contains("deepseek")
}

/// Keep only DeepSeek models while preserving the provider's order.
pub fn filter_deepseek_models(models: impl IntoIterator<Item = String>) -> Vec<String> {
    models
        .into_iter()
        .filter(|model| is_deepseek_model(model))
        .collect()
}

/// Infer the provider preset from a configured base URL. Known official
/// endpoints keep their specialized transport; everything else defaults to the
/// generic OpenAI-compatible transport.
pub fn infer_kind_from_url(url: &str) -> ProviderKind {
    let Ok(parsed) = reqwest::Url::parse(url.trim()) else {
        return ProviderKind::OpenAiCompatible;
    };
    let host = parsed.host_str().unwrap_or_default();
    if host.eq_ignore_ascii_case("api.deepseek.com") {
        return ProviderKind::DeepSeek;
    }
    if host.eq_ignore_ascii_case("opencode.ai") || host.eq_ignore_ascii_case("www.opencode.ai") {
        let path = parsed.path().trim_end_matches('/');
        if path == "/inference/go" || path.starts_with("/inference/go/") {
            return ProviderKind::OpenCodeConsoleGo;
        }
        if path == "/inference" || path.starts_with("/inference/") {
            return ProviderKind::OpenCodeConsole;
        }
    }
    ProviderKind::OpenAiCompatible
}

/// A stable `ses_...` identifier for the OpenCode Console session header.
/// Reusing it for the process preserves Console's conversation routing and
/// prompt-cache affinity across turns.
pub fn opencode_session_id() -> &'static str {
    static SESSION: OnceLock<String> = OnceLock::new();
    SESSION.get_or_init(|| {
        use sha2::{Digest, Sha256};
        use std::time::{SystemTime, UNIX_EPOCH};

        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|duration| duration.as_nanos())
            .unwrap_or(0);
        let mut hasher = Sha256::new();
        hasher.update(deepanvil_core::brand::launched_command_name().as_bytes());
        hasher.update(nanos.to_le_bytes());
        hasher.update(std::process::id().to_le_bytes());
        let digest = hasher.finalize();
        let suffix = deepanvil_core::hex::lower(&digest);
        format!("ses_{}", &suffix[..24])
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn console_presets_use_the_documented_gateway_paths() {
        assert_eq!(
            chat_completions_url(ProviderKind::OpenCodeConsole, None).unwrap(),
            "https://opencode.ai/inference/openai/v1/chat/completions"
        );
        assert_eq!(
            chat_completions_url(ProviderKind::OpenCodeConsoleGo, None).unwrap(),
            "https://opencode.ai/inference/go/openai/v1/chat/completions"
        );
        assert_eq!(
            chat_completions_url(
                ProviderKind::OpenCodeConsoleGo,
                Some("https://opencode.ai/inference/go/")
            )
            .unwrap(),
            "https://opencode.ai/inference/go/openai/v1/chat/completions"
        );
        assert_eq!(
            chat_completions_url(
                ProviderKind::OpenCodeConsole,
                Some("https://opencode.ai/inference/openai/v1/chat/completions")
            )
            .unwrap(),
            "https://opencode.ai/inference/openai/v1/chat/completions"
        );
    }

    #[test]
    fn generic_endpoints_accept_a_base_or_full_chat_url() {
        assert_eq!(
            chat_completions_url(
                ProviderKind::OpenAiCompatible,
                Some("https://api.siliconflow.cn/v1///")
            )
            .unwrap(),
            "https://api.siliconflow.cn/v1/chat/completions"
        );
        assert_eq!(
            chat_completions_url(
                ProviderKind::OpenAiCompatible,
                Some("http://localhost:11434/v1/chat/completions")
            )
            .unwrap(),
            "http://localhost:11434/v1/chat/completions"
        );
        assert!(
            chat_completions_url(ProviderKind::OpenAiCompatible, None)
                .unwrap_err()
                .contains("base URL")
        );
    }

    #[test]
    fn effective_models_follow_the_provider_default_or_explicit_selection() {
        assert_eq!(
            effective_model(ProviderKind::DeepSeek, None).unwrap(),
            "deepseek-flash"
        );
        assert_eq!(
            effective_model(ProviderKind::DeepSeek, Some("auto")).unwrap(),
            "deepseek-flash"
        );
        assert_eq!(
            effective_model(ProviderKind::OpenCodeConsole, None).unwrap(),
            OPENCODE_CONSOLE_DEFAULT_MODEL
        );
        assert_eq!(
            effective_model(ProviderKind::OpenCodeConsole, Some(FLASH_MODEL)).unwrap(),
            OPENCODE_CONSOLE_DEFAULT_MODEL
        );
        assert_eq!(
            effective_model(ProviderKind::OpenCodeConsole, Some("claude-sonnet-5-6")).unwrap(),
            "claude-sonnet-5-6"
        );
        assert!(effective_model(ProviderKind::OpenAiCompatible, None).is_err());
        assert_eq!(
            effective_model(ProviderKind::OpenAiCompatible, Some("qwen3-coder")).unwrap(),
            "qwen3-coder"
        );
    }

    #[test]
    fn models_urls_match_each_provider_layout() {
        assert_eq!(
            models_url(ProviderKind::DeepSeek, None).unwrap(),
            "https://api.deepseek.com/models"
        );
        assert_eq!(
            models_url(ProviderKind::OpenCodeConsole, None).unwrap(),
            "https://opencode.ai/inference/v1/models"
        );
        assert_eq!(
            models_url(ProviderKind::OpenCodeConsoleGo, None).unwrap(),
            "https://opencode.ai/inference/go/v1/models"
        );
        assert_eq!(
            models_url(
                ProviderKind::OpenAiCompatible,
                Some("https://api.siliconflow.cn/v1/")
            )
            .unwrap(),
            "https://api.siliconflow.cn/v1/models"
        );
    }

    #[test]
    fn provider_kind_is_inferred_from_known_urls() {
        assert_eq!(
            infer_kind_from_url("https://api.deepseek.com"),
            ProviderKind::DeepSeek
        );
        assert_eq!(
            infer_kind_from_url("https://api.deepseek.com/v1/"),
            ProviderKind::DeepSeek
        );
        assert_eq!(
            infer_kind_from_url("https://opencode.ai/inference"),
            ProviderKind::OpenCodeConsole
        );
        assert_eq!(
            infer_kind_from_url("https://opencode.ai/inference/"),
            ProviderKind::OpenCodeConsole
        );
        assert_eq!(
            infer_kind_from_url("https://opencode.ai/inference/go"),
            ProviderKind::OpenCodeConsoleGo
        );
        assert_eq!(
            infer_kind_from_url("https://opencode.ai/inference/go/openai/v1/chat/completions"),
            ProviderKind::OpenCodeConsoleGo
        );
        assert_eq!(
            infer_kind_from_url("https://api.gemai.cc/v1"),
            ProviderKind::OpenAiCompatible
        );
        assert_eq!(
            infer_kind_from_url("not a url"),
            ProviderKind::OpenAiCompatible
        );
        assert!(is_deepseek_model("deepseek-v4.1-flash"));
        assert!(is_deepseek_model("[vendor]DeepSeek-V4"));
        assert!(!is_deepseek_model("gemini-carbon"));
        assert_eq!(
            filter_deepseek_models(vec![
                "gemini-carbon".into(),
                "deepseek-v4-pro".into(),
                "claude-sonnet".into(),
                "deepseek-v4.1-flash".into(),
            ]),
            vec!["deepseek-v4-pro".to_string(), "deepseek-v4.1-flash".to_string()]
        );
    }

    #[test]
    fn console_session_ids_are_stable_and_prefixed() {
        let first = opencode_session_id();
        assert!(first.starts_with("ses_"), "{first}");
        assert_eq!(first, opencode_session_id());
        assert!(first.len() > 10);
    }
}
