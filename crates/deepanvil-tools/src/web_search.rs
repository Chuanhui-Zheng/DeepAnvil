use chrono::NaiveDate;
use serde::Deserialize;
use serde_json::Value;
use std::future::Future;
use std::time::Duration;

use deepanvil_core::tool_types::{ToolRequest, ToolResult, ToolServiceUsage, truncate_output};

use crate::deepseek_web::{self, DeepSeekSearchHit, DeepSeekWebAccess, DeepSeekWebError};

/// How recent the results must be.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Recency {
    /// Published in the last N days, 1 to [`MAX_FRESH_DAYS`].
    LastDays(u32),
    /// Published between two ISO dates.
    Range { start: String, end: String },
}

/// The longest recency window `fresh_days` accepts; larger values are clamped.
const MAX_FRESH_DAYS: u32 = 365;

/// The arguments as the model sends them.
#[derive(Debug, Deserialize)]
struct RawSearchArgs {
    query: String,
    #[serde(default = "default_count")]
    count: usize,
    /// The recency window in days, the parameter the schema advertises.
    #[serde(default, deserialize_with = "deserialize_fresh_days")]
    fresh_days: Option<u32>,
    /// Brave-style codes the schema advertised before `fresh_days`; still
    /// accepted from models and transcripts that use them.
    #[serde(default, deserialize_with = "deserialize_legacy_freshness")]
    freshness: Option<Recency>,
}

#[derive(Debug)]
struct SearchArgs {
    query: String,
    count: usize,
    recency: Option<Recency>,
    /// The recency was guessed from the query's wording, not sent by the
    /// model. DeepSeek turns recency into a hard filter, so it gets only the
    /// recency the model asked for.
    recency_inferred: bool,
}

struct SearchResult {
    title: String,
    url: String,
    description: String,
    /// The publication day as `YYYY-MM-DD`; only DeepSeek reports one.
    published: Option<String>,
}

const SEARCH_TIMEOUT: Duration = Duration::from_secs(25);
const CANCELLATION_POLL_INTERVAL: Duration = Duration::from_millis(10);
const EXA_ENDPOINT: &str = "https://mcp.exa.ai/mcp";

/// An endpoint on this machine that answers the searches of this process as
/// Exa does, set by a test. Without it searches go to Exa.
#[cfg(feature = "test-utils")]
static TEST_SEARCH_ENDPOINT: std::sync::Mutex<Option<String>> = std::sync::Mutex::new(None);

/// Sends the Exa searches of this process to `endpoint` until it is called
/// with `None`, so a test can serve the results.
#[cfg(feature = "test-utils")]
pub fn answer_searches_at(endpoint: Option<String>) {
    *TEST_SEARCH_ENDPOINT
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner()) = endpoint;
}

fn exa_endpoint() -> String {
    #[cfg(feature = "test-utils")]
    if let Some(endpoint) = TEST_SEARCH_ENDPOINT
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .clone()
    {
        return endpoint;
    }
    EXA_ENDPOINT.to_string()
}
/// DeepSeek rejects longer queries; the limit counts the operators too.
const DEEPSEEK_QUERY_CHARS: usize = 128;
/// DeepSeek summaries run to several thousand characters; this keeps five
/// results to a few thousand tokens.
const DEEPSEEK_SUMMARY_CHARS: usize = 800;

enum SearchError {
    Cancelled,
    Failed(String),
}

/// Which search service answers a query.
enum SearchBackend<'a> {
    /// Brave, with the key from `BRAVE_SEARCH_API_KEY`.
    Brave(&'a str),
    /// DeepSeek's Search API, falling back to Exa when it fails.
    DeepSeek(&'a DeepSeekWebAccess),
    /// Exa's keyless MCP endpoint.
    Exa,
}

/// A Brave key the user set wins; otherwise DeepSeek when the session may use
/// it, otherwise Exa.
fn choose_search_backend<'a>(
    brave_key: Option<&'a str>,
    deepseek: Option<&'a DeepSeekWebAccess>,
) -> SearchBackend<'a> {
    match (brave_key.filter(|key| !key.trim().is_empty()), deepseek) {
        (Some(key), _) => SearchBackend::Brave(key),
        (None, Some(access)) => SearchBackend::DeepSeek(access),
        (None, None) => SearchBackend::Exa,
    }
}

pub fn execute(request: &ToolRequest, max_bytes: usize) -> ToolResult {
    execute_or_cancel(request, max_bytes, None, || false)
}

pub fn execute_or_cancel(
    request: &ToolRequest,
    max_bytes: usize,
    deepseek: Option<&DeepSeekWebAccess>,
    should_cancel: impl Fn() -> bool,
) -> ToolResult {
    execute_in_session(request, max_bytes, deepseek, None, should_cancel)
}

pub(crate) fn execute_in_session(
    request: &ToolRequest,
    max_bytes: usize,
    deepseek: Option<&DeepSeekWebAccess>,
    spill_dir: Option<&std::path::Path>,
    should_cancel: impl Fn() -> bool,
) -> ToolResult {
    let args = match parse_args(request) {
        Ok(args) => args,
        Err(error) => return ToolResult::failed(request, error, None),
    };
    if should_cancel() {
        return ToolResult::cancelled_before_start(request, "web search was cancelled");
    }

    let runtime = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(error) => {
            return ToolResult::failed(
                request,
                format!("failed to start web search runtime: {error}"),
                None,
            );
        }
    };

    let brave_key = std::env::var("BRAVE_SEARCH_API_KEY").ok();
    let backend = choose_search_backend(brave_key.as_deref(), deepseek);
    let exa_endpoint = exa_endpoint();
    let output = runtime.block_on(search_output(
        &args,
        backend,
        &exa_endpoint,
        // The user's own calendar day: in UTC+8 the UTC date lags until 08:00,
        // which would stretch every window by a day.
        chrono::Local::now().date_naive(),
        &should_cancel,
    ));

    match output {
        Ok(output) => {
            let usage = ToolServiceUsage {
                deepseek_searches: output.deepseek_searches,
                ..ToolServiceUsage::default()
            };
            crate::spill::completed_text(request, output.text, spill_dir, |text| {
                truncate_output(text, max_bytes)
            })
            .with_service_usage(usage)
        }
        Err(SearchError::Cancelled) => {
            ToolResult::cancelled(request, "web search was cancelled", None)
        }
        Err(SearchError::Failed(error)) => ToolResult::failed(request, error, None),
    }
}

/// A search's rendered results, and how many DeepSeek searches it was billed
/// for.
struct SearchOutput {
    text: String,
    deepseek_searches: u32,
}

impl SearchOutput {
    fn unbilled(text: String) -> Self {
        Self {
            text,
            deepseek_searches: 0,
        }
    }
}

/// Runs the search on `backend` and renders the results. A failed DeepSeek
/// search is answered by Exa, with a note saying so.
async fn search_output(
    args: &SearchArgs,
    backend: SearchBackend<'_>,
    exa_endpoint: &str,
    today: NaiveDate,
    should_cancel: &dyn Fn() -> bool,
) -> Result<SearchOutput, SearchError> {
    match backend {
        SearchBackend::Brave(key) => search_brave_or_cancel(args, key, today, should_cancel)
            .await
            .map(|results| SearchOutput::unbilled(format_results(results))),
        SearchBackend::Exa => search_exa_at_or_cancel_async(args, exa_endpoint, should_cancel)
            .await
            .map(|results| SearchOutput::unbilled(format_results(results))),
        SearchBackend::DeepSeek(access) => {
            let recency = (!args.recency_inferred)
                .then_some(args.recency.as_ref())
                .flatten();
            let query = deepseek_query(&args.query, recency, today);
            match deepseek_web::search(access, &query, args.count, should_cancel).await {
                Ok(search) => Ok(SearchOutput {
                    text: format_results(search.hits.into_iter().map(deepseek_result).collect()),
                    deepseek_searches: u32::from(search.billed),
                }),
                Err(DeepSeekWebError::Cancelled) => Err(SearchError::Cancelled),
                Err(DeepSeekWebError::Failed(reason)) => {
                    match search_exa_at_or_cancel_async(args, exa_endpoint, should_cancel).await {
                        Ok(results) => Ok(SearchOutput::unbilled(format!(
                            "[DeepSeek search failed: {reason}. These results come from Exa.]\n\n{}",
                            format_results(results)
                        ))),
                        Err(SearchError::Cancelled) => Err(SearchError::Cancelled),
                        Err(SearchError::Failed(exa_error)) => Err(SearchError::Failed(format!(
                            "DeepSeek search failed: {reason}; {exa_error}"
                        ))),
                    }
                }
            }
        }
    }
}

fn format_results(results: Vec<SearchResult>) -> String {
    if results.is_empty() {
        return "(no web search results)".to_string();
    }
    results
        .into_iter()
        .enumerate()
        .map(|(index, result)| {
            let published = result
                .published
                .map(|day| format!(" ({day})"))
                .unwrap_or_default();
            format!(
                "{}. {}{published}\n{}\n{}",
                index + 1,
                result.title,
                result.description,
                result.url
            )
        })
        .collect::<Vec<_>>()
        .join("\n\n")
}

// --- DeepSeek Search API ---

/// The query DeepSeek receives: the recency as `after:`/`before:` operators,
/// with the query text cut so the whole stays within DeepSeek's limit.
fn deepseek_query(query: &str, recency: Option<&Recency>, today: NaiveDate) -> String {
    let query = query.trim();
    let operators = match recency {
        Some(Recency::LastDays(days)) => format!("after:{}", days_before(today, *days)),
        Some(Recency::Range { start, end }) => format!("after:{start} before:{end}"),
        None => return query.chars().take(DEEPSEEK_QUERY_CHARS).collect(),
    };
    let room = DEEPSEEK_QUERY_CHARS.saturating_sub(operators.chars().count() + 1);
    let head: String = query.chars().take(room).collect();
    format!("{} {operators}", head.trim_end())
}

fn deepseek_result(hit: DeepSeekSearchHit) -> SearchResult {
    // Results are separated by blank lines, but summaries are Markdown with
    // blank lines and titles can span lines, so both become one line.
    let one_line = |text: &str| text.split_whitespace().collect::<Vec<_>>().join(" ");
    SearchResult {
        title: one_line(&hit.title),
        url: hit.url,
        description: truncate_chars(&one_line(&hit.summary), DEEPSEEK_SUMMARY_CHARS),
        published: hit.date,
    }
}

/// The first `limit` characters of `text`, with `…` when anything was cut.
fn truncate_chars(text: &str, limit: usize) -> String {
    let mut chars = text.chars();
    let head: String = chars.by_ref().take(limit).collect();
    if chars.next().is_some() {
        format!("{head}…")
    } else {
        head
    }
}

// --- Brave Search API ---

#[derive(Debug, Deserialize)]
struct BraveResponse {
    web: Option<BraveWeb>,
}

#[derive(Debug, Deserialize)]
struct BraveWeb {
    #[serde(default)]
    results: Vec<BraveResult>,
}

#[derive(Debug, Deserialize)]
struct BraveResult {
    title: String,
    url: String,
    description: Option<String>,
}

async fn search_brave_or_cancel(
    args: &SearchArgs,
    api_key: &str,
    today: NaiveDate,
    should_cancel: &dyn Fn() -> bool,
) -> Result<Vec<SearchResult>, SearchError> {
    let count = args.count.clamp(1, 10);
    let query_params = brave_query_params(args, count, today);
    let client = search_client()?;
    let response = await_or_cancel(
        client
            .get("https://api.search.brave.com/res/v1/web/search")
            .header("X-Subscription-Token", api_key)
            .query(&query_params)
            .send(),
        should_cancel,
    )
    .await?
    .map_err(|e| SearchError::Failed(format!("web search request failed: {e}")))?;

    let status = response.status();
    if !status.is_success() {
        return Err(SearchError::Failed(format!(
            "web search request failed with {status}"
        )));
    }

    let body: BraveResponse = await_or_cancel(response.json(), should_cancel)
        .await?
        .map_err(|e| SearchError::Failed(format!("invalid web search response: {e}")))?;

    Ok(body
        .web
        .map(|web| web.results)
        .unwrap_or_default()
        .into_iter()
        .take(count)
        .map(|r| SearchResult {
            title: r.title,
            url: r.url,
            description: r.description.unwrap_or_default(),
            published: None,
        })
        .collect())
}

fn brave_query_params(
    args: &SearchArgs,
    count: usize,
    today: NaiveDate,
) -> Vec<(&'static str, String)> {
    let mut params = vec![
        ("q", args.query.clone()),
        ("count", count.clamp(1, 10).to_string()),
    ];
    if let Some(recency) = args.recency.as_ref() {
        params.push(("freshness", brave_freshness(recency, today)));
    }
    params
}

/// Brave's `freshness` value: a named window when one matches, otherwise an
/// explicit date range ending today.
fn brave_freshness(recency: &Recency, today: NaiveDate) -> String {
    match recency {
        Recency::LastDays(1) => "pd".to_string(),
        Recency::LastDays(7) => "pw".to_string(),
        Recency::LastDays(30 | 31) => "pm".to_string(),
        Recency::LastDays(365) => "py".to_string(),
        Recency::LastDays(days) => format!("{}to{today}", days_before(today, *days)),
        Recency::Range { start, end } => format!("{start}to{end}"),
    }
}

fn days_before(today: NaiveDate, days: u32) -> NaiveDate {
    today
        .checked_sub_days(chrono::Days::new(u64::from(days)))
        .unwrap_or(today)
}

// --- Exa MCP fallback (no API key required) ---

async fn search_exa_at_or_cancel_async(
    args: &SearchArgs,
    endpoint: &str,
    should_cancel: &dyn Fn() -> bool,
) -> Result<Vec<SearchResult>, SearchError> {
    let count = args.count.clamp(1, 10);
    let query = exa_query(args);
    let request_body = serde_json::json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/call",
        "params": {
            "name": "web_search_exa",
            "arguments": {
                "query": query,
                "type": "auto",
                "numResults": count
            }
        }
    });

    let client = search_client()?;
    let response = await_or_cancel(
        client
            .post(endpoint)
            .header("Accept", "application/json, text/event-stream")
            .header("Content-Type", "application/json")
            .json(&request_body)
            .send(),
        should_cancel,
    )
    .await?
    .map_err(|e| SearchError::Failed(format!("Exa search failed: {e}")))?;

    let status = response.status();
    if !status.is_success() {
        return Err(SearchError::Failed(format!(
            "Exa search failed with {status}"
        )));
    }

    let text = await_or_cancel(response.text(), should_cancel)
        .await?
        .map_err(|e| SearchError::Failed(format!("failed to read Exa response: {e}")))?;

    parse_exa_response(&text).map_err(SearchError::Failed)
}

fn search_client() -> Result<reqwest::Client, SearchError> {
    let builder = deepanvil_mcp::http::client_builder().timeout(SEARCH_TIMEOUT);
    #[cfg(any(test, feature = "test-utils"))]
    let builder = builder.no_proxy();
    builder.build().map_err(|error| {
        SearchError::Failed(format!(
            "failed to build web search client: {}",
            deepanvil_mcp::http::build_error(&error)
        ))
    })
}

async fn await_or_cancel<T>(
    future: impl Future<Output = T>,
    should_cancel: &dyn Fn() -> bool,
) -> Result<T, SearchError> {
    tokio::pin!(future);
    loop {
        if should_cancel() {
            return Err(SearchError::Cancelled);
        }
        tokio::select! {
            output = &mut future => return Ok(output),
            _ = tokio::time::sleep(CANCELLATION_POLL_INTERVAL) => {}
        }
    }
}

#[cfg(test)]
fn execute_exa_at_or_cancel(
    request: &ToolRequest,
    max_bytes: usize,
    endpoint: &str,
    should_cancel: impl Fn() -> bool,
) -> ToolResult {
    let args = match parse_args(request) {
        Ok(args) => args,
        Err(error) => return ToolResult::failed(request, error, None),
    };
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("test search runtime");
    match runtime.block_on(search_exa_at_or_cancel_async(
        &args,
        endpoint,
        &should_cancel,
    )) {
        Ok(results) => {
            let (output, truncated) = truncate_output(format_results(results), max_bytes);
            ToolResult::completed(request, output, truncated)
        }
        Err(SearchError::Cancelled) => {
            ToolResult::cancelled(request, "web search was cancelled", None)
        }
        Err(SearchError::Failed(error)) => ToolResult::failed(request, error, None),
    }
}

fn parse_exa_response(text: &str) -> Result<Vec<SearchResult>, String> {
    // Response may be SSE (data: {...}) or direct JSON
    let json_str = if let Some(data_line) = text.lines().find(|l| l.starts_with("data: ")) {
        &data_line[6..]
    } else {
        text.trim()
    };

    let response: Value =
        serde_json::from_str(json_str).map_err(|e| format!("invalid Exa response: {e}"))?;

    let content_text = response
        .pointer("/result/content/0/text")
        .and_then(Value::as_str)
        .unwrap_or("");

    if content_text.is_empty() {
        return Ok(Vec::new());
    }

    Ok(parse_exa_text_results(content_text))
}

fn parse_exa_text_results(text: &str) -> Vec<SearchResult> {
    let mut results = Vec::new();
    let mut title = String::new();
    let mut url = String::new();
    let mut snippet = String::new();

    for line in text.lines() {
        let line = line.trim();
        if let Some(t) = line.strip_prefix("Title: ") {
            // Save previous result
            if !title.is_empty() && !url.is_empty() {
                results.push(SearchResult {
                    title: std::mem::take(&mut title),
                    url: std::mem::take(&mut url),
                    description: std::mem::take(&mut snippet),
                    published: None,
                });
            }
            title = t.to_string();
            snippet.clear();
        } else if let Some(u) = line.strip_prefix("URL: ") {
            url = u.to_string();
        } else if let Some(s) = line.strip_prefix("Text: ") {
            snippet = s.chars().take(300).collect();
        }
    }

    // Save last result
    if !title.is_empty() && !url.is_empty() {
        results.push(SearchResult {
            title,
            url,
            description: snippet,
            published: None,
        });
    }

    results
}

fn parse_args(request: &ToolRequest) -> Result<SearchArgs, String> {
    let Some(raw) = request.raw_arguments.as_deref() else {
        return request
            .target
            .as_deref()
            .filter(|query| !query.trim().is_empty())
            .map(|query| {
                let recency = infer_recency(query);
                SearchArgs {
                    query: query.to_string(),
                    count: default_count(),
                    recency_inferred: recency.is_some(),
                    recency,
                }
            })
            .ok_or_else(|| "web_search query is required".to_string());
    };
    let args: RawSearchArgs =
        serde_json::from_str(raw).map_err(|error| format!("invalid arguments: {error}"))?;
    if args.query.trim().is_empty() {
        return Err("web_search query is required".to_string());
    }
    let (recency, recency_inferred) =
        match args.fresh_days.map(Recency::LastDays).or(args.freshness) {
            Some(sent) => (Some(sent), false),
            None => {
                let inferred = infer_recency(&args.query);
                let recency_inferred = inferred.is_some();
                (inferred, recency_inferred)
            }
        };
    Ok(SearchArgs {
        query: args.query,
        count: args.count,
        recency,
        recency_inferred,
    })
}

fn default_count() -> usize {
    5
}

/// A positive number of days, sent as a number or a numeric string. Anything
/// else is dropped rather than failing the call; see [`fresh_days_from`].
fn deserialize_fresh_days<'de, D>(deserializer: D) -> Result<Option<u32>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Ok(Option::<Value>::deserialize(deserializer)?
        .as_ref()
        .and_then(fresh_days_from))
}

/// Whole days from a number or a numeric string: rounded, with any positive
/// value at least one day and at most [`MAX_FRESH_DAYS`]. Anything else is
/// `None`.
fn fresh_days_from(value: &Value) -> Option<u32> {
    let days = match value {
        Value::Number(number) => number.as_f64(),
        Value::String(text) => text.trim().parse::<f64>().ok(),
        _ => None,
    }?;
    if !days.is_finite() || days <= 0.0 {
        return None;
    }
    Some(days.round().clamp(1.0, f64::from(MAX_FRESH_DAYS)) as u32)
}

/// The arguments with `fresh_days` rewritten as the integer the schema asks
/// for, or removed when it can't be read as days. Runs before schema
/// validation, so a model that sends `7.0` or `"7"` gets its search instead of
/// a validation error. `None` when nothing changes.
pub(crate) fn normalize_raw_arguments(raw: &str) -> Option<String> {
    let mut value: Value = serde_json::from_str(raw).ok()?;
    let object = value.as_object_mut()?;
    let sent = object.get("fresh_days")?;
    let days = fresh_days_from(sent);
    let unchanged =
        matches!((days, sent.as_u64()), (Some(days), Some(sent)) if sent == u64::from(days));
    if unchanged {
        return None;
    }
    match days {
        Some(days) => {
            object.insert("fresh_days".to_string(), Value::from(days));
        }
        None => {
            object.remove("fresh_days");
        }
    }
    serde_json::to_string(&value).ok()
}

fn deserialize_legacy_freshness<'de, D>(deserializer: D) -> Result<Option<Recency>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Ok(match Option::<Value>::deserialize(deserializer)? {
        Some(Value::String(text)) => legacy_freshness(text.trim()),
        _ => None,
    })
}

fn legacy_freshness(value: &str) -> Option<Recency> {
    match value {
        "pd" => Some(Recency::LastDays(1)),
        "pw" => Some(Recency::LastDays(7)),
        "pm" => Some(Recency::LastDays(31)),
        "py" => Some(Recency::LastDays(MAX_FRESH_DAYS)),
        custom => {
            let (start, end) = custom.split_once("to")?;
            (is_iso_date(start) && is_iso_date(end)).then(|| Recency::Range {
                start: start.to_string(),
                end: end.to_string(),
            })
        }
    }
}

/// The recency a query implies by its wording, used when the model passes
/// none. When words for several windows appear, the shortest window wins.
fn infer_recency(query: &str) -> Option<Recency> {
    let lowered = query.to_ascii_lowercase();
    let tokens: Vec<&str> = lowered
        .split(|ch: char| !ch.is_ascii_alphanumeric())
        .collect();
    let has_word = |words: &[&str]| tokens.iter().any(|token| words.contains(token));
    let has_phrase = |phrases: &[&str]| phrases.iter().any(|phrase| query.contains(phrase));

    let days = if has_word(&["today"]) || has_phrase(&["今天"]) {
        1
    } else if has_phrase(&["本周", "这周"]) {
        7
