use std::collections::HashMap;
use std::io::Read;
use std::sync::{Arc, LazyLock, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use deepanvil_core::{
    cancel::CancelToken,
    provider_types::{ProviderError, ProviderRetry},
};
use reqwest::blocking::{
    Client as BlockingClient, RequestBuilder as BlockingRequestBuilder,
    Response as BlockingResponse,
};
use reqwest::{Client, RequestBuilder, Response};

const CONNECT_TIMEOUT_SECS: u64 = 30;
const REQUEST_TIMEOUT_SECS: u64 = 120;
const STREAMING_IDLE_READ_TIMEOUT_SECS: u64 = 300;
pub(crate) const CANCELLATION_POLL_INTERVAL: Duration = Duration::from_millis(10);

const TRANSIENT_ERROR_BODY_TIMEOUT: Duration = Duration::from_millis(250);
const ERROR_BODY_LIMIT: usize = 4 * 1024;
const REQUEST_ID_LIMIT: usize = 128;
const MAX_RETRIES: u32 = 3;
const INITIAL_BACKOFF_MS: u64 = 1000;
const MAX_BACKOFF_MS: u64 = 60_000;
const BACKOFF_FACTOR: f64 = 2.0;
const JITTER_FACTOR: f64 = 0.1;

/// Counts transport sends across HTTP, response-recovery and runtime retries.
/// Clone one budget for retries of the same logical call; independent child or
/// summary operations get their own budget and share only the quota cooldown.
#[derive(Clone, Debug)]
pub struct RetryBudget {
    state: Arc<Mutex<RetryBudgetState>>,
    max_attempts: u32,
    max_wait: Duration,
    deadline: Option<Instant>,
}

#[derive(Debug, Default)]
struct RetryBudgetState {
    attempts: u32,
    waited: Duration,
    reserved_wait: Duration,
    retry_quota_key: Option<[u8; 32]>,
}

impl Default for RetryBudget {
    fn default() -> Self {
        Self::new(5, Duration::from_secs(120), None)
    }
}

impl RetryBudget {
    pub fn new(max_attempts: u32, max_wait: Duration, deadline: Option<Instant>) -> Self {
        Self {
            state: Arc::new(Mutex::new(RetryBudgetState::default())),
            max_attempts,
            max_wait,
            deadline,
        }
    }

    pub fn attempts(&self) -> u32 {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .attempts
    }

    pub fn max_attempts(&self) -> u32 {
        self.max_attempts
    }

    fn retry_delay(&self, backoff: Duration) -> Duration {
        backoff.max(
            self.retry_quota_key()
                .map_or(Duration::ZERO, cooldown_remaining),
        )
    }

    fn retry_quota_key(&self) -> Option<[u8; 32]> {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .retry_quota_key
    }

    fn set_retry_quota_key(&self, key: [u8; 32]) {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .retry_quota_key = Some(key);
    }

    pub fn can_retry(&self) -> bool {
        self.attempts() < self.max_attempts && self.remaining_time().is_ok()
    }

    fn remaining_time(&self) -> Result<Option<Duration>, String> {
        match self.deadline {
            Some(deadline) => {
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    Err("provider retry deadline exceeded".into())
                } else {
                    Ok(Some(remaining))
                }
            }
            None => Ok(None),
        }
    }

    pub(crate) fn charge_send(&self) -> Result<(), String> {
        self.remaining_time()?;
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if state.attempts >= self.max_attempts {
            return Err("provider logical retry send budget exhausted".into());
        }
        state.attempts += 1;
        Ok(())
    }

    fn check_wait(&self, delay: Duration, state: &RetryBudgetState) -> Result<(), String> {
        if self
            .remaining_time()?
            .is_some_and(|remaining| delay >= remaining)
        {
            return Err("provider Retry-After/backoff exceeds retry deadline".into());
        }
        if delay
            > self
                .max_wait
                .saturating_sub(state.waited.saturating_add(state.reserved_wait))
        {
            return Err("provider logical retry wait budget exhausted".into());
        }
        Ok(())
    }

    fn reserve_wait(&self, delay: Duration) -> Result<WaitReservation<'_>, String> {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        self.check_wait(delay, &state)?;
        state.reserved_wait = state.reserved_wait.saturating_add(delay);
        Ok(WaitReservation {
            budget: self,
            started: Instant::now(),
            delay,
        })
    }

    fn record_wait(&self, started: Instant, reserved: Duration) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.reserved_wait = state.reserved_wait.saturating_sub(reserved);
        state.waited = state.waited.saturating_add(started.elapsed());
    }

    pub fn wait_blocking(&self, delay: Duration, cancel: &CancelToken) -> Result<(), String> {
        if cancel.is_cancelled() {
            return Err("request cancelled".into());
        }
        let reservation = self.reserve_wait(delay)?;
        reservation.sleep_blocking(cancel)
    }

    /// Reports a runtime recovery only after its combined wait has been scheduled.
    pub fn wait_before_retry(
        &self,
        backoff: Duration,
        cancel: &CancelToken,
        error: &ProviderError,
        on_wait: impl FnOnce(ProviderRetry) -> std::io::Result<()>,
    ) -> std::io::Result<bool> {
        if cancel.is_cancelled() {
            return Ok(false);
        }
        let delay = self.retry_delay(backoff);
        let Ok(reservation) = self.reserve_wait(delay) else {
            return Ok(false);
        };
        on_wait(ProviderRetry::new(
            self.attempts(),
            self.max_attempts(),
            delay,
            error,
        ))?;
        Ok(reservation.sleep_blocking(cancel).is_ok())
    }

    async fn wait_async(
        &self,
        delay: Duration,
        cancel: &CancelToken,
        on_wait: impl FnOnce(),
    ) -> Result<(), String> {
        if cancel.is_cancelled() {
            return Err("request cancelled".into());
        }
        let reservation = self.reserve_wait(delay)?;
        on_wait();
        let result = sleep_with_cancel(delay, cancel).await;
        drop(reservation);
        result?;
        self.remaining_time()?;
        Ok(())
    }
}

struct WaitReservation<'a> {
    budget: &'a RetryBudget,
    started: Instant,
    delay: Duration,
}
impl WaitReservation<'_> {
    fn sleep_blocking(self, cancel: &CancelToken) -> Result<(), String> {
        let until = Instant::now()
            .checked_add(self.delay)
            .ok_or("provider retry wait out of range")?;
        while Instant::now() < until {
            if cancel.is_cancelled() {
                return Err("request cancelled".into());
            }
            thread::sleep(
                until
                    .saturating_duration_since(Instant::now())
                    .min(CANCELLATION_POLL_INTERVAL),
            );
        }
        self.budget.remaining_time()?;
        Ok(())
    }
}
impl Drop for WaitReservation<'_> {
    fn drop(&mut self) {
        self.budget.record_wait(self.started, self.delay);
    }
}

// Only irreversible digests are retained. Neither URLs with query data nor
// plaintext authentication values are stored or logged by the quota gate.
#[derive(Default)]
struct Cooldown {
    until: Option<Instant>,
    next_admission: Option<Instant>,
    out_of_range: bool,
}
static COOLDOWNS: LazyLock<Mutex<HashMap<[u8; 32], Cooldown>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));
const COOLDOWN_ADMISSION_SPACING: Duration = Duration::from_millis(25);

fn quota_key(url: &reqwest::Url, headers: &reqwest::header::HeaderMap) -> [u8; 32] {
    use sha2::{Digest, Sha256};
    let mut hash = Sha256::new();
    hash.update(url.origin().ascii_serialization());
    hash.update(url.path().trim_end_matches('/'));
    for name in ["authorization", "x-api-key"] {
        hash.update([0]);
        if let Some(value) = headers.get(name) {
            hash.update(value.as_bytes());
        }
    }
    hash.finalize().into()
}

fn extend_cooldown(key: [u8; 32], headers: &reqwest::header::HeaderMap) -> Option<Duration> {
    let delay = retry_after_header(headers)?;
    let until = Instant::now().checked_add(delay);
    let mut cooldowns = COOLDOWNS.lock().unwrap_or_else(|e| e.into_inner());
    let entry = cooldowns.entry(key).or_default();
    match until {
        Some(until) => {
            entry.until = Some(entry.until.map_or(until, |previous| previous.max(until)))
        }
        None => entry.out_of_range = true,
    }
    Some(delay)
}

fn time_until_quota_admission(entry: &Cooldown, now: Instant) -> Duration {
    if entry.out_of_range {
        return Duration::MAX;
    }
    entry
        .until
        .unwrap_or(now)
        .max(entry.next_admission.unwrap_or(now))
        .saturating_duration_since(now)
}

fn cooldown_remaining(key: [u8; 32]) -> Duration {
    let cooldowns = COOLDOWNS.lock().unwrap_or_else(|e| e.into_inner());
    cooldowns.get(&key).map_or(Duration::ZERO, |entry| {
        time_until_quota_admission(entry, Instant::now())
    })
}

// Space admission after a cooldown. Callers recheck after each wait:
// another 429/503 can extend the shared deadline while a slot is pending.
fn cooldown_delay(key: [u8; 32], previous_key: Option<[u8; 32]>, backoff: Duration) -> Duration {
    let now = Instant::now();
    let mut cooldowns = COOLDOWNS.lock().unwrap_or_else(|e| e.into_inner());
    // Keep newly expired entries until admission has actually occurred. A
    // short quiet retention bounds the map without releasing queued waiters.
    cooldowns.retain(|_, entry| {
        entry.out_of_range
            || entry.until.is_some_and(|until| {
                until > now
                    || entry.next_admission.is_none()
                    || entry.next_admission.is_some_and(|next| {
                        now.saturating_duration_since(next) < Duration::from_secs(60)
                    })
            })
    });
    let peer_delay = previous_key
        .and_then(|previous| cooldowns.get(&previous))
        .map_or(Duration::ZERO, |entry| {
            time_until_quota_admission(entry, now)
        });
    let delay = peer_delay
        .max(backoff)
        .max(cooldowns.get(&key).map_or(Duration::ZERO, |entry| {
            time_until_quota_admission(entry, now)
        }));
    if delay.is_zero()
        && let Some(entry) = cooldowns.get_mut(&key)
    {
        // Allocate only an immediately usable admission under the mutex.
        entry.next_admission = now.checked_add(COOLDOWN_ADMISSION_SPACING);
    }
    delay
}

async fn admit_async(
    key: [u8; 32],
    budget: &RetryBudget,
    cancel: &CancelToken,
    previous_key: Option<[u8; 32]>,
    mut backoff: Duration,
    on_admission: &mut impl FnMut(Option<Duration>),
) -> Result<(), String> {
    loop {
        if cancel.is_cancelled() {
            return Err("request cancelled".into());
        }
        let delay = cooldown_delay(key, previous_key, backoff);
        if delay.is_zero() {
            if !cancel.is_cancelled() {
                on_admission(None);
            }
            return Ok(());
        }
        budget
            .wait_async(delay, cancel, || on_admission(Some(delay)))
            .await?;
        backoff = Duration::ZERO;
    }
}

fn admit_blocking(
    key: [u8; 32],
    previous_key: Option<[u8; 32]>,
    budget: &RetryBudget,
    cancel: &CancelToken,
) -> Result<(), String> {
    loop {
        if cancel.is_cancelled() {
            return Err("request cancelled".into());
        }
        let delay = cooldown_delay(key, previous_key, Duration::ZERO);
        if delay.is_zero() {
            return budget.charge_send();
        }
        budget.wait_blocking(delay, cancel)?;
    }
}

/// 429 (rate limit) and every server-side 5xx are transient. Providers and the CDNs in front
/// of them emit codes no allow-list can enumerate — Cloudflare alone uses 520-526 and 598 —
/// and a 5xx that is *not* transient simply fails the retry loop with the last response.
fn is_retryable_status(status: u16) -> bool {
    status == 429 || (500..=599).contains(&status)
}

#[derive(Clone, Debug)]
pub(crate) struct HttpFailure {
    pub(crate) status: reqwest::StatusCode,
    pub(crate) request_id: Option<String>,
    pub(crate) body: String,
    exhausted: bool,
}

impl HttpFailure {
    fn new(
        status: reqwest::StatusCode,
        headers: &reqwest::header::HeaderMap,
        credentials: &RequestCredentials,
    ) -> Self {
        let request_id = ["x-request-id", "request-id", "x-deepseek-request-id"]
            .into_iter()
            .find_map(|name| headers.get(name))
            .and_then(|value| value.to_str().ok())
            .filter(|id| !credentials.values().any(|value| id.contains(value)))
            .and_then(validated_request_id);
        Self {
            status,
            request_id,
            body: String::new(),
            exhausted: false,
        }
    }

    fn retry_refused(mut self, reason: String, cancel: &CancelToken) -> RequestFailure {
        if cancel.is_cancelled() {
            return "request cancelled".to_owned().into();
        }
        self.body = reason;
        RequestFailure::Http(self)
    }
}

struct RequestCredentials(Vec<reqwest::header::HeaderValue>);

impl RequestCredentials {
    fn from_headers(headers: &reqwest::header::HeaderMap) -> Self {
        Self(
            [
                "authorization",
                "proxy-authorization",
                "x-api-key",
                "api-key",
            ]
            .into_iter()
            .filter_map(|name| headers.get(name).cloned())
            .collect(),
        )
    }

    fn values(&self) -> impl Iterator<Item = &str> {
        self.0.iter().filter_map(|header| {
            let text = header.to_str().ok()?.trim();
            let value = match text.split_once([' ', '\t']) {
                Some((scheme, value))
                    if scheme.eq_ignore_ascii_case("bearer")
                        || scheme.eq_ignore_ascii_case("basic") =>
                {
                    value.trim()
                }
                _ => text,
            };
            (!value.is_empty()).then_some(value)
        })
    }
}

fn validated_request_id(id: &str) -> Option<String> {
    if id.is_empty()
        || id.len() > REQUEST_ID_LIMIT
        || !id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b':'))
    {
        return None;
    }
    let redacted = deepanvil_core::redaction::redact_sensitive_text(id);
    let lower = id.to_ascii_lowercase();
    let credential_shaped = [
        "ghp_",
        "gho_",
        "ghu_",
        "ghs_",
        "ghr_",
        "github_pat_",
        "xoxb-",
        "xoxp-",
    ]
    .iter()
    .any(|prefix| lower.starts_with(prefix))
        || (id.starts_with("eyJ") && id.matches('.').count() >= 2);
    (redacted == id && !credential_shaped).then_some(redacted)
}

#[derive(Clone, Debug)]
pub(crate) enum RequestFailure {
    Http(HttpFailure),
    Other(String),
}

impl From<String> for RequestFailure {
    fn from(message: String) -> Self {
        Self::Other(message)
    }
}

impl RequestFailure {
    pub(crate) fn status(&self) -> Option<u16> {
        match self {
            Self::Http(failure) => Some(failure.status.as_u16()),
            Self::Other(_) => None,
        }
    }
}

impl std::fmt::Display for RequestFailure {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Http(failure) if failure.exhausted => {
                write!(
                    formatter,
                    "max retries exceeded (last status: {})",
                    failure.status
                )
            }
            Self::Http(failure) => {
                write!(formatter, "request error ({})", failure.status)?;
                if !failure.body.is_empty() {
                    write!(formatter, ": {}", failure.body)?;
                }
                Ok(())
            }
            Self::Other(message) => formatter.write_str(message),
        }
    }
}

/// The blocking client, built on first use. A system that cannot build one
/// (no CA certificates) keeps the reason, which every caller gets.
static CLIENT: LazyLock<Result<BlockingClient, String>> = LazyLock::new(|| {
    deepanvil_mcp::http::blocking_client_builder()
        .retry(reqwest::retry::never())
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(Duration::from_secs(CONNECT_TIMEOUT_SECS))
        .timeout(Duration::from_secs(REQUEST_TIMEOUT_SECS))
        .build()
        .map_err(|error| {
            format!(
                "failed to build HTTP client: {}",
                deepanvil_mcp::http::build_error(&error)
            )
        })
});

pub(crate) fn streaming_client() -> Result<Client, String> {
    deepanvil_mcp::http::client_builder()
        .retry(reqwest::retry::never())
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(Duration::from_secs(CONNECT_TIMEOUT_SECS))
        .hickory_dns(true)
        .build()
        .map_err(|error| {
            format!(
                "failed to build streaming HTTP client: {}",
                deepanvil_mcp::http::build_error(&error)
            )
        })
}

pub(crate) fn streaming_idle_read_timeout() -> Duration {
    Duration::from_secs(STREAMING_IDLE_READ_TIMEOUT_SECS)
}

/// How long a streamed request waits for its response headers. The limit ends
/// when the headers arrive, so it never cuts the body that follows.
pub(crate) fn response_header_timeout() -> Duration {
    Duration::from_secs(REQUEST_TIMEOUT_SECS)
}

pub fn client() -> Result<&'static BlockingClient, String> {
    CLIENT.as_ref().map_err(Clone::clone)
}

pub fn execute_with_retry(
    build_request: impl Fn(&BlockingClient) -> BlockingRequestBuilder,
) -> Result<BlockingResponse, String> {
    execute_with_retry_budget(build_request, &RetryBudget::default(), &CancelToken::new())
}

pub fn execute_with_retry_budget(
    build_request: impl Fn(&BlockingClient) -> BlockingRequestBuilder,
    budget: &RetryBudget,
    cancel: &CancelToken,
) -> Result<BlockingResponse, String> {
    execute_with_retry_details(build_request, budget, cancel).map_err(|error| error.to_string())
}

pub(crate) fn execute_with_retry_details(
    build_request: impl Fn(&BlockingClient) -> BlockingRequestBuilder,
    budget: &RetryBudget,
    cancel: &CancelToken,
) -> Result<BlockingResponse, RequestFailure> {
    let client = client()?;
    let mut attempt: u32 = 0;
    let mut previous_failure: Option<HttpFailure> = None;
    let mut previous_key = None;
    loop {
        let request = build_request(client)
            .build()
            .map_err(|e| format!("request build failed: {e}"))?;
        let sends_before = budget.attempts();
        let previous = previous_failure.take();
        let HttpSend {
            response,
            key,
            credentials,
        } = send_built_blocking_request(client, request, cancel, budget, previous_key.take())
            .map_err(|reason| match previous {
                Some(failure) if budget.attempts() == sends_before => {
                    failure.retry_refused(reason, cancel)
                }
                _ => reason.into(),
            })?;
        match response {
            Ok(resp) => {
                let status = resp.status();
                if status.is_success() {
                    return Ok(resp);
                }
                let retryable = is_retryable_status(status.as_u16());
                let retry_after = retryable
                    .then(|| extend_cooldown(key, resp.headers()))
                    .flatten();
                let mut failure = HttpFailure::new(status, resp.headers(), &credentials);
                if !retryable || attempt >= MAX_RETRIES || !budget.can_retry() {
                    failure.exhausted = retryable;
                    let length = resp.content_length();
                    let mut body = Vec::new();
                    failure.body = match resp.take(ERROR_BODY_LIMIT as u64).read_to_end(&mut body) {
                        Err(error) if body.is_empty() => {
                            format!("response body read failed: {error}")
                        }
                        _ => error_body_text(
                            &body,
                            error_body_may_continue(length, body.len()),
                            &credentials,
                        ),
                    };
                    return Err(RequestFailure::Http(failure));
                }
                // The next admission enforces Retry-After for this and peer calls.
                if retry_after.is_none()
                    && let Err(reason) = budget.wait_blocking(compute_backoff(attempt), cancel)
                {
                    return Err(failure.retry_refused(reason, cancel));
                }
                previous_failure = Some(failure);
                previous_key = Some(key);
            }
            Err(err) => {
                if attempt >= MAX_RETRIES || !budget.can_retry() || !is_retryable_error(&err) {
                    return Err(
                        format!("request failed after {} attempts: {err}", attempt + 1).into(),
                    );
                }
                budget.wait_blocking(compute_backoff(attempt), cancel)?;
            }
        }
        attempt += 1;
    }
}

pub async fn execute_streaming_with_retry(
    client: &Client,
    build_request: impl Fn(&Client) -> RequestBuilder,
    cancel: &CancelToken,
) -> Result<Response, String> {
    execute_streaming_with_retry_budget(client, build_request, cancel, &RetryBudget::default())
        .await
}

pub async fn execute_streaming_with_retry_budget(
    client: &Client,
    build_request: impl Fn(&Client) -> RequestBuilder,
    cancel: &CancelToken,
    budget: &RetryBudget,
) -> Result<Response, String> {
    execute_streaming_with_retry_details(
        client,
        build_request,
        cancel,
        budget,
        None,
        response_header_timeout(),
        |_| {},
    )
    .await
    .map_err(|error| error.to_string())
}

pub(crate) async fn execute_streaming_with_retry_details(
    client: &Client,
    build_request: impl Fn(&Client) -> RequestBuilder,
    cancel: &CancelToken,
    budget: &RetryBudget,
    recovery: Option<deepanvil_core::provider_types::ProviderError>,
    header_timeout: Duration,
    mut on_retry: impl FnMut(Option<ProviderRetry>),
) -> Result<Response, RequestFailure> {
    let mut attempt: u32 = 0;
    let mut previous_failure: Option<RequestFailure> = None;
    let mut pending_report = recovery;
    let mut backoff = Duration::ZERO;
    loop {
        let request = build_request(client)
            .build()
            .map_err(|e| format!("request build failed: {e}"))?;
        let sends_before = budget.attempts();
        let mut reported_wait = false;
        let send = send_built_streaming_request(
            client,
            request,
            cancel,
            budget,
            backoff,
            header_timeout,
            |wait| {
                let Some(error) = pending_report.as_ref() else {
                    return;
                };
                if wait.is_some() || !reported_wait {
                    on_retry(Some(ProviderRetry::new(
                        sends_before,
                        budget.max_attempts(),
                        wait.unwrap_or_default(),
                        error,
                    )));
                    reported_wait = true;
                }
                if wait.is_none() && !cancel.is_cancelled() {
                    on_retry(None);
                }
            },
        )
        .await;
        let HttpSend {
            response,
            key,
            credentials,
        } = match send {
            Ok(sent) => sent,
            Err(message) if !cancel.is_cancelled() && budget.attempts() == sends_before => {
                return Err(previous_failure.unwrap_or_else(|| message.into()));
            }
            Err(message) => return Err(message.into()),
        };
        let (failure, retry_after) = match response {
            Ok(resp) => {
                let status = resp.status();
                if status.is_success() {
                    return Ok(resp);
                }
                if !is_retryable_status(status.as_u16()) {
                    return Err(streaming_http_failure(resp, cancel, false, &credentials).await);
                }
                let retry_after = extend_cooldown(key, resp.headers());
                let failure = streaming_http_failure(resp, cancel, true, &credentials).await;
                if attempt >= MAX_RETRIES || !budget.can_retry() {
                    return Err(failure);
                }
                (failure, retry_after)
            }
            Err(err) => {
                let failure = RequestFailure::Other(format!(
                    "request failed after {} attempts: {err}",
                    budget.attempts()
                ));
                if attempt >= MAX_RETRIES || !budget.can_retry() || !err.is_retryable() {
                    return Err(failure);
                }
                (failure, None)
            }
        };
        if cancel.is_cancelled() {
            return Err("request cancelled".to_string().into());
        }
        backoff = retry_after.map_or_else(|| compute_backoff(attempt), |_| Duration::ZERO);
        pending_report = Some(crate::deepseek_http::provider_request_error(
            failure.clone(),
        ));
        previous_failure = Some(failure);
        attempt += 1;
    }
}

#[cfg(test)]
pub(crate) async fn execute_streaming_once(
    request: RequestBuilder,
    cancel: &CancelToken,
) -> Result<Response, String> {
    execute_streaming_once_with_budget(
        request,
        cancel,
        &RetryBudget::new(
            1,
            Duration::from_secs(120),
            Some(Instant::now() + Duration::from_secs(REQUEST_TIMEOUT_SECS)),
        ),
    )
    .await
    .map_err(|error| error.to_string())
}

pub(crate) async fn execute_streaming_once_with_budget(
    request: RequestBuilder,
    cancel: &CancelToken,
    budget: &RetryBudget,
) -> Result<Response, RequestFailure> {
    let (client, request) = request
        .timeout(Duration::from_secs(REQUEST_TIMEOUT_SECS))
        .build_split();
    let request = request.map_err(|e| format!("request build failed: {e}"))?;
    let HttpSend {
        response,
        key,
        credentials,
    } = send_built_streaming_request(
        &client,
        request,
