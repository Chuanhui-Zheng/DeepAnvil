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
        cancel,
        budget,
        Duration::ZERO,
        response_header_timeout(),
        |_| {},
    )
    .await?;
    let response = response.map_err(|error| format!("request failed after 1 attempt: {error}"))?;
    let status = response.status();
    if is_retryable_status(status.as_u16()) {
        extend_cooldown(key, response.headers());
    }
    if !status.is_success() {
        if deepanvil_core::brand::env_var_os("SUMMARY_DEBUG").is_some() {
            eprintln!(
                "deepanvil.remote_summary_http_failure status={}",
                status.as_u16()
            );
        }
        return Err(streaming_http_failure(response, cancel, false, &credentials).await);
    }
    Ok(response)
}

async fn streaming_http_failure(
    response: Response,
    cancel: &CancelToken,
    exhausted: bool,
    credentials: &RequestCredentials,
) -> RequestFailure {
    let mut failure = HttpFailure::new(response.status(), response.headers(), credentials);
    failure.exhausted = exhausted;
    let timeout = if is_retryable_status(failure.status.as_u16()) {
        TRANSIENT_ERROR_BODY_TIMEOUT
    } else {
        streaming_idle_read_timeout()
    };
    failure.body = match error_response_text(response, cancel, timeout, credentials).await {
        Ok(body) => body,
        Err(message) if cancel.is_cancelled() => return RequestFailure::Other(message),
        Err(message) => message,
    };
    RequestFailure::Http(failure)
}

async fn error_response_text(
    mut response: Response,
    cancel: &CancelToken,
    timeout: Duration,
    credentials: &RequestCredentials,
) -> Result<String, String> {
    let length = response.content_length();
    let mut body = Vec::new();
    let mut cut_chunk = false;
    let read = async {
        while body.len() < ERROR_BODY_LIMIT
            && let Some(chunk) = response.chunk().await?
        {
            let remaining = ERROR_BODY_LIMIT - body.len();
            cut_chunk = chunk.len() > remaining;
            body.extend_from_slice(&chunk[..chunk.len().min(remaining)]);
        }
        Ok::<_, reqwest::Error>(())
    };
    tokio::select! {
        biased;
        _ = wait_for_cancel(cancel) => return Err("request cancelled".into()),
        result = tokio::time::timeout(timeout, read) => match result {
            Ok(Ok(())) => {}
            Ok(Err(error)) if body.is_empty() => return Err(format!("response body read failed: {error}")),
            Err(_) if body.is_empty() && timeout != TRANSIENT_ERROR_BODY_TIMEOUT => {
                return Err(format!("response body idle read timed out after {timeout:?}"));
            }
            _ => cut_chunk = true,
        }
    }
    Ok(error_body_text(
        &body,
        cut_chunk || error_body_may_continue(length, body.len()),
        credentials,
    ))
}

fn error_body_may_continue(length: Option<u64>, read: usize) -> bool {
    length.map_or(read == ERROR_BODY_LIMIT, |length| length > read as u64)
}

fn error_body_text(body: &[u8], truncated: bool, credentials: &RequestCredentials) -> String {
    let body = String::from_utf8_lossy(body);
    let mut text = deepanvil_core::redaction::redact_sensitive_text(&body);
    for value in credentials.values() {
        if text.contains(value) {
            text = text.replace(value, "<redacted>");
        }
    }
    let bounded = text.floor_char_boundary(ERROR_BODY_LIMIT);
    if truncated || bounded < text.len() {
        text.truncate(bounded);
        text.push_str("… [truncated]");
    }
    text
}

// Redirects are explicit so every transport hop uses the same admission gate
// and actual-send budget. The returned key belongs to the final destination,
// including its remaining credentials, so Retry-After cools the correct quota.
fn redirect_target(
    status: reqwest::StatusCode,
    headers: &reqwest::header::HeaderMap,
    previous: &reqwest::Url,
) -> Result<Option<reqwest::Url>, String> {
    if !status.is_redirection() {
        return Ok(None);
    }
    if !matches!(status.as_u16(), 301 | 302 | 303 | 307 | 308) {
        return Err("unsupported provider redirect status".into());
    }
    let location = headers
        .get(reqwest::header::LOCATION)
        .and_then(|value| value.to_str().ok())
        .ok_or("provider redirect missing valid Location")?;
    let next = previous
        .join(location)
        .map_err(|_| "provider redirect has invalid Location")?;
    if !matches!(next.scheme(), "http" | "https")
        || !next.username().is_empty()
        || next.password().is_some()
    {
        return Err("provider redirect has unsupported target".into());
    }
    if previous.scheme() == "https" && next.scheme() == "http" {
        return Err("provider redirect would downgrade HTTPS to plaintext".into());
    }
    Ok(Some(next))
}

fn prepare_redirect(
    status: reqwest::StatusCode,
    next: &reqwest::Url,
    previous: &reqwest::Url,
    method: &mut reqwest::Method,
    headers: &mut reqwest::header::HeaderMap,
) -> bool {
    let drop_body = status.as_u16() == 303
        || (matches!(status.as_u16(), 301 | 302) && *method == reqwest::Method::POST);
    if drop_body {
        if *method != reqwest::Method::HEAD {
            *method = reqwest::Method::GET;
        }
        for name in [
            "content-type",
            "content-length",
            "content-encoding",
            "transfer-encoding",
        ] {
            headers.remove(name);
        }
    }
    headers.remove(reqwest::header::HOST);
    if next.origin() != previous.origin() {
        let sensitive: Vec<_> = headers
            .iter()
            .filter(|(_, value)| value.is_sensitive())
            .map(|(name, _)| name.clone())
            .collect();
        for name in sensitive {
            headers.remove(name);
        }
        for name in [
            "authorization",
            "cookie",
            "cookie2",
            "proxy-authorization",
            "www-authenticate",
            "x-api-key",
            "api-key",
            "referer",
        ] {
            headers.remove(name);
        }
    }
    drop_body
}

fn request_retry_budget(
    budget: &RetryBudget,
    timeout: Option<Duration>,
) -> Result<RetryBudget, String> {
    let mut scoped = budget.clone();
    if let Some(timeout) = timeout {
        let deadline = Instant::now()
            .checked_add(timeout)
            .ok_or("provider request timeout out of range")?;
        scoped.deadline = Some(
            scoped
                .deadline
                .map_or(deadline, |existing| existing.min(deadline)),
        );
    }
    Ok(scoped)
}

struct HttpSend<T, E = reqwest::Error> {
    response: Result<T, E>,
    key: [u8; 32],
    credentials: RequestCredentials,
}

/// Why a streaming send brought back no response.
#[derive(Debug)]
enum StreamingSendError {
    Transport(reqwest::Error),
    /// The server took the request but sent no response headers within this
    /// limit.
    NoHeaders(Duration),
}

impl StreamingSendError {
    fn is_retryable(&self) -> bool {
        match self {
            Self::Transport(error) => is_retryable_error(error),
            Self::NoHeaders(_) => true,
        }
    }
}

impl std::fmt::Display for StreamingSendError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Transport(error) => write!(formatter, "{error}"),
            // `classify_deepseek_error` files a "timed out" message as a
            // timeout, which the runtime retries.
            Self::NoHeaders(limit) => write!(
                formatter,
                "timed out: the server sent no response headers within {limit:?}"
            ),
        }
    }
}

fn send_built_blocking_request(
    client: &BlockingClient,
    mut request: reqwest::blocking::Request,
    cancel: &CancelToken,
    budget: &RetryBudget,
    mut previous_key: Option<[u8; 32]>,
) -> Result<HttpSend<BlockingResponse>, String> {
    let scoped = request_retry_budget(
        budget,
        Some(
            request
                .timeout()
                .copied()
                .unwrap_or(Duration::from_secs(REQUEST_TIMEOUT_SECS)),
        ),
    )?;
    let budget = &scoped;
    loop {
        let key = quota_key(request.url(), request.headers());
        admit_blocking(key, previous_key.take(), budget, cancel)?;
        *request.timeout_mut() = budget.remaining_time()?;
        let replay = request.try_clone();
        let credentials = RequestCredentials::from_headers(request.headers());
        match client.execute(request) {
            Ok(response) => {
                let Some(next) =
                    redirect_target(response.status(), response.headers(), response.url())?
                else {
                    return Ok(HttpSend {
                        response: Ok(response),
                        key,
                        credentials,
                    });
                };
                let mut follow = replay.ok_or("provider redirect body cannot be replayed")?;
                let mut method = follow.method().clone();
                let previous = follow.url().clone();
                if prepare_redirect(
                    response.status(),
                    &next,
                    &previous,
                    &mut method,
                    follow.headers_mut(),
                ) {
                    *follow.body_mut() = None;
                }
                *follow.method_mut() = method;
                *follow.url_mut() = next;
                request = follow;
            }
            Err(error) => {
                return Ok(HttpSend {
                    response: Err(error),
                    key,
                    credentials,
                });
            }
        }
    }
}

async fn send_built_streaming_request(
    client: &Client,
    mut request: reqwest::Request,
    cancel: &CancelToken,
    budget: &RetryBudget,
    backoff: Duration,
    header_timeout: Duration,
    mut on_admission: impl FnMut(Option<Duration>),
) -> Result<HttpSend<Response, StreamingSendError>, String> {
    let scoped = request_retry_budget(budget, request.timeout().copied())?;
    let budget = &scoped;
    let mut initial_hop = true;
    loop {
        let key = quota_key(request.url(), request.headers());
        let previous_key = initial_hop.then(|| budget.retry_quota_key()).flatten();
        let hop_backoff = if initial_hop { backoff } else { Duration::ZERO };
        admit_async(
            key,
            budget,
            cancel,
            previous_key,
            hop_backoff,
            &mut |wait| {
                if initial_hop {
                    on_admission(wait);
                }
            },
        )
        .await?;
        budget.set_retry_quota_key(key);
        initial_hop = false;
        *request.timeout_mut() = budget.remaining_time()?;
        let replay = request.try_clone();
        let credentials = RequestCredentials::from_headers(request.headers());
        let result = tokio::select! {
            biased;
            _ = wait_for_cancel(cancel) => return Err("request cancelled".into()),
            result = async {
                budget.charge_send()?;
                // This bounds only the wait for the response headers; the body
                // has its own idle read limit. A shorter deadline from the
                // budget still applies through the request's own timeout.
                let headers = tokio::time::timeout(header_timeout, client.execute(request));
                Ok::<_, String>(match headers.await {
                    Ok(response) => response.map_err(StreamingSendError::Transport),
                    Err(_) => Err(StreamingSendError::NoHeaders(header_timeout)),
                })
            } => result?,
        };
        match result {
            Ok(response) => {
                let Some(next) =
                    redirect_target(response.status(), response.headers(), response.url())?
                else {
                    return Ok(HttpSend {
                        response: Ok(response),
                        key,
                        credentials,
                    });
                };
                let mut follow = replay.ok_or("provider redirect body cannot be replayed")?;
                let mut method = follow.method().clone();
                let previous = follow.url().clone();
                if prepare_redirect(
                    response.status(),
                    &next,
                    &previous,
                    &mut method,
                    follow.headers_mut(),
                ) {
                    *follow.body_mut() = None;
                }
                *follow.method_mut() = method;
                *follow.url_mut() = next;
                request = follow;
            }
            Err(error) => {
                return Ok(HttpSend {
                    response: Err(error),
                    key,
                    credentials,
                });
            }
        }
    }
}

async fn sleep_with_cancel(delay: Duration, cancel: &CancelToken) -> Result<(), String> {
    tokio::select! {
        biased;
        _ = wait_for_cancel(cancel) => Err("request cancelled".to_string()),
        _ = tokio::time::sleep(delay) => Ok(()),
    }
}

pub(crate) async fn wait_for_cancel(cancel: &CancelToken) {
    while !cancel.is_cancelled() {
        tokio::time::sleep(CANCELLATION_POLL_INTERVAL).await;
    }
}

fn compute_backoff(attempt: u32) -> Duration {
    let base_ms = INITIAL_BACKOFF_MS as f64 * BACKOFF_FACTOR.powi(attempt as i32);
    let capped_ms = base_ms.min(MAX_BACKOFF_MS as f64);
    Duration::from_millis((capped_ms * jitter_multiplier(JITTER_FACTOR)) as u64)
}

fn retry_after_header(headers: &reqwest::header::HeaderMap) -> Option<Duration> {
    let value = headers.get("retry-after")?.to_str().ok()?.trim();
    if let Ok(seconds) = value.parse::<u64>() {
        return Some(Duration::from_secs(seconds));
    }
    let now = chrono::Utc::now();
    let date = chrono::DateTime::parse_from_rfc2822(value)
        .ok()
        .map(|date| date.with_timezone(&chrono::Utc))
        .or_else(|| parse_rfc850_http_date(value, now))
        .or_else(|| {
            chrono::NaiveDateTime::parse_from_str(value, "%a %b %e %H:%M:%S %Y")
                .ok()
                .map(|date| date.and_utc())
        })?;
    Some((date - now).to_std().unwrap_or(Duration::ZERO))
}

fn parse_rfc850_http_date(
    value: &str,
    now: chrono::DateTime<chrono::Utc>,
) -> Option<chrono::DateTime<chrono::Utc>> {
    use chrono::Datelike;
    use chrono::format::{Parsed, StrftimeItems, parse};

    let mut parsed = Parsed::new();
    parse(
        &mut parsed,
        value,
        StrftimeItems::new("%A, %d-%b-%y %H:%M:%S GMT"),
    )
    .ok()?;
    // HTTP's two-digit year has a sliding 50-year future window. Resolve
    // the century before validating the weekday; chrono's fixed %y pivot
    // would otherwise interpret a valid 2071 date as 1971.
    let cutoff = now.checked_add_months(chrono::Months::new(600))?;
    let mut year = cutoff.year().div_euclid(100) * 100 + parsed.year_mod_100()?;
    if year > cutoff.year()
        || (year == cutoff.year()
            && (parsed.month()?, parsed.day()?, parsed.to_naive_time().ok()?)
                > (cutoff.month(), cutoff.day(), cutoff.time()))
    {
        year -= 100;
    }
    parsed.set_year(i64::from(year)).ok()?;
    parsed
        .to_naive_datetime_with_offset(0)
        .ok()
        .map(|date| date.and_utc())
}

fn is_retryable_error(err: &reqwest::Error) -> bool {
    err.is_timeout() || err.is_connect() || err.is_request()
}

/// A multiplier that spreads a retry wait by up to `spread` either way, from
/// `1 - spread` to just under `1 + spread`. The runtime's retry policy
/// (`provider_retry.rs` in `deepanvil-runtime`) uses it too, so both retry layers
/// spread their waits alike.
pub fn jitter_multiplier(spread: f64) -> f64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .subsec_nanos();
    spread_multiplier(jitter_from_subsec_nanos(nanos), spread)
}

/// The nanoseconds within a second, mapped onto [0, 1). They stay below one
/// billion, so dividing by anything larger, such as `u32::MAX`, would leave
/// the top of the range unused and the waits only ever shortened.
fn jitter_from_subsec_nanos(nanos: u32) -> f64 {
    f64::from(nanos) / 1_000_000_000.0
}

/// `1 - spread` for a value of 0, `1` for 0.5, and up to just under
/// `1 + spread` as the value nears 1.
fn spread_multiplier(value: f64, spread: f64) -> f64 {
    1.0 + (value * 2.0 - 1.0) * spread
}

#[cfg(test)]
mod tests {
    use super::*;
    use deepanvil_core::provider_types::ProviderErrorKind;
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, mpsc};
    use std::time::Instant;

    fn retry_response_server(responses: Vec<String>) -> (String, thread::JoinHandle<usize>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let server = thread::spawn(move || {
            use std::io::BufRead;
            let deadline = Instant::now() + Duration::from_secs(4);
            let mut sent = 0;
            for response in responses {
                let mut stream = loop {
                    match listener.accept() {
                        Ok((stream, _)) => break stream,
                        Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                            if Instant::now() >= deadline {
                                return sent;
                            }
                            thread::sleep(Duration::from_millis(2));
                        }
                        Err(error) => panic!("accept: {error}"),
                    }
                };
                stream.set_nonblocking(false).unwrap();
                stream
                    .set_read_timeout(Some(Duration::from_secs(1)))
                    .unwrap();
                let mut reader = std::io::BufReader::new(&mut stream);
                assert!(reader.by_ref().lines().any(|line| line.unwrap().is_empty()));
                stream.write_all(response.as_bytes()).unwrap();
                sent += 1;
            }
            sent
        });
        (url, server)
    }

    fn retry_response(retry_after: u32) -> String {
        format!(
            "HTTP/1.1 429 Too Many Requests\r\nRetry-After: {retry_after}\r\nX-Request-Id: retry-429\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
        )
    }

    #[tokio::test]
    async fn retry_cancelled_by_immediate_report_is_not_charged() {
        let (url, server) = retry_response_server(vec![retry_response(0)]);
        let client = streaming_client().unwrap();
        let cancel = CancelToken::new();
        let budget = RetryBudget::default();
        let result = execute_streaming_with_retry_details(
            &client,
            |c| c.get(&url),
            &cancel,
            &budget,
            None,
            response_header_timeout(),
            |retry| {
                assert_eq!(retry.unwrap().delay_ms, 0);
                cancel.cancel();
            },
        )
        .await;
        assert_eq!(server.join().unwrap(), 1);
        assert_eq!(result.unwrap_err().to_string(), "request cancelled");
        assert_eq!(budget.attempts(), 1);
    }

    #[tokio::test]
    async fn retry_reports_each_wait_when_a_peer_extends_the_cooldown() {
        let (url, server) = retry_response_server(vec![
            retry_response(1),
            "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".into(),
        ]);
        let client = streaming_client().unwrap();
        let request = client.get(&url).build().unwrap();
        let key = quota_key(request.url(), request.headers());
        let budget = RetryBudget::default();
        let mut reports = Vec::new();
        let result = execute_streaming_with_retry_details(
            &client,
            |c| c.get(&url),
            &CancelToken::new(),
            &budget,
            None,
            response_header_timeout(),
            |report| {
                if reports.is_empty() {
                    let mut headers = reqwest::header::HeaderMap::new();
                    headers.insert("retry-after", "2".parse().unwrap());
                    extend_cooldown(key, &headers);
                }
                reports.push(report);
            },
        )
        .await;
        assert_eq!(server.join().unwrap(), 2);
        assert!(result.unwrap().status().is_success());
        let [Some(initial), Some(extended), None] = reports.as_slice() else {
            panic!("expected two waits and one clear, got {reports:?}");
        };
        assert_eq!(initial.attempt, 1);
        assert_eq!(extended.attempt, 1);
        assert!(initial.delay_ms > 0 && extended.delay_ms > 0);
    }

    #[tokio::test]
    async fn retry_does_not_wait_for_a_stalled_error_body() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let (close, keep_open) = mpsc::channel();
        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(2)))
                .unwrap();
            let mut request = Vec::new();
            while !request.windows(4).any(|window| window == b"\r\n\r\n") {
                let mut buffer = [0; 1024];
                let n = stream.read(&mut buffer).unwrap();
                assert!(n > 0);
                request.extend_from_slice(&buffer[..n]);
            }
            stream.write_all(b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 100\r\nX-Request-Id: stalled-body\r\n\r\nbusy").unwrap();
            let _ = keep_open.recv_timeout(Duration::from_secs(3));
        });
        let client = streaming_client().unwrap();
        let cancel = CancelToken::new();
        let budget = RetryBudget::default();
        let mut reported = None;
        let result = tokio::time::timeout(
            Duration::from_secs(2),
            execute_streaming_with_retry_details(
                &client,
                |c| c.get(&url),
                &cancel,
                &budget,
                None,
                response_header_timeout(),
                |retry| {
                    if let Some(retry) = retry {
                        reported = Some(retry);
                        cancel.cancel();
                    }
                },
            ),
        )
        .await;
        close.send(()).unwrap();
        server.join().unwrap();
        assert_eq!(
            result.unwrap().unwrap_err().to_string(),
            "request cancelled"
        );
        assert!(
            reported
                .unwrap()
                .reason
                .contains("(HTTP 503, request id stalled-body)")
        );
        assert_eq!(budget.attempts(), 1);
    }

    #[test]
    fn redirect_review_rejects_https_downgrades_and_preserves_secure_targets() {
        let secure = reqwest::Url::parse("https://provider.invalid/start").unwrap();
        for status in [301, 302, 303, 307, 308] {
            let mut headers = reqwest::header::HeaderMap::new();
            headers.insert(
                reqwest::header::LOCATION,
                "http://provider.invalid/next".parse().unwrap(),
            );
            let result = redirect_target(
                reqwest::StatusCode::from_u16(status).unwrap(),
                &headers,
                &secure,
            );
            assert!(
                result.is_err(),
                "HTTPS request must reject a plaintext redirect"
            );
            headers.insert(
                reqwest::header::LOCATION,
                "https://destination.invalid/next".parse().unwrap(),
            );
            assert!(
                redirect_target(
                    reqwest::StatusCode::from_u16(status).unwrap(),
                    &headers,
                    &secure
                )
                .unwrap()
                .is_some()
            );
        }
        let local = reqwest::Url::parse("http://127.0.0.1/start").unwrap();
        let mut headers = reqwest::header::HeaderMap::new();
        headers.insert(reqwest::header::LOCATION, "/next".parse().unwrap());
        assert!(
            redirect_target(reqwest::StatusCode::TEMPORARY_REDIRECT, &headers, &local)
                .unwrap()
                .is_some()
        );
    }

    fn redirect_server(
        status: u16,
        location: &str,
        max_requests: usize,
    ) -> (String, thread::JoinHandle<Vec<String>>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let url = format!("http://{}/start", listener.local_addr().unwrap());
        let location = location.to_string();
        let server = thread::spawn(move || {
            let deadline = Instant::now() + Duration::from_secs(3);
            let mut requests = Vec::new();
            while requests.len() < max_requests && Instant::now() < deadline {
                let (mut stream, _) = match listener.accept() {
                    Ok(value) => value,
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(5));
                        continue;
                    }
                    Err(error) => panic!("{error}"),
                };
                stream.set_nonblocking(false).unwrap();
                stream
                    .set_read_timeout(Some(Duration::from_secs(1)))
                    .unwrap();
                let mut bytes = Vec::new();
                loop {
                    let mut chunk = [0; 4096];
                    let count = stream.read(&mut chunk).unwrap();
                    if count == 0 {
                        break;
                    }
                    bytes.extend_from_slice(&chunk[..count]);
                    let Some(end) = bytes.windows(4).position(|w| w == b"\r\n\r\n") else {
                        continue;
                    };
                    let headers = String::from_utf8_lossy(&bytes[..end]).to_ascii_lowercase();
                    let size = headers
                        .lines()
                        .find_map(|line| {
                            line.strip_prefix("content-length:")
                                .and_then(|v| v.trim().parse::<usize>().ok())
                        })
                        .unwrap_or(0);
                    if bytes.len() >= end + 4 + size {
                        break;
                    }
                }
                let request = String::from_utf8(bytes).unwrap();
                let final_hop =
                    request.starts_with("POST /final ") || request.starts_with("GET /final ");
                requests.push(request);
                if final_hop {
                    stream
                        .write_all(
                            b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok",
                        )
                        .unwrap();
                } else {
                    write!(stream, "HTTP/1.1 {status} Redirect\r\nLocation: {location}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").unwrap();
                }
            }
            requests
        });
        (url, server)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn redirect_review_cross_origin_drops_credentials() {
        let (destination, target) = redirect_server(307, "/final", 1);
        let final_url = destination.replace("/start", "/final");
        let (url, source) = redirect_server(307, &final_url, 1);
        let client = streaming_client().unwrap();
        let budget = RetryBudget::new(5, Duration::from_secs(1), None);
        let response = execute_streaming_with_retry_budget(
            &client,
            |c| {
                c.post(&url)
                    .bearer_auth("secret")
                    .header("cookie", "secret-cookie")
                    .header("x-api-key", "secret-key")
                    .body("payload")
            },
            &CancelToken::new(),
            &budget,
        )
        .await
        .unwrap();
        assert_eq!(response.text().await.unwrap(), "ok");
        source.join().unwrap();
        let requests = target.join().unwrap();
        let request = requests[0].to_ascii_lowercase();
        assert!(!request.contains("secret"), "{request}");
        assert_eq!(budget.attempts(), 2);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn redirect_review_summary_once_follows_redirect_with_shared_budget() {
        let (url, server) = redirect_server(307, "/final", 2);
        let client = streaming_client().unwrap();
        let budget = RetryBudget::new(2, Duration::from_secs(1), None);
        let response = execute_streaming_once_with_budget(
            client.post(&url).body("payload"),
            &CancelToken::new(),
            &budget,
        )
        .await
        .unwrap();
        assert_eq!(response.text().await.unwrap(), "ok");
        assert_eq!(budget.attempts(), 2);
        assert!(server.join().unwrap()[1].ends_with("payload"));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn redirect_review_malformed_and_non_http_locations_fail_without_extra_send() {
        let client = streaming_client().unwrap();
