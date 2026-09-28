use std::collections::HashMap;
use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, TcpListener as StdTcpListener};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

use hickory_resolver::TokioResolver;
use hickory_resolver::config::{LookupIpStrategy, ResolverConfig, ResolverOpts};
use hickory_resolver::net::runtime::TokioRuntimeProvider;
use deepanvil_core::config::PermissionProfileNetworkAccess;
use tokio::io::{
    AsyncBufRead, AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader,
};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{OnceCell, Semaphore, oneshot};
use tokio::task::JoinSet;
use tokio::time::timeout;

const MAX_PROXY_CONNECTIONS: usize = 32;
const MAX_PROXY_REQUEST_LINE_BYTES: usize = 8 * 1024;
const MAX_PROXY_HEADER_LINE_BYTES: usize = 16 * 1024;
const MAX_PROXY_HEADER_BYTES: usize = 64 * 1024;
const MAX_PROXY_HEADERS: usize = 100;
const MAX_NETWORK_BLOCK_REPORTS: usize = 8;
const DNS_LOOKUP_TIMEOUT: Duration = Duration::from_secs(5);
const DNS_CONFIG_TIMEOUT: Duration = Duration::from_secs(5);
const UPSTREAM_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const PROXY_IO_IDLE_TIMEOUT: Duration = Duration::from_secs(10);
const OVERLOAD_RESPONSE_TIMEOUT: Duration = Duration::from_millis(250);
const PROXY_STARTUP_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RuntimeNetworkPolicy {
    domains: HashMap<String, PermissionProfileNetworkAccess>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum RuntimeNetworkBlockReason {
    Allowlist,
    Denylist,
    NotAllowedLocal,
    Policy,
}

impl RuntimeNetworkBlockReason {
    fn proxy_error(self) -> &'static str {
        match self {
            Self::Allowlist => "blocked-by-allowlist",
            Self::Denylist => "blocked-by-denylist",
            Self::NotAllowedLocal => "blocked-by-policy",
            Self::Policy => "blocked-by-policy",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum RuntimeNetworkDecision {
    Allow,
    Block(RuntimeNetworkBlockReason),
}

impl RuntimeNetworkPolicy {
    pub fn new(domains: HashMap<String, PermissionProfileNetworkAccess>) -> Self {
        let domains = domains
            .into_iter()
            .map(|(domain, access)| (normalize_host(&domain), access))
            .collect();
        Self { domains }
    }

    pub fn is_empty(&self) -> bool {
        self.domains.is_empty()
    }

    fn access_for_host(&self, host: &str) -> Option<PermissionProfileNetworkAccess> {
        let host = normalize_host(host);
        self.domains.get(&host).copied().or_else(|| {
            self.domains.iter().find_map(|(pattern, access)| {
                domain_pattern_matches(pattern, &host).then_some(*access)
            })
        })
    }

    #[cfg(test)]
    fn allows_host(&self, host: &str) -> bool {
        matches!(self.decision_for_host(host), RuntimeNetworkDecision::Allow)
    }

    fn decision_for_host(&self, host: &str) -> RuntimeNetworkDecision {
        let normalized_host = normalize_host(host);
        match self.access_for_host(host) {
            Some(PermissionProfileNetworkAccess::Deny) => {
                RuntimeNetworkDecision::Block(RuntimeNetworkBlockReason::Denylist)
            }
            Some(PermissionProfileNetworkAccess::Allow) => RuntimeNetworkDecision::Allow,
            None if is_local_or_private_host_literal(&normalized_host) => {
                RuntimeNetworkDecision::Block(RuntimeNetworkBlockReason::NotAllowedLocal)
            }
            None if self
                .domains
                .values()
                .any(|access| matches!(access, PermissionProfileNetworkAccess::Allow)) =>
            {
                RuntimeNetworkDecision::Block(RuntimeNetworkBlockReason::Allowlist)
            }
            None => RuntimeNetworkDecision::Allow,
        }
    }

    fn with_allowed_host(&self, host: &str) -> Self {
        let mut policy = self.clone();
        policy
            .domains
            .insert(normalize_host(host), PermissionProfileNetworkAccess::Allow);
        policy
    }
}

pub struct RuntimeNetworkProxy {
    proxy_url: String,
    shutdown: Option<oneshot::Sender<()>>,
    supervisor_thread: Option<thread::JoinHandle<io::Result<()>>>,
    active_connections: Arc<AtomicUsize>,
    max_connections: usize,
}

impl RuntimeNetworkProxy {
    pub fn start(policy: RuntimeNetworkPolicy) -> io::Result<Self> {
        Self::start_with_block_reporter(policy, None)
    }

    pub fn start_with_block_reporter(
        policy: RuntimeNetworkPolicy,
        block_reporter: Option<mpsc::SyncSender<RuntimeNetworkBlockReport>>,
    ) -> io::Result<Self> {
        Self::start_with_connection_limit(
            policy,
            block_reporter,
            None,
            MAX_PROXY_CONNECTIONS,
            read_system_dns_config,
        )
    }

    pub fn start_with_permission_gate(
        policy: RuntimeNetworkPolicy,
        permission_gate: Option<mpsc::SyncSender<RuntimeNetworkBlockRequest>>,
    ) -> io::Result<Self> {
        Self::start_with_connection_limit(
            policy,
            None,
            permission_gate,
            MAX_PROXY_CONNECTIONS,
            read_system_dns_config,
        )
    }

    fn start_with_connection_limit(
        policy: RuntimeNetworkPolicy,
        block_reporter: Option<mpsc::SyncSender<RuntimeNetworkBlockReport>>,
        permission_gate: Option<mpsc::SyncSender<RuntimeNetworkBlockRequest>>,
        max_connections: usize,
        read_dns_config: DnsConfigReader,
    ) -> io::Result<Self> {
        if max_connections == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "network proxy connection limit must be positive",
            ));
        }
        let listener = StdTcpListener::bind(("127.0.0.1", 0))?;
        let addr = listener.local_addr()?;
        listener.set_nonblocking(true)?;
        let (shutdown, shutdown_receiver) = oneshot::channel();
        let (startup_sender, startup_receiver) = mpsc::sync_channel(1);
        let active_connections = Arc::new(AtomicUsize::new(0));
        let supervisor_active_connections = Arc::clone(&active_connections);
        let supervisor_thread = thread::Builder::new()
            .name("deepanvil-network-proxy".to_string())
            .spawn(move || {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()?;
                runtime.block_on(run_proxy_supervisor(
                    listener,
                    Arc::new(policy),
                    block_reporter,
                    permission_gate,
                    max_connections,
                    supervisor_active_connections,
                    shutdown_receiver,
                    startup_sender,
                    read_dns_config,
                ))
            })?;

        match startup_receiver.recv_timeout(PROXY_STARTUP_TIMEOUT) {
            Ok(Ok(())) => {}
            Ok(Err(error)) => {
                let _ = shutdown.send(());
                let _ = supervisor_thread.join();
                return Err(error);
            }
            Err(error) => {
                let _ = shutdown.send(());
                let _ = supervisor_thread.join();
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    format!("network proxy supervisor failed to start: {error}"),
                ));
            }
        }

        Ok(Self {
            proxy_url: format!("http://{addr}"),
            shutdown: Some(shutdown),
            supervisor_thread: Some(supervisor_thread),
            active_connections,
            max_connections,
        })
    }

    #[cfg(test)]
    fn start_with_connection_limit_for_test(
        policy: RuntimeNetworkPolicy,
        block_reporter: Option<mpsc::SyncSender<RuntimeNetworkBlockReport>>,
        max_connections: usize,
    ) -> io::Result<Self> {
        Self::start_with_connection_limit(
            policy,
            block_reporter,
            None,
            max_connections,
            read_system_dns_config,
        )
    }

    #[cfg(test)]
    fn start_with_dns_config_for_test(
        policy: RuntimeNetworkPolicy,
        read_dns_config: DnsConfigReader,
    ) -> io::Result<Self> {
        Self::start_with_connection_limit(
            policy,
            None,
            None,
            MAX_PROXY_CONNECTIONS,
            read_dns_config,
        )
    }

    pub fn proxy_url(&self) -> &str {
        &self.proxy_url
    }

    pub fn active_connection_count(&self) -> usize {
        self.active_connections.load(Ordering::Acquire)
    }

    pub fn max_connection_count(&self) -> usize {
        self.max_connections
    }

    pub fn shutdown(mut self) -> io::Result<()> {
        self.shutdown_inner()
    }

    fn shutdown_inner(&mut self) -> io::Result<()> {
        if let Some(shutdown) = self.shutdown.take() {
            let _ = shutdown.send(());
        }
        let Some(supervisor_thread) = self.supervisor_thread.take() else {
            return Ok(());
        };
        match supervisor_thread.join() {
            Ok(result) => result,
            Err(_) => Err(io::Error::other("network proxy supervisor panicked")),
        }
    }
}

impl Drop for RuntimeNetworkProxy {
    fn drop(&mut self) {
        let _ = self.shutdown_inner();
    }
}

pub fn runtime_network_block_channel() -> (
    mpsc::SyncSender<RuntimeNetworkBlockReport>,
    mpsc::Receiver<RuntimeNetworkBlockReport>,
) {
    mpsc::sync_channel(MAX_NETWORK_BLOCK_REPORTS)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RuntimeNetworkBlockDecision {
    Allow,
    Deny,
}

pub struct RuntimeNetworkBlockRequest {
    pub report: RuntimeNetworkBlockReport,
    decision: oneshot::Sender<RuntimeNetworkBlockDecision>,
}

impl RuntimeNetworkBlockRequest {
    pub fn resolve(self, decision: RuntimeNetworkBlockDecision) -> io::Result<()> {
        self.decision.send(decision).map_err(|_| {
            io::Error::new(
                io::ErrorKind::BrokenPipe,
                "network permission request is no longer active",
            )
        })
    }
}

pub fn runtime_network_permission_gate_channel() -> (
    mpsc::SyncSender<RuntimeNetworkBlockRequest>,
    mpsc::Receiver<RuntimeNetworkBlockRequest>,
) {
    mpsc::sync_channel(MAX_NETWORK_BLOCK_REPORTS)
}

async fn run_proxy_supervisor(
    listener: StdTcpListener,
    policy: Arc<RuntimeNetworkPolicy>,
    block_reporter: Option<mpsc::SyncSender<RuntimeNetworkBlockReport>>,
    permission_gate: Option<mpsc::SyncSender<RuntimeNetworkBlockRequest>>,
    max_connections: usize,
    active_connections: Arc<AtomicUsize>,
    mut shutdown: oneshot::Receiver<()>,
    startup_sender: mpsc::SyncSender<io::Result<()>>,
    read_dns_config: DnsConfigReader,
) -> io::Result<()> {
    let listener = match TcpListener::from_std(listener) {
        Ok(listener) => listener,
        Err(error) => {
            let _ = startup_sender.send(Err(clone_io_error(&error)));
            return Err(error);
        }
    };
    let resolver = Arc::new(ProxyResolver::new(read_dns_config));
    let _ = startup_sender.send(Ok(()));
    let permits = Arc::new(Semaphore::new(max_connections));
    let mut connections = JoinSet::new();

    let result = loop {
        tokio::select! {
            biased;
            _ = &mut shutdown => break Ok(()),
            completed = connections.join_next(), if !connections.is_empty() => {
                let _ = completed;
            }
            accepted = listener.accept() => {
                let (mut stream, _) = match accepted {
                    Ok(accepted) => accepted,
                    Err(error) => break Err(error),
                };
                let permit = match Arc::clone(&permits).try_acquire_owned() {
                    Ok(permit) => permit,
                    Err(_) => {
                        let _ = timeout(
                            OVERLOAD_RESPONSE_TIMEOUT,
                            write_connection_limit_response(&mut stream),
                        )
                        .await;
                        continue;
                    }
                };
                let policy = Arc::clone(&policy);
                let resolver = Arc::clone(&resolver);
                let reporter = block_reporter.clone();
                let permission_gate = permission_gate.clone();
                let active_connections = Arc::clone(&active_connections);
                active_connections.fetch_add(1, Ordering::AcqRel);
                let active = ActiveConnectionGuard(active_connections);
                connections.spawn(async move {
                    let _permit = permit;
                    let _active = active;
                    let _ = handle_proxy_connection(
                        stream,
                        &policy,
                        reporter.as_ref(),
                        permission_gate.as_ref(),
                        &resolver,
                    )
                    .await;
                });
            }
        }
    };

    connections.abort_all();
    while connections.join_next().await.is_some() {}
    result
}

/// Reads the system's DNS configuration.
type DnsConfigReader = fn() -> Result<(ResolverConfig, ResolverOpts), String>;

fn read_system_dns_config() -> Result<(ResolverConfig, ResolverOpts), String> {
    hickory_resolver::system_conf::read_system_conf().map_err(|error| error.to_string())
}

/// The proxy's DNS resolver, built when a request first names a host to
/// look up. Reading the system's DNS configuration can take a second or
/// more (macOS asks configd, the first time in a process), and a request for
/// an address, or one the policy refuses, never needs it: the proxy waits for
/// it neither to start nor to serve those. A configuration that cannot be
/// read fails the lookups, and only them.
struct ProxyResolver {
    read_config: DnsConfigReader,
    resolver: OnceCell<Result<TokioResolver, String>>,
}

impl ProxyResolver {
    fn new(read_config: DnsConfigReader) -> Self {
        Self {
            read_config,
            resolver: OnceCell::new(),
        }
    }

    async fn get(&self) -> io::Result<&TokioResolver> {
        let built = timeout(
            DNS_CONFIG_TIMEOUT,
            self.resolver.get_or_init(|| async {
                let (config, options) = tokio::task::spawn_blocking(self.read_config)
                    .await
                    .map_err(|error| error.to_string())??;
                let mut builder =
                    TokioResolver::builder_with_config(config, TokioRuntimeProvider::default())
                        .with_options(options);
                // hickory 0.26 looks IPv6 up first by default. This proxy
                // connects one address at a time, so it keeps the order it
                // always had: IPv4 first, IPv6 only for a host with no IPv4
                // address.
                builder.options_mut().ip_strategy = LookupIpStrategy::Ipv4thenIpv6;
                builder.build().map_err(|error| error.to_string())
            }),
        )
        .await
        .map_err(|_| {
            io::Error::new(
                io::ErrorKind::TimedOut,
                "network proxy timed out reading the DNS configuration",
            )
        })?;
        built.as_ref().map_err(|error| {
            io::Error::other(format!("failed to initialize DNS resolver: {error}"))
        })
    }
}

struct ActiveConnectionGuard(Arc<AtomicUsize>);

impl Drop for ActiveConnectionGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

fn clone_io_error(error: &io::Error) -> io::Error {
    io::Error::new(error.kind(), error.to_string())
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RuntimeNetworkBlockReport {
    pub host: String,
    pub error: &'static str,
}

async fn handle_proxy_connection(
    mut client: TcpStream,
    policy: &RuntimeNetworkPolicy,
    block_reporter: Option<&mpsc::SyncSender<RuntimeNetworkBlockReport>>,
    permission_gate: Option<&mpsc::SyncSender<RuntimeNetworkBlockRequest>>,
    resolver: &ProxyResolver,
) -> io::Result<()> {
    let request = {
        let mut reader = BufReader::new(&mut client);
        match read_proxy_request(&mut reader).await {
            Ok(request) => request,
            Err(ProxyFrameError::TooLarge) => {
                return write_header_too_large_response(&mut client).await;
            }
            Err(ProxyFrameError::Invalid) => {
                return write_bad_request_response(&mut client).await;
            }
            Err(ProxyFrameError::Io(error)) => return Err(error),
        }
    };
    let Some(request) = request else {
        return Ok(());
    };
    let mut parts = request.request_line.split_whitespace();
    let method = parts.next().unwrap_or_default();
    let target = parts.next().unwrap_or_default();
    let version = parts.next().unwrap_or("HTTP/1.1");
    let host = proxy_target_host(target)
        .or_else(|| header_host(&request.headers))
        .unwrap_or_default();
    if host.is_empty() {
        write_forbidden(&mut client, RuntimeNetworkBlockReason::Policy, None).await?;
        return Ok(());
    }
    let mut approved_policy = None;
    if let RuntimeNetworkDecision::Block(reason) = policy.decision_for_host(&host) {
        report_block(block_reporter, &host, reason);
        let decision = request_network_permission(permission_gate, &host, reason).await;
        if reason != RuntimeNetworkBlockReason::Denylist
            && decision == Some(RuntimeNetworkBlockDecision::Allow)
        {
            approved_policy = Some(policy.with_allowed_host(&host));
        } else {
            write_forbidden(&mut client, reason, Some(&host)).await?;
            return Ok(());
        }
    }
    let policy = approved_policy.as_ref().unwrap_or(policy);

    let proxy_result = if method.eq_ignore_ascii_case("CONNECT") {
        proxy_connect(&mut client, target, policy, resolver).await
    } else {
        proxy_http(
            &mut client,
            method,
            target,
            version,
            &request.headers,
            policy,
            resolver,
        )
        .await
    };
    if matches!(proxy_result, Err(ref error) if error.kind() == io::ErrorKind::PermissionDenied) {
        report_block(
            block_reporter,
            &host,
            RuntimeNetworkBlockReason::NotAllowedLocal,
        );
        write_forbidden(
            &mut client,
            RuntimeNetworkBlockReason::NotAllowedLocal,
            Some(&host),
        )
        .await?;
        return Ok(());
    }
    proxy_result
}

async fn request_network_permission(
    permission_gate: Option<&mpsc::SyncSender<RuntimeNetworkBlockRequest>>,
    host: &str,
    reason: RuntimeNetworkBlockReason,
) -> Option<RuntimeNetworkBlockDecision> {
    let permission_gate = permission_gate?;
    let (decision, receiver) = oneshot::channel();
    permission_gate
        .try_send(RuntimeNetworkBlockRequest {
            report: RuntimeNetworkBlockReport {
                host: normalize_host(host),
                error: reason.proxy_error(),
            },
            decision,
        })
        .ok()?;
    receiver.await.ok()
}

fn report_block(
    block_reporter: Option<&mpsc::SyncSender<RuntimeNetworkBlockReport>>,
    host: &str,
    reason: RuntimeNetworkBlockReason,
) {
    let Some(block_reporter) = block_reporter else {
        return;
    };
    let _ = block_reporter.try_send(RuntimeNetworkBlockReport {
        host: normalize_host(host),
        error: reason.proxy_error(),
    });
}

struct ProxyRequest {
    request_line: String,
    headers: Vec<String>,
}

enum ProxyFrameError {
    Io(io::Error),
    TooLarge,
    Invalid,
}

async fn read_proxy_request<R>(reader: &mut R) -> Result<Option<ProxyRequest>, ProxyFrameError>
where
    R: AsyncBufRead + Unpin,
{
    let Some(request_line) = read_bounded_utf8_line(reader, MAX_PROXY_REQUEST_LINE_BYTES).await?
    else {
        return Ok(None);
    };
    let request_line = request_line.trim_end_matches(['\r', '\n']).to_string();
    let mut header_bytes = 0_usize;
    let mut headers = Vec::new();
    loop {
        let Some(line) = read_bounded_utf8_line(reader, MAX_PROXY_HEADER_LINE_BYTES).await? else {
            break;
        };
        if line == "\r\n" || line == "\n" {
            break;
        }
        header_bytes = header_bytes
            .checked_add(line.len())
            .ok_or(ProxyFrameError::TooLarge)?;
        if header_bytes > MAX_PROXY_HEADER_BYTES || headers.len() >= MAX_PROXY_HEADERS {
            return Err(ProxyFrameError::TooLarge);
        }
        headers.push(line);
    }
    Ok(Some(ProxyRequest {
        request_line,
        headers,
    }))
}

async fn read_bounded_utf8_line<R>(
    reader: &mut R,
    max_bytes: usize,
) -> Result<Option<String>, ProxyFrameError>
where
    R: AsyncBufRead + Unpin,
{
    let mut line = Vec::with_capacity(max_bytes.min(1024));
    loop {
        let available = timeout(PROXY_IO_IDLE_TIMEOUT, reader.fill_buf())
            .await
            .map_err(|_| {
                ProxyFrameError::Io(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "network proxy request read timed out",
                ))
            })?
            .map_err(ProxyFrameError::Io)?;
        if available.is_empty() {
            if line.is_empty() {
                return Ok(None);
            }
            break;
        }
        let take = available
            .iter()
            .position(|byte| *byte == b'\n')
            .map(|position| position + 1)
            .unwrap_or(available.len());
        if line.len().saturating_add(take) > max_bytes {
            return Err(ProxyFrameError::TooLarge);
        }
        let finished = available[..take].last() == Some(&b'\n');
        line.extend_from_slice(&available[..take]);
        reader.consume(take);
        if finished {
            break;
        }
    }
    String::from_utf8(line)
        .map(Some)
        .map_err(|_| ProxyFrameError::Invalid)
}

async fn proxy_http(
    client: &mut TcpStream,
    method: &str,
    target: &str,
    version: &str,
    headers: &[String],
    policy: &RuntimeNetworkPolicy,
    resolver: &ProxyResolver,
) -> io::Result<()> {
    let Some((host, port, path)) = parse_http_target(target, headers) else {
        write_forbidden(client, RuntimeNetworkBlockReason::Policy, None).await?;
        return Ok(());
    };
    let mut upstream = connect_checked_resolved(&host, port, policy, resolver).await?;
    write_all_with_idle(
        &mut upstream,
        format!("{method} {path} {version}\r\n").as_bytes(),
    )
    .await?;
    for header in headers {
        if header
            .split_once(':')
            .map(|(name, _)| name.eq_ignore_ascii_case("proxy-connection"))
            .unwrap_or(false)
        {
            continue;
        }
        write_all_with_idle(&mut upstream, header.as_bytes()).await?;
    }
    write_all_with_idle(&mut upstream, b"\r\n").await?;
    copy_with_idle(&mut upstream, client).await?;
    Ok(())
}

async fn proxy_connect(
    client: &mut TcpStream,
    target: &str,
    policy: &RuntimeNetworkPolicy,
    resolver: &ProxyResolver,
) -> io::Result<()> {
    let (host, port) = split_host_port(target, 443);
    let upstream = connect_checked_resolved(&host, port, policy, resolver).await?;
    write_all_with_idle(client, b"HTTP/1.1 200 Connection Established\r\n\r\n").await?;
    let (mut client_read, mut client_write) = client.split();
    let (mut upstream_read, mut upstream_write) = upstream.into_split();
    tokio::try_join!(
        copy_with_idle(&mut client_read, &mut upstream_write),
        copy_with_idle(&mut upstream_read, &mut client_write),
    )?;
    Ok(())
}

async fn connect_checked_resolved(
    host: &str,
    port: u16,
    policy: &RuntimeNetworkPolicy,
    resolver: &ProxyResolver,
) -> io::Result<TcpStream> {
    let resolved = if let Ok(ip) = host.parse::<IpAddr>() {
        vec![SocketAddr::new(ip, port)]
    } else {
        let resolver = resolver.get().await?;
        let lookup = timeout(DNS_LOOKUP_TIMEOUT, resolver.lookup_ip(host))
            .await
            .map_err(|_| {
                io::Error::new(
                    io::ErrorKind::TimedOut,
                    format!("network proxy DNS lookup timed out for {host}"),
                )
            })?
            .map_err(|error| {
                io::Error::new(
                    io::ErrorKind::NotFound,
                    format!("network proxy DNS lookup failed for {host}: {error}"),
                )
            })?;
        lookup
            .iter()
            .map(|ip| SocketAddr::new(ip, port))
            .collect::<Vec<_>>()
    };
    let addrs = checked_socket_addrs(host, policy, resolved)?;
    let mut last_error = None;
    for addr in addrs {
        match timeout(UPSTREAM_CONNECT_TIMEOUT, TcpStream::connect(addr)).await {
            Ok(Ok(stream)) => return Ok(stream),
            Ok(Err(error)) => last_error = Some(error),
            Err(_) => {
                last_error = Some(io::Error::new(
                    io::ErrorKind::TimedOut,
                    format!("network proxy connect timed out for {addr}"),
                ));
            }
        }
    }
    Err(last_error.unwrap_or_else(|| {
        io::Error::new(io::ErrorKind::NotFound, "network target did not resolve")
    }))
}

async fn write_all_with_idle<W>(writer: &mut W, bytes: &[u8]) -> io::Result<()>
where
    W: AsyncWrite + Unpin,
{
    timeout(PROXY_IO_IDLE_TIMEOUT, writer.write_all(bytes))
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "network proxy write timed out"))?
}

async fn copy_with_idle<R, W>(reader: &mut R, writer: &mut W) -> io::Result<u64>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    let mut buffer = [0_u8; 8 * 1024];
    let mut copied = 0_u64;
    loop {
        let read = timeout(PROXY_IO_IDLE_TIMEOUT, reader.read(&mut buffer))
