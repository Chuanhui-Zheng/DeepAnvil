use std::collections::HashMap;
use std::fmt;
use std::io::{self, BufRead, BufReader, Read};
use std::process::Child;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{self, RecvTimeoutError, SyncSender};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use crossbeam_channel::{SendTimeoutError, Sender};

use crate::protocol::{
    DriverError, DriverEvent, DriverLine, ErrorKind, PROTOCOL_VERSION, Permissions, Reply, Request,
    RequestLine,
};

pub use crate::driver_input::DriverInput;

pub trait DriverLauncher: Send + Sync {
    /// Returns stdin, stdout, and (for a real process) the child to reap.
    fn launch(&self) -> io::Result<LaunchedDriver>;
}

pub struct LaunchedDriver {
    pub stdin: Box<dyn DriverInput>,
    pub stdout: Box<dyn Read + Send>,
    pub child: Option<Child>,
}

pub type EventCallback = Arc<dyn Fn(DriverEvent) + Send + Sync>;
// At most eight queued payloads plus the single frame currently being written.
const OUTBOUND_QUEUE_CAPACITY: usize = 8;

type Pending = Arc<Mutex<HashMap<u64, SyncSender<Result<Reply, DriverError>>>>>;

struct Outbound {
    id: u64,
    request: Request,
    started: Instant,
    timeout: Duration,
}

pub struct DriverClient {
    outgoing: Option<Sender<Outbound>>,
    writer: Mutex<Option<JoinHandle<()>>>,
    stop_writer: Sender<()>,
    pending: Pending,
    connected: Arc<AtomicBool>,
    next_id: AtomicU64,
    reader: Option<JoinHandle<()>>,
    child: Option<Child>,
    stop_grace: Duration,
}

impl fmt::Debug for DriverClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DriverClient")
            .field("connected", &self.connected)
            .finish_non_exhaustive()
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct HelloInfo {
    pub macos_major: u32,
    pub host_bundle_id: Option<String>,
    pub permissions: Permissions,
}

#[derive(Debug)]
pub enum CallError {
    Driver(DriverError),
    TimedOut,
    Disconnected,
}

fn failed(message: impl Into<String>) -> DriverError {
    DriverError {
        kind: ErrorKind::Failed,
        message: message.into(),
        candidates: vec![],
    }
}

fn disconnect(pending: &Pending, connected: &AtomicBool) {
    let mut pending = pending.lock().expect("pending replies lock poisoned");
    connected.store(false, Ordering::SeqCst);
    // Dropping the senders wakes every receiver with Disconnected.
    pending.clear();
}

/// Finish a frame before starting another, even if its caller has timed out.
/// Drop interrupts retries; it never leaves a blocked worker holding stdin open.
fn write_request(input: &mut dyn DriverInput, bytes: &[u8], connected: &AtomicBool) -> bool {
    let mut offset = 0;
    while offset < bytes.len() {
        if !connected.load(Ordering::SeqCst) {
            return false;
        }
        match input.write(&bytes[offset..]) {
            Ok(0) => thread::sleep(Duration::from_millis(5)), // A full Windows byte pipe can write zero bytes.
            Ok(written) => offset += written,
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                thread::sleep(Duration::from_millis(5))
            }
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(_) => return false,
        }
    }
    // Native PipeWriter/ChildStdin flushes are unbuffered and do not block.
    input.flush().is_ok()
}

impl DriverClient {
    /// Launches exactly once and exchanges protocol versions before returning.
    pub fn start(
        launcher: &dyn DriverLauncher,
        on_event: EventCallback,
    ) -> Result<(Self, HelloInfo), DriverError> {
        Self::start_with_stop_grace(launcher, on_event, crate::timing::DRIVER_STOP_GRACE)
    }

    fn start_with_stop_grace(
        launcher: &dyn DriverLauncher,
        on_event: EventCallback,
        stop_grace: Duration,
    ) -> Result<(Self, HelloInfo), DriverError> {
        let launched = launcher
            .launch()
            .map_err(|error| failed(format!("Could not launch computer-use driver: {error}")))?;
        let pending: Pending = Arc::new(Mutex::new(HashMap::new()));
        let connected = Arc::new(AtomicBool::new(true));
        let (stop_writer, stop_receiver) = crossbeam_channel::bounded::<()>(1);
        let mut client = Self {
            outgoing: None,
            writer: Mutex::new(None),
            stop_writer,
            pending: pending.clone(),
            connected: connected.clone(),
            next_id: AtomicU64::new(1),
            reader: None,
            child: launched.child,
            stop_grace,
        };
        let mut input = launched.stdin;
        crate::driver_input::set_nonblocking(&*input)
            .map_err(|error| failed(format!("Could not configure computer-use stdin: {error}")))?;
        let (sender, receiver) = crossbeam_channel::bounded::<Outbound>(OUTBOUND_QUEUE_CAPACITY);
        let writer_pending = pending.clone();
        let writer_connected = connected.clone();
        client.writer = Mutex::new(Some(
            thread::Builder::new()
                .name("computer-use-driver-writer".into())
                .spawn(move || {
                    loop {
                        let outbound = crossbeam_channel::select_biased! {
                            recv(stop_receiver) -> _ => break,
                            recv(receiver) -> outbound => match outbound {
                                Ok(outbound) => outbound,
                                Err(_) => break,
                            },
                        };
                        if !writer_connected.load(Ordering::SeqCst) {
                            break;
                        }
                        if outbound.started.elapsed() >= outbound.timeout {
                            continue;
                        }
                        let encoded = serde_json::to_vec(&RequestLine {
                            id: outbound.id,
                            request: outbound.request,
                        });
                        let mut bytes = match encoded {
                            Ok(bytes) => bytes,
                            Err(error) => {
                                if let Some(sender) = writer_pending
                                    .lock()
                                    .expect("pending replies lock poisoned")
                                    .remove(&outbound.id)
                                {
                                    let _ = sender.send(Err(failed(format!(
                                        "Could not encode driver request: {error}"
                                    ))));
                                }
                                continue;
                            }
                        };
                        if outbound.started.elapsed() >= outbound.timeout {
                            continue;
                        }
                        bytes.push(b'\n');
                        if !write_request(&mut *input, &bytes, &writer_connected) {
                            disconnect(&writer_pending, &writer_connected);
                            break;
                        }
                    }
                })
                .map_err(|error| failed(format!("Could not start computer-use writer: {error}")))?,
        ));
        client.outgoing = Some(sender);
        client.reader = Some(
            thread::Builder::new()
                .name("computer-use-driver-reader".into())
                .spawn(move || {
                    // Also wake pending calls if the callback panics.
                    struct DisconnectOnExit(Pending, Arc<AtomicBool>);
                    impl Drop for DisconnectOnExit {
                        fn drop(&mut self) {
                            disconnect(&self.0, &self.1);
                        }
                    }
                    let _disconnect = DisconnectOnExit(pending.clone(), connected);
                    for line in BufReader::new(launched.stdout).lines() {
                        let Ok(line) = line else {
                            break;
                        };
                        let Ok(line) = serde_json::from_str::<DriverLine>(&line) else {
                            break;
                        };
                        match line {
                            DriverLine::Event(event) => on_event(event.event),
                            DriverLine::Response(response) => {
                                if let Some(sender) = pending
                                    .lock()
                                    .expect("pending replies lock poisoned")
                                    .remove(&response.id)
                                {
                                    let _ = sender.send(response.result);
                                }
                            }
                        }
                    }
                })
                .map_err(|error| failed(format!("Could not start computer-use reader: {error}")))?,
        );
        match client.call(
            Request::Hello {
                protocol: PROTOCOL_VERSION,
            },
            Duration::from_secs(30),
        ) {
            Ok(Reply::Hello {
                protocol,
                macos_major,
                host_bundle_id,
                permissions,
            }) => {
                if protocol != PROTOCOL_VERSION {
                    return Err(DriverError {
                        kind: ErrorKind::VersionMismatch,
                        message: "DeepAnvil was updated; start a new session to use computer use"
                            .into(),
                        candidates: vec![],
                    });
                }
                Ok((
                    client,
                    HelloInfo {
                        macos_major,
                        host_bundle_id,
                        permissions,
                    },
                ))
            }
            Ok(_) => Err(failed("Computer-use driver did not reply to hello")),
            Err(CallError::Driver(error)) => Err(error),
            Err(CallError::TimedOut) => Err(failed("Computer-use driver hello timed out")),
            Err(CallError::Disconnected) => {
                Err(failed("Computer-use driver disconnected during hello"))
            }
        }
    }

    /// Closes stdin and wakes every pending caller, even while another caller
    /// holds the client alive. Repeated closes are harmless.
    pub fn close(&self) {
        disconnect(&self.pending, &self.connected);
        // Wake an idle writer as well as one delivering a nonblocking frame.
        let _ = self.stop_writer.try_send(());
        let mut writer = self.writer.lock().expect("driver writer lock poisoned");
        if let Some(writer) = writer.take() {
            // The writer observes connected during pipe backpressure. Joining
            // ensures stdin is closed before returning, without waiting for a reply.
            let _ = writer.join();
        }
    }

    #[cfg(test)]
    fn queued_requests(&self) -> usize {
        self.outgoing.as_ref().map_or(0, Sender::len)
    }

    pub fn call(&self, request: Request, timeout: Duration) -> Result<Reply, CallError> {
        let started = Instant::now();
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (sender, receiver) = mpsc::sync_channel(1);
        {
            let mut pending = self.pending.lock().expect("pending replies lock poisoned");
            if !self.connected.load(Ordering::SeqCst) {
                return Err(CallError::Disconnected);
            }
            pending.insert(id, sender);
        }
        let queued = self
            .outgoing
            .as_ref()
            .ok_or(CallError::Disconnected)?
            .send_timeout(
                Outbound {
                    id,
                    request,
                    started,
                    timeout,
                },
                timeout.saturating_sub(started.elapsed()),
            );
        match queued {
            Ok(()) => {}
            Err(SendTimeoutError::Timeout(_)) => {
                self.pending
                    .lock()
                    .expect("pending replies lock poisoned")
                    .remove(&id);
                return Err(CallError::TimedOut);
            }
            Err(SendTimeoutError::Disconnected(_)) => {
                disconnect(&self.pending, &self.connected);
                return Err(CallError::Disconnected);
            }
        }
        let result = match receiver.recv_timeout(timeout.saturating_sub(started.elapsed())) {
            Ok(result) => result.map_err(CallError::Driver),
            Err(RecvTimeoutError::Timeout) => Err(CallError::TimedOut),
            Err(RecvTimeoutError::Disconnected) => Err(CallError::Disconnected),
        };
        self.pending
            .lock()
            .expect("pending replies lock poisoned")
            .remove(&id);
        result
    }
}

impl Drop for DriverClient {
    fn drop(&mut self) {
        self.close();
        self.outgoing.take();
        if let Some(child) = &mut self.child {
            let deadline = Instant::now() + self.stop_grace;
            loop {
                match child.try_wait() {
                    Ok(Some(_)) => break,
                    Ok(None) if Instant::now() < deadline => {
                        thread::sleep(Duration::from_millis(10))
                    }
                    _ => {
                        let _ = child.kill();
                        let _ = child.wait();
                        break;
                    }
                }
            }
        }
        if let Some(reader) = self.reader.take()
            && reader.is_finished()
        {
            let _ = reader.join();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fake::{FakeDesktop, FakeLauncher};
    use crate::protocol::*;
    use std::io::Write;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, mpsc};
    use std::thread;
    use std::time::{Duration, Instant};

    fn wait_until(mut condition: impl FnMut() -> bool) {
        let deadline = Instant::now() + Duration::from_secs(2);
        while !condition() {
            assert!(
                Instant::now() < deadline,
                "condition did not become true in two seconds"
            );
            thread::sleep(Duration::from_millis(10));
        }
    }

    fn click(app: &str, element: u32) -> Request {
        Request::Act(ActParams {
            app: app.into(),
            window: None,
            action: Action::Click {
                target: Target::Element { element },
                button: Button::Left,
                count: 1,
                modifiers: vec![],
            },
            foreground_fallback: true,
            observe_after: false,
            include_screenshot: false,
            secure_approved: false,
            user_windows: vec![],
        })
    }

    fn call(client: &DriverClient, request: Request) -> Result<Reply, CallError> {
        client.call(request, Duration::from_secs(5))
    }

    #[test]
    fn a_call_gets_its_reply_and_events_reach_the_callback() {
        let launcher = FakeLauncher::new(FakeDesktop::with_textedit());
        let seen = Arc::new(AtomicUsize::new(0));
        let counter = seen.clone();
        let (client, hello) = DriverClient::start(
            &launcher,
            Arc::new(move |event| {
                assert_eq!(event, DriverEvent::Esc);
                counter.fetch_add(1, Ordering::SeqCst);
            }),
        )
        .unwrap();
        assert_eq!(hello.macos_major, 26);
        assert_eq!(hello.host_bundle_id.as_deref(), Some("com.cmuxterm.app"));
        assert!(
            hello.permissions.accessibility
                && hello.permissions.screen_recording
                && hello.permissions.event_tap
        );
        assert!(matches!(
            call(&client, Request::ListApps).unwrap(),
            Reply::Apps { .. }
        ));
        launcher.emit_esc();
        wait_until(|| seen.load(Ordering::SeqCst) == 1);
    }

    #[test]
    fn close_disconnects_every_pending_call_and_is_idempotent() {
        let launcher = FakeLauncher::new(FakeDesktop::with_textedit());
        let (client, _) = DriverClient::start(&launcher, Arc::new(|_| {})).unwrap();
        let client = Arc::new(client);
        launcher.desktop(|desktop| desktop.answer_after = Some(Duration::from_secs(5)));
        let (finished, results) = mpsc::channel();
        let calls: Vec<_> = (0..4)
            .map(|_| {
                let client = client.clone();
                let finished = finished.clone();
                thread::spawn(move || {
                    let _ = finished.send(client.call(Request::ListApps, Duration::from_secs(60)));
                })
            })
            .collect();
        wait_until(|| client.pending.lock().unwrap().len() == 4);
        let (closed, closing) = mpsc::channel();
        let closing_client = client.clone();
        let closer = thread::spawn(move || {
            for _ in 0..3 {
                closing_client.close();
            }
            let _ = closed.send(());
        });
        for _ in 0..4 {
            let outcome = results.recv_timeout(Duration::from_millis(500));
            assert!(
                matches!(outcome, Ok(Err(CallError::Disconnected))),
                "pending call was not disconnected promptly: {outcome:?}"
            );
        }
        closing
            .recv_timeout(Duration::from_millis(500))
            .expect("close waited for the driver reply");
        assert!(matches!(
            call(&client, Request::ListApps),
            Err(CallError::Disconnected)
        ));
        for call in calls {
            call.join().unwrap();
        }
        closer.join().unwrap();
    }

    #[test]
    fn close_closes_idle_stdin_before_the_client_is_dropped() {
        let launcher = FakeLauncher::new(FakeDesktop::with_textedit());
        let (client, _) = DriverClient::start(&launcher, Arc::new(|_| {})).unwrap();
        let client = Arc::new(client);
        call(&client, Request::Turn { active: true }).unwrap();
        let (closed, closing) = mpsc::channel();
        let closing_client = client.clone();
        let closer = thread::spawn(move || {
            closing_client.close();
            let _ = closed.send(());
        });
        closing
            .recv_timeout(Duration::from_millis(500))
            .expect("close did not wake the idle writer");
        wait_until(|| launcher.shutdowns() == 1);
        assert!(!launcher.desktop(|desktop| desktop.turn_active));
        assert!(matches!(
            call(&client, Request::ListApps),
            Err(CallError::Disconnected)
        ));
        closer.join().unwrap();
    }

    #[test]
    fn a_slow_driver_times_out() {
        let mut desktop = FakeDesktop::with_textedit();
        desktop.answer_after = Some(Duration::from_millis(500));
        let launcher = FakeLauncher::new(desktop);
        let (client, _) = DriverClient::start(&launcher, Arc::new(|_| {})).unwrap();
        assert!(matches!(
            client.call(Request::ListApps, Duration::from_millis(50)),
            Err(CallError::TimedOut)
        ));
    }

    #[test]
    fn a_protocol_mismatch_is_reported_once_without_restarts() {
        let mut desktop = FakeDesktop::with_textedit();
        desktop.protocol = PROTOCOL_VERSION + 1;
        let launcher = FakeLauncher::new(desktop);
        let error = DriverClient::start(&launcher, Arc::new(|_| {})).unwrap_err();
        assert_eq!(error.kind, ErrorKind::VersionMismatch);
        assert_eq!(
            error.message,
            "DeepAnvil was updated; start a new session to use computer use"
        );
        assert_eq!(launcher.launches(), 1);
        wait_until(|| launcher.shutdowns() == 1);
    }

    #[test]
    fn eof_on_stdin_runs_shutdown_before_exit() {
        let launcher = FakeLauncher::new(FakeDesktop::with_textedit());
        let (client, _) = DriverClient::start(&launcher, Arc::new(|_| {})).unwrap();
        call(&client, Request::Turn { active: true }).unwrap();
        drop(client);
        wait_until(|| launcher.shutdowns() == 1);
        assert!(!launcher.desktop(|desktop| desktop.turn_active));
    }

    #[test]
    fn an_action_on_a_quit_app_fails_without_touching_another() {
        let launcher = FakeLauncher::new(FakeDesktop::with_textedit_and_calculator());
        let (client, _) = DriverClient::start(&launcher, Arc::new(|_| {})).unwrap();
        launcher.desktop(|desktop| desktop.quit_app("com.apple.TextEdit"));
        let error = call(&client, click("com.apple.TextEdit", 1)).unwrap_err();
        assert!(matches!(
            error,
            CallError::Driver(DriverError {
                kind: ErrorKind::AppNotFound,
                ..
            })
        ));
        assert_eq!(
            launcher.desktop(|desktop| desktop.actions_on("com.apple.calculator")),
            0
        );
    }

    #[test]
    fn shutdown_disconnects_current_and_future_calls() {
        let launcher = FakeLauncher::new(FakeDesktop::with_textedit());
        let (client, _) = DriverClient::start(&launcher, Arc::new(|_| {})).unwrap();
        assert_eq!(call(&client, Request::Shutdown).unwrap(), Reply::Done);
        wait_until(|| launcher.shutdowns() == 1);
        assert!(matches!(
            call(&client, Request::ListApps),
            Err(CallError::Disconnected)
        ));
    }

    #[test]
    fn late_replies_do_not_get_delivered_to_the_next_call() {
        let launcher = FakeLauncher::new(FakeDesktop::with_textedit());
        let (client, _) = DriverClient::start(&launcher, Arc::new(|_| {})).unwrap();
        launcher.desktop(|desktop| desktop.answer_after = Some(Duration::from_millis(100)));
        assert!(matches!(
            client.call(Request::ListApps, Duration::from_millis(10)),
            Err(CallError::TimedOut)
        ));
        assert_eq!(
            call(&client, Request::Turn { active: true }).unwrap(),
            Reply::Done
        );
        assert!(client.pending.lock().unwrap().is_empty());
    }

    #[test]
    fn concurrent_calls_receive_their_own_replies() {
        let launcher = FakeLauncher::new(FakeDesktop::with_textedit());
        let (client, _) = DriverClient::start(&launcher, Arc::new(|_| {})).unwrap();
        thread::scope(|scope| {
            let apps = scope.spawn(|| call(&client, Request::ListApps).unwrap());
            let turn = scope.spawn(|| call(&client, Request::Turn { active: true }).unwrap());
            assert!(matches!(apps.join().unwrap(), Reply::Apps { .. }));
            assert_eq!(turn.join().unwrap(), Reply::Done);
        });
    }

    #[test]
    fn events_can_arrive_while_a_reply_is_delayed() {
        let launcher = FakeLauncher::new(FakeDesktop::with_textedit());
        let (sender, receiver) = mpsc::channel();
        let (client, _) = DriverClient::start(
            &launcher,
            Arc::new(move |event| {
                sender.send(event).unwrap();
            }),
        )
        .unwrap();
        launcher.desktop(|desktop| desktop.answer_after = Some(Duration::from_millis(200)));
        thread::scope(|scope| {
            let call = scope.spawn(|| call(&client, Request::ListApps).unwrap());
            launcher.emit_esc();
            assert_eq!(
                receiver.recv_timeout(Duration::from_secs(1)).unwrap(),
                DriverEvent::Esc
            );
            assert!(matches!(call.join().unwrap(), Reply::Apps { .. }));
        });
    }

    #[test]
    fn fake_reports_lock_conflicts_and_permissions_through_hello() {
        let mut desktop = FakeDesktop::with_textedit();
        desktop.lock_held = true;
        let launcher = FakeLauncher::new(desktop);
        assert_eq!(
            DriverClient::start(&launcher, Arc::new(|_| {}))
                .unwrap_err()
                .kind,
            ErrorKind::LockHeld
        );
        launcher.desktop(|desktop| {
            desktop.lock_held = false;
            desktop.permissions = Permissions::default();
        });
        let (_, hello) = DriverClient::start(&launcher, Arc::new(|_| {})).unwrap();
        assert_eq!(hello.permissions, Permissions::default());
    }

    #[test]
    fn fake_resolution_preserves_ambiguity_and_launches_quit_apps() {
        let launcher = FakeLauncher::new(FakeDesktop::with_two_apps_named("Code"));
        let (client, _) = DriverClient::start(&launcher, Arc::new(|_| {})).unwrap();
        let CallError::Driver(error) = call(
            &client,
