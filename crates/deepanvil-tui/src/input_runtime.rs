use std::error::Error as _;
use std::io;
use std::panic;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, Once};
use std::thread;
use std::time::Duration;

use crossbeam_channel as mpsc;
use deepanvil_core::config::ThemeName;
use qwertty::{
    Event as QwerttyEvent, KittyKeyboardFlags, MouseMode, RestoreHandle, Rgb, TokioTerminalSession,
};
use tokio::sync::watch;

use crate::input_adapter::InputAdapter;
use crate::terminal_capabilities::{
    TerminalColorLevel, TerminalProfile, system_color_level, terminal_background_from_rgb,
};

const CAPABILITY_PROBE_TIMEOUT: Duration = Duration::from_millis(250);
const INPUT_CHANNEL_CAPACITY: usize = 256;
const FOCUS_CHANNEL_CAPACITY: usize = 8;
const STARTUP_CHANNEL_CAPACITY: usize = 1;

static PANIC_HOOK_INIT: Once = Once::new();
static ACTIVE_RESTORE_HANDLE: Mutex<Option<ActiveRestore>> = Mutex::new(None);
static TERMINAL_OWNER_ACTIVE: AtomicBool = AtomicBool::new(false);

struct ActiveRestore {
    handle: RestoreHandle,
    owner_thread: thread::ThreadId,
    input_thread: thread::ThreadId,
}

fn should_restore_for_panic(
    owner_thread: thread::ThreadId,
    input_thread: thread::ThreadId,
    panicking_thread: thread::ThreadId,
) -> bool {
    panicking_thread == owner_thread || panicking_thread == input_thread
}

struct TerminalOwnerLease;

impl TerminalOwnerLease {
    fn acquire() -> io::Result<Self> {
        if TERMINAL_OWNER_ACTIVE
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "another TUI already owns the terminal",
            ));
        }
        Ok(Self)
    }
}

impl Drop for TerminalOwnerLease {
    fn drop(&mut self) {
        TERMINAL_OWNER_ACTIVE.store(false, Ordering::Release);
    }
}

enum StartupMessage {
    Ready(TerminalProfile),
    Failed {
        kind: io::ErrorKind,
        message: String,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct InputRuntimeOptions {
    pub(crate) theme: ThemeName,
    pub(crate) focus_events: bool,
}

impl From<ThemeName> for InputRuntimeOptions {
    fn from(theme: ThemeName) -> Self {
        Self {
            theme,
            focus_events: false,
        }
    }
}

/// The TUI's own handling of the end of a session, which the input runtime
/// defers to (unix; see `termination_signals`): SIGINT and SIGTERM are its
/// signal handler's to act on, through the renderer, and a terminal that
/// hung up is reported through `report_hangup` the way SIGHUP is, so that
/// the renderer quits the same way whichever it learns of first. Without it,
/// either ends input, and with it the TUI.
#[cfg_attr(not(unix), allow(dead_code))]
pub(crate) struct TerminationTakeover {
    /// Reports a hangup; false when the report did not get through.
    pub(crate) report_hangup: Box<dyn FnOnce() -> bool + Send>,
}

pub(crate) enum InputControl {
    Suspend {
        acknowledge: tokio::sync::oneshot::Sender<()>,
    },
    Resumed,
}

pub(crate) struct DetachRequest {
    pub(crate) editor: crate::console::review::EditorCommand,
    pub(crate) finished: mpsc::Sender<Result<(), String>>,
}

struct InputEventSender {
    events: mpsc::Sender<crossterm::event::Event>,
    focus_events: Option<mpsc::Sender<crossterm::event::Event>>,
}

impl InputEventSender {
    fn with_focus(
        events: mpsc::Sender<crossterm::event::Event>,
        focus_events: mpsc::Sender<crossterm::event::Event>,
    ) -> Self {
        Self {
            events,
            focus_events: Some(focus_events),
        }
    }

    fn sender_for(
        &self,
        event: &crossterm::event::Event,
    ) -> &mpsc::Sender<crossterm::event::Event> {
        if matches!(
            event,
            crossterm::event::Event::FocusGained | crossterm::event::Event::FocusLost
        ) {
            self.focus_events.as_ref().unwrap_or(&self.events)
        } else {
            &self.events
        }
    }
}

impl From<mpsc::Sender<crossterm::event::Event>> for InputEventSender {
    fn from(events: mpsc::Sender<crossterm::event::Event>) -> Self {
        Self {
            events,
            focus_events: None,
        }
    }
}

pub(crate) struct InputRuntime {
    profile: TerminalProfile,
    events: mpsc::Receiver<crossterm::event::Event>,
    focus_events: mpsc::Receiver<crossterm::event::Event>,
    controls: mpsc::Receiver<InputControl>,
    detach: tokio::sync::mpsc::Sender<DetachRequest>,
    stop_tx: Option<watch::Sender<bool>>,
    join: Option<thread::JoinHandle<io::Result<()>>>,
    owner_lease: Option<TerminalOwnerLease>,
}

impl InputRuntime {
    pub(crate) fn start(
        options: InputRuntimeOptions,
        takeover: Option<TerminationTakeover>,
    ) -> io::Result<Self> {
        let owner_lease = TerminalOwnerLease::acquire()?;
        let owner_thread = thread::current().id();

        let color_level = system_color_level();
        let (event_tx, events) = mpsc::bounded(INPUT_CHANNEL_CAPACITY);
        let (focus_tx, focus_events) = mpsc::bounded(FOCUS_CHANNEL_CAPACITY);
        let (control_tx, controls) = mpsc::bounded(1);
        let (detach, detach_rx) = tokio::sync::mpsc::channel(1);
        let (startup_tx, startup_rx) = mpsc::bounded(STARTUP_CHANNEL_CAPACITY);
        let (stop_tx, stop_rx) = watch::channel(false);
        let join = match thread::Builder::new()
            .name("deepanvil-tui-input".to_string())
            .spawn(move || {
                input_thread(
                    options,
                    color_level,
                    startup_tx,
                    InputEventSender::with_focus(event_tx, focus_tx),
                    control_tx,
                    detach_rx,
                    stop_rx,
                    owner_thread,
                    takeover,
                )
            }) {
            Ok(join) => join,
            Err(error) => return Err(error),
        };

        match startup_rx.recv() {
            Ok(StartupMessage::Ready(profile)) => Ok(Self {
                profile,
                events,
                focus_events,
                controls,
                detach,
                stop_tx: Some(stop_tx),
                join: Some(join),
                owner_lease: Some(owner_lease),
            }),
            Ok(StartupMessage::Failed { kind, message }) => {
                let _ = join.join();
                Err(io::Error::new(kind, message))
            }
            Err(_) => {
                let thread_error = match join.join() {
                    Ok(result) => result.err(),
                    Err(_) => Some(io::Error::other("terminal input thread panicked")),
                };
                Err(thread_error.unwrap_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "terminal input thread exited before startup completed",
                    )
                }))
            }
        }
    }

    pub(crate) const fn profile(&self) -> TerminalProfile {
        self.profile
    }

    pub(crate) fn events(&self) -> &mpsc::Receiver<crossterm::event::Event> {
        &self.events
    }

    pub(crate) fn focus_events(&self) -> &mpsc::Receiver<crossterm::event::Event> {
        &self.focus_events
    }

    pub(crate) fn controls(&self) -> &mpsc::Receiver<InputControl> {
        &self.controls
    }

    pub(crate) fn detach(&self) -> &tokio::sync::mpsc::Sender<DetachRequest> {
        &self.detach
    }

    pub(crate) fn finish(&mut self) -> io::Result<()> {
        if let Some(stop_tx) = self.stop_tx.take() {
            let _ = stop_tx.send(true);
        }
        let result = if let Some(join) = self.join.take() {
            match join.join() {
                Ok(result) => result,
                Err(_) => Err(io::Error::other("terminal input thread panicked")),
            }
        } else {
            Ok(())
        };
        self.owner_lease.take();
        result
    }

    #[cfg(test)]
    fn from_parts_for_test(
        profile: TerminalProfile,
        events: mpsc::Receiver<crossterm::event::Event>,
        controls: mpsc::Receiver<InputControl>,
        stop_tx: watch::Sender<bool>,
        join: thread::JoinHandle<io::Result<()>>,
    ) -> Self {
        let (_focus_tx, focus_events) = mpsc::bounded(1);
        Self {
            profile,
            events,
            focus_events,
            controls,
            detach: tokio::sync::mpsc::channel(1).0,
            stop_tx: Some(stop_tx),
            join: Some(join),
            owner_lease: Some(TerminalOwnerLease),
        }
    }
}

impl Drop for InputRuntime {
    fn drop(&mut self) {
        let _ = self.finish();
    }
}

#[allow(clippy::too_many_arguments)]
fn input_thread(
    options: InputRuntimeOptions,
    color_level: TerminalColorLevel,
    startup_tx: mpsc::Sender<StartupMessage>,
    event_tx: InputEventSender,
    control_tx: mpsc::Sender<InputControl>,
    detach_rx: tokio::sync::mpsc::Receiver<DetachRequest>,
    stop_rx: watch::Receiver<bool>,
    owner_thread: thread::ThreadId,
    takeover: Option<TerminationTakeover>,
) -> io::Result<()> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    runtime.block_on(async move {
        let (driver, restore_handle) = match QwerttyDriver::open() {
            Ok(driver) => driver,
            Err(error) => {
                let _ = startup_tx.send(StartupMessage::Failed {
                    kind: error.kind(),
                    message: error.to_string(),
                });
                return Err(error);
            }
        };
        let _restore_registration = RestoreRegistration::install(restore_handle, owner_thread)?;
        drive_terminal(
            driver,
            options,
            color_level,
            startup_tx,
            event_tx,
            control_tx,
            Some(detach_rx),
            stop_rx,
            takeover,
        )
        .await
    })
}

struct RestoreRegistration;

impl RestoreRegistration {
    fn install(handle: RestoreHandle, owner_thread: thread::ThreadId) -> io::Result<Self> {
        PANIC_HOOK_INIT.call_once(|| {
            let previous = panic::take_hook();
            panic::set_hook(Box::new(move |info| {
                if let Ok(slot) = ACTIVE_RESTORE_HANDLE.try_lock()
                    && let Some(active) = slot.as_ref()
                    && should_restore_for_panic(
                        active.owner_thread,
                        active.input_thread,
                        thread::current().id(),
                    )
                {
                    let _ = active.handle.restore();
                    crate::stderr_capture::restore_for_panic();
                }
                previous(info);
            }));
        });
        let mut slot = ACTIVE_RESTORE_HANDLE
            .lock()
            .map_err(|_| io::Error::other("terminal restore registry is poisoned"))?;
        if slot.is_some() {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "terminal restore handle is already registered",
            ));
        }
        *slot = Some(ActiveRestore {
            handle,
            owner_thread,
            input_thread: thread::current().id(),
        });
        Ok(Self)
    }
}

impl Drop for RestoreRegistration {
    fn drop(&mut self) {
        if let Ok(mut slot) = ACTIVE_RESTORE_HANDLE.lock() {
            *slot = None;
        }
    }
}

/// Puts back what the terminal session entered (raw mode, the alternate
/// screen, mouse reporting, bracketed paste, focus events, keyboard
/// enhancement) for an exit that cannot wait for its own teardown. Like the
/// panic hook, it goes through the session's restore handle, which writes
/// straight to the terminal; it waits for no lock, ignores every failure,
/// and does nothing once the session has put the terminal back itself.
#[cfg(unix)]
pub(crate) fn restore_terminal_now() {
    if let Ok(slot) = ACTIVE_RESTORE_HANDLE.try_lock()
        && let Some(active) = slot.as_ref()
    {
        let _ = active.handle.restore();
    }
}

/// qwertty reads the terminal through `dup`s of it that every spawned child
/// would otherwise inherit, holding the terminal open past the session: a
/// detached subagent worker kept a finished TUI's terminal alive this way.
/// Failing to mark them only risks that leak, so it is not an error.
fn keep_terminal_out_of_children() {
    let _ = deepanvil_platform::terminal::keep_terminal_descriptors_out_of_children();
}

struct QwerttyDriver {
    session: TokioTerminalSession,
    signals: qwertty::SignalStream,
    #[cfg(windows)]
    editor_signal: Option<qwertty::Result<qwertty::TerminalSignal>>,
    #[cfg(unix)]
    resizes: qwertty::ResizeStream,
}

impl QwerttyDriver {
    fn open() -> io::Result<(Self, RestoreHandle)> {
        let session = TokioTerminalSession::open().map_err(qwertty_error)?;
        let restore_handle = session.restore_handle();
        let signals = session.signals().map_err(qwertty_error)?;
        #[cfg(unix)]
        let resizes = session.resize_stream().map_err(qwertty_error)?;
        keep_terminal_out_of_children();
        Ok((
            Self {
                session,
                signals,
                #[cfg(windows)]
                editor_signal: None,
                #[cfg(unix)]
                resizes,
            },
            restore_handle,
        ))
    }
}

#[derive(Clone, Debug)]
enum TerminalActivity {
    Event(QwerttyEvent),
    Suspend,
    Continue,
    Terminate,
    Ignore,
}

trait TerminalDriver: Sized {
    async fn probe_background(&mut self, timeout: Duration) -> io::Result<Option<Rgb>>;
    async fn enter_alternate_screen(&mut self) -> io::Result<()>;
    async fn enable_mouse(&mut self) -> io::Result<()>;
    async fn enable_bracketed_paste(&mut self) -> io::Result<()>;
    async fn enable_focus_events(&mut self) -> io::Result<()>;
    async fn push_keyboard_flags(&mut self) -> io::Result<()>;
    async fn next_activity(&mut self) -> io::Result<TerminalActivity>;
    async fn suspend(&mut self) -> io::Result<()>;
    async fn resume(&mut self) -> io::Result<()>;
    async fn detach(&mut self, request: DetachRequest) {
        let _ = request
            .finished
            .send(Err("The terminal cannot start an editor.".into()));
    }
    async fn leave(self) -> io::Result<()>;
}

impl TerminalDriver for QwerttyDriver {
    async fn probe_background(&mut self, timeout: Duration) -> io::Result<Option<Rgb>> {
        self.session
            .probe_capabilities(timeout)
            .await
            .map(|capabilities| capabilities.background_color.value_copied())
            .map_err(qwertty_error)
    }

    async fn enter_alternate_screen(&mut self) -> io::Result<()> {
        self.session
            .enter_alternate_screen()
            .await
            .map_err(qwertty_error)
    }

    async fn enable_mouse(&mut self) -> io::Result<()> {
        self.session
            .enable_mouse(MouseMode::ButtonEvent)
            .await
            .map_err(qwertty_error)
    }

    async fn enable_bracketed_paste(&mut self) -> io::Result<()> {
        self.session
            .enable_bracketed_paste()
            .await
            .map_err(qwertty_error)
    }

    async fn enable_focus_events(&mut self) -> io::Result<()> {
        self.session
            .enable_focus_events()
            .await
            .map_err(qwertty_error)
    }

    async fn push_keyboard_flags(&mut self) -> io::Result<()> {
        let flags = KittyKeyboardFlags::DISAMBIGUATE_ESCAPE_CODES
            .union(KittyKeyboardFlags::REPORT_EVENT_TYPES)
            .union(KittyKeyboardFlags::REPORT_ALTERNATE_KEYS);
        self.session
            .push_kitty_keyboard(flags)
            .await
            .map_err(qwertty_error)
    }

    async fn next_activity(&mut self) -> io::Result<TerminalActivity> {
        #[cfg(unix)]
        {
            tokio::select! {
                biased;
                signal = self.signals.next() => {
                    signal.map(terminal_signal_activity).map_err(qwertty_error)
                }
                resize = self.resizes.next_resize() => {
                    resize
                        .map(QwerttyEvent::Resize)
                        .map(TerminalActivity::Event)
                        .map_err(qwertty_error)
                }
                event = self.session.next_event() => {
                    event.map(TerminalActivity::Event).map_err(qwertty_error)
                },
            }
        }
        #[cfg(windows)]
        {
            if let Some(signal) = self.editor_signal.take() {
                return signal.map(terminal_signal_activity).map_err(qwertty_error);
            }
            tokio::select! {
                biased;
                signal = self.signals.next() => {
                    signal.map(terminal_signal_activity).map_err(qwertty_error)
                }
                event = self.session.next_event() => {
                    event.map(TerminalActivity::Event).map_err(qwertty_error)
                }
            }
        }
    }

    async fn suspend(&mut self) -> io::Result<()> {
        // qwertty stops the process group with SIGTSTP, which the listener
        // its signal stream installed catches too: tokio never gives a signal
        // back its default disposition. The process then never stopped, and
        // each SIGTSTP it caught asked for another suspend, over and over.
        // SIGTSTP stops it now, and the listener is back once SIGCONT has
        // continued it.
        #[cfg(unix)]
        let _stops = SignalDisposition::take(libc::SIGTSTP, libc::SIG_DFL)?;
        self.session.suspend().await.map_err(|error| match error {
            // No job-control shell would continue it.
            error @ qwertty::Error::DegenerateProcessGroup { .. } => {
                io::Error::new(io::ErrorKind::Unsupported, error)
            }
            error => qwertty_error(error),
        })
    }

    async fn resume(&mut self) -> io::Result<()> {
        #[cfg(unix)]
        {
            let resumed = self.session.resume(false).await.map_err(qwertty_error);
            // Resuming re-registers the reader on a fresh duplicate.
            keep_terminal_out_of_children();
            resumed
        }
        #[cfg(windows)]
        {
            Ok(())
        }
    }

    async fn detach(&mut self, request: DetachRequest) {
        let DetachRequest { editor, finished } = request;
        let editor_name = editor.name().to_owned();
        let result = self
            .session
            .run_detached(|| {
                // The editor shares the terminal's foreground process group. A caught
                // signal resets on exec, so job-control signals reach the editor
                // without being queued for DeepAnvil.
                #[cfg(unix)]
                let _interrupt = SignalDisposition::take(
                    libc::SIGINT,
                    editor_signal_noop as *const () as libc::sighandler_t,
                )
                .map_err(|error| format!("Could not start {editor_name}: {error}"))?;
                #[cfg(unix)]
                let _stop = SignalDisposition::take(
                    libc::SIGTSTP,
                    editor_continue_job as *const () as libc::sighandler_t,
                )
                .map_err(|error| format!("Could not start {editor_name}: {error}"))?;
                editor.run()
            })
            .await;
        #[cfg(windows)]
        {
            use std::future::Future;
            use std::task::{Context, Poll, Waker};

            self.editor_signal = editor_signal(|| {
                let mut next = std::pin::pin!(self.signals.next());
                match next.as_mut().poll(&mut Context::from_waker(Waker::noop())) {
                    Poll::Ready(signal) => Some(signal),
                    Poll::Pending => None,
                }
            });
        }
        keep_terminal_out_of_children();
        let result = result
            .map_err(|error| format!("Could not start {editor_name}: {error}"))
            .and_then(|result| result);
        let _ = finished.send(result);
    }

    async fn leave(self) -> io::Result<()> {
        self.session.leave().await.map_err(qwertty_error)
    }
}

#[cfg(any(windows, test))]
fn editor_signal<T>(
    mut next: impl FnMut() -> Option<Result<qwertty::TerminalSignal, T>>,
) -> Option<Result<qwertty::TerminalSignal, T>> {
    loop {
        match next()? {
            Ok(qwertty::TerminalSignal::Interrupt) => {}
            signal => return Some(signal),
        }
    }
}

fn terminal_signal_activity(signal: qwertty::TerminalSignal) -> TerminalActivity {
    match signal {
        qwertty::TerminalSignal::Suspend => TerminalActivity::Suspend,
        qwertty::TerminalSignal::Continue => TerminalActivity::Continue,
        qwertty::TerminalSignal::Terminate | qwertty::TerminalSignal::Interrupt => {
            TerminalActivity::Terminate
        }
        _ => TerminalActivity::Ignore,
    }
}

/// Whether `error`, from reading or leaving the terminal, says it hung up:
/// its input ended, or a read or a write failed with EIO, as both do on a
/// terminal whose other end closed (Linux reads with EIO, macOS with an end
/// of input).
#[cfg(unix)]
fn terminal_hung_up(error: &io::Error) -> bool {
    if error.kind() == io::ErrorKind::UnexpectedEof || error.raw_os_error() == Some(libc::EIO) {
        return true;
    }
    let mut source = error
        .get_ref()
        .map(|inner| inner as &(dyn std::error::Error + 'static));
    while let Some(current) = source {
        if current
            .downcast_ref::<io::Error>()
            .and_then(io::Error::raw_os_error)
            == Some(libc::EIO)
        {
            return true;
        }
        source = current.source();
    }
    false
}

/// Only the unix TUI takes the end of a session over.
#[cfg(not(unix))]
fn terminal_hung_up(_error: &io::Error) -> bool {
    false
}

#[cfg(unix)]
