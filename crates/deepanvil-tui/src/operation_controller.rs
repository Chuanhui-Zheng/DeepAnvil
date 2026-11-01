use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::time::Duration;
use std::{
    collections::{HashMap, HashSet},
    io,
};

use crossbeam_channel::Sender;
use deepanvil_core::cancel::{OperationId, OperationIdAllocator};
use deepanvil_runtime::schedules::delivery::PresentedDelivery;

use crate::prestart_mcp::{McpServers, PrestartedMcp};
use crate::process_interrupt::ProcessInterruptHandle;
use crate::protocol::{
    SubmitToken, TuiEvent, TuiInteractionKey, TuiInteractionKind, TuiInteractionResponse,
};
use crate::surface_projection::TuiStreamDeliveryWatermark;

/// Presentation-side correlation for a typed runtime surface operation.
///
/// This handle intentionally exposes no legacy operation handle, interaction
/// broker, or generation control to the typed surface client.
#[derive(Clone, Debug)]
pub(crate) struct TuiSurfaceTaskControl {
    hosted: Arc<HostedOperationState>,
    surface_ids: Arc<OperationIdAllocator>,
    process_interrupt: ProcessInterruptHandle,
    user_config_dir: Option<PathBuf>,
    pub(crate) last_valid_mcp: Arc<Mutex<Option<crate::protocol::McpAttachmentConfigs>>>,
    launch_folder: PathBuf,
    launch_project: PathBuf,
}

/// Holds the next background command stop until the test lets it go.
#[cfg(test)]
pub(crate) static TERMINAL_STOP_GATE: std::sync::Mutex<Option<crossbeam_channel::Receiver<()>>> =
    std::sync::Mutex::new(None);

impl TuiSurfaceTaskControl {
    pub(crate) fn for_launch(launch_folder: PathBuf, launch_project: PathBuf) -> Self {
        Self {
            hosted: Arc::new(HostedOperationState::default()),
            surface_ids: Arc::new(OperationIdAllocator::default()),
            process_interrupt: ProcessInterruptHandle::shared_with_runtime(),
            user_config_dir: None,
            last_valid_mcp: Default::default(),
            launch_folder,
            launch_project,
        }
    }

    #[cfg(test)]
    pub(crate) fn new() -> Self {
        Self::for_folder_for_test(&std::env::current_dir().unwrap_or_default())
    }

    #[cfg(test)]
    pub(crate) fn for_folder_for_test(folder: &Path) -> Self {
        let (launch_folder, launch_project) = crate::app::launch_paths(folder);
        Self::for_launch(launch_folder, launch_project)
    }

    pub(crate) fn with_user_config_dir(mut self, dir: Option<PathBuf>) -> Self {
        self.user_config_dir = dir;
        self
    }

    pub(crate) fn user_config_dir(&self) -> Option<&std::path::Path> {
        self.user_config_dir.as_deref()
    }

    pub(crate) fn launch_project(&self) -> &Path {
        &self.launch_project
    }

    pub(crate) fn launch_folder(&self) -> &Path {
        &self.launch_folder
    }

    #[cfg(test)]
    pub(crate) fn isolated_for_test() -> Self {
        Self::new()
    }
}

#[derive(Debug, Default)]
struct HostedOperationState {
    inner: Mutex<HostedOperationInner>,
    surface_presentation_transition: Mutex<()>,
    settings_order: Mutex<crate::hosted_settings::HostedSettingsOrder>,
    next_settings_sequence: std::sync::atomic::AtomicU64,
    changed: Condvar,
}

#[derive(Debug, Default)]
struct HostedOperationInner {
    surface_active: Option<SurfaceActiveOperation>,
    /// The messages submitted to the controller that threads are handling
    /// now (see [`TuiSurfaceTaskControl::handle_submit`]).
    handling_submits: Vec<HandlingSubmit>,
    /// Interaction bindings for the live child currently shown in the
    /// conversation. This is separate from the parent's active operation so
    /// focusing a child never steals cancellation/background ownership.
    focused_child_surface: Option<SurfaceActiveOperation>,
    followed_surfaces: HashMap<deepanvil_runtime::surface::SurfaceOperationId, SurfaceActiveOperation>,
    follow_recovery: Option<(deepanvil_runtime::surface::SurfaceOperationId, &'static str)>,
    surface_presentation_tasks: Vec<SurfacePresentationTask>,
    surface_activation_armed: bool,
    interrupt_requested: bool,
    background_requested: bool,
    surface_delivery_watermarks:
        HashMap<deepanvil_runtime::surface::SurfaceOperationId, TuiStreamDeliveryWatermark>,
    surface_terminal_deliveries: HashSet<deepanvil_runtime::surface::SurfaceOperationId>,
    queue_event_tx: Arc<Mutex<Option<Sender<TuiEvent>>>>,
    queue_runtime: Option<deepanvil_runtime::runtime_host::RuntimeThreadHandle>,
    settings_config: Option<Arc<Mutex<deepanvil_core::config::RunConfig>>>,
    settings_target_thread_id: Option<String>,
    settings_restricted: bool,
    queue_watcher_stop: Option<Arc<AtomicBool>>,
    last_delivery_ids: HashMap<String, String>,
    queue_interactions: HashMap<TuiInteractionKey, PendingQueueInteraction>,
    queue_interactions_closed: bool,
    /// The MCP servers that started with the TUI, until a thread takes them.
    prestart_mcp: Option<PrestartedMcp>,
    /// Whether those servers wait for first-run setup to be done before
    /// they start.
    mcp_prestart_held: bool,
    /// Where `/mcp` saves and deletes MCP logins: the config's
    /// `mcp_credentials_path`.
    mcp_credentials_path: Option<PathBuf>,
    /// What is on screen, once the controller has started. The dispatcher
    /// changes it without waiting for the controller.
    view: Option<crate::hosted_view::HostedView>,
    exit_conversation: crate::exit_policy::ExitConversation,
    shutdown: bool,
}

#[derive(Debug)]
struct PendingQueueInteraction {
    thread_id: String,
    event: TuiEvent,
    response: std::sync::mpsc::SyncSender<io::Result<TuiInteractionResponse>>,
}

/// A message submitted to the controller, as the thread handling it knows it.
#[derive(Debug)]
struct HandlingSubmit {
    thread: std::thread::ThreadId,
    token: Option<SubmitToken>,
    /// Whether an operation has become active for it.
    operation_active: bool,
}

/// Ends the handling of a submit that [`TuiSurfaceTaskControl::handle_submit`]
/// began, when it goes out of scope.
pub(crate) struct SubmitHandling<'a> {
    control: &'a TuiSurfaceTaskControl,
}

impl SubmitHandling<'_> {
    /// Whether an operation became active for the submit.
    pub(crate) fn operation_became_active(&self) -> bool {
        let thread = std::thread::current().id();
        self.control
            .lock_hosted()
            .handling_submits
            .iter()
            .rev()
            .find(|submit| submit.thread == thread)
            .is_some_and(|submit| submit.operation_active)
    }
}

impl Drop for SubmitHandling<'_> {
    fn drop(&mut self) {
        let thread = std::thread::current().id();
        let mut hosted = self.control.lock_hosted();
        // The thread's latest: a submit handled inside another ends first.
        if let Some(index) = hosted
            .handling_submits
            .iter()
            .rposition(|submit| submit.thread == thread)
        {
            hosted.handling_submits.remove(index);
        }
    }
}

#[derive(Debug)]
struct SurfacePresentationTask {
    operation_id: deepanvil_runtime::surface::SurfaceOperationId,
    cancelled: Arc<AtomicBool>,
    handle: std::thread::JoinHandle<()>,
}

#[derive(Clone, Debug)]
pub(crate) struct SurfacePresentationCancellation {
    cancelled: Arc<AtomicBool>,
}

impl SurfacePresentationCancellation {
    pub(crate) fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
    }
}

#[cfg_attr(test, allow(dead_code))]
impl TuiSurfaceTaskControl {
    #[cfg(test)]
    pub(crate) fn current_id(&self) -> Option<OperationId> {
        self.lock_hosted()
            .surface_active
            .as_ref()
            .map(|operation| operation.ui_operation_id)
    }

    #[cfg(test)]
    pub(crate) fn has_pending_interrupt(&self) -> bool {
        self.lock_hosted().interrupt_requested
    }

    /// Notes that the calling thread is handling a message submitted to the
    /// controller, until the returned guard goes out of scope. `token` is the
    /// name the renderer gave the message, if it did. The operations this
    /// thread makes active meanwhile are that message's: they carry the token
    /// ([`Self::submit_token`]), and the guard says whether any became active.
    /// The operations of every other thread, and of this one when it is not
    /// handling a submit, are not.
    pub(crate) fn handle_submit(&self, token: Option<SubmitToken>) -> SubmitHandling<'_> {
        self.lock_hosted().handling_submits.push(HandlingSubmit {
            thread: std::thread::current().id(),
            token,
            operation_active: false,
        });
        SubmitHandling { control: self }
    }

    /// The token of the message the calling thread is handling, if it is
    /// handling one that has a token.
    pub(crate) fn submit_token(&self) -> Option<SubmitToken> {
        let thread = std::thread::current().id();
        self.lock_hosted()
            .handling_submits
            .iter()
            .rev()
            .find(|submit| submit.thread == thread)
            .and_then(|submit| submit.token)
    }

    pub(crate) fn interrupt_current(&self) -> io::Result<bool> {
        // First stop the OS process group directly. A shell blocked in a TCP
        // recv cannot be reached through a degraded session write, and a
        // cancellation token only asks the runtime to stop the next turn.
        self.process_interrupt.force_kill();
        let mut hosted = self.lock_hosted();
        if cancel_surface_if_active_checked(&mut hosted)? {
            return Ok(true);
        }
        drop(hosted);
        if self
            .interrupt_runtime_turn(self.main_or_side_runtime(), false)?
            .is_some()
        {
            return Ok(true);
        }
        let mut hosted = self.lock_hosted();
        if hosted.shutdown || !hosted.surface_activation_armed {
            return Ok(false);
        }
        hosted.interrupt_requested = true;
        Ok(true)
    }

    fn interrupt_runtime_turn(
        &self,
        queue_runtime: Option<deepanvil_runtime::runtime_host::RuntimeThreadHandle>,
        shutting_down: bool,
    ) -> io::Result<Option<deepanvil_runtime::runtime_host::OperationCompletion>> {
        if let Some(runtime) = queue_runtime.filter(|runtime| shutting_down || runtime.is_busy())
            && (shutting_down
                || Self::pause_running_queue(&runtime)
                || !self.lock_hosted().surface_activation_armed)
        {
            if !shutting_down {
                self.cancel_queue_interactions();
            }
            return runtime
                .interrupt_active_with_completion()
                .map_err(|error| io::Error::other(error.to_string()));
        }
        Ok(None)
    }

    fn pause_running_queue(runtime: &deepanvil_runtime::runtime_host::RuntimeThreadHandle) -> bool {
        let snapshot = runtime.subscribe_prompt_queue().borrow().clone();
        let queued_turn = snapshot.running_item().is_some();
        if queued_turn && !snapshot.paused {
            // Persist the pause before waking a blocked interaction. The
            // interaction may be the last thing keeping the active task
            // alive; cancelling it first could let the next FIFO item
            // start before the interrupt command reaches the actor.
            let _ = runtime.prompt_queue(deepanvil_runtime::prompt_queue::PromptQueueAction::Pause {
                expected_revision: snapshot.revision,
            });
        }
        queued_turn
    }

    pub(crate) fn request_background_current(&self) -> bool {
        let mut hosted = self.lock_hosted();
        if hosted.shutdown {
            return false;
        }
        if let Some(surface) = hosted.surface_active.as_mut() {
            surface.background_requested = true;
        } else {
            hosted.background_requested = true;
        }
        drop(hosted);
        self.hosted.changed.notify_all();
        true
    }

    pub(crate) fn queue_prompt(
        &self,
        prompt: String,
        bindings: deepanvil_runtime::mentions::MentionBindings,
        images: Vec<deepanvil_core::conversation::ImageInput>,
    ) -> Result<
        Option<deepanvil_runtime::prompt_queue::PromptQueueSnapshot>,
        Box<deepanvil_runtime::prompt_queue::PromptQueueMutationError>,
    > {
        let surface = self.lock_hosted().surface_active.clone();
        let Some(surface) = surface else {
            return Ok(None);
        };
        surface
            .client
            .prompt_queue(deepanvil_runtime::prompt_queue::PromptQueueAction::Add {
                input: deepanvil_runtime::prompt_queue::PromptQueueInput {
                    text: prompt,
                    mention_bindings: bindings,
                    images,
                },
            })
            .map(Some)
            .map_err(Box::new)
    }

    /// `Ctrl+Enter` while a turn runs. Plain text joins the running turn
    /// through its steer channel, so the model sees it before its next
    /// request; the runtime's steer carries text only, so a follow-up with
    /// attachments or text the person did not type, such as an MCP
    /// prompt's — or one that arrives as the turn ends — is queued ahead of
    /// every other follow-up instead, with its record.
    pub(crate) fn submit_now(
        &self,
        prompt: String,
        bindings: deepanvil_runtime::mentions::MentionBindings,
        images: Vec<deepanvil_core::conversation::ImageInput>,
    ) -> Result<SubmitNowOutcome, Box<deepanvil_runtime::prompt_queue::PromptQueueMutationError>> {
        let (surface, runtime) = {
            let hosted = self.lock_hosted();
            (hosted.surface_active.clone(), hosted.queue_runtime.clone())
        };
        // Steering needs only the running turn, which the runtime may have
        // started itself (a queued message, or a wake after background agents
        // finish) without a TUI operation.
        if bindings.is_plain_text()
            && images.is_empty()
            && runtime.is_some_and(|runtime| steer_running_turn(&runtime, &prompt))
        {
            return Ok(SubmitNowOutcome::Steered);
        }
        let Some(surface) = surface else {
            return Ok(SubmitNowOutcome::NoActiveOperation);
        };
        let queued = surface
            .client
            .prompt_queue(deepanvil_runtime::prompt_queue::PromptQueueAction::Add {
                input: deepanvil_runtime::prompt_queue::PromptQueueInput {
                    text: prompt,
                    mention_bindings: bindings,
                    images,
                },
            })
            .map_err(Box::new)?;
        let Some(ordered_ids) = newest_first_order(&queued) else {
            return Ok(SubmitNowOutcome::Queued(queued));
        };
        // A rejected reorder (the queue moved on meanwhile) leaves the
        // follow-up queued last rather than lost.
        let reordered = surface
            .client
            .prompt_queue(deepanvil_runtime::prompt_queue::PromptQueueAction::Reorder {
                expected_revision: queued.revision,
                ordered_ids,
            })
            .unwrap_or(queued);
        Ok(SubmitNowOutcome::Queued(reordered))
    }

    pub(crate) fn prompt_queue_action(
        &self,
        action: deepanvil_runtime::prompt_queue::PromptQueueAction,
    ) -> io::Result<Option<deepanvil_runtime::prompt_queue::PromptQueueSnapshot>> {
        let surface = self.lock_hosted().surface_active.clone();
        let Some(surface) = surface else {
            return Ok(None);
        };
        let result = surface.client.prompt_queue(action.clone());
        crate::queued_input::settled_queue_action(&action, result)
            .map(Some)
            .map_err(|error| io::Error::other(error.to_string()))
    }

    pub(crate) fn stop_background_task(
        &self,
        task_id: &str,
        origin: deepanvil_runtime::surface::StopOrigin,
        target: Option<&crate::protocol::SubmissionTarget>,
        event_tx: &Sender<TuiEvent>,
    ) -> Result<Option<crate::surface_client::TaskStopResult>, crate::surface_client::TaskStopError>
    {
        use crate::surface_client::TaskStopError;
        use deepanvil_runtime::surface::StopOrigin;
        let runtime = match origin {
            StopOrigin::AgentsPanel => self.main_runtime(),
            StopOrigin::AgentConversation => {
                let (view, target) = self.view().zip(target).ok_or_else(|| {
                    TaskStopError::ConversationRefused("the conversation is unavailable".to_owned())
                })?;
                Some(
                    view.conversation_stop_parent(target, task_id)
                        .map_err(TaskStopError::ConversationRefused)?,
                )
            }
        };
        let Some(runtime) = runtime else {
            return Ok(None);
        };
        if runtime
            .task_registry()
            .get(task_id)
            .is_some_and(|task| task.task_type == deepanvil_core::task_types::TaskType::MainSession)
        {
            return Ok(None);
        }
        crate::surface_client::stop_task(&runtime.typed_surface(), task_id, origin, self, event_tx)
            .map(Some)
    }

    /// Reads an agent's transcript without going through the hosted
    /// controller, which a running turn keeps busy until the turn ends: the
    /// Agents panel opened on a running agent otherwise sat on "Loading" for
    /// as long as the parent waited for that agent. `None` before the runtime
    /// thread exists, when the controller answers instead.
    pub(crate) fn read_task_transcript(
        &self,
        request: &crate::protocol::TaskTranscriptRequest,
    ) -> Option<crate::protocol::TaskTranscriptResult> {
        let runtime = self.main_or_side_runtime()?;
        Some(crate::surface_client::read_task_transcript(
            &runtime.typed_surface(),
            request,
        ))
    }

    /// Main's background commands, and a page of one, read without the hosted
    /// controller, which a running turn keeps busy. `None` before main's
    /// runtime thread exists.
    pub(crate) fn read_terminal(
        &self,
        request: &crate::protocol::TerminalReadRequest,
    ) -> Option<Result<crate::protocol::TerminalReadResult, String>> {
        let runtime = self.main_runtime()?;
        let read = || {
            let tasks = if request.list {
                Some(runtime.terminal_tasks()?)
            } else {
                None
            };
            let page = match &request.task_id {
                Some(task_id) => runtime.read_terminal_output(
                    task_id,
                    request.offset,
                    crate::protocol::TERMINAL_PAGE_BYTES,
                )?,
                None => None,
            };
            Ok(crate::protocol::TerminalReadResult {
                thread_id: runtime.thread_id().to_owned(),
                tasks,
                page,
            })
        };
        Some(
            read().map_err(|error: deepanvil_runtime::runtime_host::RuntimeHostError| error.to_string()),
        )
    }

    /// Stops one of main's background commands. `None` before main's runtime
    /// thread exists.
    pub(crate) fn stop_terminal_task(&self, task_id: &str) -> Option<Result<bool, String>> {
        #[cfg(test)]
        if let Some(gate) = TERMINAL_STOP_GATE
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take()
        {
            let _ = gate.recv();
        }
        let runtime = self.main_runtime()?;
        Some(
            runtime
                .stop_terminal_task(task_id)
                .map_err(|error| error.to_string()),
        )
    }

    /// Called once by the controller as it starts, before it takes its
    /// first action.
    pub(crate) fn bind_view(&self, view: crate::hosted_view::HostedView) {
        self.lock_hosted().view = Some(view);
    }

    /// Lets go of the view as the controller ends: it holds the runtime
    /// host's handle.
    pub(crate) fn unbind_view(&self) {
        self.lock_hosted().view = None;
    }

    pub(crate) fn view(&self) -> Option<crate::hosted_view::HostedView> {
        self.lock_hosted().view.clone()
    }

    pub(crate) fn bind_hosted_settings_config(
        &self,
        config: Arc<Mutex<deepanvil_core::config::RunConfig>>,
    ) {
        let _order = self
            .hosted
            .settings_order
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        self.lock_hosted().settings_config = Some(config);
    }

    pub(crate) fn desktop_notifications_enabled(&self) -> bool {
        let config = self.lock_hosted().settings_config.clone();
        config.is_some_and(|config| {
            config
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .desktop_notifications
        })
    }

    pub(crate) fn restrict_hosted_settings(&self, restricted: bool) {
        let _order = self
            .hosted
            .settings_order
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        self.lock_hosted().settings_restricted = restricted;
    }

    pub(crate) fn with_hosted_session_install<R>(
        &self,
        started: &deepanvil_runtime::runtime_host::RuntimeThreadHandle,
        install: impl FnOnce() -> R,
    ) -> R {
        let _order = self
            .hosted
            .settings_order
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let result = install();
        // Retire the old settings target before the new attachment is
        // announced. A dispatcher may still have captured its old handle.
        self.lock_hosted().settings_target_thread_id = Some(started.thread_id().to_string());
        result
    }

    pub(crate) fn stamp_settings_action(&self, encoded: String) -> String {
        let thread_id = self
            .runtime_thread()
            .map(|bound| bound.thread_id().to_owned());
        crate::hosted_settings::QueuedSettings {
            sequence: self
                .hosted
                .next_settings_sequence
                .fetch_add(1, Ordering::Relaxed),
            thread_id,
            encoded,
        }
        .encode()
    }

    pub(crate) fn apply_ordered_settings(
        &self,
        thread: Option<&deepanvil_runtime::runtime_host::RuntimeThreadHandle>,
        config: &Arc<Mutex<deepanvil_core::config::RunConfig>>,
        event_tx: &Sender<TuiEvent>,
        patches: Vec<deepanvil_runtime::surface::RuntimeSettingsPatch>,
        queued: Option<&crate::hosted_settings::QueuedSettings>,
    ) -> bool {
        // Serialize the runtime commit, config mirror, and event publication
        // across the dispatcher and hosted controller. No hosted/config lock
        // is held while calling the runtime.
        let mut order = self
            .hosted
            .settings_order
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let (target_changed, restricted) = {
            let hosted = self.lock_hosted();
            (
                hosted
                    .settings_target_thread_id
                    .as_deref()
                    .is_some_and(|id| {
                        thread.map(deepanvil_runtime::runtime_host::RuntimeThreadHandle::thread_id)
                            != Some(id)
                    }),
                hosted.settings_restricted || hosted.focused_child_surface.is_some(),
            )
        };
        let reply_id = queued
            .and_then(|queued| crate::hosted_settings::QueuedSettings::reply_id(&queued.encoded));
        let refusal = if target_changed {
            Some("settings target is no longer in view")
        } else if restricted
            && patches.contains(&deepanvil_runtime::surface::RuntimeSettingsPatch::EnableFullAccess)
        {
            Some("this command is unavailable in a side conversation; return to main first")
        } else {
            None
        };
        if let Some(message) = refusal {
            let event = match reply_id {
                Some(id) => TuiEvent::SettingsReply {
                    id,
                    result: Err(message.into()),
                },
                None => TuiEvent::Error(message.into()),
            };
            let _ = event_tx.send(event);
            return false;
        }
        order.commit_hosted_settings(thread, config, event_tx, patches, queued)
    }

    /// A foreground turn keeps the hosted controller busy, including while
    /// waiting on approval. Let the runtime answer form submissions and
    /// confirmed Full Access while that turn is still active.
    pub(crate) fn try_apply_active_settings(&self, encoded: &str) -> bool {
        let queued = crate::hosted_settings::QueuedSettings::decode(encoded);
        let encoded = queued
            .as_ref()
            .map_or(encoded, |queued| queued.encoded.as_str());
        let Some(intent) = crate::slash_command_actions::decode_settings_intent(encoded) else {
            return false;
        };
        if !intent.full_access_confirmed && intent.reply_id.is_none() {
            return false;
        }
        let (runtime, config, event_tx, restricted) = {
            let hosted = self.lock_hosted();
            let (Some(runtime), Some(config)) =
                (hosted.queue_runtime.clone(), hosted.settings_config.clone())
            else {
                return false;
            };
            let Some(event_tx) = hosted
                .queue_event_tx
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .clone()
            else {
                return false;
            };
            let restricted = hosted.settings_restricted
                || hosted.focused_child_surface.is_some()
                || runtime.parent_thread_id().is_some();
            (runtime, config, event_tx, restricted)
        };
        if !runtime.is_busy() {
            return false;
        }
        if restricted {
            crate::hosted_settings::report_settings_rejection(
                Some(&runtime),
                &event_tx,
                "this command is unavailable in a side conversation; return to main first".into(),
                intent.reply_id,
            );
            return true;
        }
        self.apply_ordered_settings(
            Some(&runtime),
            &config,
            &event_tx,
            crate::hosted_settings::settings_intent_patches(intent),
            queued.as_ref(),
        );
        true
    }

    /// The runtime thread the controller operates on. `None` before the
    /// conversation starts.
    pub(crate) fn runtime_thread(&self) -> Option<deepanvil_runtime::runtime_host::RuntimeThreadHandle> {
        self.lock_hosted().queue_runtime.clone()
    }

    #[cfg(test)]
    pub(crate) fn queue_watcher_stop_for_test(&self) -> Option<Arc<AtomicBool>> {
        self.lock_hosted().queue_watcher_stop.clone()
    }

    /// Main's thread, even while visiting an agent or a side conversation.
    pub(crate) fn main_runtime(&self) -> Option<deepanvil_runtime::runtime_host::RuntimeThreadHandle> {
        let hosted = self.lock_hosted();
        let Some(view) = hosted.view.clone() else {
            return hosted
                .focused_child_surface
                .is_none()
                .then(|| hosted.queue_runtime.clone())
                .flatten();
        };
        drop(hosted);
        view.main_runtime(self)
    }

    pub(crate) fn record_exit_conversation(
        &self,
        main: Option<&deepanvil_runtime::runtime_host::RuntimeThreadHandle>,
    ) {
        let exit = crate::exit_policy::ExitConversation {
            session_id: main.and_then(|thread| thread.session_id().map(str::to_owned)),
            pending_alarms: crate::exit_policy::pending_alarm_count(main),
        };
        self.lock_hosted().exit_conversation = exit;
    }

    pub(crate) fn take_exit_conversation(&self) -> crate::exit_policy::ExitConversation {
        std::mem::take(&mut self.lock_hosted().exit_conversation)
    }

    /// A side conversation owns its own work; visiting an agent still targets main's work.
    pub(crate) fn main_or_side_runtime(
        &self,
    ) -> Option<deepanvil_runtime::runtime_host::RuntimeThreadHandle> {
        if self.view().is_some_and(|view| view.side_active()) {
            self.runtime_thread()
        } else {
            self.main_runtime()
        }
    }

    /// Lets go of the runtime thread in view, and it of this control, as the
    /// controller ends. Its prompt queue's interaction handlers hold the
    /// control, which holds the thread: otherwise neither would be dropped
    /// on quitting, nor the thread's MCP servers stopped.
    pub(crate) fn release_runtime_thread(&self) {
        let runtime = self.lock_hosted().queue_runtime.take();
        if let Some(runtime) = runtime {
            runtime.set_prompt_queue_interaction_handlers(
                deepanvil_runtime::runtime_host::PromptQueueInteractionHandlers::default(),
            );
        }
    }

    /// Keeps the MCP servers of the config from starting with the TUI until
    /// first-run setup is done ([`crate::protocol::UserAction::SetupFinished`]),
    /// and with them the conversation `--resume` or `--continue` names:
    /// nothing a workspace's config runs starts before the user has accepted
    /// the workspace.
    pub(crate) fn hold_mcp_prestart(&self) {
        self.lock_hosted().mcp_prestart_held = true;
    }

    /// Whether the MCP servers wait for first-run setup to be done.
    pub(crate) fn mcp_prestart_held(&self) -> bool {
        self.lock_hosted().mcp_prestart_held
    }

    /// Lets the MCP servers held back for first-run setup start. Returns
    /// whether they were held back, once.
