use deepanvil_core::approval_types::ActionKind;
use deepanvil_core::approval_types::ApprovalMode;
use deepanvil_core::cancel::CancelToken;
use deepanvil_core::config::{
    AdditionalWorkingDirectory, HistoryMode, ModelRuntimeConfig, OutputFormat, ProviderKind,
    RunConfig, ThemeName, ToolConfig, WorkflowConfig,
};
use deepanvil_core::event_schema::{EventFactory, RunStatus};
use deepanvil_core::model::ModelSelection;
use deepanvil_core::subagent_config::SubagentConfig;
use deepanvil_core::task_types::{PendingToolCallSummary, TaskStatus};
use deepanvil_runtime::runtime_host::{
    GenerationContext, HostedTurnRequest, RuntimeHost, RuntimeThreadStartRequest,
    ThreadOperationExecutor, ThreadOperationOutcome,
};
use deepanvil_runtime::surface::{
    AttachResult, CompactionState, DisplayText, FreshAttachRequest, MutationDisposition,
    MutationReply, NonEmptyText, OperationTerminal, PinnedContextAction, PinnedContextRevision,
    PinnedContextSourceRevision, PinnedUserRevision, Sha256Digest, SurfaceAttachmentRole,
    SurfaceCapability, SurfaceCatalogEntryId, SurfaceEvent, SurfaceInteractionKind,
    SurfacePinnedContextEntry, SurfacePinnedContextKind, SurfaceRequestId, SurfaceShutdownReason,
    SurfaceSubscriptionItem, WaitOperationTerminalResult, WorkflowCatalogRevision,
    WorkflowControlAction,
};
use deepanvil_runtime::surface::{
    FreshSurfaceAttachment, MutationTarget, RuntimeSurfaceThreadHandle, SurfaceMutationErrorCode,
    SurfaceMutationRevision, SurfaceSnapshot, UncommittedMutation, WorkflowControlOutput,
};
use std::collections::{BTreeSet, HashMap};
use std::fs;
use std::io;
use std::path::PathBuf;
use std::process::Command;
use std::sync::{Arc, Mutex, mpsc};
use std::time::{Duration, Instant};

use crate::test_home_guard;
use tempfile::tempdir;

use deepanvil_runtime::surface::{
    FirstOperationCompletionPolicy, NonReplayableReason, OperationIngressCorrelation,
    OperationKind, OperationRequestIntent, OperationSettingsPreparation, ReplayabilityRequest,
    SurfaceInputRequest, SurfaceInputRequestBlock, SurfaceSubscriptionSealReason,
    ThreadPersistence,
};

static DEEPANVIL_HOME_TEST_LOCK: Mutex<()> = Mutex::new(());

/// Points DEEPANVIL_HOME at a home of the test's own until dropped, holding
/// [`DEEPANVIL_HOME_TEST_LOCK`] meanwhile, and puts it back even when the test
/// panics. The runtimes these tests start read the process-wide DEEPANVIL_HOME,
/// so under a threaded harness no two may share it, see it change mid-test,
/// or have it removed under them; nor may one panic poison the lock for the
/// rest.
struct DeepAnvilHomeGuard {
    previous: Option<std::ffi::OsString>,
    _deepanvil_home: deepanvil_core::home::TestDeepAnvilHomeGuard,
    _home: Option<tempfile::TempDir>,
    _lock: std::sync::MutexGuard<'static, ()>,
}

impl DeepAnvilHomeGuard {
    /// A fresh temporary home.
    fn fresh() -> Self {
        let home = tempdir().expect("temporary DEEPANVIL_HOME");
        let mut guard = Self::at(home.path());
        guard._home = Some(home);
        guard
    }

    /// `home`, which the test keeps.
    fn at(home: &std::path::Path) -> Self {
        let lock = DEEPANVIL_HOME_TEST_LOCK
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let deepanvil_home = deepanvil_core::home::TestDeepAnvilHomeGuard::clear();
        let previous = std::env::var_os("DEEPANVIL_HOME");
        unsafe { std::env::set_var("DEEPANVIL_HOME", home) };
        Self {
            previous,
            _deepanvil_home: deepanvil_home,
            _home: None,
            _lock: lock,
        }
    }
}

impl Drop for DeepAnvilHomeGuard {
    fn drop(&mut self) {
        match self.previous.take() {
            Some(previous) => unsafe { std::env::set_var("DEEPANVIL_HOME", previous) },
            None => unsafe { std::env::remove_var("DEEPANVIL_HOME") },
        }
    }
}
const EPHEMERAL_CONFIG_CHILD_ENV: &str = "DEEPANVIL_RUNTIME_SURFACE_EPHEMERAL_CONFIG_CHILD";
const EPHEMERAL_CONFIG_CWD_ENV: &str = "DEEPANVIL_RUNTIME_SURFACE_EPHEMERAL_CONFIG_CWD";

struct ObserveAutoMemoryExecutor {
    observed: mpsc::SyncSender<bool>,
}

impl ThreadOperationExecutor for ObserveAutoMemoryExecutor {
    fn run_turn(
        &self,
        thread: &mut deepanvil_runtime::thread::RuntimeThread,
        _request: &HostedTurnRequest,
        generation: &GenerationContext,
        _events: &mut EventFactory,
        _writer: &mut (dyn io::Write + Send),
        _cancel: &CancelToken,
    ) -> io::Result<ThreadOperationOutcome> {
        self.observed
            .send(generation.config().auto_memory)
            .map_err(|_| io::Error::other("auto-memory observer closed"))?;
        thread.lifecycle_mut().finish_task(RunStatus::Success);
        Ok(RunStatus::Success.into())
    }
}

#[test]
fn closed_host_facade_starts_a_typed_thread_surface() {
    let _home = DeepAnvilHomeGuard::fresh();
    let cwd = tempdir().expect("temp cwd");
    let host = RuntimeHost::start().expect("runtime host");
    let surface_host = host.surface_handle();
    let thread = surface_host
        .start_thread(test_config(cwd.path().to_path_buf()), "facade")
        .expect("typed thread");

    assert!(!thread.thread_id().is_empty());
    let surface = thread.surface();
    let attachment = match surface.attach_fresh(FreshAttachRequest {
        request_id: SurfaceRequestId::new(),
        role: SurfaceAttachmentRole::Tui,
        requested_capabilities: BTreeSet::from([SurfaceCapability::ReadSnapshot]),
        interaction_capabilities: BTreeSet::<SurfaceInteractionKind>::new(),
    }) {
        AttachResult::FreshAttached { attachment } => attachment,
        _ => panic!("unexpected attachment result"),
    };
    let thread_id = deepanvil_runtime::surface::SurfaceThreadId::try_from_bytes(
        *uuid::Uuid::parse_str(thread.thread_id())
            .expect("thread id is UUID")
            .as_bytes(),
    )
    .expect("surface thread id");
    assert_eq!(attachment.baseline.snapshot.thread.thread_id, thread_id);

    host.shutdown().expect("shutdown runtime host");
}

#[test]
fn explicit_history_disabled_one_shot_starts_an_ephemeral_typed_surface() {
    let _home = DeepAnvilHomeGuard::fresh();
    if std::env::var_os(EPHEMERAL_CONFIG_CHILD_ENV).is_none() {
        let home = tempdir().expect("temporary DEEPANVIL_HOME");
        let cwd = tempdir().expect("temp cwd");
        let output = Command::new(std::env::current_exe().expect("runtime surface test binary"))
            .args([
                "--exact",
                "runtime_surface_host::explicit_history_disabled_one_shot_starts_an_ephemeral_typed_surface",
                "--nocapture",
            ])
            .env(EPHEMERAL_CONFIG_CHILD_ENV, "1")
            .env(EPHEMERAL_CONFIG_CWD_ENV, cwd.path())
            .env("DEEPANVIL_HOME", home.path())
            .env(test_home_guard::FIXTURE_HOME, home.path())
            .env_remove("DEEPANVIL_HOME")
            .env_remove("DEEPANVIL_INVOKED_AS")
            .env_remove("DEEPANVIL_NPM_BRIDGE")
            .output()
            .expect("run isolated ephemeral runtime test");
        assert!(
            output.status.success(),
            "isolated ephemeral runtime test failed\nstdout:\n{}\nstderr:\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        let entries = fs::read_dir(home.path())
            .expect("read ephemeral DEEPANVIL_HOME")
            .filter_map(Result::ok)
            .map(|entry| entry.file_name().to_string_lossy().into_owned())
            .filter(|name| name != "agent-events.jsonl" && name != "agent-events.lock")
            .collect::<Vec<_>>();
        assert!(
            entries.is_empty(),
            "ephemeral one-shot wrote persistent DEEPANVIL_HOME state: {entries:?}"
        );
        for directory in [".deepanvil", ".deepanvil"] {
            assert!(
                !directory_tree_has_files(&cwd.path().join(directory)),
                "ephemeral one-shot wrote persistent workspace state under {directory}"
            );
        }
        return;
    }

    let cwd =
        PathBuf::from(std::env::var_os(EPHEMERAL_CONFIG_CWD_ENV).expect("isolated ephemeral cwd"));
    let (observed_tx, observed_rx) = mpsc::sync_channel(1);
    let host = RuntimeHost::start_with_executor(Arc::new(ObserveAutoMemoryExecutor {
        observed: observed_tx,
    }))
    .expect("runtime host");
    let mut config = test_config(cwd.clone());
    config.history_mode = HistoryMode::Disabled;
    config.auto_memory = true;
    let thread = host
        .surface_handle()
        .start_thread_with_request(
            RuntimeThreadStartRequest::new(config, "stateless submit")
                .with_ephemeral_non_catalogued_one_shot(FirstOperationCompletionPolicy::Terminal),
        )
        .expect("ephemeral typed thread");

    assert!(thread.session_id().is_none());
    let surface = thread.surface();
    let attachment = match surface.attach_fresh(FreshAttachRequest {
        request_id: SurfaceRequestId::new(),
        role: SurfaceAttachmentRole::Tui,
        requested_capabilities: BTreeSet::from([
            SurfaceCapability::ReadSnapshot,
            SurfaceCapability::SubmitOperation,
            SurfaceCapability::ControlBoundOperation,
        ]),
        interaction_capabilities: BTreeSet::new(),
    }) {
        AttachResult::FreshAttached { attachment } => attachment,
        _ => panic!("ephemeral surface must be attachable"),
    };
    assert_eq!(
        attachment.baseline.snapshot.thread.persistence,
        ThreadPersistence::EphemeralNonCataloguedOneShot {
            close_after: FirstOperationCompletionPolicy::Terminal,
        }
    );
    assert!(matches!(
        attachment.baseline.snapshot.cursor.source_revision,
        deepanvil_runtime::surface::CursorSourceRevision::Ephemeral { live_revision }
            if live_revision.get() == 1
    ));
    assert_eq!(
        attachment.baseline.snapshot.thread.thread_id.as_bytes(),
        uuid::Uuid::parse_str(thread.thread_id())
            .expect("runtime thread id is UUIDv7")
            .as_bytes()
    );
    let mut subscription = surface
        .claim_subscription(&attachment.subscription)
        .expect("ephemeral subscription");
    let snapshot = attachment.baseline.snapshot;
    let reserved = match attachment
        .client
        .reserve_operation(
            SurfaceRequestId::new(),
            ephemeral_one_shot_intent(&snapshot, "finish one-shot"),
        )
        .expect("reserve ephemeral operation")
    {
        MutationReply::Committed { value, .. } => value,
        _ => panic!("ephemeral reservation must commit"),
    };
    let _ = attachment
        .client
        .admit_reserved(
            SurfaceRequestId::new(),
            reserved.operation_id.clone(),
            reserved.lease.lease_id,
        )
        .expect("admit ephemeral operation");
    assert_eq!(
        observed_rx
            .recv_timeout(Duration::from_secs(1))
            .expect("observe effective actor config"),
        false,
        "ephemeral actor retained caller auto-memory configuration"
    );

    let deadline = Instant::now() + Duration::from_secs(2);
    let mut terminal_visible = false;
    let mut sealed = false;
    while Instant::now() < deadline {
        match subscription.recv_timeout(Duration::from_millis(20)) {
            Some(SurfaceSubscriptionItem::Batch { batch }) => {
                terminal_visible |= batch.events.as_slice().iter().any(|event| {
                    matches!(
                        &event.event,
                        SurfaceEvent::Operation(
                            deepanvil_runtime::surface::OperationPatch::Terminal { record }
                        ) if record.operation_id == reserved.operation_id
                    )
                });
            }
            Some(SurfaceSubscriptionItem::Sealed {
                reason: SurfaceSubscriptionSealReason::ThreadClosed,
            }) => {
                sealed = true;
                break;
            }
            _ => {}
        }
    }
    assert!(terminal_visible, "one-shot terminal was not published");
    assert!(sealed, "one-shot subscription was not sealed");
    while thread.is_available() && Instant::now() < deadline {
        std::thread::yield_now();
    }
    assert!(!thread.is_available(), "one-shot actor remained available");

    host.shutdown().expect("shutdown runtime host");
}

#[test]
fn not_admitted_one_shot_closes_and_rejects_reuse() {
    let _home = DeepAnvilHomeGuard::fresh();
    let cwd = tempdir().expect("temp cwd");
    let host = RuntimeHost::start().expect("runtime host");
    let mut config = test_config(cwd.path().to_path_buf());
    config.history_mode = HistoryMode::Disabled;
    let thread = host
        .surface_handle()
        .start_thread_with_request(
            RuntimeThreadStartRequest::new(config, "cancelled stateless submit")
                .with_ephemeral_non_catalogued_one_shot(
                    FirstOperationCompletionPolicy::NotAdmitted,
                ),
        )
        .expect("ephemeral typed thread");
    let surface = thread.surface();
    let attachment = match surface.attach_fresh(FreshAttachRequest {
        request_id: SurfaceRequestId::new(),
        role: SurfaceAttachmentRole::Tui,
        requested_capabilities: BTreeSet::from([
            SurfaceCapability::ReadSnapshot,
            SurfaceCapability::SubmitOperation,
            SurfaceCapability::ControlBoundOperation,
        ]),
        interaction_capabilities: BTreeSet::new(),
    }) {
        AttachResult::FreshAttached { attachment } => attachment,
        _ => panic!("ephemeral surface must be attachable"),
    };
    let mut subscription = surface
        .claim_subscription(&attachment.subscription)
        .expect("ephemeral subscription");
    let snapshot = attachment.baseline.snapshot;
    let reserved = match attachment
        .client
        .reserve_operation(
            SurfaceRequestId::new(),
            ephemeral_one_shot_intent(&snapshot, "cancel before admission"),
        )
        .expect("reserve ephemeral operation")
    {
        MutationReply::Committed { value, .. } => value,
        _ => panic!("ephemeral reservation must commit"),
    };
    let _ = attachment
        .client
        .cancel_operation(SurfaceRequestId::new(), reserved.operation_id.clone())
        .expect("cancel reservation");
    let deadline = Instant::now() + Duration::from_secs(2);
    let mut saw_not_admitted = false;
    let mut sealed = false;
    while Instant::now() < deadline {
        match subscription.recv_timeout(Duration::from_millis(20)) {
            Some(SurfaceSubscriptionItem::Batch { batch }) => {
                saw_not_admitted |= batch.events.as_slice().iter().any(|event| {
                    matches!(
                        &event.event,
                        SurfaceEvent::Operation(
                            deepanvil_runtime::surface::OperationPatch::Terminal { record }
                        ) if record.operation_id == reserved.operation_id
                            && matches!(record.terminal, OperationTerminal::NotAdmitted { .. })
                    )
                });
            }
            Some(SurfaceSubscriptionItem::Sealed {
                reason: SurfaceSubscriptionSealReason::ThreadClosed,
            }) => {
                sealed = true;
                break;
            }
            _ => {}
        }
    }
    assert!(saw_not_admitted, "reservation terminal was not published");
    assert!(sealed, "cancelled one-shot subscription was not sealed");
    while thread.is_available() && Instant::now() < deadline {
        std::thread::yield_now();
    }
    assert!(
        !thread.is_available(),
        "cancelled one-shot remained available"
    );
    assert!(matches!(
        attachment.client.reserve_operation(
            SurfaceRequestId::new(),
            ephemeral_one_shot_intent(&snapshot, "must not be reused"),
        ),
        Err(deepanvil_runtime::surface::SurfaceClientCommandError::RuntimeUnavailable)
    ));
    host.shutdown().expect("shutdown runtime host");
}

#[test]
fn typed_thread_snapshot_preserves_configured_additional_directories() {
    let _home = DeepAnvilHomeGuard::fresh();
    let cwd = tempdir().expect("temp cwd");
    let extra = tempdir().expect("additional cwd");
    let host = RuntimeHost::start().expect("runtime host");
    let mut config = test_config(cwd.path().to_path_buf());
    config.runtime_workspace_roots =
        Some(vec![cwd.path().to_path_buf(), extra.path().to_path_buf()]);
    config.additional_working_directories = vec![AdditionalWorkingDirectory::new(
        extra.path().to_path_buf(),
        "acp",
    )];
    let thread = host
        .surface_handle()
        .start_thread(config, "additional roots")
        .expect("typed thread");
    let attachment = match thread.surface().attach_fresh(FreshAttachRequest {
        request_id: SurfaceRequestId::new(),
        role: SurfaceAttachmentRole::Tui,
        requested_capabilities: BTreeSet::from([SurfaceCapability::ReadSnapshot]),
        interaction_capabilities: BTreeSet::new(),
    }) {
        AttachResult::FreshAttached { attachment } => attachment,
        _ => panic!("unexpected attachment result"),
    };

    assert_eq!(
        attachment
            .baseline
            .snapshot
            .settings
            .effective
            .workspace_roots[1]
            .as_path(),
        extra.path()
    );
    assert_eq!(
        attachment
            .baseline
            .snapshot
            .settings
            .effective
            .additional_working_directories[0]
            .path
            .as_path(),
        extra.path()
    );
    assert_eq!(
        attachment
            .baseline
            .snapshot
            .settings
            .effective
            .additional_working_directories[0]
            .source
            .as_str(),
        "acp"
    );
    host.shutdown().expect("shutdown runtime host");
}

#[test]
fn unbound_thread_facade_does_not_issue_acp_surface_authority() {
    let _home = DeepAnvilHomeGuard::fresh();
    let cwd = tempdir().expect("temp cwd");
    let host = RuntimeHost::start().expect("runtime host");
    let thread = host
        .surface_handle()
        .start_thread(test_config(cwd.path().to_path_buf()), "ACP facade")
        .expect("typed thread");
    assert!(thread.acp_surface().is_none());
    host.shutdown().expect("shutdown runtime host");
}

#[test]
fn tui_surface_can_commit_and_publish_pinned_context() {
    let _home = DeepAnvilHomeGuard::fresh();
    let cwd = tempdir().expect("temp cwd");
    let host = RuntimeHost::start().expect("runtime host");
    let thread = host
        .surface_handle()
        .start_thread(test_config(cwd.path().to_path_buf()), "pinned context")
        .expect("typed thread");
    let surface = thread.surface();
    let attachment = match surface.attach_fresh(FreshAttachRequest {
        request_id: SurfaceRequestId::new(),
        role: SurfaceAttachmentRole::Tui,
        requested_capabilities: BTreeSet::from([
            SurfaceCapability::ReadSnapshot,
            SurfaceCapability::ManagePinnedContext,
        ]),
        interaction_capabilities: BTreeSet::new(),
    }) {
        AttachResult::FreshAttached { attachment } => attachment,
        _ => panic!("unexpected attachment result"),
    };
    let entry = SurfacePinnedContextEntry {
        id: SurfaceCatalogEntryId::try_new("user-note-1").unwrap(),
        kind: SurfacePinnedContextKind::User,
        label: NonEmptyText::try_new("remembered note").unwrap(),
        content: DisplayText::new("remember this"),
        content_digest: Sha256Digest::new([7; 32]),
        source_revision: PinnedContextSourceRevision::User(PinnedUserRevision::try_new(1).unwrap()),
    };
    let result = attachment.client.pinned_context_mutation(
        SurfaceRequestId::new(),
        PinnedContextAction::Add {
            expected_revision: PinnedContextRevision::try_new(1).unwrap(),
            entry: entry.clone(),
            memory_receipt: None,
        },
    );
    let output = match result.expect("pinned context command") {
        MutationReply::Committed { value, .. } => value,
        _ => panic!("unexpected pinned context result"),
    };
    assert_eq!(
        output.snapshot.revision,
        PinnedContextRevision::try_new(2).unwrap()
    );
    assert_eq!(output.snapshot.entries, vec![entry]);
    host.shutdown().expect("shutdown runtime host");
}

#[test]
fn tui_surface_manual_compaction_is_durable_before_terminal() {
    let _home = DeepAnvilHomeGuard::fresh();
    let cwd = tempdir().expect("temp cwd");
    let host = RuntimeHost::start().expect("runtime host");
    let thread = host
        .surface_handle()
        .start_thread(
            test_config(cwd.path().to_path_buf()),
            "typed manual compaction",
        )
        .expect("typed thread");
    let surface = thread.surface();
    let attachment = match surface.attach_fresh(FreshAttachRequest {
        request_id: SurfaceRequestId::new(),
        role: SurfaceAttachmentRole::Tui,
        requested_capabilities: BTreeSet::from([
            SurfaceCapability::ReadSnapshot,
            SurfaceCapability::SubmitOperation,
            SurfaceCapability::ControlBoundOperation,
        ]),
        interaction_capabilities: BTreeSet::new(),
    }) {
        AttachResult::FreshAttached { attachment } => attachment,
        _ => panic!("unexpected attachment result"),
    };
    let expected_context_revision = attachment.baseline.snapshot.context.revision;
    let mut subscription = surface
        .claim_subscription(&attachment.subscription)
        .expect("surface subscription");
    let output = match attachment
        .client
        .manual_compact(SurfaceRequestId::new(), expected_context_revision)
        .expect("manual compact command")
    {
        MutationReply::Committed { value, .. } => value,
        _ => panic!("manual compaction must commit"),
    };
    let terminal = attachment
        .client
        .wait_operation_terminal(SurfaceRequestId::new(), output.operation_id.clone())
        .expect("terminal wait");
    assert!(matches!(
        terminal,
        WaitOperationTerminalResult::Terminal { value }
            if matches!(value.terminal, OperationTerminal::Succeeded { .. })
    ));

    let mut saw_running = false;
    let mut saw_completed = false;
    let mut saw_terminal = false;
    while let Some(item) = subscription.try_recv() {
        if let SurfaceSubscriptionItem::Batch { batch } = item {
            for envelope in batch.events.as_slice() {
                match &envelope.event {
                    SurfaceEvent::Context(context) => match &context.compaction {
                        CompactionState::Running { operation_id, .. }
                            if operation_id == &output.operation_id =>
                        {
                            saw_running = true;
                            assert!(!saw_completed);
                            assert!(!saw_terminal);
                        }
                        CompactionState::Completed { operation_id, .. }
                            if operation_id == &output.operation_id =>
                        {
                            saw_completed = true;
                            assert!(saw_running);
                            assert!(!saw_terminal);
                        }
                        _ => {}
                    },
                    SurfaceEvent::Operation(deepanvil_runtime::surface::OperationPatch::Terminal {
                        record,
                    }) if record.operation_id == output.operation_id => {
                        saw_terminal = true;
                        assert!(saw_completed);
                    }
                    _ => {}
                }
            }
        }
    }
    assert!(saw_running);
    assert!(saw_completed);
    assert!(saw_terminal);

    host.shutdown().expect("shutdown runtime host");
}

#[test]
fn typed_thread_expands_mentions_with_runtime_owned_registry() {
    let _home = DeepAnvilHomeGuard::fresh();
    let cwd = tempdir().expect("temp cwd");
    fs::write(cwd.path().join("context.txt"), "runtime-owned context").expect("context file");
    let root = cwd.path().canonicalize().expect("canonical cwd");
    let input = "read @context.txt";
    let bindings = deepanvil_runtime::mentions::MentionBindings::from_bindings(
        input,
        vec![deepanvil_runtime::mentions::MentionBinding {
            start: 5,
            end: input.len(),
            visible: "@context.txt".to_string(),
            target: deepanvil_runtime::mentions::MentionTarget::File {
                root: root.clone(),
                path: "context.txt".to_string(),
                kind: deepanvil_runtime::mentions::MentionFileKind::File,
            },
        }],
    );
    let host = RuntimeHost::start().expect("runtime host");
    let thread = host
        .surface_handle()
        .start_thread(test_config(root.clone()), "mention expansion")
        .expect("typed thread");

    let expanded = thread
        .expand_mentions(input, &bindings, &root, std::slice::from_ref(&root))
        .expect("runtime mention expansion");

    assert!(expanded.contains("runtime-owned context"));
    host.shutdown().expect("shutdown runtime host");
}

#[test]
fn typed_thread_discovers_mention_catalog_with_runtime_owned_registry() {
    let _home = DeepAnvilHomeGuard::fresh();
    let cwd = tempdir().expect("temp cwd");
    let manifest_dir = cwd.path().join(".deepanvil/plugins/github/.codex-plugin");
    fs::create_dir_all(&manifest_dir).expect("plugin directory");
    fs::write(
        manifest_dir.join("plugin.json"),
        r#"{"name":"github","description":"GitHub workflows","interface":{"displayName":"GitHub"}}"#,
    )
    .expect("plugin manifest");
    let root = cwd.path().canonicalize().expect("canonical cwd");
    let host = RuntimeHost::start().expect("runtime host");
    let thread = host
        .surface_handle()
        .start_thread(test_config(root.clone()), "mention catalog")
        .expect("typed thread");

    let catalog = thread.discover_mention_catalog(std::slice::from_ref(&root));

    assert!(
        catalog
            .candidates()
            .iter()
            .any(|candidate| candidate.display == "GitHub")
    );
    host.shutdown().expect("shutdown runtime host");
}

#[test]
fn closed_thread_facade_owns_task_control_and_background_approval() {
    let _home = DeepAnvilHomeGuard::fresh();
    let cwd = tempdir().expect("temp cwd");
    let host = RuntimeHost::start().expect("runtime host");
    let runtime_thread = host
        .handle()
        .start_thread(test_config(cwd.path().to_path_buf()), "task facade")
        .expect("runtime thread");
    let registry = runtime_thread.task_registry();
    let foreground = registry.create_main_session("background turn".to_string());
    registry.mark_running(&foreground.id).expect("running task");
    registry
        .mark_backgrounded(&foreground.id)
        .expect("backgrounded task");
    let approval = registry.create_main_session("approval turn".to_string());
    registry
        .approval_required_for_pending_tool(
            &approval.id,
            "approval required".to_string(),
            Some(PendingToolCallSummary {
                id: "approval-request".to_string(),
                name: "shell".to_string(),
                action: ActionKind::Shell,
                target: None,
                arguments: "{}".to_string(),
                mcp_definition_changed: false,
                mcp_definition_change: None,
                mcp_definition_digest: None,
            }),
        )
        .expect("approval task");
    let surface = runtime_thread.typed_surface();

    let foregrounded = surface
        .foreground_task(&foreground.id)
        .expect("foreground through facade");
    assert!(
        foregrounded
            .iter()
            .any(|task| task.id == foreground.id && !task.is_backgrounded)
    );

    let (task_id, denied) = surface
        .resolve_background_approval("approval-request", false)
        .expect("deny approval through facade");
    assert_eq!(task_id, approval.id);
    assert!(
        denied
            .iter()
            .any(|task| task.id == approval.id && task.status == TaskStatus::Stopped)
    );

    let stopped = surface
        .stop_task(&foreground.id)
        .expect("stop through facade");
    assert!(
        stopped
            .iter()
            .any(|task| task.id == foreground.id && task.status == TaskStatus::Stopping)
    );

    host.shutdown().expect("shutdown runtime host");
}

enum WorkflowWorkspaceTrust {
    Trusted,
    Untrusted,
}

struct WorkflowLaunchFixture {
    host: RuntimeHost,
    thread: RuntimeSurfaceThreadHandle,
    attachment: FreshSurfaceAttachment,
    _cwd: tempfile::TempDir,
    _home_guard: DeepAnvilHomeGuard,
    _home: tempfile::TempDir,
}

impl WorkflowLaunchFixture {
    fn new(trust: WorkflowWorkspaceTrust, configure: impl FnOnce(&mut RunConfig)) -> Self {
        let home = tempdir().expect("temporary DEEPANVIL_HOME");
        let home_guard = DeepAnvilHomeGuard::at(home.path());
        let cwd = tempdir().expect("workflow cwd");
        let workflow_dir = cwd.path().join(".deepanvil/workflows");
        fs::create_dir_all(&workflow_dir).unwrap();
        fs::write(
            workflow_dir.join("probe.js"),
            "export const meta = { name: 'probe', description: 'launch refusal probe', phases: ['main'] };\nexport const args = { label: { type: 'string', required: true } };\nexport default await phase('main', async () => 'done');",
        ).unwrap();
        if matches!(trust, WorkflowWorkspaceTrust::Trusted) {
            deepanvil_core::config::folder_trust::set_trust_with_config_dir(
                cwd.path(),
                home.path(),
                deepanvil_core::config::folder_trust::TrustLevel::Trusted,
            )
            .unwrap();
        }
        let mut config = test_config(cwd.path().to_path_buf());
        configure(&mut config);
