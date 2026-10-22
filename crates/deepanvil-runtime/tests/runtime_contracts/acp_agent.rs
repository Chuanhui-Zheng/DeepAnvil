//! Integration tests for the ACP agent adapter layer.
//!
//! These tests drive `DeepAnvilAcpAgent` directly (without the stdio transport) using
//! a scripted `ThreadOperationExecutor` to emit events that the ACP event
//! projector maps onto `SessionUpdate` notifications.

use std::collections::HashMap;
use std::ffi::OsString;
use std::io;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use agent_client_protocol::schema::ProtocolVersion;
use agent_client_protocol::schema::v1::{
    AudioContent, CancelNotification, ClientCapabilities, ContentBlock, EmbeddedResource,
    EmbeddedResourceResource, FileSystemCapabilities, InitializeRequest, ListSessionsRequest,
    LoadSessionRequest, NewSessionRequest, PromptRequest, ResourceLink, SessionId,
    SessionNotification, SessionUpdate, StopReason, TextResourceContents,
};
use deepanvil_core::cancel::CancelToken;
use deepanvil_core::config::{
    HistoryMode, ModelRuntimeConfig, OutputFormat, ProviderKind, RunConfig, ThemeName, ToolConfig,
    WorkflowConfig,
};
use deepanvil_core::event_schema::{EventFactory, RunStatus};
use deepanvil_core::event_sink::EventSink;
use deepanvil_core::model::ModelSelection;
use deepanvil_core::provider_types::{ProviderResponse, ProviderStep};
use deepanvil_core::subagent_config::SubagentConfig;
use deepanvil_core::thread_identity::TurnId;
use deepanvil_runtime::acp::DeepAnvilAcpAgent;
use deepanvil_runtime::history::SessionWriter;
use deepanvil_runtime::model_response::RuntimeModelResponse;
use deepanvil_runtime::runtime_host::{
    GenerationContext, HostedTurnRequest, RuntimeHost, ThreadOperationExecutor,
    ThreadOperationOutcome,
};
use deepanvil_runtime::surface::RuntimeSurfaceHostHandle;
use deepanvil_runtime::thread::RuntimeThread;
use tokio::sync::mpsc;

const TEST_TIMEOUT: Duration = Duration::from_secs(5);
static DEEPANVIL_HOME_TEST_LOCK: Mutex<()> = Mutex::new(());

struct DeepAnvilHomeGuard {
    previous: Option<OsString>,
    _deepanvil_home: deepanvil_core::home::TestDeepAnvilHomeGuard,
    _lock: MutexGuard<'static, ()>,
    _home: tempfile::TempDir,
}

impl DeepAnvilHomeGuard {
    fn new() -> Self {
        let lock = DEEPANVIL_HOME_TEST_LOCK
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let home = tempfile::tempdir().expect("create temporary DEEPANVIL_HOME");
        let deepanvil_home = deepanvil_core::home::TestDeepAnvilHomeGuard::clear();
        let previous = std::env::var_os("DEEPANVIL_HOME");
        // This guard serializes environment mutation until the host shuts down.
        unsafe {
            std::env::set_var("DEEPANVIL_HOME", home.path());
        }
        Self {
            previous,
            _deepanvil_home: deepanvil_home,
            _lock: lock,
            _home: home,
        }
    }
}

impl Drop for DeepAnvilHomeGuard {
    fn drop(&mut self) {
        unsafe {
            match self.previous.take() {
                Some(previous) => std::env::set_var("DEEPANVIL_HOME", previous),
                None => std::env::remove_var("DEEPANVIL_HOME"),
            }
        }
    }
}

fn test_config(cwd: PathBuf) -> RunConfig {
    RunConfig {
        app_version: "test".to_string(),
        prompt: String::new(),
        cwd: Some(cwd),
        output_format: OutputFormat::Jsonl,
        approval_mode: deepanvil_core::approval_types::ApprovalMode::FullAuto,
        startup_approval_mode: None,
        execution_profile: deepanvil_core::capability::ExecutionProfile::Workspace,
        provider: ProviderKind::Mock,
        verifier: None,
        model: ModelSelection::parse(None).unwrap(),
        model_runtime: ModelRuntimeConfig::default(),
        reasoning_effort: deepanvil_core::config::ReasoningEffort::Max,
        api_key: None,
        base_url: None,
        mcp_servers: Vec::new(),
        mcp_credentials_path: None,
        hooks: Vec::new(),
        external_tools: Vec::new(),
        history_mode: HistoryMode::Disabled,
        show_session_picker: false,
        active_permission_profile: None,
        permission_profiles: HashMap::new(),
        runtime_workspace_roots: None,
        permission_rules: Default::default(),
        additional_working_directories: Vec::new(),
        budget: Default::default(),
        subagents: SubagentConfig::default(),
        computer_use: deepanvil_core::config::ComputerUseConfig::default(),
        alarms: Default::default(),
        tools: ToolConfig::default(),
        workflows: WorkflowConfig::default(),
        theme: ThemeName::default(),
        vim_mode: false,
        vim_insert_escape: None,
        update_check: false,
        pricing_refresh: false,
        desktop_notifications: false,
        terminal_notifications: false,
        auto_memory: false,
        agent_memory: false,
    }
}

// --- Scripted executor that emits events through the EventFactory ---

enum TestBehavior {
    EmitMessageAndComplete {
        message: String,
    },
    /// Streams the deltas as provider steps, then commits `message` as the
    /// completed response, the way a streaming provider turn does.
    StreamAndComplete {
        reasoning_deltas: Vec<&'static str>,
        message_deltas: Vec<&'static str>,
        message: &'static str,
    },
    Fail {
        message: String,
    },
    Blocked {
        question: Option<String>,
    },
    WaitForCancel,
}

struct AcpTestExecutor {
    behaviors: Mutex<Vec<TestBehavior>>,
    calls: AtomicUsize,
    working_directories: Mutex<Vec<Option<PathBuf>>>,
    prompts: Mutex<Vec<String>>,
}

impl AcpTestExecutor {
    fn new(behaviors: Vec<TestBehavior>) -> Self {
        Self {
            behaviors: Mutex::new(behaviors),
            calls: AtomicUsize::new(0),
            working_directories: Mutex::new(Vec::new()),
            prompts: Mutex::new(Vec::new()),
        }
    }

    fn call_count(&self) -> usize {
        self.calls.load(Ordering::Acquire)
    }

    fn working_directories(&self) -> Vec<Option<PathBuf>> {
        self.working_directories.lock().unwrap().clone()
    }

    fn prompts(&self) -> Vec<String> {
        self.prompts.lock().unwrap().clone()
    }
}

impl ThreadOperationExecutor for AcpTestExecutor {
    fn run_turn(
        &self,
        _thread: &mut RuntimeThread,
        request: &HostedTurnRequest,
        generation: &GenerationContext,
        events: &mut EventFactory,
        writer: &mut (dyn io::Write + Send),
        cancel: &CancelToken,
    ) -> io::Result<ThreadOperationOutcome> {
        self.calls.fetch_add(1, Ordering::AcqRel);
        self.working_directories
            .lock()
            .unwrap()
            .push(generation.config().cwd.clone());
        self.prompts
            .lock()
            .unwrap()
            .push(request.prompt().to_string());
        let behavior = self.behaviors.lock().unwrap().remove(0);
        match behavior {
            TestBehavior::EmitMessageAndComplete { message } => {
                let turn_request = request.thread_turn_request(generation);
                if let Some(ingress) = turn_request.provider_response_ingress() {
                    ingress.commit_response(&mut RuntimeModelResponse::new(
                        ProviderResponse {
                            steps: Vec::new(),
                            assistant_content: Some(message),
                            assistant_reasoning: None,
                            tool_calls: Vec::new(),
                            usage: None,
                        },
                        request.turn_id().clone(),
                    ))?;
                } else {
                    let identity = deepanvil_core::thread_item_projection::ModelResponseIdentity::new(
                        TurnId::new(),
                    );
                    let mut sink = EventSink::new(writer, generation.config().output_format)
                        .with_optional_observer(request.event_observer());
                    sink.emit(events.assistant_message_delta(&identity, &message))?;
                }
                Ok(RunStatus::Success.into())
            }
            TestBehavior::StreamAndComplete {
                reasoning_deltas,
                message_deltas,
                message,
            } => {
                let turn_request = request.thread_turn_request(generation);
                let ingress = turn_request
                    .provider_response_ingress()
                    .expect("a surface-backed turn exposes its provider response ingress");
                let mut response = RuntimeModelResponse::new(
                    ProviderResponse {
                        steps: Vec::new(),
                        assistant_content: Some(message.to_string()),
                        assistant_reasoning: (!reasoning_deltas.is_empty())
                            .then(|| reasoning_deltas.concat()),
                        tool_calls: Vec::new(),
                        usage: None,
                    },
                    request.turn_id().clone(),
                );
                let steps = reasoning_deltas
                    .into_iter()
                    .map(|delta| ProviderStep::ReasoningDelta(delta.to_string()))
                    .chain(
                        message_deltas
                            .into_iter()
                            .map(|delta| ProviderStep::MessageDelta(delta.to_string())),
                    );
                for step in steps {
                    ingress.commit_provider_step(&response.identity, &step)?;
                }
                ingress.commit_response(&mut response)?;
                Ok(RunStatus::Success.into())
            }
            TestBehavior::Blocked { question } => {
                let blocker = deepanvil_core::goal_runtime::BlockerSummary {
                    kind: deepanvil_core::goal_runtime::BlockerKind::UserDecision,
                    summary: "need a port".into(),
                    question,
                    fingerprint: "port".into(),
                    evidence: Vec::new(),
                };
                let mut outcome: ThreadOperationOutcome = RunStatus::Blocked {
                    blocker: blocker.clone(),
                }
                .into();
                if let ThreadOperationOutcome::Completed { terminal, .. } = &mut outcome {
                    *terminal = Some(deepanvil_core::budget::OperationTerminal::Blocked {
                        blocker,
                        usage: Default::default(),
                    });
                }
                Ok(outcome)
            }
            TestBehavior::Fail { message } => Err(io::Error::other(message)),
            TestBehavior::WaitForCancel => {
                let deadline = std::time::Instant::now() + TEST_TIMEOUT;
                while !cancel.is_cancelled() {
                    assert!(
                        std::time::Instant::now() < deadline,
                        "operation was not cancelled within timeout"
                    );
                    std::thread::sleep(Duration::from_millis(5));
                }
                Ok(RunStatus::Cancelled.into())
            }
        }
    }
}

// --- Helper to drain notifications from the channel ---

fn drain_notifications(rx: &mut mpsc::Receiver<SessionNotification>) -> Vec<SessionUpdate> {
    let mut updates = Vec::new();
    while let Ok(notification) = rx.try_recv() {
        updates.push(notification.update);
    }
    updates
}

async fn initialize_agent(agent: &DeepAnvilAcpAgent) {
    agent
        .initialize(InitializeRequest::new(ProtocolVersion::V1))
        .await
        .expect("initialize ACP connection");
}

// --- Tests ---

#[test]
fn acp_initialize_returns_exact_session_and_mcp_capabilities() {
    let _home = DeepAnvilHomeGuard::new();
    let cwd = tempfile::tempdir().unwrap();
    let executor = Arc::new(AcpTestExecutor::new(vec![]));
    let host = RuntimeHost::start_with_executor(executor).expect("start host");
    let (note_tx, _note_rx) = mpsc::channel::<SessionNotification>(256);
    let agent = DeepAnvilAcpAgent::new(
        host.surface_handle(),
        test_config(cwd.path().to_path_buf()),
        note_tx,
    );

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let local = tokio::task::LocalSet::new();

    let response = local.block_on(&rt, async {
        agent
            .initialize(InitializeRequest::new(ProtocolVersion::V1))
            .await
            .expect("initialize")
    });

    assert_eq!(response.protocol_version, ProtocolVersion::V1);
    assert!(response.agent_capabilities.load_session);
    assert!(response.agent_capabilities.mcp_capabilities.sse);
    assert!(!response.agent_capabilities.mcp_capabilities.http);
    assert!(
        response
            .agent_capabilities
            .session_capabilities
            .additional_directories
            .is_some()
    );
    assert_eq!(
        response.agent_info.as_ref().map(|i| i.name.as_str()),
        Some("deepanvil")
    );
    assert_eq!(
        response.agent_info.as_ref().map(|i| i.version.as_str()),
        Some("test")
    );

    host.shutdown().expect("shutdown");
}

#[test]
fn acp_session_commands_fail_closed_before_initialize() {
    let _home = DeepAnvilHomeGuard::new();
    let cwd = tempfile::tempdir().unwrap();
    let host =
        RuntimeHost::start_with_executor(Arc::new(AcpTestExecutor::new(vec![]))).expect("host");
    let (note_tx, _note_rx) = mpsc::channel::<SessionNotification>(256);
    let agent = DeepAnvilAcpAgent::new(
        host.surface_handle(),
        test_config(cwd.path().to_path_buf()),
        note_tx,
    );
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let local = tokio::task::LocalSet::new();

    let errors = local.block_on(&rt, async {
        let new_error = agent
            .new_session(NewSessionRequest::new(cwd.path().to_path_buf()))
            .await
            .expect_err("new_session requires initialize");
        let load_error = agent
            .load_session(LoadSessionRequest::new(
                SessionId::new("not-loaded"),
                cwd.path().to_path_buf(),
            ))
            .await
            .expect_err("load_session requires initialize");
        let prompt_error = agent
            .prompt(PromptRequest::new(
                SessionId::new("not-loaded"),
                vec![ContentBlock::from("hello".to_string())],
            ))
            .await
            .expect_err("prompt requires initialize");
        [new_error, load_error, prompt_error]
    });

    for error in errors {
        assert!(format!("{error:?}").contains("not initialized"));
    }
    host.shutdown().expect("shutdown");
}

#[test]
fn acp_new_session_persists_declared_additional_directories() {
    let _home = DeepAnvilHomeGuard::new();
    let cwd = tempfile::tempdir().unwrap();
    let extra = tempfile::tempdir().unwrap();
    let executor = Arc::new(AcpTestExecutor::new(vec![]));
    let host = RuntimeHost::start_with_executor(executor).expect("start host");
    let (note_tx, _note_rx) = mpsc::channel::<SessionNotification>(256);
    let agent = DeepAnvilAcpAgent::new(
        host.surface_handle(),
        test_config(cwd.path().to_path_buf()),
        note_tx,
    );
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let local = tokio::task::LocalSet::new();
    let response = local.block_on(&rt, async {
        initialize_agent(&agent).await;
        agent
            .new_session(
                NewSessionRequest::new(cwd.path().to_path_buf())
                    .additional_directories(vec![extra.path().to_path_buf()]),
            )
            .await
            .expect("new session")
    });
    let transcript = RuntimeSurfaceHostHandle::load_saved_session(&response.session_id.to_string())
        .expect("saved ACP session");
    assert_eq!(transcript.meta.additional_working_directories.len(), 1);
    assert_eq!(
        transcript.meta.additional_working_directories[0].path,
        extra.path()
    );
    assert_eq!(
        transcript.meta.additional_working_directories[0].source,
        "acp"
    );
    host.shutdown().expect("shutdown");
}

#[test]
fn acp_load_session_replaces_persisted_additional_directories() {
    let _home = DeepAnvilHomeGuard::new();
    let cwd = tempfile::tempdir().unwrap();
    let original = tempfile::tempdir().unwrap();
    let replacement = tempfile::tempdir().unwrap();

    let first_host =
        RuntimeHost::start_with_executor(Arc::new(AcpTestExecutor::new(vec![]))).expect("host");
    let (first_tx, _first_rx) = mpsc::channel::<SessionNotification>(256);
    let first_agent = DeepAnvilAcpAgent::new(
        first_host.surface_handle(),
        test_config(cwd.path().to_path_buf()),
        first_tx,
    );
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let local = tokio::task::LocalSet::new();
    let session = local.block_on(&rt, async {
        initialize_agent(&first_agent).await;
        first_agent
            .new_session(
                NewSessionRequest::new(cwd.path().to_path_buf())
                    .additional_directories(vec![original.path().to_path_buf()]),
            )
            .await
            .expect("new session")
    });
    first_host.shutdown().expect("shutdown first host");

    let second_host =
        RuntimeHost::start_with_executor(Arc::new(AcpTestExecutor::new(vec![]))).expect("host");
    let (second_tx, _second_rx) = mpsc::channel::<SessionNotification>(256);
    let second_agent = DeepAnvilAcpAgent::new(
        second_host.surface_handle(),
        test_config(cwd.path().to_path_buf()),
        second_tx,
    );
    let wrong_cwd = tempfile::tempdir().unwrap();
    local.block_on(&rt, async {
        initialize_agent(&second_agent).await;
        assert!(
            second_agent
                .load_session(LoadSessionRequest::new(
                    session.session_id.clone(),
                    wrong_cwd.path().to_path_buf(),
                ))
                .await
                .is_err(),
            "load must reject a cwd that differs from the saved session"
        );
        second_agent
            .load_session(
                LoadSessionRequest::new(session.session_id.clone(), cwd.path().to_path_buf())
                    .additional_directories(vec![replacement.path().to_path_buf()]),
            )
            .await
            .expect("load session")
    });
    let transcript = RuntimeSurfaceHostHandle::load_saved_session(&session.session_id.to_string())
        .expect("loaded ACP session");
    assert_eq!(
        transcript.meta.additional_working_directories,
        vec![deepanvil_core::config::AdditionalWorkingDirectory::new(
            replacement.path().to_path_buf(),
            "acp",
        )]
    );
    second_host.shutdown().expect("shutdown second host");
}

#[test]
fn acp_session_list_pages_only_the_requested_cwd() {
    let _home = DeepAnvilHomeGuard::new();
    let base_cwd = tempfile::tempdir().unwrap();
    let mine = tempfile::tempdir().unwrap();
    let other = tempfile::tempdir().unwrap();
    // More sessions than a page holds, all newer than the one asked for.
    SessionWriter::start(mine.path(), "mock", None, "mine").unwrap();
    for index in 0..101 {
        SessionWriter::start(other.path(), "mock", None, &format!("other {index}")).unwrap();
    }
    deepanvil_runtime::history::list_sessions_with_archived(usize::MAX, false).unwrap();
    let host = RuntimeHost::start_with_executor(Arc::new(AcpTestExecutor::new(vec![])))
        .expect("start host");
    let (note_tx, _note_rx) = mpsc::channel::<SessionNotification>(256);
    let agent = DeepAnvilAcpAgent::new(
        host.surface_handle(),
        test_config(base_cwd.path().to_path_buf()),
        note_tx,
    );

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let page = tokio::task::LocalSet::new().block_on(&rt, async {
        initialize_agent(&agent).await;
        agent
            .list_sessions(
                ListSessionsRequest::new().cwd(mine.path().to_path_buf()),
                Vec::new(),
            )
            .await
            .expect("session/list")
    });

    assert_eq!(page.sessions.len(), 1, "{page:?}");
    assert_eq!(page.sessions[0].cwd, mine.path());
    assert_eq!(page.next_cursor, None);
    host.shutdown().expect("shutdown");
}

#[test]
fn acp_new_session_and_prompt_produces_message_chunk_notification() {
    let _home = DeepAnvilHomeGuard::new();
    let base_cwd = tempfile::tempdir().unwrap();
    let session_cwd = tempfile::tempdir().unwrap();
    let executor = Arc::new(AcpTestExecutor::new(vec![
        TestBehavior::EmitMessageAndComplete {
            message: "Hello from DeepAnvil!".to_string(),
        },
    ]));
    let host = RuntimeHost::start_with_executor(executor.clone()).expect("start host");
    let (note_tx, mut note_rx) = mpsc::channel::<SessionNotification>(256);
    let agent = DeepAnvilAcpAgent::new(
        host.surface_handle(),
        test_config(base_cwd.path().to_path_buf()),
        note_tx,
    );

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let local = tokio::task::LocalSet::new();

    let (session_id, stop_reason) = local.block_on(&rt, async {
        initialize_agent(&agent).await;
        let session = agent
            .new_session(NewSessionRequest::new(session_cwd.path().to_path_buf()))
            .await
            .expect("new_session");

        let prompt_response = agent
            .prompt(PromptRequest::new(
                session.session_id.clone(),
                vec![ContentBlock::from("Say hello".to_string())],
            ))
            .await
            .expect("prompt");

        (session.session_id, prompt_response.stop_reason)
    });

    assert_eq!(stop_reason, StopReason::EndTurn);
    assert_eq!(executor.call_count(), 1);
    assert_eq!(
        executor.working_directories(),
        vec![Some(session_cwd.path().to_path_buf())]
    );

    let updates = drain_notifications(&mut note_rx);
    assert!(
        !updates.is_empty(),
        "should have received at least one session update"
    );
    let has_message_chunk = updates.iter().any(|update| {
        matches!(update, SessionUpdate::AgentMessageChunk(chunk)
            if matches!(&chunk.content, ContentBlock::Text(text) if text.text.contains("Hello from DeepAnvil!")))
    });
    assert!(
        has_message_chunk,
        "expected AgentMessageChunk with 'Hello from DeepAnvil!' in updates: {updates:?}"
    );

    drop(session_id);
    host.shutdown().expect("shutdown");
}

/// The assistant text a client receives, in order, tagged by chunk kind.
fn assistant_text(updates: &[SessionUpdate]) -> Vec<String> {
    updates
        .iter()
        .filter_map(|update| {
            let (kind, chunk) = match update {
                SessionUpdate::AgentMessageChunk(chunk) => ("message", chunk),
                SessionUpdate::AgentThoughtChunk(chunk) => ("thought", chunk),
                _ => return None,
            };
            let ContentBlock::Text(text) = &chunk.content else {
                panic!("expected a text chunk, got {:?}", chunk.content);
            };
            Some(format!("{kind}:{}", text.text))
        })
        .collect()
}

/// Runs one prompt through the agent and returns every update it produced.
fn prompt_updates(behavior: TestBehavior) -> Vec<SessionUpdate> {
    let _home = DeepAnvilHomeGuard::new();
    let base_cwd = tempfile::tempdir().unwrap();
    let session_cwd = tempfile::tempdir().unwrap();
    let executor = Arc::new(AcpTestExecutor::new(vec![behavior]));
    let host = RuntimeHost::start_with_executor(executor).expect("start host");
    let (note_tx, mut note_rx) = mpsc::channel::<SessionNotification>(256);
    let agent = DeepAnvilAcpAgent::new(
        host.surface_handle(),
        test_config(base_cwd.path().to_path_buf()),
        note_tx,
    );

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let local = tokio::task::LocalSet::new();
    let (stop_reason, updates) = local.block_on(&rt, async {
        initialize_agent(&agent).await;
        let session = agent
            .new_session(NewSessionRequest::new(session_cwd.path().to_path_buf()))
            .await
            .expect("new_session");
        let response = agent
            .prompt(PromptRequest::new(
                session.session_id,
                vec![ContentBlock::from("Say something".to_string())],
            ))
            .await
            .expect("prompt");
        (response.stop_reason, drain_notifications(&mut note_rx))
    });
    assert_eq!(stop_reason, StopReason::EndTurn);

    host.shutdown().expect("shutdown");
    updates
}

#[test]
fn blocked_terminal_sends_its_summary_before_end_turn() {
    for question in [None, Some("Use port 8080?")] {
        let updates = prompt_updates(TestBehavior::Blocked {
            question: question.map(str::to_string),
        });
        let expected = match question {
            Some(question) => format!("message:Blocked: need a port\nQuestion: {question}"),
            None => "message:Blocked: need a port".to_string(),
        };
        assert_eq!(assistant_text(&updates), vec![expected]);
    }
}

#[test]
fn acp_unstreamed_message_is_sent_once_when_the_response_completes() {
    let updates = prompt_updates(TestBehavior::EmitMessageAndComplete {
        message: "Hello from DeepAnvil!".to_string(),
    });

    assert_eq!(assistant_text(&updates), vec!["message:Hello from DeepAnvil!"]);
}

#[test]
fn acp_streamed_message_is_not_sent_again_when_the_response_completes() {
    let updates = prompt_updates(TestBehavior::StreamAndComplete {
        reasoning_deltas: vec![],
        message_deltas: vec!["Hel", "lo, ", "world"],
        message: "Hello, world",
    });

    assert_eq!(
        assistant_text(&updates),
        vec!["message:Hel", "message:lo, ", "message:world"]
    );
}

#[test]
fn acp_streamed_reasoning_is_sent_as_thought_chunks_not_message_text() {
    let updates = prompt_updates(TestBehavior::StreamAndComplete {
        reasoning_deltas: vec!["Let me ", "think."],
        message_deltas: vec!["Done"],
        message: "Done",
    });

    assert_eq!(
        assistant_text(&updates),
        vec!["thought:Let me ", "thought:think.", "message:Done"]
    );
}

#[test]
fn acp_message_is_sent_when_only_its_reasoning_was_streamed() {
    let updates = prompt_updates(TestBehavior::StreamAndComplete {
        reasoning_deltas: vec!["thinking"],
        message_deltas: vec![],
        message: "answer",
    });

    assert_eq!(
        assistant_text(&updates),
        vec!["thought:thinking", "message:answer"]
    );
}

#[test]
fn acp_message_is_still_sent_in_full_when_its_stream_is_discarded() {
    // "Hello" is not a prefix of "Goodbye", so the runtime discards the stream
