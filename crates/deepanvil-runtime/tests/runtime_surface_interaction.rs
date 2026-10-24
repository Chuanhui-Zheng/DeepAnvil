use std::collections::{BTreeSet, HashMap};
use std::fs;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, mpsc};
use std::time::{Duration, Instant};

use deepanvil_core::approval_types::{
    ActionKind, ApprovalDecision, ApprovalMode, ApprovalRequest, ApprovalResolution,
};
use deepanvil_core::cancel::CancelToken;
use deepanvil_core::config::{
    HistoryMode, ModelRuntimeConfig, OutputFormat, ProviderKind, RunConfig, ThemeName, ToolConfig,
    WorkflowConfig,
};
use deepanvil_core::conversation::RawToolCall;
use deepanvil_core::event_schema::{EventFactory, RunStatus};
use deepanvil_core::model::ModelSelection;
use deepanvil_core::provider_types::{ProviderResponse, ProviderStep};
use deepanvil_core::subagent_config::SubagentConfig;
use deepanvil_core::thread_item_projection::ModelResponseIdentity;
use deepanvil_core::tool_types::{ToolName, ToolRequest, ToolResult};
use deepanvil_mcp::{McpElicitationMode, McpElicitationRequest, McpElicitationResponse};
use deepanvil_runtime::lifecycle::{
    RuntimeUserInputOption, RuntimeUserInputQuestion, RuntimeUserInputRequest,
};
use deepanvil_runtime::model_response::RuntimeModelResponse;
use deepanvil_runtime::protocol::{
    PermissionGrantScope as RuntimePermissionGrantScope, PermissionResponseDecision,
    RequestFileSystemPermissions, RequestNetworkPermissions, RequestPermissionProfile,
};
use deepanvil_runtime::runtime_host::{
    GenerationContext, HostedTurnRequest, RuntimeHost, ThreadOperationExecutor,
    ThreadOperationOutcome,
};
use deepanvil_runtime::runtime_permission::{
    RuntimePermissionContext, RuntimePermissionRequest, RuntimePermissionResponse,
};
use deepanvil_runtime::surface::*;
use deepanvil_runtime::thread::RuntimeThread;

const TEST_TIMEOUT: Duration = Duration::from_secs(5);
static NEXT_ID: AtomicU64 = AtomicU64::new(1);
const INTERACTION_RESTART_CHILD: &str = "DEEPANVIL_INTERACTION_RESTART_CHILD";
const RESOLVED_INTERACTION_RESTART_CHILD: &str = "DEEPANVIL_RESOLVED_INTERACTION_RESTART_CHILD";
const EFFECT_APPROVAL_RESTART_CHILD: &str = "DEEPANVIL_EFFECT_APPROVAL_RESTART_CHILD";
const RESOLVED_EFFECT_APPROVAL_RESTART_CHILD: &str = "DEEPANVIL_RESOLVED_EFFECT_APPROVAL_RESTART_CHILD";
const EFFECT_PERMISSION_RESTART_CHILD: &str = "DEEPANVIL_EFFECT_PERMISSION_RESTART_CHILD";
const RESOLVED_EFFECT_PERMISSION_RESTART_CHILD: &str =
    "DEEPANVIL_RESOLVED_EFFECT_PERMISSION_RESTART_CHILD";
const TOOL_COMPLETION_RESTART_CHILD: &str = "DEEPANVIL_TOOL_COMPLETION_RESTART_CHILD";
const ASSISTANT_STREAM_RESTART_CHILD: &str = "DEEPANVIL_ASSISTANT_STREAM_RESTART_CHILD";

struct UserInputExecutor {
    answer_tx: mpsc::SyncSender<Option<String>>,
}

struct PanicExecutor;

impl ThreadOperationExecutor for PanicExecutor {
    fn run_turn(
        &self,
        _thread: &mut RuntimeThread,
        _request: &HostedTurnRequest,
        _generation: &GenerationContext,
        _events: &mut EventFactory,
        _writer: &mut (dyn Write + Send),
        _cancel: &CancelToken,
    ) -> io::Result<ThreadOperationOutcome> {
        panic!("cold interaction recovery must not rerun the generation")
    }
}

struct McpExecutor {
    response_tx: mpsc::SyncSender<McpElicitationResponse>,
}

struct CrossKindReuseExecutor {
    result_tx: mpsc::SyncSender<(Option<String>, McpElicitationResponse)>,
}

struct BlockingResolvedUserInputExecutor {
    answer_tx: mpsc::SyncSender<Option<String>>,
}

fn user_input_text(
    response: Option<deepanvil_runtime::lifecycle::RuntimeUserInputResponse>,
) -> Option<String> {
    match response {
        Some(deepanvil_runtime::lifecycle::RuntimeUserInputResponse::Chat { message }) => Some(message),
        Some(deepanvil_runtime::lifecycle::RuntimeUserInputResponse::Submitted { answers }) => {
            answers.into_iter().flat_map(|answer| answer.answers).next()
        }
        None => None,
    }
}

struct ToolApprovalExecutor {
    resolution_tx: mpsc::SyncSender<ApprovalResolution>,
}

struct ToolCompletionExecutor;

struct FailedToolCompletionExecutor;

struct WrongToolCompletionExecutor;

struct NonShellToolCompletionExecutor;

struct ReadonlyBatchCompletionExecutor;

struct AssistantStreamingExecutor;

struct ProposedPlanStreamingExecutor;

struct RecoveredAssistantStreamingExecutor;

struct AbandonedAssistantStreamExecutor;

struct BlockingAssistantStreamExecutor;

struct PermissionExecutor {
    response_tx: mpsc::SyncSender<RuntimePermissionResponse>,
    tool: ToolRequest,
}

struct NetworkPermissionExecutor {
    response_tx: mpsc::SyncSender<Result<RuntimePermissionResponse, io::ErrorKind>>,
}

struct BlockingResolvedToolApprovalExecutor {
    resolution_tx: mpsc::SyncSender<ApprovalResolution>,
}

struct BlockingResolvedPermissionExecutor {
    response_tx: mpsc::SyncSender<RuntimePermissionResponse>,
}

fn effect_tool_request() -> ToolRequest {
    ToolRequest {
        id: "effect-1".to_string(),
        name: ToolName::Bash,
        action: ActionKind::Shell,
        target: Some("printf owned".to_string()),
        raw_arguments: Some(r#"{"command":"printf owned"}"#.to_string()),
    }
}

fn permission_tool_request() -> ToolRequest {
    ToolRequest {
        id: "permission-1".to_string(),
        name: ToolName::RequestPermissions,
        action: ActionKind::Read,
        target: None,
        raw_arguments: Some("{}".to_string()),
    }
}

fn native_permission_root(name: &str) -> PathBuf {
    std::env::temp_dir().join(format!("deepanvil-runtime-permission-{name}"))
}

fn provider_response_for_tool(
    request: &ToolRequest,
    turn_id: deepanvil_core::thread_identity::TurnId,
) -> RuntimeModelResponse {
    RuntimeModelResponse::new(
        ProviderResponse {
            steps: vec![ProviderStep::ToolCall(request.clone())],
            assistant_content: Some("I need to use a tool.".to_string()),
            assistant_reasoning: Some("The requested action is required.".to_string()),
            tool_calls: vec![RawToolCall {
                id: request.id.clone(),
                function_name: request.name.as_str().to_string(),
                arguments: request.raw_arguments.clone().unwrap_or_default(),
            }],
            usage: None,
        },
        turn_id,
    )
}

fn provider_response_for_tools(
    requests: &[ToolRequest],
    turn_id: deepanvil_core::thread_identity::TurnId,
) -> RuntimeModelResponse {
    RuntimeModelResponse::new(
        ProviderResponse {
            steps: requests
                .iter()
                .cloned()
                .map(ProviderStep::ToolCall)
                .collect(),
            assistant_content: Some("I need to read two inputs.".to_string()),
            assistant_reasoning: None,
            tool_calls: requests
                .iter()
                .map(|request| RawToolCall {
                    id: request.id.clone(),
                    function_name: request.name.as_str().to_string(),
                    arguments: request.raw_arguments.clone().unwrap_or_default(),
                })
                .collect(),
            usage: None,
        },
        turn_id,
    )
}

impl ThreadOperationExecutor for ToolApprovalExecutor {
    fn run_turn(
        &self,
        thread: &mut RuntimeThread,
        request: &HostedTurnRequest,
        generation: &GenerationContext,
        _events: &mut EventFactory,
        _writer: &mut (dyn Write + Send),
        _cancel: &CancelToken,
    ) -> io::Result<ThreadOperationOutcome> {
        let turn_request = request.thread_turn_request(generation);
        let tool = effect_tool_request();
        turn_request
            .provider_response_ingress()
            .expect("typed generation installs provider response ingress")
            .commit_response(&mut provider_response_for_tool(
                &tool,
                request.turn_id().clone(),
            ))?;
        let resolution = turn_request
            .approval_handler()
            .expect("typed generation installs runtime-owned approval broker")
            .resolve_interactive(
                &ApprovalRequest {
                    id: "approval-effect-1".to_string(),
                    action: ActionKind::Shell,
                    description: "run effect-bearing command".to_string(),
                    tool: Some(tool.name.as_str().to_string()),
                    target: tool.target.clone(),
                    preview: None,
                },
                &tool,
            )?;
        self.resolution_tx.send(resolution).unwrap();
        thread.lifecycle_mut().finish_task(RunStatus::Success);
        Ok(RunStatus::Success.into())
    }
}

impl ThreadOperationExecutor for ToolCompletionExecutor {
    fn run_turn(
        &self,
        thread: &mut RuntimeThread,
        request: &HostedTurnRequest,
        generation: &GenerationContext,
        _events: &mut EventFactory,
        _writer: &mut (dyn Write + Send),
        _cancel: &CancelToken,
    ) -> io::Result<ThreadOperationOutcome> {
        let turn_request = request.thread_turn_request(generation);
        let tool = effect_tool_request();
        let ingress = turn_request
            .provider_response_ingress()
            .expect("typed generation installs semantic ingress");
        ingress.commit_response(&mut provider_response_for_tool(
            &tool,
            request.turn_id().clone(),
        ))?;
        ingress.commit_tool_result(&ToolResult::completed(
            &tool,
            "owned output".to_string(),
            false,
        ))?;
        thread.lifecycle_mut().finish_task(RunStatus::Success);
        Ok(RunStatus::Success.into())
    }
}

impl ThreadOperationExecutor for FailedToolCompletionExecutor {
    fn run_turn(
        &self,
        thread: &mut RuntimeThread,
        request: &HostedTurnRequest,
        generation: &GenerationContext,
        _events: &mut EventFactory,
        _writer: &mut (dyn Write + Send),
        _cancel: &CancelToken,
    ) -> io::Result<ThreadOperationOutcome> {
        let turn_request = request.thread_turn_request(generation);
        let tool = effect_tool_request();
        let ingress = turn_request
            .provider_response_ingress()
            .expect("typed generation installs semantic ingress");
        ingress.commit_response(&mut provider_response_for_tool(
            &tool,
            request.turn_id().clone(),
        ))?;
        ingress.commit_tool_result(&ToolResult::failed_after_start(
            &tool,
            "effect failed",
            Some(17),
        ))?;
        thread.lifecycle_mut().finish_task(RunStatus::Failed);
        Ok(RunStatus::Failed.into())
    }
}

impl ThreadOperationExecutor for WrongToolCompletionExecutor {
    fn run_turn(
        &self,
        _thread: &mut RuntimeThread,
        request: &HostedTurnRequest,
        generation: &GenerationContext,
        _events: &mut EventFactory,
        _writer: &mut (dyn Write + Send),
        _cancel: &CancelToken,
    ) -> io::Result<ThreadOperationOutcome> {
        let turn_request = request.thread_turn_request(generation);
        let tool = effect_tool_request();
        let ingress = turn_request
            .provider_response_ingress()
            .expect("typed generation installs semantic ingress");
        ingress.commit_response(&mut provider_response_for_tool(
            &tool,
            request.turn_id().clone(),
        ))?;
        let mut wrong_tool = tool.clone();
        wrong_tool.id = "effect-other".to_string();
        ingress.commit_tool_result(&ToolResult::completed(
            &wrong_tool,
            "must not commit".to_string(),
            false,
        ))?;
        unreachable!("wrong tool completion must be rejected")
    }
}

impl ThreadOperationExecutor for NonShellToolCompletionExecutor {
    fn run_turn(
        &self,
        thread: &mut RuntimeThread,
        request: &HostedTurnRequest,
        generation: &GenerationContext,
        _events: &mut EventFactory,
        _writer: &mut (dyn Write + Send),
        _cancel: &CancelToken,
    ) -> io::Result<ThreadOperationOutcome> {
        let turn_request = request.thread_turn_request(generation);
        let tool = ToolRequest {
            id: "read-1".to_string(),
            name: ToolName::ReadFile,
            action: ActionKind::Read,
            target: Some("notes.txt".to_string()),
            raw_arguments: Some(r#"{"path":"notes.txt"}"#.to_string()),
        };
        let ingress = turn_request
            .provider_response_ingress()
            .expect("typed generation installs semantic ingress");
        ingress.commit_response(&mut provider_response_for_tool(
            &tool,
            request.turn_id().clone(),
        ))?;
        ingress.commit_tool_result(&ToolResult::completed(&tool, "notes".to_string(), false))?;
        thread.lifecycle_mut().finish_task(RunStatus::Success);
        Ok(RunStatus::Success.into())
    }
}

impl ThreadOperationExecutor for ReadonlyBatchCompletionExecutor {
    fn run_turn(
        &self,
        thread: &mut RuntimeThread,
        request: &HostedTurnRequest,
        generation: &GenerationContext,
        _events: &mut EventFactory,
        _writer: &mut (dyn Write + Send),
        _cancel: &CancelToken,
    ) -> io::Result<ThreadOperationOutcome> {
        let requests = [
            ToolRequest {
                id: "read-batch-1".to_string(),
                name: ToolName::ReadFile,
                action: ActionKind::Read,
                target: Some("one.txt".to_string()),
                raw_arguments: Some(r#"{"path":"one.txt"}"#.to_string()),
            },
            ToolRequest {
                id: "read-batch-2".to_string(),
                name: ToolName::ReadFile,
                action: ActionKind::Read,
                target: Some("two.txt".to_string()),
                raw_arguments: Some(r#"{"path":"two.txt"}"#.to_string()),
            },
        ];
        let turn_request = request.thread_turn_request(generation);
        let ingress = turn_request
            .provider_response_ingress()
            .expect("typed generation installs semantic ingress");
        ingress.commit_response(&mut provider_response_for_tools(
            &requests,
            request.turn_id().clone(),
        ))?;
        ingress.commit_tool_results(&[
            ToolResult::completed(&requests[0], "one".to_string(), false),
            ToolResult::completed(&requests[1], "two".to_string(), false),
        ])?;
        thread.lifecycle_mut().finish_task(RunStatus::Success);
        Ok(RunStatus::Success.into())
    }
}

impl ThreadOperationExecutor for AssistantStreamingExecutor {
    fn run_turn(
        &self,
        thread: &mut RuntimeThread,
        request: &HostedTurnRequest,
        generation: &GenerationContext,
        _events: &mut EventFactory,
        _writer: &mut (dyn Write + Send),
        _cancel: &CancelToken,
    ) -> io::Result<ThreadOperationOutcome> {
        let identity = ModelResponseIdentity::new(request.turn_id().clone());
        let turn_request = request.thread_turn_request(generation);
        let ingress = turn_request
            .provider_response_ingress()
            .expect("typed generation installs semantic ingress");
        let steps = [
            ProviderStep::MessageDelta("hel".to_string()),
            ProviderStep::ReasoningDelta("thi".to_string()),
            ProviderStep::MessageDelta("lo".to_string()),
            ProviderStep::ReasoningDelta("nk".to_string()),
        ];
        ingress.commit_provider_steps(&identity, &steps)?;
        ingress.commit_response(&mut RuntimeModelResponse::from_parts(
            ProviderResponse {
                steps: Vec::new(),
                assistant_content: Some("hello".to_string()),
                assistant_reasoning: Some("think".to_string()),
                tool_calls: Vec::new(),
                usage: None,
            },
            identity,
        ))?;
        thread.lifecycle_mut().finish_task(RunStatus::Success);
        Ok(RunStatus::Success.into())
    }
}

impl ThreadOperationExecutor for ProposedPlanStreamingExecutor {
    fn run_turn(
        &self,
        thread: &mut RuntimeThread,
        request: &HostedTurnRequest,
        generation: &GenerationContext,
        _events: &mut EventFactory,
        _writer: &mut (dyn Write + Send),
        _cancel: &CancelToken,
    ) -> io::Result<ThreadOperationOutcome> {
        let identity = ModelResponseIdentity::new(request.turn_id().clone());
        let turn_request = request.thread_turn_request(generation);
        let ingress = turn_request
            .provider_response_ingress()
            .expect("typed generation installs semantic ingress");
        // As a provider streams tokens: both tags arrive split across deltas.
        for delta in [
            "Preface\n<propo",
            "sed_plan>\n# Plan\n- inspect\n</proposed",
            "_plan>\nPost",
            "script",
        ] {
            ingress
                .commit_provider_step(&identity, &ProviderStep::MessageDelta(delta.to_string()))?;
        }
        ingress.commit_response(&mut RuntimeModelResponse::from_parts(
            ProviderResponse {
                steps: Vec::new(),
                assistant_content: Some(
                    "Preface\n<proposed_plan>\n# Plan\n- inspect\n</proposed_plan>\nPostscript"
                        .to_string(),
                ),
                assistant_reasoning: None,
                tool_calls: Vec::new(),
                usage: None,
            },
            identity,
        ))?;
        thread.lifecycle_mut().finish_task(RunStatus::Success);
        Ok(RunStatus::Success.into())
    }
}

impl ThreadOperationExecutor for RecoveredAssistantStreamingExecutor {
    fn run_turn(
        &self,
        thread: &mut RuntimeThread,
        request: &HostedTurnRequest,
        generation: &GenerationContext,
        _events: &mut EventFactory,
        _writer: &mut (dyn Write + Send),
        _cancel: &CancelToken,
    ) -> io::Result<ThreadOperationOutcome> {
        let identity = ModelResponseIdentity::new(request.turn_id().clone());
        let turn_request = request.thread_turn_request(generation);
        let ingress = turn_request
            .provider_response_ingress()
            .expect("typed generation installs semantic ingress");
        ingress.commit_provider_step(
            &identity,
            &ProviderStep::ReasoningDelta("first attempt thinking".to_string()),
        )?;
        ingress.commit_provider_step(
            &identity,
            &ProviderStep::MessageDelta("recovered".to_string()),
        )?;
        ingress.commit_response(&mut RuntimeModelResponse::from_parts(
            ProviderResponse {
                steps: Vec::new(),
                assistant_content: Some("recovered".to_string()),
                assistant_reasoning: Some("retry thinking".to_string()),
                tool_calls: Vec::new(),
                usage: None,
            },
            identity,
        ))?;
        thread.lifecycle_mut().finish_task(RunStatus::Success);
        Ok(RunStatus::Success.into())
    }
}

impl ThreadOperationExecutor for AbandonedAssistantStreamExecutor {
    fn run_turn(
        &self,
        thread: &mut RuntimeThread,
        request: &HostedTurnRequest,
        generation: &GenerationContext,
        _events: &mut EventFactory,
        _writer: &mut (dyn Write + Send),
        _cancel: &CancelToken,
    ) -> io::Result<ThreadOperationOutcome> {
        let identity = ModelResponseIdentity::new(request.turn_id().clone());
        request
            .thread_turn_request(generation)
            .provider_response_ingress()
            .expect("typed generation installs semantic ingress")
            .commit_provider_step(
                &identity,
                &ProviderStep::MessageDelta("partial".to_string()),
            )?;
        thread.lifecycle_mut().finish_task(RunStatus::Failed);
        Ok(RunStatus::Failed.into())
    }
}

impl ThreadOperationExecutor for BlockingAssistantStreamExecutor {
    fn run_turn(
        &self,
        _thread: &mut RuntimeThread,
        request: &HostedTurnRequest,
        generation: &GenerationContext,
        _events: &mut EventFactory,
        _writer: &mut (dyn Write + Send),
        _cancel: &CancelToken,
    ) -> io::Result<ThreadOperationOutcome> {
        let identity = ModelResponseIdentity::new(request.turn_id().clone());
        let turn_request = request.thread_turn_request(generation);
        let ingress = turn_request
            .provider_response_ingress()
            .expect("typed generation installs semantic ingress");
        ingress.commit_provider_step(
            &identity,
            &ProviderStep::MessageDelta("restart-partial".to_string()),
        )?;
        ingress
            .commit_provider_step(&identity, &ProviderStep::ReasoningDelta("sk-".to_string()))?;
        ingress.commit_provider_step(
            &identity,
            &ProviderStep::ReasoningDelta("opaquevalue1234567890 ".to_string()),
        )?;
        std::thread::park();
        unreachable!("restart fixture exits while assistant stream is open")
    }
}

impl ThreadOperationExecutor for PermissionExecutor {
    fn run_turn(
        &self,
        thread: &mut RuntimeThread,
        request: &HostedTurnRequest,
        generation: &GenerationContext,
        _events: &mut EventFactory,
        _writer: &mut (dyn Write + Send),
        _cancel: &CancelToken,
    ) -> io::Result<ThreadOperationOutcome> {
        let turn_request = request.thread_turn_request(generation);
        let tool = self.tool.clone();
        turn_request
            .provider_response_ingress()
            .expect("typed generation installs provider response ingress")
            .commit_response(&mut provider_response_for_tool(
                &tool,
                request.turn_id().clone(),
            ))?;
        let response = turn_request
            .permission_handler()
            .expect("typed generation installs runtime-owned permission broker")
            .request_permissions(&RuntimePermissionRequest {
                id: tool.id.clone(),
                reason: Some("write generated output".to_string()),
                permissions: RequestPermissionProfile {
                    file_system: Some(RequestFileSystemPermissions {
                        read: None,
                        write: Some(vec![native_permission_root("output")]),
                        entries: None,
                    }),
                    network: None,
                },
                context: RuntimePermissionContext::foreground(SurfacePermissionOrigin::Unknown),
            })?;
        self.response_tx.send(response).unwrap();
        thread.lifecycle_mut().finish_task(RunStatus::Success);
        Ok(RunStatus::Success.into())
    }
}

impl ThreadOperationExecutor for NetworkPermissionExecutor {
    fn run_turn(
        &self,
        thread: &mut RuntimeThread,
        request: &HostedTurnRequest,
        generation: &GenerationContext,
        _events: &mut EventFactory,
        _writer: &mut (dyn Write + Send),
        _cancel: &CancelToken,
    ) -> io::Result<ThreadOperationOutcome> {
        let turn_request = request.thread_turn_request(generation);
        let tool = permission_tool_request();
        turn_request
            .provider_response_ingress()
            .expect("typed generation installs provider response ingress")
            .commit_response(&mut provider_response_for_tool(
                &tool,
                request.turn_id().clone(),
            ))?;
        let response = turn_request
            .permission_handler()
            .expect("typed generation installs runtime-owned permission broker")
            .request_permissions(&RuntimePermissionRequest {
                id: tool.id.clone(),
                reason: Some("access example.com".to_string()),
                permissions: RequestPermissionProfile {
                    file_system: None,
                    network: Some(RequestNetworkPermissions {
                        enabled: None,
                        domains: HashMap::from([(
                            "example.com".to_string(),
                            deepanvil_core::config::PermissionProfileNetworkAccess::Allow,
                        )]),
                    }),
                },
                context: RuntimePermissionContext::foreground(SurfacePermissionOrigin::Unknown),
            });
        self.response_tx
            .send(response.map_err(|error| error.kind()))
            .unwrap();
        thread.lifecycle_mut().finish_task(RunStatus::Success);
        Ok(RunStatus::Success.into())
    }
}

impl ThreadOperationExecutor for BlockingResolvedToolApprovalExecutor {
    fn run_turn(
        &self,
        _thread: &mut RuntimeThread,
        request: &HostedTurnRequest,
        generation: &GenerationContext,
        _events: &mut EventFactory,
        _writer: &mut (dyn Write + Send),
        _cancel: &CancelToken,
    ) -> io::Result<ThreadOperationOutcome> {
        let turn_request = request.thread_turn_request(generation);
        let tool = effect_tool_request();
        turn_request
            .provider_response_ingress()
            .unwrap()
            .commit_response(&mut provider_response_for_tool(
                &tool,
                request.turn_id().clone(),
            ))?;
        let resolution = turn_request
            .approval_handler()
            .unwrap()
            .resolve_interactive(
                &ApprovalRequest {
                    id: "approval-effect-1".to_string(),
                    action: ActionKind::Shell,
                    description: "run effect-bearing command".to_string(),
                    tool: Some(tool.name.as_str().to_string()),
                    target: tool.target.clone(),
                    preview: None,
                },
                &tool,
            )?;
        self.resolution_tx.send(resolution).unwrap();
        std::thread::park();
        unreachable!("restart fixture exits while effect generation is blocked")
    }
}

impl ThreadOperationExecutor for BlockingResolvedPermissionExecutor {
    fn run_turn(
        &self,
        _thread: &mut RuntimeThread,
        request: &HostedTurnRequest,
        generation: &GenerationContext,
        _events: &mut EventFactory,
        _writer: &mut (dyn Write + Send),
        _cancel: &CancelToken,
    ) -> io::Result<ThreadOperationOutcome> {
        let turn_request = request.thread_turn_request(generation);
        let tool = permission_tool_request();
        turn_request
            .provider_response_ingress()
            .unwrap()
            .commit_response(&mut provider_response_for_tool(
                &tool,
                request.turn_id().clone(),
            ))?;
        let response = turn_request
            .permission_handler()
            .unwrap()
            .request_permissions(&RuntimePermissionRequest {
                id: tool.id,
                reason: Some("write generated output".to_string()),
                permissions: RequestPermissionProfile {
                    file_system: Some(RequestFileSystemPermissions {
                        read: None,
                        write: Some(vec![native_permission_root("output")]),
                        entries: None,
                    }),
                    network: None,
                },
                context: RuntimePermissionContext::foreground(SurfacePermissionOrigin::Unknown),
            })?;
        self.response_tx.send(response).unwrap();
        std::thread::park();
        unreachable!("restart fixture exits while permission generation is blocked")
    }
}

impl ThreadOperationExecutor for BlockingResolvedUserInputExecutor {
    fn run_turn(
        &self,
        _thread: &mut RuntimeThread,
        _request: &HostedTurnRequest,
        generation: &GenerationContext,
        _events: &mut EventFactory,
        _writer: &mut (dyn Write + Send),
        _cancel: &CancelToken,
    ) -> io::Result<ThreadOperationOutcome> {
        let answer = generation
            .user_input_handler()
            .unwrap()
            .request_user_input(&RuntimeUserInputRequest::single(
                "input-1",
                "Persist live-only winner?",
                Vec::new(),
            ))?;
        self.answer_tx.send(user_input_text(answer)).unwrap();
        std::thread::park();
        unreachable!("restart fixture exits the process while generation is blocked")
    }
}

impl ThreadOperationExecutor for McpExecutor {
    fn run_turn(
        &self,
        thread: &mut RuntimeThread,
        _request: &HostedTurnRequest,
        generation: &GenerationContext,
        _events: &mut EventFactory,
        _writer: &mut (dyn Write + Send),
        _cancel: &CancelToken,
    ) -> io::Result<ThreadOperationOutcome> {
        let response = generation
            .mcp_elicitation_handler()
            .expect("runtime installs an MCP elicitation broker")
            .handle_elicitation(McpElicitationRequest {
                server_name: "docs".to_string(),
                id: "mcp-1".to_string(),
                mode: McpElicitationMode::Url,
                message: "Open sign-in?".to_string(),
                url: Some("https://example.com/sign-in".to_string()),
                requested_schema: None,
            })
            .map_err(io::Error::other)?;
        self.response_tx.send(response).unwrap();
        thread.lifecycle_mut().finish_task(RunStatus::Success);
        Ok(RunStatus::Success.into())
    }
}

impl ThreadOperationExecutor for CrossKindReuseExecutor {
    fn run_turn(
        &self,
        thread: &mut RuntimeThread,
        _request: &HostedTurnRequest,
        generation: &GenerationContext,
        _events: &mut EventFactory,
        _writer: &mut (dyn Write + Send),
        _cancel: &CancelToken,
    ) -> io::Result<ThreadOperationOutcome> {
        let user_input = generation
            .user_input_handler()
            .expect("runtime installs a user-input broker")
            .request_user_input(&RuntimeUserInputRequest::single(
                "shared",
                "First interaction?",
                Vec::new(),
            ))?;
        let mcp = generation
            .mcp_elicitation_handler()
            .expect("runtime installs an MCP elicitation broker")
            .handle_elicitation(McpElicitationRequest {
                server_name: "docs".to_string(),
                id: "shared".to_string(),
                mode: McpElicitationMode::Url,
                message: "Second interaction?".to_string(),
                url: Some("https://example.com/reuse".to_string()),
                requested_schema: None,
            })
            .map_err(io::Error::other)?;
        self.result_tx
            .send((user_input_text(user_input), mcp))
            .unwrap();
        thread.lifecycle_mut().finish_task(RunStatus::Success);
        Ok(RunStatus::Success.into())
    }
}

impl ThreadOperationExecutor for UserInputExecutor {
