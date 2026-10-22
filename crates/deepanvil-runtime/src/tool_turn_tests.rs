use std::cell::Cell;
use std::io;
use std::time::{Duration, Instant};

use deepanvil_core::approval_rules::PermissionRules;
use deepanvil_core::approval_types::{ActionKind, ApprovalMode};
use deepanvil_core::config::{
    HistoryMode, ModelRuntimeConfig, OutputFormat, ProviderKind, RunConfig, ThemeName,
    ToolConfig, WorkflowConfig,
};
use deepanvil_core::conversation::{Conversation, Message};
use deepanvil_core::event_schema::{EventFactory, RunStatus};
use deepanvil_core::event_sink::EventSink;
use deepanvil_core::external_config::ExternalToolConfig;
use deepanvil_core::hook_types::{HookConfig, HookEvent};
use deepanvil_core::model::ModelSelection;
use deepanvil_core::provider_types::Usage;
use deepanvil_core::subagent_config::SubagentConfig;
use deepanvil_core::tool_types::{
    ToolInvocationStarted, ToolName, ToolRequest, ToolResult, ToolStatus,
};
use serde_json::json;

use super::*;
use crate::agent_child::{ChildAgentRequest, ChildAgentResult, ChildAgentRuntime};
use crate::hooks::HookRunner;
use crate::tool_execution::policy_for_tool_execution;
use crate::tool_invocation::AgentToolPolicyContext;

#[derive(Debug)]
struct FailingToolResultIngress;

impl RuntimeProviderResponseIngress for FailingToolResultIngress {
    fn commit_response(
        &self,
        _response: &mut crate::model_response::RuntimeModelResponse,
    ) -> io::Result<()> {
        Ok(())
    }

    fn commit_provider_step(
        &self,
        _identity: &deepanvil_core::thread_item_projection::ModelResponseIdentity,
        _step: &deepanvil_core::provider_types::ProviderStep,
    ) -> io::Result<()> {
        Ok(())
    }

    fn commit_tool_results(&self, _results: &[ToolResult]) -> io::Result<()> {
        Err(io::Error::other("semantic ledger unavailable"))
    }
}

#[test]
fn semantic_commit_failure_precedes_closed_sibling_history_recording() {
    let request = ToolRequest {
        id: "pending-1".to_string(),
        name: ToolName::Bash,
        action: ActionKind::Shell,
        target: Some("printf pending".to_string()),
        raw_arguments: Some(r#"{"command":"printf pending"}"#.to_string()),
    };
    let mut sampling_state = RuntimeSamplingRequestState::new();
    let mut events = EventFactory::new("semantic-before-history".to_string());
    let mut sink = EventSink::new(Vec::new(), OutputFormat::Jsonl);
    let mut conversation = Conversation::new();

    let error = close_unstarted_tool_requests(
        &mut sampling_state,
        std::slice::from_ref(&request),
        deepanvil_tools::registry::default_tool_registry(),
        &mut events,
        &mut sink,
        &mut conversation,
        None,
        true,
        Some(&FailingToolResultIngress),
        "test terminalization",
    )
    .expect_err("semantic failure must stop before history recording");

    assert!(is_semantic_commit_failure(&error));
    assert_eq!(sampling_state.tool_cursor_position(), 0);
    assert!(!conversation_has_tool_result(&conversation, &request.id));
}

#[test]
fn closing_zero_siblings_skips_semantic_commit() {
    let request = ToolRequest {
        id: "already-finished".to_string(),
        name: ToolName::Bash,
        action: ActionKind::Shell,
        target: Some("printf done".to_string()),
        raw_arguments: Some(r#"{"command":"printf done"}"#.to_string()),
    };
    let mut sampling_state = RuntimeSamplingRequestState::new();
    sampling_state.advance_tool_cursor_one(1);
    let mut events = EventFactory::new("zero-sibling-close".to_string());
    let mut sink = EventSink::new(Vec::new(), OutputFormat::Jsonl);
    let mut conversation = Conversation::new();

    close_unstarted_tool_requests(
        &mut sampling_state,
        std::slice::from_ref(&request),
        deepanvil_tools::registry::default_tool_registry(),
        &mut events,
        &mut sink,
        &mut conversation,
        None,
        true,
        Some(&FailingToolResultIngress),
        "nothing remains",
    )
    .expect("an empty sibling set must not reach semantic ingress");

    assert_eq!(sampling_state.tool_cursor_position(), 1);
    assert!(conversation.messages.is_empty());
}

#[test]
fn truncated_tool_output_marks_root_task_and_emits_visible_summary() {
    let registry = TaskRegistry::new("truncation-root".to_string());
    let task = registry.create_main_session("read a large file".to_string());
    registry.mark_running(&task.id).expect("root task running");
    let mut events = EventFactory::new("truncation-root".to_string());
    let mut output = Vec::new();
    let mut sink = EventSink::new(&mut output, OutputFormat::Jsonl);

    record_root_task_output_truncation(&registry, Some(&task.id), true, &mut events, &mut sink)
        .expect("record truncation");

    let summary = registry.summary(&task.id).expect("root task summary");
    assert!(summary.output_truncated);
    drop(sink);
    assert!(
        String::from_utf8(output)
            .expect("event output")
            .contains("outputTruncated")
    );
}

fn parsed_events(output: Vec<u8>) -> Vec<serde_json::Value> {
    String::from_utf8(output)
        .expect("event output")
        .lines()
        .map(|line| serde_json::from_str(line).expect("a JSON event"))
        .collect()
}

/// $0.0045 of DeepSeek tool fees.
fn a_searches_fetch_and_ocr_fee() -> deepanvil_core::tool_types::ToolServiceUsage {
    deepanvil_core::tool_types::ToolServiceUsage {
        deepseek_searches: 2,
        deepseek_fetches: 1,
        deepseek_ocr_pages: 10,
    }
}

fn tool_service_accounting_ids(operation: &OperationContext) -> Vec<String> {
    operation
        .journal
        .committed()
        .iter()
        .filter_map(|record| match record {
            crate::execution_journal::JournalRecord::BudgetUsage {
                accounting_id: Some(id),
                ..
            } if id.starts_with("tool-service:") => Some(id.clone()),
            _ => None,
        })
        .collect()
}

#[test]
fn tool_service_usage_is_charged_to_tracker_budget_and_usage_stream() {
    let mut operation = OperationContext::for_tests(
        deepanvil_core::budget::BudgetSpec {
            max_cost_usd_micros: Some(1_000_000),
            ..deepanvil_core::budget::BudgetSpec::default()
        },
        "op-tool-service",
    );
    let mut cost_tracker = CostTracker::new(None);
    let mut events = EventFactory::new("tool-service".to_string());
    let mut output = Vec::new();
    let mut sink = EventSink::new(&mut output, OutputFormat::Jsonl);

    charge_tool_service_usage(
        a_searches_fetch_and_ocr_fee(),
        "call-1",
        &mut cost_tracker,
        Some(&mut operation),
        &mut events,
        &mut sink,
        None,
        true,
    )
    .expect("charge the fee");
    drop(sink);

    let total = cost_tracker.totals().estimated_cost_usd;
    assert!((total - 0.0045).abs() < 1e-12, "{total}");
    assert_eq!(operation.controller.usage().cost_usd_micros, 4_500);
    let usage_events = parsed_events(output)
        .into_iter()
        .filter(|event| event["type"] == "usage.updated")
        .collect::<Vec<_>>();
    assert_eq!(usage_events.len(), 1, "{usage_events:?}");
    let reported = usage_events[0]["payload"]["estimated_cost_usd"]
        .as_f64()
        .expect("a cost");
    assert!((reported - 0.0045).abs() < 1e-12, "{reported}");
    let ids = tool_service_accounting_ids(&operation);
    assert_eq!(ids.len(), 1, "{ids:?}");
    assert!(ids[0].starts_with("tool-service:call-1:"), "{ids:?}");
}

#[test]
fn the_usage_stream_lists_tool_fees_apart_from_the_total() {
    let mut cost_tracker = CostTracker::new(None);
    let mut events = EventFactory::new("tool-service".to_string());
    let mut output = Vec::new();
    let mut sink = EventSink::new(&mut output, OutputFormat::Jsonl);

    charge_tool_service_usage(
        a_searches_fetch_and_ocr_fee(),
        "call-1",
        &mut cost_tracker,
        None,
        &mut events,
        &mut sink,
        None,
        true,
    )
    .expect("charge the fee");
    drop(sink);

    let usage_events = parsed_events(output)
        .into_iter()
        .filter(|event| event["type"] == "usage.updated")
        .collect::<Vec<_>>();
    assert_eq!(usage_events.len(), 1, "{usage_events:?}");
    let payload = &usage_events[0]["payload"];
    let fees = payload["service_cost_usd"].as_f64().expect("the fees");
    assert!((fees - 0.0045).abs() < 1e-12, "{payload}");
    assert_eq!(
        payload["service_usage"]["deepseek_searches"], 2,
        "{payload}"
    );
    assert_eq!(payload["service_usage"]["deepseek_fetches"], 1, "{payload}");
    assert_eq!(
        payload["service_usage"]["deepseek_ocr_pages"], 10,
        "{payload}"
    );
}

#[test]
fn empty_service_usage_charges_nothing() {
    let mut operation = OperationContext::for_tests(
        deepanvil_core::budget::BudgetSpec::default(),
        "op-no-tool-service",
    );
    let mut cost_tracker = CostTracker::new(None);
    let mut events = EventFactory::new("no-tool-service".to_string());
    let mut output = Vec::new();
    let mut sink = EventSink::new(&mut output, OutputFormat::Jsonl);

    charge_tool_service_usage(
        deepanvil_core::tool_types::ToolServiceUsage::default(),
        "call-1",
        &mut cost_tracker,
        Some(&mut operation),
        &mut events,
        &mut sink,
        None,
        true,
    )
    .expect("nothing to charge");
    drop(sink);

    assert_eq!(cost_tracker.totals().estimated_cost_usd, 0.0);
    assert!(parsed_events(output).is_empty());
    assert!(tool_service_accounting_ids(&operation).is_empty());
}

#[test]
fn a_service_fee_over_the_budget_stops_the_next_tool_admission() {
    let mut operation = OperationContext::for_tests(
        deepanvil_core::budget::BudgetSpec {
            max_cost_usd_micros: Some(1_000),
            ..deepanvil_core::budget::BudgetSpec::default()
        },
        "op-tool-service-over-budget",
    );
    let mut cost_tracker = CostTracker::new(None);
    let mut events = EventFactory::new("tool-service-over-budget".to_string());
    let mut sink = EventSink::new(Vec::new(), OutputFormat::Jsonl);

    // The call already ran, so its 4,500 micros are recorded even though
    // they pass the 1,000-micro budget.
    charge_tool_service_usage(
        a_searches_fetch_and_ocr_fee(),
        "call-1",
        &mut cost_tracker,
        Some(&mut operation),
        &mut events,
        &mut sink,
        None,
        true,
    )
    .expect("charge the fee");

    let admission = operation
        .admit_tool_call("turn-1", "call-2", "web_search")
        .expect("journal ok");
    let stop = admission.expect_err("the fee used up the budget");
    assert!(
        matches!(
            stop.reason,
            deepanvil_core::budget::StopReason::CostBudget {
                max_cost_usd_micros: 1_000
            }
        ),
        "{:?}",
        stop.reason
    );
}

/// A normal-tool handler that answers every call as a DeepSeek search
/// that returned results, so DeepSeek billed it.
struct BilledSearchHandler;

impl crate::runtime_tool_call::RuntimeNormalToolHandler for BilledSearchHandler {
    fn execute(
        &self,
        invocation: &crate::runtime_tool_call::RuntimeNormalToolInvocation,
        _context: &mut crate::runtime_tool_call::RuntimeNormalToolWorkerContext<'_>,
    ) -> ToolResult {
        ToolResult::completed(
            &invocation.request,
            "1. T\nS\nhttps://example.com/".into(),
            false,
        )
        .with_service_usage(deepanvil_core::tool_types::ToolServiceUsage {
            deepseek_searches: 1,
            ..deepanvil_core::tool_types::ToolServiceUsage::default()
        })
    }
}

fn web_search_request(id: &str) -> ToolRequest {
    ToolRequest {
        id: id.to_string(),
        name: ToolName::WebSearch,
        action: ActionKind::Network,
        target: None,
        raw_arguments: Some(r#"{"query":"rust"}"#.to_string()),
    }
}

/// Runs one tool turn over `requests` as the provider turn does, with
/// every normal tool answered by [`BilledSearchHandler`].
fn run_billed_tool_turn<W: io::Write>(
    requests: &[ToolRequest],
    sink: &mut EventSink<W>,
    operation: Option<&mut OperationContext>,
    cost_tracker: &mut CostTracker,
    conversation: &mut Conversation,
) -> io::Result<ToolTurnOutcome> {
    let cwd = tempfile::tempdir().expect("cwd");
    let mut config = config_with_external(Vec::new());
    config.approval_mode = ApprovalMode::FullAuto;
    config.output_format = OutputFormat::Jsonl;
    config.tools.max_read_parallel = 1;
    let mut events = EventFactory::new("tool-turn-billed".to_string());
    let instructions = ProjectInstructions::default();
    let memory = MemoryBlock::default();
    let mcp_registry = McpRegistry::default();
    let hooks = HookRunner::default();
    let cancel = CancelToken::new();
    let task_registry = TaskRegistry::new("tool-turn-billed".to_string());
    let mut background_workflows = Vec::new();
    let mut sampling_state = RuntimeSamplingRequestState::new();
    let policy = policy_for_tool_execution(&config);
    let step_context = RuntimeStepContext::new(
        &config,
        cwd.path(),
        AgentToolPolicyContext::unrestricted(),
        0,
        true,
        &policy,
        &instructions,
        &memory,
        &mcp_registry,
        &hooks,
        &cancel,
        &task_registry,
        None,
        None,
        None,
        None,
        None,
    );
    crate::runtime_tool_call::with_test_normal_handler(Arc::new(BilledSearchHandler), || {
        run_tool_turns(RuntimeToolTurnsContext {
            step_context,
            sampling_state: &mut sampling_state,
            operation,
            io: RuntimeToolTurnsIo {
                events: &mut events,
                sink,
                conversation,
                history_writer: None,
                cost_tracker,
                background_workflows: &mut background_workflows,
            },
            tool_requests: requests,
            checkpoint_observer: None,
            executors: RuntimeToolTurnsExecutors {
                workflow_child_executor: unused_child_executor::<SharedEventBuffer>,
                batch_child_executor: unused_child_executor::<io::Sink>,
            },
        })
    })
}

mod scheduler_network {
    use super::*;
    use std::io::{BufRead, BufReader, Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::thread;

    use crate::runtime_tool_call::{
        RuntimeNormalToolHandler, RuntimeNormalToolInvocation, RuntimeNormalToolWorkerContext,
        with_test_normal_handler,
    };
    use deepanvil_core::approval_types::{ApprovalDecision, ApprovalRequest, ApprovalResolution};

    const DELAY: Duration = Duration::from_millis(300);

    struct LocalFetch {
        address: std::net::SocketAddr,
    }

    impl RuntimeNormalToolHandler for LocalFetch {
        fn execute(
            &self,
            invocation: &RuntimeNormalToolInvocation,
            context: &mut RuntimeNormalToolWorkerContext<'_>,
        ) -> ToolResult {
            if invocation.request.name != ToolName::WebFetch {
                return crate::runtime_normal_tool::execute_runtime_normal_tool(
                    invocation, context,
                );
            }
            let request = &invocation.request;
            let mut stream = TcpStream::connect(self.address).unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            write!(
                stream,
                "GET /{} HTTP/1.1\r\nHost: {}\r\nConnection: close\r\n\r\n",
                request.id, self.address
            )
            .unwrap();
            let mut response = String::new();
            stream.read_to_string(&mut response).unwrap();
            let (headers, body) = response.split_once("\r\n\r\n").unwrap();
            if request.id == "indeterminate" {
                ToolResult::indeterminate(request, "fixture outcome unknown")
            } else if headers.starts_with("HTTP/1.1 200") {
                ToolResult::completed(request, body.to_string(), false).with_service_usage(
                    ToolServiceUsage {
                        deepseek_fetches: 1,
                        ..Default::default()
                    },
                )
            } else {
                ToolResult::failed(request, body, None)
            }
        }
    }

    #[derive(Default)]
    struct Approvals(Mutex<Vec<String>>);

    impl RuntimeApprovalHandler for Approvals {
        fn resolve_interactive(
            &self,
            approval: &ApprovalRequest,
            request: &ToolRequest,
        ) -> io::Result<ApprovalResolution> {
            self.0.lock().unwrap().push(request.id.clone());
            Ok(ApprovalResolution {
                id: approval.id.clone(),
                decision: ApprovalDecision::Allow,
                reason: "test approval".to_string(),
            })
        }
    }

    fn run_fetches(
        config: RunConfig,
        requests: &[ToolRequest],
        failed_id: Option<&'static str>,
    ) -> (Conversation, Duration, usize, Vec<String>) {
        let count = requests
            .iter()
            .filter(|request| request.name == ToolName::WebFetch)
            .count();
        let run = run_fetches_with(config, requests, failed_id, None, DELAY, count);
        if failed_id == Some("indeterminate") {
            assert!(matches!(
                run.outcome,
                ToolTurnOutcome::Return {
                    status: RunStatus::Failed,
                    ..
                }
            ));
        } else {
            assert!(matches!(run.outcome, ToolTurnOutcome::Continue));
        }
        assert_eq!(run.billed_fetches, count - usize::from(failed_id.is_some()));
        (run.conversation, run.elapsed, run.peak, run.approvals)
    }

    /// What one `run_tool_turns` over a model reply's fetches left behind.
    struct FetchRun {
        conversation: Conversation,
        elapsed: Duration,
        peak: usize,
        approvals: Vec<String>,
        outcome: ToolTurnOutcome,
        /// The fetches the fixture answered, in the order they arrived.
        served: Vec<String>,
        /// From the first fetch reaching the fixture to the last answer.
        fetch_span: Duration,
        billed_fetches: usize,
        events: Vec<serde_json::Value>,
    }

    /// Runs `requests` against a local server that holds each response for
    /// `delay` (50 ms less for every fetch but `a`) and answers `served`
    /// fetches; a fetch past those finds the server gone.
    fn run_fetches_with(
        config: RunConfig,
        requests: &[ToolRequest],
        failed_id: Option<&'static str>,
        operation: Option<&mut OperationContext>,
        delay: Duration,
        served: usize,
    ) -> FetchRun {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        run_fetches_at(
            listener,
            Some(Arc::new(LocalFetch { address })),
            config,
            requests,
            failed_id,
            operation,
            delay,
            served,
        )
    }

    /// Runs `requests` while `listener` answers each fetch with its path.
    /// Without a `handler`, `web_fetch` is DeepAnvil's own tool, so the requests
    /// must point at the listener.
    #[allow(clippy::too_many_arguments)]
    fn run_fetches_at(
        listener: TcpListener,
        handler: Option<Arc<dyn RuntimeNormalToolHandler>>,
        config: RunConfig,
        requests: &[ToolRequest],
        failed_id: Option<&'static str>,
        operation: Option<&mut OperationContext>,
        delay: Duration,
        served: usize,
    ) -> FetchRun {
        let cwd = tempfile::tempdir().unwrap();
        listener.set_nonblocking(true).unwrap();
        let count = served;
        let active = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let served_ids = Arc::new(Mutex::new(Vec::new()));
        let span = Arc::new(Mutex::new((None::<Instant>, None::<Instant>)));
        let server_peak = Arc::clone(&peak);
        let server_served = Arc::clone(&served_ids);
        let server_span = Arc::clone(&span);
        let server = thread::spawn(move || {
            let deadline = Instant::now() + Duration::from_secs(5);
            thread::scope(|scope| {
                let mut accepted = 0;
                while accepted < count {
                    let mut stream = match listener.accept() {
                        Ok((stream, _)) => stream,
                        Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                            assert!(
                                Instant::now() < deadline,
                                "fetch did not reach the fixture"
                            );
                            thread::sleep(Duration::from_millis(2));
                            continue;
                        }
                        Err(error) => panic!("fixture accept: {error}"),
                    };
                    stream
                        .set_nonblocking(false)
                        .expect("set fixture stream to blocking mode");
                    stream
                        .set_read_timeout(Some(Duration::from_secs(5)))
                        .expect("set fixture request read timeout");
                    accepted += 1;
                    let active = &active;
                    let peak = &server_peak;
                    let served = &server_served;
                    let span = &server_span;
                    scope.spawn(move || {
                        let mut reader = BufReader::new(&stream);
                        let mut line = String::new();
                        reader
                            .read_line(&mut line)
                            .expect("read fixture request line");
                        let id = line.split_whitespace().nth(1).unwrap().trim_start_matches('/').to_string();
                        loop {
                            line.clear();
                            if reader
                                .read_line(&mut line)
                                .expect("read fixture request header")
                                == 0
                                || line == "\r\n"
                            {
                                break;
                            }
                        }
                        served.lock().unwrap().push(id.clone());
                        span.lock().unwrap().0.get_or_insert_with(Instant::now);
                        let now = active.fetch_add(1, Ordering::SeqCst) + 1;
                        peak.fetch_max(now, Ordering::SeqCst);
                        thread::sleep(if id == "a" { delay } else { delay - Duration::from_millis(50) });
                        active.fetch_sub(1, Ordering::SeqCst);
                        let status = if failed_id == Some(id.as_str()) { "404 Not Found" } else { "200 OK" };
                        write!(stream, "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{id}", id.len()).unwrap();
                        let answered = Instant::now();
                        let last = &mut span.lock().unwrap().1;
                        *last = Some(last.map_or(answered, |last| last.max(answered)));
                    });
                }
            });
        });

        let mut events = EventFactory::new("network-batch".to_string());
        let mut conversation = Conversation::new();
        let mut cost_tracker = CostTracker::new(None);
        let mut output = Vec::new();
        let mut sink = EventSink::new(&mut output, OutputFormat::Jsonl);
        let policy = policy_for_tool_execution(&config);
        let approvals = Approvals::default();
        let instructions = ProjectInstructions::default();
        let memory = MemoryBlock::default();
        let registry = McpRegistry::default();
        let hooks = HookRunner::default();
        let cancel = CancelToken::new();
        let tasks = TaskRegistry::new("network-batch".to_string());
        let step = RuntimeStepContext::new(
            &config,
            cwd.path(),
            AgentToolPolicyContext::unrestricted(),
            0,
            true,
            &policy,
            &instructions,
            &memory,
            &registry,
            &hooks,
            &cancel,
            &tasks,
            None,
            Some(&approvals),
            None,
            None,
            None,
        );
        let start = Instant::now();
        let run = || {
            run_tool_turns(RuntimeToolTurnsContext {
                step_context: step,
                sampling_state: &mut RuntimeSamplingRequestState::new(),
                operation,
                io: RuntimeToolTurnsIo {
                    events: &mut events,
                    sink: &mut sink,
                    conversation: &mut conversation,
                    history_writer: None,
                    cost_tracker: &mut cost_tracker,
                    background_workflows: &mut Vec::new(),
                },
                tool_requests: requests,
                checkpoint_observer: None,
                executors: RuntimeToolTurnsExecutors {
                    workflow_child_executor: unused_child_executor::<SharedEventBuffer>,
                    batch_child_executor: unused_child_executor::<io::Sink>,
                },
            })
        };
        let outcome = match handler {
            Some(handler) => with_test_normal_handler(handler, run),
            None => run(),
        }
        .unwrap();
        let elapsed = start.elapsed();
        server.join().unwrap();
        drop(sink);
        let served = served_ids.lock().unwrap().clone();
        let fetch_span = match *span.lock().unwrap() {
            (Some(first), Some(last)) => last.duration_since(first),
            _ => Duration::ZERO,
        };
        FetchRun {
            conversation,
            elapsed,
            peak: peak.load(Ordering::SeqCst),
            approvals: approvals.0.into_inner().unwrap(),
            outcome,
            served,
            fetch_span,
            billed_fetches: cost_tracker.totals().service.deepseek_fetches as usize,
            events: parsed_events(output),
        }
    }

    fn fetch(id: &str) -> ToolRequest {
        ToolRequest {
            id: id.to_string(),
            name: ToolName::WebFetch,
            action: ActionKind::Network,
            target: None,
            raw_arguments: Some(
                json!({"url": format!("https://example.com/{id}")}).to_string(),
            ),
        }
    }

    fn network_config(mode: ApprovalMode, limit: usize) -> RunConfig {
        let mut config = config_with_external(Vec::new());
        config.approval_mode = mode;
        config.tools.max_read_parallel = limit;
        config
    }

    fn tool_results(conversation: &Conversation) -> Vec<(&str, ToolStatus)> {
        conversation
            .messages
            .iter()
            .filter_map(|message| match message {
                Message::Tool {
                    tool_call_id,
                    terminal: Some(terminal),
                    ..
                } => Some((tool_call_id.as_str(), terminal.status)),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn consecutive_web_fetches_run_in_parallel_when_allowed() {
        let (conversation, elapsed, peak, approvals) = run_fetches(
            network_config(ApprovalMode::AutoEdit, 3),
            &[fetch("a"), fetch("b"), fetch("c")],
            None,
        );
        assert!(elapsed < DELAY * 2, "fetches took {elapsed:?}");
        assert_eq!(peak, 3);
        assert!(approvals.is_empty());
        assert_eq!(
            tool_results(&conversation),
            [
                ("a", ToolStatus::Completed),
                ("b", ToolStatus::Completed),
                ("c", ToolStatus::Completed)
            ]
        );
    }

    #[test]
    fn network_reads_that_need_approval_run_one_by_one() {
        let requests = [fetch("a"), fetch("b"), fetch("c")];
        let (conversation, _, peak, approvals) =
            run_fetches(network_config(ApprovalMode::Suggest, 3), &requests, None);
        assert_eq!(peak, 1);
        assert_eq!(approvals, ["a", "b", "c"]);
        assert_eq!(
            tool_results(&conversation),
            [
                ("a", ToolStatus::Completed),
