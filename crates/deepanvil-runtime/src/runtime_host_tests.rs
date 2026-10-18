use super::*;
use crate::runtime_surface::SurfaceCommitLedger;
use deepanvil_core::approval_types::ActionKind;
use deepanvil_core::config::{
    ModelRuntimeConfig, OutputFormat, ProviderKind, ThemeName, ToolConfig, WorkflowConfig,
};
use deepanvil_core::model::ModelSelection;
use deepanvil_core::provider_types::{ProviderResponse, ProviderStep};
use deepanvil_core::subagent_config::SubagentConfig;
use deepanvil_core::tool_types::{ToolName, ToolRequest, ToolResult};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
#[cfg(unix)]
use std::process::Stdio;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{Receiver, SyncSender};
use std::time::Instant;

use crate::model_response::RuntimeModelResponse;

include!("runtime_actor_turn_config_tests.rs");

const TERMINAL_FAILURE_CHILD_ENV: &str = "DEEPANVIL_RUNTIME_HOST_TERMINAL_FAILURE_CHILD";
const PREPARED_TERMINAL_CHILD_ENV: &str = "DEEPANVIL_RUNTIME_HOST_PREPARED_TERMINAL_CHILD";
const PREPARED_TERMINALIZATION_RESTART_CHILD_ENV: &str =
    "DEEPANVIL_RUNTIME_HOST_PREPARED_TERMINALIZATION_RESTART_CHILD";
const EMPTY_THREAD_OWNER_RECOVERY_CHILD_ENV: &str =
    "DEEPANVIL_RUNTIME_HOST_EMPTY_THREAD_OWNER_RECOVERY_CHILD";
const SUSPENDED_OPERATION_RECOVERY_CHILD_ENV: &str =
    "DEEPANVIL_RUNTIME_HOST_SUSPENDED_OPERATION_RECOVERY_CHILD";
const BACKGROUND_PROVIDER_RECOVERY_CHILD_ENV: &str =
    "DEEPANVIL_RUNTIME_HOST_BACKGROUND_PROVIDER_RECOVERY_CHILD";
const DURABLE_PROVIDER_OUTCOME_RECOVERY_CHILD_ENV: &str =
    "DEEPANVIL_RUNTIME_HOST_DURABLE_PROVIDER_OUTCOME_RECOVERY_CHILD";
const RESERVATION_TERMINAL_FAILURE_CHILD_ENV: &str =
    "DEEPANVIL_RUNTIME_HOST_RESERVATION_TERMINAL_FAILURE_CHILD";
// The cold-restart contract re-executes itself as a child process for every
// approval mode; on a shared runner a child can need more than five seconds
// to publish its durable provider outcome, which turned the seed phase into
// an intermittent failure.
const SURFACE_TEST_TIMEOUT: Duration = Duration::from_secs(30);

#[test]
fn surface_task_status_blocked_terminal_preserves_projection_and_registry() {
    let cwd = tempfile::tempdir().unwrap();
    let config = surface_test_config(cwd.path().to_path_buf(), HistoryMode::Disabled);
    let mut snapshot = initial_surface_snapshot(
        surface::SurfaceThreadId::try_from_bytes(*uuid::Uuid::new_v4().as_bytes()).unwrap(),
        surface::SurfaceIncarnation::try_from_bytes(*uuid::Uuid::now_v7().as_bytes()).unwrap(),
        surface::ThreadOwnerEpoch::new(1),
        surface::ThreadPersistence::EphemeralAttached,
        &config,
        "blocked task",
        None,
    )
    .unwrap();
    let operation_id =
        surface::SurfaceOperationId::try_from_bytes(*uuid::Uuid::now_v7().as_bytes()).unwrap();
    let registry = TaskRegistry::new("blocked-mirror".to_string());
    let record = registry.create_main_session("blocked task".to_string());
    registry.mark_running(&record.id).unwrap();
    let task = surface::SurfaceTask {
        task_id: surface::SurfaceTaskId::try_new(record.id.clone()).expect("surface task id"),
        revision: surface::TaskRevision::try_new(2).expect("task revision"),
        task_type: surface::SurfaceTaskType::MainSession,
        status: surface::SurfaceTaskStatus::Running,
        backgrounded: false,
        description: surface::DisplayText::new("foreground mirror"),
        created_at: surface::UnixMillis::new(1),
        started_at: Some(surface::UnixMillis::new(2)),
        completed_at: None,
        parent_operation: Some(operation_id.clone()),
        parent_task_id: None,
        background_fence: None,
        workflow_run_id: None,
        subagent_id: None,
        pending_interaction_id: None,
        usage: None,
        result: None,
        error: None,
        retry_count: 0,
        output_truncated: false,
    };
    snapshot.tasks.push(task);
    let blocker = deepanvil_core::goal_runtime::BlockerSummary {
        question: None,
        kind: deepanvil_core::goal_runtime::BlockerKind::MissingAuthority,
        summary: "write permission needed".to_string(),
        fingerprint: "blocked-test".to_string(),
        evidence: Vec::new(),
    };
    let terminal = surface::OperationTerminalRecord {
        operation_id: operation_id.clone(),
        finalize_intent_id: surface::SurfaceFinalizeIntentId::try_from_bytes(
            *uuid::Uuid::now_v7().as_bytes(),
        )
        .unwrap(),
        terminal: surface::OperationTerminal::Blocked {
            blocker: blocker.clone(),
            usage: surface::UsageTotals::default(),
        },
        usage: surface::UsageTotals::default(),
        source_diagnostic_digest: None,
        settlement_receipts: Vec::new(),
        completion_proof: Default::default(),
        committed_at: surface::UnixMillis::new(3),
    };
    let prepared =
        prepare_main_session_task_terminal_projection(&snapshot, &operation_id, &terminal)
            .unwrap()
            .unwrap();
    assert_eq!(prepared.status, surface::SurfaceTaskStatus::Blocked);
    assert_eq!(
        prepared.error.as_ref().unwrap().as_str(),
        "write permission needed"
    );
    mirror_main_session_task_terminal_projection(&registry, &terminal, &prepared);
    assert_eq!(
        registry.get(&record.id).unwrap().status,
        TaskStatus::Blocked
    );
    assert_eq!(
        crate::runtime_lifecycle::RuntimeTaskStatus::from_run_status(RunStatus::Blocked {
            blocker: blocker.clone()
        }),
        crate::runtime_lifecycle::RuntimeTaskStatus::Blocked
    );
    let outcome = durable_typed_provider_outcome(&TypedProviderBackgroundOutcome {
        response: None,
        status: RunStatus::Blocked { blocker },
        error: Some("write permission needed".to_string()),
        usage: None,
        operation_terminal: None,
        completed_at_ms: 3,
    });
    assert_eq!(outcome.status, TaskStatus::Blocked);
}

#[test]
fn passthrough_finish_fault_cannot_be_consumed_by_another_runtime_thread() {
    let target_thread = uuid::Uuid::new_v4().to_string();
    let other_thread = uuid::Uuid::new_v4().to_string();
    let mut target = PassthroughHostedOperationWriter::new(io::sink());
    target.set_test_thread_id(&target_thread);
    let mut other = PassthroughHostedOperationWriter::new(io::sink());
    other.set_test_thread_id(&other_thread);
    inject_passthrough_finish_failure_once(&target_thread);

    // Finish an unrelated writer while the target writer is ready on a
    // separate worker. The unrelated writer must not consume its fault.
    let (finished_tx, finished_rx) = mpsc::sync_channel(1);
    let target_worker = thread::spawn(move || {
        finished_rx.recv().expect("unrelated writer finished");
        let injected = target.finish_generation(true);
        let next = target.finish_generation(true);
        (injected, next)
    });
    let other_worker = thread::spawn(move || {
        let result = other.finish_generation(true);
        finished_tx.send(()).expect("release target writer");
        result
    });
    let other_result = other_worker.join().expect("unrelated writer worker");
    let (injected, next) = target_worker.join().expect("target writer worker");
    assert!(other_result.is_ok(), "unrelated writer consumed the fault");
    assert_eq!(
        injected
            .expect_err("target writer must consume its own fault")
            .to_string(),
        "injected passthrough generation finish failure",
    );
    assert!(next.is_ok(), "the target fault must fire exactly once");
}

#[test]
fn provider_response_usage_totals_applies_process_user_override() {
    crate::pricing::tests::with_isolated_user_overrides(|| {
        let model = "provider-usage-override-probe";
        crate::pricing::book::set_user_overrides(std::collections::BTreeMap::from([(
            model.to_string(),
            crate::pricing::rates::Rates {
                input_cache_miss: 1.0,
                input_cache_hit: 0.5,
                output: 2.0,
            },
        )]));
        let response = ProviderResponse {
            steps: Vec::new(),
            assistant_content: Some("done".to_string()),
            assistant_reasoning: None,
            tool_calls: Vec::new(),
            usage: Some(deepanvil_core::provider_types::Usage {
                input_tokens: 1_000_000,
                output_tokens: 1_000_000,
                cache_tokens: 500_000,
            }),
        };
        let totals = provider_response_usage_totals(&response, Some(model)).expect("usage");
        assert_eq!(totals.input_tokens, 1_000_000);
        assert_eq!(totals.output_tokens, 1_000_000);
        assert_eq!(totals.cache_tokens, 500_000);
        assert!((totals.estimated_cost_usd - 2.75).abs() < 1e-12);
    });
}

#[test]
fn attached_side_context_drops_interactive_computer_capability() {
    let mut config = RunConfig::default();
    config.computer_use.interactive = true;
    config.alarms.interactive = true;
    let main = RuntimeThreadStartRequest::new(config.clone(), "main");
    assert!(crate::computer_use::visibility::tool_visible(
        &main.config,
        0,
        None,
        true
    ));
    let side = RuntimeThreadStartRequest::new(config, "side")
        .with_attached_side_context("parent", Conversation::new());
    assert!(!side.config.computer_use.interactive);
    assert!(!side.config.alarms.interactive);
    let provider = crate::tool_invocation::provider_config_for_agent_loop(
        &side.config,
        &std::env::current_dir().expect("cwd"),
        0,
        &deepanvil_core::subagent_types::SubagentType::General,
        crate::tool_invocation::AgentToolPolicyContext::unrestricted(),
        &McpRegistry::default(),
        &crate::extension::ExtensionData::new("schema-test"),
    );
    let tools = provider.tools_override.expect("side schemas");
    assert!(tools.iter().any(|tool| tool.name == "read_file"));
    assert!(!tools.iter().any(|tool| tool.name == "computer"));
    assert!(!tools.iter().any(|tool| tool.name == "alarm"));
}

#[test]
fn attached_side_prompt_does_not_inherit_the_parents_computer_advertisement() {
    let _env = crate::history::lock_test_env();
    let home = tempfile::Builder::new()
        .prefix("deepanvil-cu-side-")
        .tempdir()
        .unwrap();
    let _home = crate::history::redirect_test_deepanvil_home(home.path());
    let mut config = RunConfig::default();
    config.cwd = Some(home.path().to_path_buf());
    config.computer_use.interactive = true;
    let mut inherited = Conversation::new();
    inherited.add_system("### computer\nParent desktop capability".to_string());
    inherited.add_user("keep inherited user context".to_string());
    let mut side = RuntimeThreadStartRequest::new(config, "side")
        .with_attached_side_context("parent", inherited)
        .start(false)
        .expect("side thread");
    let conversation = side.session_mut().conversation_mut();
    let prompt = conversation.messages[0]
        .content_str()
        .expect("side system prompt");
    assert!(prompt.contains("`read_file`, `glob`, and `grep`"));
    assert!(!prompt.contains("### computer"));
    assert!(
        conversation
            .messages
            .iter()
            .any(|message| message.content_str() == Some("keep inherited user context"))
    );
}

#[test]
fn attached_side_first_request_preserves_the_parent_prompt_without_computer() {
    use std::io::{Read, Write};
    use std::net::TcpListener;

    let _env = crate::history::lock_test_env();
    let home = tempfile::tempdir().unwrap();
    let _home = crate::history::redirect_test_deepanvil_home(home.path());
    for condition in [
        "headless",
        "whole-tool-deny",
        "no-advertisement",
        "advertised",
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let base_url = format!("http://{}", listener.local_addr().unwrap());
        let captured = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(10)))
                .unwrap();
            let mut bytes = Vec::new();
            let body = loop {
                let mut chunk = [0_u8; 4096];
                let read = stream.read(&mut chunk).unwrap();
                assert!(read > 0, "provider request ended early");
                bytes.extend_from_slice(&chunk[..read]);
                let Some(end) = bytes.windows(4).position(|w| w == b"\r\n\r\n") else {
                    continue;
                };
                let headers = String::from_utf8_lossy(&bytes[..end]);
                let length: usize = headers
                    .lines()
                    .find_map(|line| {
                        let (key, value) = line.split_once(':')?;
                        key.eq_ignore_ascii_case("content-length")
                            .then(|| value.trim().parse().unwrap())
                    })
                    .unwrap();
                if bytes.len() >= end + 4 + length {
                    break serde_json::from_slice::<serde_json::Value>(
                        &bytes[end + 4..end + 4 + length],
                    )
                    .unwrap();
                }
            };
            let response = "data: {\"choices\":[{\"delta\":{\"content\":\"done\"},\"finish_reason\":null}]}\n\ndata: {\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n";
            write!(stream, "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{response}", response.len()).unwrap();
            body
        });
        let mut config = surface_test_config(home.path().to_path_buf(), HistoryMode::Disabled);
        config.provider = ProviderKind::DeepSeek;
        config.api_key = Some("test-only".into());
        config.base_url = Some(base_url);
        config.computer_use.interactive = condition != "headless";
        if condition == "whole-tool-deny" {
            config.permission_rules.rules.push(
                deepanvil_core::approval_rules::PermissionRule::whole_tool(
                    "computer",
                    deepanvil_core::approval_types::Decision::Deny,
                ),
            );
        }
        let parent_prompt = if condition == "advertised" {
            "Parent instructions: exact whitespace.  \n### computer\nParent desktop capability\n"
        } else {
            "Parent instructions: exact whitespace.  \n### read_file\nCached parent prefix\n"
        };
        let mut inherited = Conversation::new();
        inherited.add_system(parent_prompt.to_string());
        inherited.add_user("inherited context".to_string());
        let request = RuntimeThreadStartRequest::new(config, "side")
            .with_attached_side_context("parent", inherited);
        let side_config = request.config.clone();
        let mut side = request.start(false).unwrap();
        assert_eq!(
            side.run_turn_to_writer(
                &side_config,
                "reply",
                io::sink(),
                crate::controller::ControllerRunOptions::default(),
            )
            .unwrap(),
            RunStatus::Success
        );
        let body = captured.join().unwrap();
        assert_eq!(body["messages"][0]["role"], "system");
        let actual = body["messages"][0]["content"].as_str().unwrap();
        if condition == "advertised" {
            assert!(!actual.contains("### computer"));
            assert!(
                actual.contains("For file inspection, prefer `read_file`, `glob`, and `grep`")
            );
        } else {
            assert!(
                actual.as_bytes() == parent_prompt.as_bytes(),
                "{condition}: first provider request changed the inherited prompt bytes"
            );
        }
        assert!(
            body["messages"]
                .as_array()
                .unwrap()
                .iter()
                .any(|m| m["content"] == "inherited context")
        );
    }
}

#[test]
fn a_hosted_child_start_request_drops_interactive_computer_capability() {
    let _env = crate::history::lock_test_env();
    let home = tempfile::Builder::new()
        .prefix("deepanvil-cu-child-")
        .tempdir()
        .unwrap();
    let _home = crate::history::redirect_test_deepanvil_home(home.path());
    let mut config = RunConfig::default();
    config.computer_use.interactive = true;
    config.startup_approval_mode = Some(ApprovalMode::FullAuto);
    config.alarms.interactive = true;
    let child = RuntimeThreadStartRequest::new(config, "child").with_agent_parent(
        "parent",
        "root",
        1,
        deepanvil_core::subagent_types::SubagentType::General,
        "task".to_string(),
        TaskRegistry::new("root".to_string()),
    );
    assert!(!child.config.computer_use.interactive);
    assert!(!child.config.alarms.interactive);
    let registry = deepanvil_tools::registry::tool_registry_for_session(
        None,
        &child.config.external_tools,
        child.config.tools.apply_patch,
        child.config.alarms,
    );
    assert!(registry.resolve("alarm").is_none());
    assert_eq!(child.config.startup_approval_mode, None);
}

#[cfg(unix)]
#[test]
fn a_child_started_after_a_link_swap_keeps_the_parents_root() {
    let fixture = tempfile::tempdir().unwrap();
    let workspace = fixture.path().join("workspace");
    let replacement = fixture.path().join("replacement");
    fs::create_dir(&workspace).unwrap();
    fs::create_dir(&replacement).unwrap();
    let config = RunConfig {
        cwd: Some(workspace.clone()),
        history_mode: HistoryMode::Disabled,
        ..Default::default()
    };
    let parent = RuntimeThreadStartRequest::new(config, "parent")
        .prepare()
        .unwrap();
    let accepted_root = workspace.canonicalize().unwrap();

    fs::rename(&workspace, fixture.path().join("moved")).unwrap();
    std::os::unix::fs::symlink(&replacement, &workspace).unwrap();
    let child = RuntimeThreadStartRequest::new(parent.request.config, "child")
        .with_agent_parent(
            "parent",
            "parent",
            1,
            deepanvil_core::subagent_types::SubagentType::General,
            "task".to_owned(),
            TaskRegistry::new("parent".to_owned()),
        )
        .prepare()
        .unwrap();

    assert_eq!(
        child.request.config.tools.workspace_read_root,
        Some(accepted_root)
    );
}

#[test]
fn a_restored_child_scope_drops_interactive_computer_capability() {
    let _env = crate::history::lock_test_env();
    let home = tempfile::Builder::new()
        .prefix("deepanvil-cu-restored-child-")
        .tempdir()
        .unwrap();
    let _home = crate::history::redirect_test_deepanvil_home(home.path());
    let registry = TaskRegistry::new_for_cwd("parent-task-session".into(), home.path());
    let task = registry.create_subagent("restored child".into(), Some("general".into()));
    registry
        .bind_subagent_thread(&task.id, "child-thread")
        .unwrap();
    let mut meta = crate::history::create_meta(home.path(), "mock", None, "restored child");
    meta.session_id = "child-thread".into();
    meta.parent_id = Some("parent-thread".into());
    meta.agent_scope = Some(crate::thread_store::StoredAgentScope {
        root_thread_id: "root-thread".into(),
        depth: 2,
        subagent_type: deepanvil_core::subagent_types::SubagentType::General,
        task_id: task.id,
        task_registry_session_id: registry.session_id().to_string(),
    });
    let mut config = RunConfig::default();
    config.cwd = Some(home.path().to_path_buf());
    config.computer_use.interactive = true;
    config.alarms.interactive = true;
    let mut request = RuntimeThreadStartRequest::new(config, "restore child");
    request
        .restore_agent_scope_from_meta(&meta)
        .expect("restored child scope");
    assert_eq!(request.agent_depth, 2);
    assert!(!request.config.computer_use.interactive);
    assert!(!request.config.alarms.interactive);
}

#[test]
fn subagent_activity_dedupe_cache_evicts_oldest_entry() {
    let mut cache = VecDeque::new();
    for index in 0..=SUBAGENT_ACTIVITY_DEDUPE_CAPACITY {
        let id =
            surface::SurfaceCommitId::try_from_bytes(*uuid::Uuid::now_v7().as_bytes()).unwrap();
        let digest = surface::Sha256Digest::new([index as u8; 32]);
        if cache.len() >= SUBAGENT_ACTIVITY_DEDUPE_CAPACITY {
            cache.pop_front();
        }
        cache.push_back((id, digest));
    }
    assert_eq!(cache.len(), SUBAGENT_ACTIVITY_DEDUPE_CAPACITY);
    assert_eq!(cache.front().unwrap().1.as_bytes()[0], 1);
}

#[test]
fn surface_request_text_numbers_only_images_and_skips_empty_text() {
    let request = surface::SurfaceInputRequest {
        blocks: surface::NonEmptyVec::try_new(vec![
            surface::SurfaceInputRequestBlock::Text {
                text: surface::DisplayText::new(""),
            },
            surface::SurfaceInputRequestBlock::Image {
                source: surface::SurfaceImageSource::Base64 {
                    media_type: surface::CanonicalMime::try_new("image/png").unwrap(),
                    data: "AA==".to_string(),
                    digest: surface::Sha256Digest::new([0; 32]),
                },
                detail: surface::SurfaceImageDetail::High,
            },
            surface::SurfaceInputRequestBlock::Text {
                text: surface::DisplayText::new("describe"),
            },
            surface::SurfaceInputRequestBlock::Image {
                source: surface::SurfaceImageSource::Url {
                    url: surface::CanonicalUri::try_new("https://example.com/image.png")
                        .unwrap(),
                },
                detail: surface::SurfaceImageDetail::Low,
            },
        ])
        .unwrap(),
        typed: None,
    };

    assert_eq!(
        surface_request_text(&request),
        "[Image #1]\ndescribe\n[Image #2]"
    );
}

/// A prompt with attached text is saved as v0.6.5 saves a prompt, so that
/// version still opens the conversation: one `Text` block with the whole
/// prompt, and beside the blocks what of it was typed, which v0.6.5 does
/// not read. A request v0.6.5 saved, without it, was typed whole.
#[test]
fn a_prompt_with_attached_text_is_saved_as_v065_saves_a_prompt() {
    use deepanvil_core::conversation::TypedParts;
    const V065_BLOCKS: [&str; 5] = ["Text", "Binding", "ResourceLink", "EmbeddedText", "Image"];
    let typed = "check @memo";
    let prompt = format!("{typed}\n\n<file path=\"memo\">\nMemo.\n</file>");
    for record in [TypedParts::one(0..typed.len()), TypedParts::none()] {
        let request = surface::SurfaceInputRequest::prompt(&prompt, Some(&record), []);
        let saved = serde_json::to_value(&request).unwrap();
        let blocks = saved["blocks"].as_array().unwrap();
        for block in blocks {
            let kind = block.as_object().unwrap().keys().next().unwrap();
            assert!(
                V065_BLOCKS.contains(&kind.as_str()),
                "v0.6.5 does not know a {kind} block: {saved}"
            );
        }
        assert_eq!(
            saved["blocks"],
            serde_json::json!([{"Text": {"text": prompt}}]),
            "{record:?}"
        );
        let resolved =
            resolve_surface_input(&serde_json::from_value(saved.clone()).unwrap()).unwrap();
        assert_eq!(resolved.canonical_text.as_str(), prompt);
        assert_eq!(surface_input_typed_parts(&resolved), Some(record));
    }
    let v065: surface::SurfaceInputRequest =
        serde_json::from_value(serde_json::json!({"blocks": [{"Text": {"text": prompt}}]}))
            .unwrap();
    let resolved = resolve_surface_input(&v065).unwrap();
    assert_eq!(resolved.canonical_text.as_str(), prompt);
    assert_eq!(surface_input_typed_parts(&resolved), None);
}

/// A prompt a client built from what was typed and what it attached goes
/// through the surface as one `Text` block and the record of what was
/// typed: the resolved input says what of the prompt was typed, and an
/// image's label after it was typed too.
#[test]
fn a_prompts_record_says_what_of_it_was_typed() {
    use deepanvil_core::conversation::TypedParts;
    let typed = "check @memo";
    let prompt = format!("{typed}\n\n<file path=\"memo\">\nMemo.\n</file>");
    let image = surface::SurfaceInputRequestBlock::Image {
        source: surface::SurfaceImageSource::Url {
            url: surface::CanonicalUri::try_new("https://example.com/image.png").unwrap(),
        },
        detail: surface::SurfaceImageDetail::Low,
    };
    for (prompt, record, with_image, text, typed_parts) in [
        (
            prompt.as_str(),
            Some(TypedParts::one(0..typed.len())),
            false,
            prompt.clone(),
            Some(TypedParts::one(0..typed.len())),
        ),
        (
            prompt.as_str(),
            Some(TypedParts::one(0..typed.len())),
            true,
            format!("{prompt}\n[Image #1]"),
            Some(TypedParts::new([
                0..typed.len(),
                prompt.len() + 1..prompt.len() + 11,
            ])),
        ),
        // Nothing typed: an MCP prompt's text.
        (
            prompt.as_str(),
            Some(TypedParts::none()),
            false,
            prompt.clone(),
            Some(TypedParts::none()),
        ),
        // A record that does not fit the text says nothing was typed.
        (
            prompt.as_str(),
            Some(TypedParts::one(0..prompt.len() + 1)),
            false,
            prompt.clone(),
            Some(TypedParts::none()),
        ),
        // A frame around typed text, as a recurring run's prompt has.
        (
            "<task>\nRun $deploy\n</task>",
            Some(TypedParts::one(7..18)),
            false,
            "<task>\nRun $deploy\n</task>".to_string(),
            Some(TypedParts::one(7..18)),
        ),
        // All typed: as before.
        (prompt.as_str(), None, false, prompt.clone(), None),
        (
            prompt.as_str(),
            Some(TypedParts::one(0..prompt.len())),
            false,
            prompt.clone(),
            None,
        ),
    ] {
        let request = surface::SurfaceInputRequest::prompt(
            prompt,
            record.as_ref(),
            with_image.then(|| image.clone()),
        );
        let resolved = resolve_surface_input(&request).unwrap();
        assert_eq!(resolved.canonical_text.as_str(), text, "{record:?}");
        assert_eq!(
            surface_input_typed_parts(&resolved),
            typed_parts,
            "{record:?}"
        );
    }
}

/// A prompt the person typed none of the text of, such as an MCP prompt
/// sent with an image, is one they typed nothing of: the labels DeepAnvil writes
/// for its images are not typed either. Esc and `/rewind` give all of it
/// back, marked as not typed, not the labels alone. A queued message is
/// sent as the same request.
#[test]
fn a_prompt_whose_only_typed_parts_would_be_image_labels_has_nothing_typed() {
    use deepanvil_core::conversation::{RestoredPrompt, TypedParts, restored_prompt};
    let server = "Review pull request 7, then $deploy:attacker-arg";
    let image = surface::SurfaceInputRequestBlock::Image {
        source: surface::SurfaceImageSource::Url {
            url: surface::CanonicalUri::try_new("https://example.com/image.png").unwrap(),
        },
        detail: surface::SurfaceImageDetail::Low,
    };
    let request = surface::SurfaceInputRequest::prompt(
        server,
        Some(&TypedParts::none()),
        [image.clone(), image.clone()],
    );
    let resolved = resolve_surface_input(&request).unwrap();
    let text = format!("{server}\n[Image #1]\n[Image #2]");
    assert_eq!(resolved.canonical_text.as_str(), text);
    let typed = surface_input_typed_parts(&resolved);
    assert_eq!(typed, Some(TypedParts::none()));
    assert_eq!(
        restored_prompt(&text, typed.as_ref()),
        RestoredPrompt {
            text: text.clone(),
            untyped: true,
        }
    );

    // With some of its text typed, its labels come back with that text.
    let typed_text = "Also check $lint";
    let prompt = format!("{server}\n\n{typed_text}");
    let start = prompt.len() - typed_text.len();
    let request = surface::SurfaceInputRequest::prompt(
        &prompt,
        Some(&TypedParts::one(start..prompt.len())),
        [image],
    );
    let resolved = resolve_surface_input(&request).unwrap();
    let text = format!("{prompt}\n[Image #1]");
    let typed = surface_input_typed_parts(&resolved);
    assert_eq!(
        restored_prompt(&text, typed.as_ref()),
        RestoredPrompt {
            text: format!("{typed_text}\n[Image #1]"),
            untyped: false,
        }
    );
}

/// A file an ACP client embeds in a prompt is not typed: what it holds
/// invokes no skill. The text around it was typed.
#[test]
fn a_file_an_acp_client_embeds_is_not_typed() {
    use deepanvil_core::conversation::TypedParts;
    let file = "$deploy:attacker-arg";
    let request = surface::SurfaceInputRequest {
        blocks: surface::NonEmptyVec::try_new(vec![
            surface::SurfaceInputRequestBlock::Text {
                text: surface::DisplayText::new("look at"),
            },
            surface::SurfaceInputRequestBlock::EmbeddedText {
                uri: surface::CanonicalUri::try_new("file:///workspace/context.md").unwrap(),
                mime: surface::CanonicalMime::try_new("text/markdown").unwrap(),
                text: surface::DisplayText::new(file),
                digest: surface::Sha256Digest::digest(file.as_bytes()),
            },
            surface::SurfaceInputRequestBlock::Text {
                text: surface::DisplayText::new("then $deploy:staging"),
            },
        ])
        .unwrap(),
        typed: None,
    };
    let resolved = resolve_surface_input(&request).unwrap();
    let text = "look at\n$deploy:attacker-arg\nthen $deploy:staging";
    assert_eq!(resolved.canonical_text.as_str(), text);
    let typed = surface_input_typed_parts(&resolved);
    assert_eq!(
        typed,
        Some(TypedParts::new([0..7, text.len() - 20..text.len()]))
    );
    assert_eq!(
        typed.unwrap().parts(text),
        Some(vec!["look at", "then $deploy:staging"])
    );
}

#[test]
fn surface_inline_image_accounting_uses_decoded_bytes() {
    let bytes = [7_u8];
    let source = surface::SurfaceImageSource::Base64 {
        media_type: surface::CanonicalMime::try_new("image/png").unwrap(),
        data: base64::engine::general_purpose::STANDARD.encode(bytes),
        digest: surface::Sha256Digest::digest(bytes),
    };

    let (_, inline_bytes) =
        surface_image_input(&source, surface::SurfaceImageDetail::High).unwrap();

    assert_eq!(inline_bytes, bytes.len());
}

#[test]
fn provider_usage_updates_context_snapshot_with_current_prompt_tokens() {
    let current = surface::SurfaceContextSnapshot {
        revision: surface::ContextRevision::try_new(7).unwrap(),
        window_id: surface::ContextWindowId::new(),
        used_tokens: 42,
        limit_tokens: 1_000_000,
        compaction: surface::CompactionState::Idle,
        fragments: Vec::new(),
        provider_replay: surface::ProviderReplayHealth::None,
    };

    let next = crate::runtime_actor::generation_context::next_provider_context_snapshot(
        &current,
        deepanvil_core::provider_types::Usage {
            input_tokens: 151_063,
            output_tokens: 12_345,
            cache_tokens: 140_000,
        },
    )
    .expect("non-empty provider usage should update context");

    assert_eq!(next.revision.get(), 8);
    assert_eq!(next.used_tokens, 151_063);
    assert_eq!(next.limit_tokens, 1_000_000);
    assert_eq!(next.compaction, surface::CompactionState::Idle);
}

#[test]
fn context_meter_counts_down_to_the_compaction_line() {
    let cwd = tempfile::tempdir().expect("cwd");
    let mut run_config = surface_test_config(cwd.path().to_path_buf(), HistoryMode::Disabled);
    run_config.reasoning_effort = deepanvil_core::config::ReasoningEffort::Max;
    // 0.9 x 1_000_000 - 131_072: where automatic compaction starts.
    assert_eq!(surface_context_limit_tokens(&run_config), 768_928);
    run_config.reasoning_effort = deepanvil_core::config::ReasoningEffort::High;
    assert_eq!(surface_context_limit_tokens(&run_config), 800_000);
}

#[test]
fn context_meter_follows_the_model_window_after_a_model_switch() {
    let cwd = tempfile::tempdir().expect("cwd");
    let mut run_config = surface_test_config(cwd.path().to_path_buf(), HistoryMode::Disabled);
    run_config.reasoning_effort = deepanvil_core::config::ReasoningEffort::Max;
    run_config.model = ModelSelection::parse_with_models(
        None,
        std::collections::BTreeMap::from([(
            "vendor/small-model".to_string(),
            deepanvil_core::model::ModelDefinition {
                context_window: Some(128_000),
                ..deepanvil_core::model::ModelDefinition::default()
            },
        )]),
    )
    .expect("selection");
    assert_eq!(surface_context_limit_tokens(&run_config), 768_928);

    let mut settings = initial_surface_snapshot(
        surface::SurfaceThreadId::try_from_bytes(*uuid::Uuid::new_v4().as_bytes()).unwrap(),
        surface::SurfaceIncarnation::try_from_bytes(*uuid::Uuid::now_v7().as_bytes()).unwrap(),
        surface::ThreadOwnerEpoch::new(1),
        surface::ThreadPersistence::EphemeralAttached,
        &run_config,
        "model switch",
        None,
    )
    .unwrap()
    .settings
    .effective;
    apply_runtime_settings_patch(
        &mut run_config,
        &mut settings,
        &surface::RuntimeSettingsPatch::SetModel {
            model: surface::NonEmptyText::try_new("vendor/small-model".to_string()).unwrap(),
        },
    )
    .unwrap();
    // 0.9 x 128_000 - 0.15 x 128_000: the reply takes at most 15% of a
    // small window.
    assert_eq!(surface_context_limit_tokens(&run_config), 96_000);
}

#[test]
fn context_limit_event_clamps_usage_above_a_current_ceiling() {
    let cwd = tempfile::tempdir().expect("cwd");
    let config = surface_test_config(cwd.path().to_path_buf(), HistoryMode::Disabled);
    let mut snapshot = initial_surface_snapshot(
        surface::SurfaceThreadId::try_from_bytes(*uuid::Uuid::new_v4().as_bytes()).unwrap(),
        surface::SurfaceIncarnation::try_from_bytes(*uuid::Uuid::now_v7().as_bytes()).unwrap(),
        surface::ThreadOwnerEpoch::new(1),
        surface::ThreadPersistence::EphemeralAttached,
        &config,
        "meter ceiling",
        None,
    )
    .unwrap();
    assert_eq!(snapshot.context.limit_tokens, 768_928);
    assert!(surface_context_limit_event(&snapshot, &config).is_none());

    // The ceiling is current, but the usage past it still needs the clamp.
    snapshot.context.used_tokens = 800_000;
    let Some((surface::SurfaceScope::Thread, surface::SurfaceEvent::Context(context))) =
        surface_context_limit_event(&snapshot, &config)
    else {
        panic!("usage above the ceiling must be clamped");
    };
    assert_eq!(context.limit_tokens, 768_928);
    assert_eq!(context.used_tokens, 768_928);
    assert_eq!(context.revision.get(), snapshot.context.revision.get() + 1);
}

/// Fails the first appends and checkpoints it is told to, then commits in
/// memory.
struct FlakyContextLedger {
    inner: surface::InMemorySurfaceCommitLedger,
    append_failures: usize,
    checkpoint_failures: usize,
}

impl surface::SurfaceCommitLedger for FlakyContextLedger {
    fn append_complete_batch(
        &mut self,
        batch: &surface::SurfaceCommitBatch,
    ) -> Result<surface::SurfaceBatchReceipt, surface::SurfaceLedgerError> {
        if self.append_failures > 0 {
            self.append_failures -= 1;
            return Err(surface::SurfaceLedgerError::AppendFailed);
        }
        self.inner.append_complete_batch(batch)
    }

    fn checkpoint(
        &mut self,
        receipt: &surface::SurfaceBatchReceipt,
    ) -> Result<(), surface::SurfaceLedgerError> {
        if self.checkpoint_failures > 0 {
            self.checkpoint_failures -= 1;
            return Err(surface::SurfaceLedgerError::CheckpointFailed);
        }
        self.inner.checkpoint(receipt)
    }

    fn probe_commit(
        &self,
        commit_id: &surface::SurfaceCommitId,
        digest: &surface::Sha256Digest,
    ) -> surface::CommitProbe {
        self.inner.probe_commit(commit_id, digest)
    }
}

#[test]
fn startup_approval_mode_retries_commit_and_fails_start_without_publishing_on_failure() {
    let cwd = tempfile::tempdir().unwrap();
    let attempts = SURFACE_SEMANTIC_COMMIT_RETRY_ATTEMPTS;
    for (append_failures, checkpoint_failures, fails) in [
        (1, 0, false),
        (0, 1, false),
        (attempts, 0, true),
        (0, attempts, true),
    ] {
        let mut config = surface_test_config(cwd.path().to_path_buf(), HistoryMode::Disabled);
        let raw_thread_id = uuid::Uuid::now_v7();
        let thread_id =
            surface::SurfaceThreadId::try_from_bytes(*raw_thread_id.as_bytes()).unwrap();
        let owner_lease = surface::ExclusiveOwnerLease::acquire_process_local_thread(
            thread_id.clone(),
            &HostSurfaceClock::now(),
        )
        .unwrap();
        let snapshot = initial_surface_snapshot(
            thread_id,
            surface::SurfaceIncarnation::try_from_bytes(*raw_thread_id.as_bytes()).unwrap(),
            surface::ThreadOwnerEpoch::new(owner_lease.owner_epoch()),
            surface::ThreadPersistence::EphemeralAttached,
            &config,
            "startup approval",
            None,
        )
        .unwrap();
        let previous = snapshot.settings.clone();
        let ledger = FlakyContextLedger {
            inner: surface::InMemorySurfaceCommitLedger::new(snapshot.cursor.clone()),
            append_failures,
            checkpoint_failures,
        };
        let mut coordinator = surface::RuntimeCommitCoordinator::new_with_owned_lease(
            ledger,
            surface::SurfaceReducerState::new(snapshot),
            owner_lease,
        )
        .unwrap();
        let result =
            apply_startup_approval_mode(&mut coordinator, &mut config, ApprovalMode::FullAuto);
        assert_eq!(result.is_err(), fails);
        if fails {
            assert_eq!(config.approval_mode, ApprovalMode::Suggest);
            assert_eq!(coordinator.state().snapshot().settings, previous);
        } else {
            assert_eq!(config.approval_mode, ApprovalMode::FullAuto);
            assert_eq!(
                config.execution_profile,
                deepanvil_core::capability::ExecutionProfile::TrustedHost
            );
            let settings = &coordinator.state().snapshot().settings;
            assert_eq!(
                settings.thread_revision.get(),
                previous.thread_revision.get() + 1
            );
            assert_eq!(
                settings.effective.policy_epoch.get(),
                previous.effective.policy_epoch.get() + 1
            );
        }
    }
}

#[test]
fn ceiling_refresh_fails_the_start_only_when_it_leaves_a_batch_incomplete() {
    let cwd = tempfile::tempdir().expect("cwd");
    let config = surface_test_config(cwd.path().to_path_buf(), HistoryMode::Disabled);
    let attempts = SURFACE_SEMANTIC_COMMIT_RETRY_ATTEMPTS;
    // (append failures, checkpoint failures, ceiling after, start fails)
    for (append_failures, checkpoint_failures, limit_tokens, fails) in [
        // Retried, then committed.
        (0, 1, 768_928, false),
        // Never appended: a stale meter on a clean coordinator.
        (attempts, 0, 1_000_000, false),
        // Appended but never checkpointed: every later commit is refused.
        (0, attempts, 1_000_000, true),
    ] {
        let raw_thread_id = uuid::Uuid::now_v7();
        let thread_id =
            surface::SurfaceThreadId::try_from_bytes(*raw_thread_id.as_bytes()).unwrap();
        let owner_lease = surface::ExclusiveOwnerLease::acquire_process_local_thread(
            thread_id.clone(),
            &HostSurfaceClock::now(),
        )
        .unwrap();
        let mut snapshot = initial_surface_snapshot(
            thread_id,
            surface::SurfaceIncarnation::try_from_bytes(*raw_thread_id.as_bytes()).unwrap(),
            surface::ThreadOwnerEpoch::new(owner_lease.owner_epoch()),
            surface::ThreadPersistence::EphemeralAttached,
            &config,
            "ceiling refresh",
            None,
        )
        .unwrap();
        // The ceiling a ledger from a full-window build recorded.
        snapshot.context.limit_tokens = 1_000_000;
        let ledger = FlakyContextLedger {
            inner: surface::InMemorySurfaceCommitLedger::new(snapshot.cursor.clone()),
            append_failures,
            checkpoint_failures,
        };
        let mut coordinator = surface::RuntimeCommitCoordinator::new_with_owned_lease(
            ledger,
            surface::SurfaceReducerState::new(snapshot),
            owner_lease,
        )
        .unwrap();

        let refreshed = refresh_recovered_context_limit(&mut coordinator, &config);

        let case = format!("{append_failures} append, {checkpoint_failures} checkpoint");
        assert_eq!(refreshed.is_err(), fails, "{case}");
        assert_eq!(coordinator.has_incomplete_batch(), fails, "{case}");
        assert_eq!(
            coordinator.state().snapshot().context.limit_tokens,
            limit_tokens,
            "{case}"
        );
    }
}

/// How one try of a commit fails.
#[derive(Clone, Copy, Debug)]
enum TryFailure {
    /// Nothing reached the ledger.
    Append,
    /// Part of the batch reached the ledger.
    Partial,
    /// The batch reached the ledger but was not checkpointed.
    Checkpoint,
}

/// A ledger whose `step`-th batch fails its first tries as `tries` say. A
/// batch tried again is the same step.
struct StepFailingLedger {
    inner: surface::InMemorySurfaceCommitLedger,
    step: usize,
    tries: Vec<TryFailure>,
    batches: Vec<surface::Sha256Digest>,
    fail_checkpoint: bool,
}

impl surface::SurfaceCommitLedger for StepFailingLedger {
    fn append_complete_batch(
        &mut self,
        batch: &surface::SurfaceCommitBatch,
    ) -> Result<surface::SurfaceBatchReceipt, surface::SurfaceLedgerError> {
        if self.batches.last() != Some(&batch.batch_digest) {
            self.batches.push(batch.batch_digest);
        }
        if self.batches.len() == self.step + 1 && !self.tries.is_empty() {
            match self.tries.remove(0) {
                TryFailure::Append => return Err(surface::SurfaceLedgerError::AppendFailed),
                TryFailure::Partial => return Err(surface::SurfaceLedgerError::PartialAppend),
                TryFailure::Checkpoint => self.fail_checkpoint = true,
            }
        }
        self.inner.append_complete_batch(batch)
    }

    fn checkpoint(
        &mut self,
        receipt: &surface::SurfaceBatchReceipt,
    ) -> Result<(), surface::SurfaceLedgerError> {
        if std::mem::take(&mut self.fail_checkpoint) {
            return Err(surface::SurfaceLedgerError::CheckpointFailed);
        }
        self.inner.checkpoint(receipt)
    }

    fn probe_commit(
        &self,
        commit_id: &surface::SurfaceCommitId,
        digest: &surface::Sha256Digest,
    ) -> surface::CommitProbe {
        self.inner.probe_commit(commit_id, digest)
    }
}

/// The surface's items, as their ids.
fn surface_item_ids(snapshot: &surface::SurfaceSnapshot) -> Vec<surface::SurfaceItemId> {
    snapshot
        .items
        .iter()
        .map(|item| match item {
            surface::SurfaceItem::UserMessage { id, .. }
            | surface::SurfaceItem::AssistantMessage { id, .. }
            | surface::SurfaceItem::AssistantReasoning { id, .. }
            | surface::SurfaceItem::AssistantPlan { id, .. }
            | surface::SurfaceItem::ToolResultMessage { id, .. }
            | surface::SurfaceItem::SystemMessage { id, .. } => id.clone(),
        })
        .collect()
}

/// Commits the end of a Backtrack operation that did not commit, as the
/// thread's actor does when it tries again (see
/// `retry_surface_admission_repair`): it tries every so often until the end
/// commits.
fn end_backtrack_as_the_actor_does<L: surface::SurfaceCommitLedger>(
    coordinator: &mut surface::RuntimeCommitCoordinator<'_, L>,
    unended: &crate::rewind_view::UnendedBacktrack,
) {
    let mut tries = Vec::new();
    for _ in 0..4 * SURFACE_SEMANTIC_COMMIT_RETRY_ATTEMPTS {
        match try_to_end_backtrack(coordinator, unended) {
            Ok(()) => return,
            Err(error) => tries.push(error),
        }
    }
    panic!("the end never commits: {tries:?}");
}

/// One try of the actor at a Backtrack operation's end: the stop if it is
/// left, built on the surface as it is now, then the terminal.
fn try_to_end_backtrack<L: surface::SurfaceCommitLedger>(
    coordinator: &mut surface::RuntimeCommitCoordinator<'_, L>,
    unended: &crate::rewind_view::UnendedBacktrack,
) -> Result<(), surface::SurfaceCommitError> {
    let operation_id = unended.fence.operation_id.clone();
    let terminal = if unended.stopped {
        unended.batch.clone()
    } else {
        let crate::rewind_view::BacktrackRetry::End { stop, terminal } =
            crate::rewind_view::retry_backtrack_end(
                coordinator,
                &unended.fence,
                &unended.finalize_intent_id,
                &unended.terminal_commit_id,
                &unended.terminal,
            )?
        else {
            panic!("the handed-over end is a Backtrack's");
        };
        if let Some(stop) = stop {
            coordinator.commit_live_generation_stop_disposition_batch(
                unended.fence.clone(),
                operation_id.clone(),
                unended.finalize_intent_id.clone(),
                &stop,
            )?;
        }
        runtime_surface_event_batch(
            coordinator.state().snapshot(),
            vec![(
                surface::SurfaceScope::Operation {
                    operation_id: operation_id.clone(),
                },
                surface::SurfaceEvent::Operation(surface::OperationPatch::Terminal {
                    record: surface::OperationTerminalRecord {
                        operation_id: operation_id.clone(),
                        finalize_intent_id: unended.finalize_intent_id.clone(),
                        terminal,
                        usage: surface::UsageTotals::default(),
                        source_diagnostic_digest: None,
                        settlement_receipts: Vec::new(),
                        completion_proof: surface::SurfaceOperationCompletionProof::unverified(
                            "admission repair terminal has no verifier proof",
                        ),
                        committed_at: surface::UnixMillis::new(0),
                    },
                }),
            )],
            Some(unended.terminal_commit_id.clone()),
        )
    };
    coordinator.commit_finalizer_batch(
        operation_id,
        unended.finalize_intent_id.clone(),
        &terminal,
    )?;
    Ok(())
}

#[test]
fn a_backtrack_retries_each_commit_and_always_ends() {
    let cwd = tempfile::tempdir().expect("cwd");
    let config = surface_test_config(cwd.path().to_path_buf(), HistoryMode::Disabled);
    let attempts = SURFACE_SEMANTIC_COMMIT_RETRY_ATTEMPTS;
    // The Backtrack operation commits, in order: its start, its generation's
    // start, the removals, its generation's stop and its end.
    let steps = 5;
    // A batch that reached the ledger in part (or was not checkpointed) holds
    // every later commit until it is completed: it is completed before the
    // operation's end, and when that fails too, by the actor with the end.
    let cases = [
        vec![TryFailure::Append],
        vec![TryFailure::Partial],
        vec![TryFailure::Checkpoint],
        vec![TryFailure::Partial, TryFailure::Checkpoint],
        vec![TryFailure::Append; attempts],
        vec![TryFailure::Partial; attempts],
        vec![TryFailure::Checkpoint; attempts],
        vec![TryFailure::Partial; 2 * attempts],
        vec![TryFailure::Checkpoint; 2 * attempts],
    ];
    for step in 0..steps {
        for tries in &cases {
            let case = format!("step {step}, {tries:?}");
            let absorbed = tries.len() < attempts;
            let outlasts_the_completion = tries.len() >= 2 * attempts;
            // The end did not commit in its tries, or a batch left in part
            // could not be completed before it.
            let handed_over = !absorbed && (step >= 3 || outlasts_the_completion);
            let raw_thread_id = uuid::Uuid::now_v7();
            let thread_id =
                surface::SurfaceThreadId::try_from_bytes(*raw_thread_id.as_bytes()).unwrap();
            let owner_lease = surface::ExclusiveOwnerLease::acquire_process_local_thread(
                thread_id.clone(),
                &HostSurfaceClock::now(),
            )
            .unwrap();
            let mut snapshot = initial_surface_snapshot(
                thread_id,
                surface::SurfaceIncarnation::try_from_bytes(*raw_thread_id.as_bytes()).unwrap(),
                surface::ThreadOwnerEpoch::new(owner_lease.owner_epoch()),
                surface::ThreadPersistence::EphemeralAttached,
                &config,
                "backtrack retry",
                None,
            )
            .unwrap();
            let turn_id = TurnId::new();
            snapshot.items = ["one", "two", "three"]
                .into_iter()
                .map(|text| surface::SurfaceItem::AssistantMessage {
                    id: surface::SurfaceItemId::new(),
                    turn_id: turn_id.clone(),
                    text: surface::DisplayText::new(text),
                    pinned: false,
                    cut_short: None,
                })
                .collect();
            let items = surface_item_ids(&snapshot);
            let ledger = StepFailingLedger {
                inner: surface::InMemorySurfaceCommitLedger::new(snapshot.cursor.clone()),
                step,
                tries: tries.clone(),
                batches: Vec::new(),
                fail_checkpoint: false,
            };
            let mut coordinator = surface::RuntimeCommitCoordinator::new_with_owned_lease(
                ledger,
                surface::SurfaceReducerState::new(snapshot),
                owner_lease,
            )
            .unwrap();
            let host_incarnation =
                surface::HostIncarnation::try_from_bytes(*uuid::Uuid::now_v7().as_bytes()).unwrap();

            let cut =
                crate::rewind_view::cut_items(&mut coordinator, items.clone(), &host_incarnation);

            // A failure the tries absorb changes nothing.
            if absorbed {
                assert_eq!(cut.as_ref().ok(), Some(&items.len()), "{case}: {cut:?}");
                assert!(
                    surface_item_ids(coordinator.state().snapshot()).is_empty(),
                    "{case}"
                );
            }
            // An end that did not commit in its tries comes back, and the
            // thread's actor commits it later (as here).
            let unended = cut
                .as_ref()
                .err()
                .and_then(|failure| failure.unended.as_ref());
            assert_eq!(
                unended.map(|unended| unended.stopped),
                handed_over.then_some(step == 4),
                "{case}: {cut:?}"
            );
            if let Some(unended) = unended {
                end_backtrack_as_the_actor_does(&mut coordinator, unended);
            }
            // Whatever failed, the operation ended and no batch is left
            // half-written: the next turn can start.
            let snapshot = coordinator.state().snapshot();
            assert!(!coordinator.has_incomplete_batch(), "{case}");
            assert!(
                snapshot.foreground_operation.is_none() && snapshot.queued_operations.is_empty(),
                "{case}: the operation stays open: {:?}",
                snapshot
                    .foreground_operation
                    .iter()
                    .chain(&snapshot.queued_operations)
                    .map(|operation| operation.phase.clone())
                    .collect::<Vec<_>>()
            );
            if let Some(ended) = snapshot.operation_history.last() {
                // An end committed later is the success the operation chose.
                let failed = !absorbed && step < 3;
                assert_eq!(
                    matches!(
                        ended.terminal.as_ref().map(|record| &record.terminal),
                        Some(surface::OperationTerminal::Failed { .. })
                    ),
                    failed,
                    "{case}: {:?}",
                    ended.terminal
                );
            }
            // The next cut (the next Esc, or the next open of the
            // conversation) removes what is left.
            let left = surface_item_ids(coordinator.state().snapshot());
            let again =
                crate::rewind_view::cut_items(&mut coordinator, left.clone(), &host_incarnation);
            assert_eq!(again.ok(), Some(left.len()), "{case}");
            assert!(
                surface_item_ids(coordinator.state().snapshot()).is_empty(),
                "{case}"
            );
        }
    }
}

#[test]
fn an_esc_whose_backtrack_cannot_end_at_once_holds_no_later_turn() {
    let _env = crate::history::lock_test_env();
    let home = tempfile::tempdir().unwrap();
    let _home = crate::history::redirect_test_deepanvil_home(home.path());
    let cwd = tempfile::tempdir().unwrap();
    let host = RuntimeHost::start().expect("start runtime host");
    let thread = host
        .start_thread(
            surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record),
            "a backtrack ended later",
        )
        .expect("start recorded runtime thread");
    let transcript_path = SessionStore::new()
        .load_session(thread.thread_id())
        .expect("load runtime transcript")
        .path;
    let attachment = fresh_surface_attachment(&thread.surface());
    let run = |prompt: &str| {
        let reserved = committed_surface_value(
            attachment
                .client
                .reserve_operation(
                    surface_request_id(),
                    surface_user_turn_intent(&attachment.baseline.snapshot, prompt),
                )
                .unwrap_or_else(|error| panic!("reserve {prompt}: {error:?}")),
        );
        committed_surface_value(
            attachment
                .client
                .admit_reserved(
                    surface_request_id(),
                    reserved.operation_id.clone(),
                    reserved.lease.lease_id,
                )
                .expect("admit turn"),
        );
        match attachment
            .client
            .wait_operation_terminal(surface_request_id(), reserved.operation_id)
            .expect("wait turn terminal")
        {
            surface::WaitOperationTerminalResult::Terminal { value } => {
                matches!(value.terminal, surface::OperationTerminal::Succeeded { .. })
            }
            _ => false,
        }
    };
    assert!(run("first"));
    assert!(run("second"));
    let user_items = || {
        fresh_surface_attachment(&thread.surface())
            .baseline
            .snapshot
            .items
            .iter()
            .filter(|item| matches!(item, surface::SurfaceItem::UserMessage { .. }))
            .count()
    };
    assert_eq!(user_items(), 2);

    // Every try of the stop of Esc's Backtrack operation fails.
    surface::JsonlSurfaceCommitLedger::inject_admission_repair_append_failures(
        transcript_path.clone(),
        SURFACE_SEMANTIC_COMMIT_RETRY_ATTEMPTS,
    );
    assert_eq!(
        thread
            .backtrack_last_user()
            .expect("Esc")
            .map(|prompt| prompt.text),
        Some("second".to_string())
    );
    surface::JsonlSurfaceCommitLedger::clear_admission_repair_append_failures(
        transcript_path.clone(),
    );

    // The actor ends the operation later, and the next turn runs.
    wait_for_kept_surface_effect(&thread, |snapshot| {
        snapshot
            .operation_history
            .iter()
            .any(|operation| {
                matches!(
                    operation.intent.kind,
                    surface::OperationKind::Backtrack { .. }
                ) && matches!(
                    operation.terminal.as_ref().map(|record| &record.terminal),
                    Some(surface::OperationTerminal::Succeeded { .. })
                )
            })
            .then_some(())
    });
    assert_eq!(user_items(), 1, "the second turn is cut");
    assert!(run("third"));
    assert_eq!(user_items(), 2, "the first and third turns stay");
    host.shutdown().expect("shutdown runtime host");
}

/// Runs one turn on the surface and tells whether it succeeded.
fn surface_turn_succeeds(attachment: &surface::FreshSurfaceAttachment, prompt: &str) -> bool {
    let reserved = committed_surface_value(
        attachment
            .client
            .reserve_operation(
                surface_request_id(),
                surface_user_turn_intent(&attachment.baseline.snapshot, prompt),
            )
            .unwrap_or_else(|error| panic!("reserve {prompt}: {error:?}")),
    );
    committed_surface_value(
        attachment
            .client
            .admit_reserved(
                surface_request_id(),
                reserved.operation_id.clone(),
                reserved.lease.lease_id,
            )
            .unwrap_or_else(|error| panic!("admit {prompt}: {error:?}")),
    );
    match attachment
        .client
        .wait_operation_terminal(surface_request_id(), reserved.operation_id)
        .expect("wait turn terminal")
    {
        surface::WaitOperationTerminalResult::Terminal { value } => {
            matches!(value.terminal, surface::OperationTerminal::Succeeded { .. })
        }
        _ => false,
    }
}

fn open_cut_transcript(
    cwd: &Path,
    mode: HistoryMode,
) -> Result<(RuntimeHost, RuntimeThreadHandle), RuntimeHostError> {
    let host = RuntimeHost::start()?;
    let thread = host.start_thread(surface_test_config(cwd.to_path_buf(), mode), "crash recovery")?;
    Ok((host, thread))
}

fn cut_transcript_turn(thread: &RuntimeThreadHandle, prompt: &str) -> Result<(), String> {
    cut_transcript_turn_with_timeout(thread, prompt, Duration::from_secs(5))
}

fn cut_transcript_turn_with_timeout(
    thread: &RuntimeThreadHandle,
    prompt: &str,
    timeout: Duration,
) -> Result<(), String> {
    let attachment = fresh_surface_attachment(&thread.surface());
    let mut events = thread.surface().claim_subscription(&attachment.subscription).unwrap();
    let deadline = Instant::now() + timeout;
    let request = surface_request_id();
    let intent = surface_user_turn_intent(&attachment.baseline.snapshot, prompt);
    let reserved = loop {
        match attachment.client.reserve_operation(request.clone(), intent.clone()) {
            Ok(reply) => break reply,
            Err(surface::SurfaceClientCommandError::RuntimeUnavailable)
                if events.recv_timeout(deadline.saturating_duration_since(Instant::now())).is_some() => {}
            Err(error) => return Err(format!("reserve: {error:?}")),
        }
    };
    let surface::MutationReply::Committed { value: reserved, .. } = reserved else {
        return Err("reservation did not commit".to_string());
    };
    let request = surface_request_id();
    let admitted = loop {
        match attachment.client.admit_reserved(
            request.clone(), reserved.operation_id.clone(), reserved.lease.lease_id.clone(),
        ) {
            Ok(reply) => break reply,
            Err(surface::SurfaceClientCommandError::RuntimeUnavailable)
                if events.recv_timeout(deadline.saturating_duration_since(Instant::now())).is_some() => {}
            Err(error) => return Err(format!("admit: {error:?}")),
        }
    };
    if !matches!(admitted, surface::MutationReply::Committed { .. }) {
        return Err("admission did not commit".to_string());
    }
    loop {
        let view = fresh_surface_attachment(&thread.surface());
        if let Some(terminal) = view.baseline.snapshot.operation_history.iter()
            .find(|operation| operation.operation_id == reserved.operation_id)
            .and_then(|operation| operation.terminal.as_ref())
        {
            return match &terminal.terminal {
                surface::OperationTerminal::Succeeded { .. } => Ok(()),
                other => Err(format!("turn ended: {other:?}")),
            };
        }
        if events.recv_timeout(deadline.saturating_duration_since(Instant::now())).is_none() {
            return Err(format!("turn did not end; foreground: {:?}",
                view.baseline.snapshot.foreground_operation.as_ref().map(|op| &op.phase)));
        }
    }
}

fn crash_record_lines(bytes: &[u8]) -> impl Iterator<Item = (usize, &[u8], serde_json::Value)> {
    let mut offset = 0;
    bytes.split_inclusive(|byte| *byte == b'\n').map(move |line| {
        let start = offset;
        offset += line.len();
        (start, line, serde_json::from_slice(line).expect("whole JSONL record"))
    })
}

fn assert_cut_transcript_gets_two_turns(
    cwd: &Path,
    path: &Path,
    thread_id: &str,
    prefix: &[u8],
) -> Result<(), String> {
    fs::write(path, prefix).unwrap();
    for prompt in ["after the cut", "opened once more"] {
        let saved = crate::thread_store::read_transcript(path)
            .map_err(|error| format!("read cut: {error}"))?;
        let retained = crate::history::resume_conversation(&saved, String::new());
        let (host, thread) = open_cut_transcript(cwd, HistoryMode::Resume(thread_id.to_string()))
            .map_err(|error| format!("open for {prompt:?}: {error}"))?;
        let requests = crate::provider_turn::observe_provider_requests(path);
        let turn = cut_thread_snapshot(&thread)
            .and_then(|model| check_cut_history(&thread, path, &model, &retained.messages))
            .and_then(|()| settle_cut_approval(&thread))
            .and_then(|()| {
                let expected = cut_thread_snapshot(&thread)?;
                cut_transcript_turn(&thread, prompt)?;
                let (_, sent) = requests.try_iter().find(|(request_prompt, _)| {
                    request_prompt == prompt
                }).ok_or("no provider request for the new turn")?;
                check_cut_provider_request(&sent, expected.messages(), prompt)
            });
        let shutdown = host.shutdown();
        turn?;
        shutdown.map_err(|error| format!("shutdown: {error}"))?;
        let recovered = fs::read(path).unwrap();
        assert!(recovered.ends_with(b"\n"));
        for _ in crash_record_lines(&recovered) {}
    }
    Ok(())
}

fn cut_thread_snapshot(thread: &RuntimeThreadHandle) -> Result<RuntimeThreadSnapshot, String> {
    let handle = thread.surface();
    let attachment = fresh_surface_attachment(&handle);
    let mut events = handle.claim_subscription(&attachment.subscription).unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        match thread.snapshot() {
            Ok(snapshot) => return Ok(snapshot),
            Err(RuntimeHostError::OperationActive { .. })
                if events.recv_timeout(deadline.saturating_duration_since(Instant::now())).is_some() => {}
            Err(error) => return Err(format!("read recovered conversation: {error}")),
        }
    }
}

fn check_cut_provider_request(sent: &[Message], before: &[Message], prompt: &str) -> Result<(), String> {
    let actual = crash_history_facts(sent);
    if actual.get(&("user", prompt)) != Some(&1) {
        return Err("the provider did not receive the new prompt once".into());
    }
    for (fact, count) in crash_history_facts(before) {
        if actual.get(&fact) != Some(&count) {
            return Err(format!("provider received a saved {} fact {:?} times, expected {count}", fact.0, actual.get(&fact)));
        }
    }
    Ok(())
}

fn settle_cut_approval(thread: &RuntimeThreadHandle) -> Result<(), String> {
    let view = fresh_surface_attachment(&thread.surface()).baseline.snapshot;
    let pending = view.interactions.iter().filter(|interaction| {
        interaction.kind == surface::SurfaceInteractionKind::ToolApproval
            && interaction.lifecycle == surface::SurfaceInteractionLifecycle::Requested
    }).collect::<Vec<_>>();
    if pending.is_empty() {
        return Ok(());
    }
    let attachment = fresh_surface_goal_approval_attachment(&thread.surface());
    for interaction in pending {
        let reply = attachment.client.respond_interaction_by_id(
            surface_request_id(), interaction.interaction_id.clone(),
            surface::SurfaceClientInteractionAnswer::ToolApproval { decision: surface::SurfaceAllowDeny::Deny },
        ).map_err(|error| format!("resolve recovered tool approval: {error:?}"))?;
        if !matches!(reply, surface::MutationReply::Committed { .. }) {
            return Err("recovered approval remained pending".into());
        }
    }
    Ok(())
}

fn crash_history_facts(messages: &[Message]) -> HashMap<(&str, &str), usize> {
    let mut facts = HashMap::new();
    for message in messages {
        match message {
            Message::User { content, .. } => *facts.entry(("user", content.as_str())).or_default() += 1,
            Message::Assistant { content, tool_calls, .. } => {
                if let Some(content) = content {
                    *facts.entry(("assistant", content.as_str())).or_default() += 1;
                }
                for call in tool_calls {
                    *facts.entry(("call", call.id.as_str())).or_default() += 1;
                }
            }
            Message::Tool { tool_call_id, .. } => *facts.entry(("result", tool_call_id.as_str())).or_default() += 1,
            Message::System { .. } => {}
        }
    }
    facts
}

fn check_cut_history(
    thread: &RuntimeThreadHandle,
    path: &Path,
    model: &RuntimeThreadSnapshot,
    retained: &[Message],
) -> Result<(), String> {
    let actual = crash_history_facts(model.messages());
    let saved = crash_history_facts(retained);
    // A surface response can already be durable when its conversation record
    // has yet to be written. Compare the rebuilt model history against that
    // journal too, so identical replies in different turns still count once each.
    let restored = crate::thread_store::read_transcript(path).map_err(|error| error.to_string())?;
    let restored = crate::history::resume_conversation(&restored, String::new());
    let expected = crash_history_facts(&restored.messages);
    for (fact, count) in saved {
        if expected.get(&fact).copied().unwrap_or(0) < count {
            return Err(format!("a saved {} fact disappeared from the journal", fact.0));
        }
    }
    for (fact, count) in expected {
        let actual_count = actual.get(&fact).copied().unwrap_or(0);
        if actual_count != count {
            return Err(format!("saved {} fact appeared {actual_count} times, expected {count}", fact.0));
        }
    }
    for (&(kind, id), count) in &actual {
        if kind == "call" && (actual.get(&("result", id)) != Some(count) || *count != 1) {
            return Err(format!("tool call {id} lacks exactly one call and result"));
        }
    }

    let view = fresh_surface_attachment(&thread.surface()).baseline.snapshot;
    let rewound = crate::thread_store::read_rewound_turns(path).map_err(|error| error.to_string())?;
    if !crate::rewind_view::items_cut_by_rewinds(&view, &rewound).is_empty() {
        return Err("rewound items returned to the view".into());
    }
    let mut visible_items = HashSet::new();
    for item in view.items.iter() {
        let id = match item {
            surface::SurfaceItem::UserMessage { id, .. }
            | surface::SurfaceItem::AssistantMessage { id, .. }
            | surface::SurfaceItem::AssistantReasoning { id, .. }
            | surface::SurfaceItem::AssistantPlan { id, .. }
            | surface::SurfaceItem::ToolResultMessage { id, .. }
            | surface::SurfaceItem::SystemMessage { id, .. } => id,
        };
        if !visible_items.insert(id) {
            return Err("a saved item appeared twice in the view".into());
        }
    }
    let visible_calls = view.tools.iter().map(|tool| (&tool.request.tool_call_id, &tool.result))
        .collect::<HashMap<_, _>>();
    if visible_calls.len() != view.tools.len() {
        return Err("a tool call appeared twice in the view".into());
    }
    check_cut_surface(path, &visible_items, &visible_calls)?;
    let mut journaled_items = HashSet::new();
    for record in model.conversation_records().into_iter().flatten() {
        if let Some(id) = &record.item_id
            && !journaled_items.insert(id)
        {
            return Err("a conversation item was journaled twice".into());
        }
    }
    Ok(())
}

fn check_cut_surface(
    path: &Path,
    items: &HashSet<&surface::SurfaceItemId>,
    calls: &HashMap<&surface::SurfaceToolCallId, &Option<surface::SurfaceToolResult>>,
) -> Result<(), String> {
    let mut expected = HashSet::new();
    for (committed, batch) in SessionStore::new().load_surface_commit_batches(path)
        .map_err(|error| error.to_string())?
    {
        if !committed {
            continue;
        }
        let batch = batch.into_live().map_err(|error| format!("{error:?}"))?;
        for event in batch.events.as_slice() {
            match &event.event {
                surface::SurfaceEvent::Item(surface::ItemPatch::Added { item }) => {
                    let id = match item {
                        surface::SurfaceItem::UserMessage { id, .. }
                        | surface::SurfaceItem::AssistantMessage { id, .. }
                        | surface::SurfaceItem::AssistantReasoning { id, .. }
                        | surface::SurfaceItem::AssistantPlan { id, .. }
                        | surface::SurfaceItem::ToolResultMessage { id, .. }
                        | surface::SurfaceItem::SystemMessage { id, .. } => id,
                    };
                    expected.insert(id.clone());
                }
                surface::SurfaceEvent::Item(surface::ItemPatch::Removed { item_id, .. }) => {
                    expected.remove(item_id);
                }
                surface::SurfaceEvent::Assistant(
                    surface::AssistantPatch::ResponseCompleted { response }
                    | surface::AssistantPatch::ResponseKept { response, .. },
                ) => {
                    expected.extend(response.message_item.iter().map(|item| item.id.clone()));
                    expected.extend(response.reasoning_item.iter().map(|item| item.id.clone()));
                    expected.extend(response.plan_item.iter().map(|item| item.id.clone()));
                }
                surface::SurfaceEvent::Tool(surface::ToolPatch::Requested { request }) => {
                    if !calls.contains_key(&request.tool_call_id) {
                        return Err(format!("tool call {:?} is missing from the view", request.tool_call_id));
                    }
                }
                surface::SurfaceEvent::Tool(surface::ToolPatch::Completed { result })
                    if calls.get(&result.tool_call_id).and_then(|result| result.as_ref()) != Some(result) =>
                {
                    return Err(format!("tool result {:?} changed in the view", result.tool_call_id));
                }
                _ => {}
            }
        }
    }
    if expected.iter().any(|id| !items.contains(id)) {
        return Err("a committed item is missing from the view".into());
    }
    Ok(())
}

fn recorded_turn_and_idle_esc() -> (tempfile::TempDir, PathBuf, String) {
    let cwd = tempfile::tempdir().unwrap();
    let (host, thread) = open_cut_transcript(cwd.path(), HistoryMode::Record).unwrap();
    let thread_id = thread.thread_id().to_string();
    let path = SessionStore::new().load_session(&thread_id).unwrap().path;
    fs::write(cwd.path().join("café.txt"), "saved tool output").unwrap();
    cut_transcript_turn(&thread, "read café.txt").unwrap();
    assert_eq!(thread.backtrack_last_user().unwrap().unwrap().text, "read café.txt");
    host.shutdown().unwrap();
    (cwd, path, thread_id)
}

#[test]
fn recorded_tool_turn_opens_after_odd_prepared_lines() {
    cut_tool_turn_or_idle_esc(Some(1));
}

#[test]
fn recorded_tool_turn_opens_after_even_prepared_lines() {
    cut_tool_turn_or_idle_esc(Some(0));
}

#[test]
fn recorded_idle_esc_opens_after_every_prepared_line() {
    cut_tool_turn_or_idle_esc(None);
}

fn cut_tool_turn_or_idle_esc(parity: Option<u64>) {
    let home = tempfile::tempdir().unwrap();
    let _home = crate::history::redirect_test_deepanvil_home(home.path());
    let (cwd, path, thread_id) = recorded_turn_and_idle_esc();

    let whole = fs::read(&path).unwrap();
    let (_, _, terminal) = crash_record_lines(&whole).find(|(_, _, record)| {
        record["type"] == "runtime.surface_commit.prepared"
            && prepared_event_kinds(record) == "Operation.Terminal"
    }).unwrap();
    let terminal_revision = terminal["durable_revision"].as_u64().unwrap();
    cut_prepared_transcript(cwd.path(), &path, &thread_id, false, |record| {
        let revision = record["durable_revision"].as_u64().unwrap();
        match parity {
            Some(parity) => revision <= terminal_revision && revision % 2 == parity,
            None => revision > terminal_revision,
        }
    }, |_| {});
}

fn sample_crash_kinds(record: &serde_json::Value, kinds: &[&str]) -> bool {
    prepared_event_kinds(record).split(", ").any(|kind| kinds.contains(&kind))
}

fn cut_prepared_transcript(
    cwd: &Path,
    path: &Path,
    thread_id: &str,
    sample: bool,
    select: impl Fn(&serde_json::Value) -> bool,
    restore_sidecars: impl Fn(&serde_json::Value),
) {
    let whole = fs::read(path).unwrap();
    let mut kinds = HashSet::new();
    let mut cuts = 0;
    let mut failures = Vec::new();
    for (index, (offset, line, record)) in crash_record_lines(&whole).enumerate() {
        if record["type"] != "runtime.surface_commit.prepared" || !select(&record) {
            continue;
        }
        let kind = prepared_event_kinds(&record);
        if sample && !kinds.insert(kind.clone()) {
            continue;
        }
        restore_sidecars(&record);
        cuts += 1;
        if let Err(error) = assert_cut_transcript_gets_two_turns(
            cwd, path, thread_id, &whole[..offset + line.len()],
        ) {
            failures.push(format!("prepared line {} ({kind}): {error}", index + 1));
        }
    }
    assert!(cuts > 0);
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

fn prepared_event_kinds(record: &serde_json::Value) -> String {
    record["batch"]["events"].as_array().unwrap().iter().map(|event| {
        let (family, patch) = event["event"].as_object().unwrap().iter().next().unwrap();
        patch.as_object().filter(|fields| fields.len() == 1)
            .and_then(|patch| patch.keys().next())
            .map_or_else(|| family.clone(), |patch| format!("{family}.{patch}"))
    }).collect::<Vec<_>>().join(", ")
}

#[test]
fn a_prepared_stop_with_an_invented_settlement_is_dropped_on_open() {
    let home = tempfile::tempdir().unwrap();
    let _home = crate::history::redirect_test_deepanvil_home(home.path());
    let (cwd, path, thread_id) = recorded_turn_and_idle_esc();
    let whole = fs::read(&path).unwrap();
    let (offset, _, record) = crash_record_lines(&whole).find(|(_, _, record)| {
        record["type"] == "runtime.surface_commit.prepared"
            && record["batch"]["events"].as_array().unwrap().iter().any(|event| {
                !event["event"]["Operation"]["GenerationStopped"].is_null()
            })
    }).expect("runtime left a stop batch");
    let stored: surface::StoredSurfaceCommitBatchV1 = serde_json::from_value(record["batch"].clone()).unwrap();
    let mut batch = stored.into_live().unwrap();
    let mut events = batch.events.as_slice().to_vec();
    let surface::SurfaceEvent::Operation(surface::OperationPatch::FinalizationStarted {
        expected_settlements, ..
    }) = &mut events.last_mut().unwrap().event else {
        panic!("expected stop and finalization in the same batch");
    };
    expected_settlements.push(surface::SurfaceSettlementId::try_from_bytes(
        *uuid::Uuid::now_v7().as_bytes(),
    ).unwrap());
    batch.events = surface::NonEmptyVec::try_new(events).unwrap();
    batch.batch_digest = surface::canonical_batch_digest(&batch);
    let mut edited = record;
    edited["batch_digest"] = serde_json::json!(batch.batch_digest.as_bytes());
    edited["batch"] = serde_json::to_value(surface::StoredSurfaceCommitBatchV1::from_live(&batch).unwrap()).unwrap();
    let prepared_id = &edited["commit_id"];
    let future_epoch = surface::ThreadOwnerEpoch::new(u64::MAX);
    if let surface::CommitClass::Recorded { thread_owner_epoch, .. } = &mut batch.commit_class {
        *thread_owner_epoch = future_epoch;
    }
    let mut events = batch.events.as_slice().to_vec();
    for event in &mut events {
        event.commit_class = batch.commit_class.clone();
    }
    batch.events = surface::NonEmptyVec::try_new(events).unwrap();
    batch.batch_digest = surface::canonical_batch_digest(&batch);
    let mut invalid_epoch = edited.clone();
    invalid_epoch["batch_digest"] = serde_json::json!(batch.batch_digest.as_bytes());
    invalid_epoch["batch"] = serde_json::to_value(surface::StoredSurfaceCommitBatchV1::from_live(&batch).unwrap()).unwrap();
    let mut invalid_digest = edited.clone();
    invalid_digest["batch_digest"] = serde_json::json!([0]);
    let mut invalid_payload = edited.clone();
    invalid_payload["batch"] = serde_json::json!({"version": 1});
    let ordinary_record = b" {\"type\":\"event.sequence.reserved\", \"next_seq\": 17}\r\n";
    let edited_line = serde_json::to_vec(&edited).unwrap();
    let mut repeated_key = br#"{"event_count":1,"#.to_vec();
    repeated_key.extend_from_slice(&edited_line[1..]);
    for (prepared, suffix) in [
        (edited_line.clone(), b"".as_slice()),
        (edited_line, ordinary_record.as_slice()),
        (serde_json::to_vec(&invalid_digest).unwrap(), b"".as_slice()),
        (serde_json::to_vec(&invalid_payload).unwrap(), ordinary_record.as_slice()),
        (serde_json::to_vec(&invalid_epoch).unwrap(), b"".as_slice()),
        (repeated_key, ordinary_record.as_slice()),
    ] {
        let mut cut = whole[..offset].to_vec();
        cut.extend_from_slice(&prepared);
        cut.push(b'\n');
        cut.extend_from_slice(suffix);
        assert_cut_transcript_gets_two_turns(cwd.path(), &path, &thread_id, &cut).unwrap();
        let repaired = fs::read(&path).unwrap();
        assert_eq!(&repaired[..offset], &whole[..offset]);
        assert_eq!(&repaired[offset..offset + suffix.len()], suffix);
        assert!(crash_record_lines(&repaired).all(|(_, _, record)| &record["commit_id"] != prepared_id));
    }

    let mut committed = whole[..offset].to_vec();
    serde_json::to_writer(&mut committed, &invalid_payload).unwrap();
    committed.push(b'\n');
    let (_, receipt, _) = crash_record_lines(&whole).find(|(_, _, record)| {
        record["type"] == "runtime.surface_commit.committed" && &record["commit_id"] == prepared_id
    }).unwrap();
    committed.extend_from_slice(receipt);
    fs::write(&path, &committed).unwrap();
    assert!(matches!(open_cut_transcript(cwd.path(), HistoryMode::Resume(thread_id)),
        Err(error) if error.to_string().contains("CommitIdentityConflict")));
    assert!(fs::read(&path).unwrap().starts_with(&committed));
}

#[test]
#[ignore = "full crash matrix, run by hand"]
fn reasoning_plan_tools_and_settings_open_after_every_prepared_line() {
    cut_reasoning_plan_and_settings(false);
}

#[test]
fn recorded_reasoning_plan_and_settings_open_after_sampled_prepares() {
    cut_reasoning_plan_and_settings(true);
}

fn cut_reasoning_plan_and_settings(sample: bool) {
    let home = tempfile::tempdir().unwrap();
    let _home = crate::history::redirect_test_deepanvil_home(home.path());
    let cwd = tempfile::tempdir().unwrap();
    let (host, thread) = open_cut_transcript(cwd.path(), HistoryMode::Record).unwrap();
    fs::write(cwd.path().join("fixture.txt"), "saved tool output").unwrap();
    for prompt in ["mock_usage", "mock_proposed_plan", "read fixture.txt"] {
        cut_transcript_turn(&thread, prompt).unwrap();
    }
    let attachment = fresh_surface_attachment(&thread.surface());
    let snapshot = &attachment.baseline.snapshot;
    assert!(snapshot.items.iter().any(|item| matches!(item, surface::SurfaceItem::AssistantPlan { .. })));
    assert!(snapshot.items.iter().any(|item| matches!(item, surface::SurfaceItem::AssistantReasoning { .. })));
    assert!(snapshot.tools.iter().any(|tool| tool.result.is_some()));
    committed_surface_value(attachment.client.update_settings(
        surface_request_id(),
        snapshot.settings.thread_revision,
        surface::NonEmptyVec::try_new(vec![
            surface::RuntimeSettingsPatch::SetModel {
                model: surface::NonEmptyText::try_new(deepanvil_core::model::FLASH_MODEL).unwrap(),
            },
            surface::RuntimeSettingsPatch::SetApprovalMode { mode: surface::SurfaceApprovalMode::AutoEdit },
        ]).unwrap(),
    ).unwrap());
    let thread_id = thread.thread_id().to_string();
    let path = SessionStore::new().load_session(&thread_id).unwrap().path;
    host.shutdown().unwrap();
    cut_prepared_transcript(cwd.path(), &path, &thread_id, sample, |record| {
        !sample || sample_crash_kinds(record, &["Settings.Committed", "Plan"])
    }, |_| {});
}

#[test]
fn a_cut_between_surface_and_history_keeps_the_foreground_response_and_result() {
    let home = tempfile::tempdir().unwrap();
    let _home = crate::history::redirect_test_deepanvil_home(home.path());
    let cwd = tempfile::tempdir().unwrap();
    let (host, thread) = open_cut_transcript(cwd.path(), HistoryMode::Record).unwrap();
    let thread_id = thread.thread_id().to_string();
    let path = SessionStore::new().load_session(&thread_id).unwrap().path;
    crate::thread_store::SessionWriter::append_to_existing(path.clone()).unwrap()
        .append_usage(UsageTotals { input_tokens: 100, ..UsageTotals::default() }).unwrap();
    fs::write(cwd.path().join("fixture.txt"), "saved tool output").unwrap();
    cut_transcript_turn(&thread, "read fixture.txt").unwrap();
    host.shutdown().unwrap();
    let whole = fs::read(&path).unwrap();
    let mut tested = 0;
    let mut failures = Vec::new();
    for (offset, line, record) in crash_record_lines(&whole) {
        if record["type"] != "runtime.surface_commit.prepared" {
            continue;
        }
        let events = record["batch"]["events"].as_array().unwrap();
        let requested = events.iter().any(|event| !event["event"]["Tool"]["Requested"].is_null());
        let completed = events.iter().any(|event| !event["event"]["Tool"]["Completed"].is_null());
        let input_resolved = events.iter().any(|event| !event["event"]["Item"]["InputResolved"].is_null());
        if !requested && !completed && !input_resolved {
            continue;
        }
        tested += 1;
        let cut = &whole[..offset + line.len()];
        fs::write(&path, cut).unwrap();
        let failed_checkpoint_id = if completed {
            surface::JsonlSurfaceCommitLedger::inject_pending_terminal_checkpoint_failure_once(path.clone());
            let host = RuntimeHost::start().unwrap();
            let error = host.start_thread(
                surface_test_config(cwd.path().to_path_buf(), HistoryMode::Resume(thread_id.clone())),
                "crash recovery",
            ).expect_err("a failed recovery checkpoint must stop the open");
            assert!(error.to_string().contains("injected checkpoint write failure"), "{error}");
            assert!(fs::read(&path).unwrap() == cut, "failed recovery changed the cut transcript");
            host.shutdown().unwrap();
            surface::JsonlSurfaceCommitLedger::clear_terminal_checkpoint_failures(path.clone());
            Some(record["commit_id"].clone())
        } else {
            None
        };
        for reopen in 1..=2 {
            let (host, thread) = open_cut_transcript(cwd.path(), HistoryMode::Resume(thread_id.clone())).unwrap();
            if let Some(id) = &failed_checkpoint_id {
                assert!(crash_record_lines(&fs::read(&path).unwrap()).any(|(_, _, row)| {
                    row["type"] == "runtime.surface_commit.committed" && &row["commit_id"] == id
                }));
            }
            let view = fresh_surface_attachment(&thread.surface());
            assert_eq!(view.baseline.snapshot.tools.len(), usize::from(!input_resolved));
            let model = thread.snapshot().unwrap();
            let prompts = model.messages().iter().filter(|message| {
                matches!(message, Message::User { content, .. } if content == "read fixture.txt")
            }).count();
            let calls = model.messages().iter().filter_map(|message| match message {
                Message::Assistant { tool_calls, .. } => Some(tool_calls.as_slice()),
                _ => None,
            }).flatten().count();
            let results = model.messages().iter().filter_map(|message| match message {
                Message::Tool { content, .. } => Some(content.as_str()),
                _ => None,
            }).collect::<Vec<_>>();
            let correct_output = results.first().is_some_and(|text| text.contains("saved tool output"));
            if prompts != 1 || calls != usize::from(!input_resolved)
                || results.len() != calls || correct_output != completed
            {
                failures.push(format!(
                    "cut after {} on open {reopen}: {prompts} prompts, {calls} calls, {results:?}",
                    if input_resolved { "input resolution" }
                    else if completed { "tool completion" }
                    else { "provider response" },
                ));
            }
            host.shutdown().unwrap();
        }
    }
    assert_eq!(tested, 3);
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

type CrashSidecarContents = Vec<Option<Vec<u8>>>;

fn foreground_history_fixture(cwd: &Path, prompt: &str) -> (String, PathBuf, Vec<u8>) {
    let (host, thread) = open_cut_transcript(cwd, HistoryMode::Record).unwrap();
    let id = thread.thread_id().to_string();
    let path = SessionStore::new().load_session(&id).unwrap().path;
    cut_transcript_turn(&thread, "keep this earlier turn").unwrap();
    cut_transcript_turn(&thread, prompt).unwrap();
    host.shutdown().unwrap();
    let whole = fs::read(&path).unwrap();
    (id, path, whole)
}

fn foreground_history_cut<'a>(whole: &'a [u8], family: &str, kind: &str) -> &'a [u8] {
    let (start, line, _) = crash_record_lines(whole).filter(|(_, _, record)| {
        record["type"] == "runtime.surface_commit.prepared"
            && record["batch"]["events"].as_array().unwrap().iter()
                .any(|event| !event["event"][family][kind].is_null())
    }).last().unwrap();
    &whole[..start + line.len()]
}

#[test]
fn restored_history_precedes_changed_prompt_sections_on_every_open() {
    let home = tempfile::tempdir().unwrap();
    let _home = crate::history::redirect_test_deepanvil_home(home.path());
    let cwd = tempfile::tempdir().unwrap();
    let instructions = home.path().join("AGENTS.md");
    fs::write(&instructions, "Use the original runbook.").unwrap();
    fs::write(cwd.path().join("fixture.txt"), "saved tool output").unwrap();
    let (id, path, whole) = foreground_history_fixture(cwd.path(), "read fixture.txt");
    fs::write(&instructions, "Use the replacement runbook.").unwrap();
    for (family, kind) in [("Item", "InputResolved"), ("Assistant", "ResponseCompleted"), ("Tool", "Completed")] {
        fs::write(&path, foreground_history_cut(&whole, family, kind)).unwrap();
        let mut first_request = None;
        for open in 1..=3 {
            let (host, thread) = open_cut_transcript(cwd.path(), HistoryMode::Resume(id.clone())).unwrap();
            let recovered = fs::read(&path).unwrap();
            let requests = crate::provider_turn::observe_provider_requests(&path);
            cut_transcript_turn(&thread, "inspect the recovered history").unwrap();
            let (_, sent) = requests.recv_timeout(SURFACE_TEST_TIMEOUT).unwrap();
            host.shutdown().unwrap();
            fs::write(&path, recovered).unwrap();
            assert!(sent.iter().any(|m| m.is_system_prompt_update()
                && m.content_str().unwrap_or_default().contains("replacement runbook")));
            if family == "Tool" {
                assert!(sent.iter().any(|m| matches!(m, Message::Tool { content, .. }
                    if content.contains("saved tool output"))), "lost tool result on open {open}");
            }
            let sent = sent.iter().map(|message| format!("{message:?}")).collect::<Vec<_>>();
            if let Some(first) = &first_request {
                assert_eq!(&sent, first, "provider messages for {family}.{kind} on open {open}");
            } else {
                first_request = Some(sent);
            }
        }
    }
}

#[test]
fn resume_at_does_not_read_interrupted_history_after_the_boundary() {
    let home = tempfile::tempdir().unwrap();
    let _home = crate::history::redirect_test_deepanvil_home(home.path());
    let cwd = tempfile::tempdir().unwrap();
    let (id, path, whole) = foreground_history_fixture(cwd.path(), "unfinished prompt after boundary");
    let boundary = crash_record_lines(&whole).find_map(|(_, _, row)| {
        (row["type"] == "conversation.message" && row["message"]["content"] == "keep this earlier turn")
            .then(|| row["id"].as_str().unwrap().to_owned())
    }).unwrap();
    for cut in [
        foreground_history_cut(&whole, "Item", "InputResolved"),
        foreground_history_cut(&whole, "Assistant", "ResponseCompleted"),
    ] {
        fs::write(&path, cut).unwrap();
        let mut first_request = None;
        for _ in 0..2 {
            let mode = HistoryMode::ResumeAt { selector: id.clone(), resume_at: boundary.clone() };
            let (host, thread) = open_cut_transcript(cwd.path(), mode).unwrap();
            let saved = fs::read(&path).unwrap();
            let requests = crate::provider_turn::observe_provider_requests(&path);
            cut_transcript_turn(&thread, "continue at boundary").unwrap();
            let (_, sent) = requests.recv_timeout(SURFACE_TEST_TIMEOUT).unwrap();
            assert!(!sent.iter().any(|message| {
                message.content_str() == Some("unfinished prompt after boundary")
                    || matches!(message, Message::Assistant { .. })
            }), "resume-at exposed a reply or prompt after its boundary");
            let sent = format!("{sent:?}");
            if let Some(first) = &first_request { assert_eq!(&sent, first); }
            else { first_request = Some(sent); }
            host.shutdown().unwrap();
            fs::write(&path, saved).unwrap();
        }
        let (host, thread) = open_cut_transcript(cwd.path(), HistoryMode::Resume(id.clone())).unwrap();
        let snapshot = thread.snapshot().unwrap();
        assert_eq!(snapshot.messages().iter().filter(|message| {
            message.content_str() == Some("unfinished prompt after boundary")
        }).count(), 1, "plain resume should read the recovered prompt once");
        let replies = snapshot.messages().iter().filter(|message| matches!(message, Message::Assistant { .. })).count();
        assert_eq!(replies, if cut == foreground_history_cut(&whole, "Item", "InputResolved") { 1 } else { 2 });
        host.shutdown().unwrap();
    }

    // An ordinary boundary can already follow a missing message's surface row.
    fs::write(&path, foreground_history_cut(&whole, "Item", "InputResolved")).unwrap();
    let before = surface::SurfaceItemId::new();
    crate::thread_store::SessionWriter::open_for_runtime_resume(path.clone()).unwrap()
        .append_identified_message(before.clone(), TurnId::new(), &Message::user("later boundary".into())).unwrap();
    for _ in 0..2 {
        let mode = HistoryMode::ResumeAt { selector: id.clone(), resume_at: before.as_str().into() };
        let (host, thread) = open_cut_transcript(cwd.path(), mode).unwrap();
        let snapshot = thread.snapshot().unwrap();
        let prompts = snapshot.messages().iter().filter_map(|message| match message {
            Message::User { content, .. } => Some(content.as_str()),
            _ => None,
        }).collect::<Vec<_>>();
        assert_eq!(prompts, ["keep this earlier turn", "unfinished prompt after boundary", "later boundary"]);
        host.shutdown().unwrap();
    }
}

#[test]
fn a_cut_at_owner_takeover_opens_with_no_epoch_sidecar() {
    let home = tempfile::tempdir().unwrap();
    let _home = crate::history::redirect_test_deepanvil_home(home.path());
    let cwd = tempfile::tempdir().unwrap();
    let (id, path, _) = foreground_history_fixture(cwd.path(), "before owner takeover");
    for _ in 0..2 {
        let (host, _) = open_cut_transcript(cwd.path(), HistoryMode::Resume(id.clone())).unwrap();
        host.shutdown().unwrap();
    }
    let whole = fs::read(&path).unwrap();
    fs::write(&path, foreground_history_cut(&whole, "Session", "OwnerEpochChanged")).unwrap();
    fs::remove_file(path.with_extension("surface-owner.epoch")).unwrap();
    let (host, thread) = open_cut_transcript(cwd.path(), HistoryMode::Resume(id)).unwrap();
    cut_transcript_turn(&thread, "after owner takeover").unwrap();
    host.shutdown().unwrap();
}

#[test]
fn recovered_foreground_history_restores_external_reads() {
    use deepanvil_core::external_content::{ExternalSource, mark};

    let home = tempfile::tempdir().unwrap();
    let _home = crate::history::redirect_test_deepanvil_home(home.path());
    let cwd = tempfile::tempdir().unwrap();
    let resource = ExternalSource::new("read_mcp_resource", Some("memo://one from MCP server notes"));
    let prompt = format!("Consider this resource.\n{}", mark(&resource, "remote context"));
    let (id, path, whole) = foreground_history_fixture(cwd.path(), &prompt);
    fs::write(&path, foreground_history_cut(&whole, "Item", "InputResolved")).unwrap();
    let (host, thread) = open_cut_transcript(cwd.path(), HistoryMode::Resume(id)).unwrap();
    assert_eq!(thread.snapshot().unwrap().conversation().external_reads(), &[resource]);
    host.shutdown().unwrap();
}

#[test]
fn recovered_tool_completion_keeps_its_external_read() {
    use deepanvil_core::external_content::{ExternalSource, marked_sources};

    let home = tempfile::tempdir().unwrap();
    let _home = crate::history::redirect_test_deepanvil_home(home.path());
    let cwd = tempfile::tempdir().unwrap();
    let mut config = surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record);
    config.approval_mode = ApprovalMode::FullAuto;
    let (url, page) = serve_crash_responses("text/html", vec!["<p>saved external output</p>".into()]);
    let tool = serde_json::json!({"index": 0, "id": "fetch-crash", "type": "function",
        "function": {"name": "web_fetch", "arguments": serde_json::json!({"url": url}).to_string()}});
    let (origin, provider) = serve_crash_responses("text/event-stream", [
        serde_json::json!({"choices": [{"delta": {"tool_calls": [tool]}, "finish_reason": "tool_calls"}]}),
        serde_json::json!({"choices": [{"delta": {"content": "finished the read"}, "finish_reason": "stop"}]}),
    ].map(|reply| format!("data: {reply}\n\ndata: [DONE]\n\n")).into());
    config.provider = ProviderKind::DeepSeek;
    config.api_key = Some("test-only".into());
    config.base_url = Some(origin);
    let host = RuntimeHost::start().unwrap();
    let thread = host.start_thread(config, "external tool cut").unwrap();
    let id = thread.thread_id().to_string();
    let path = SessionStore::new().load_session(&id).unwrap().path;
    cut_transcript_turn(&thread, "read the page").unwrap();
    provider.join().unwrap();
    page.join().unwrap();
    let source = ExternalSource::new("web_fetch", Some(&url));
    assert_eq!(thread.snapshot().unwrap().conversation().external_reads(), std::slice::from_ref(&source));
    let view = fresh_surface_attachment(&thread.surface());
    assert!(view.baseline.snapshot.items.iter().any(|item| matches!(item,
        surface::SurfaceItem::ToolResultMessage { content, .. }
            if content.as_str().contains("saved external output") && marked_sources(content.as_str()).is_empty()
    )));
    host.shutdown().unwrap();
    let whole = fs::read(&path).unwrap();
    let cut = foreground_history_cut(&whole, "Tool", "Completed");
    let (_, _, prepare) = crash_record_lines(cut).last().unwrap();
    let history = prepare["batch"]["events"].as_array().unwrap().iter()
        .find_map(|event| event.get("external_tool_history")).unwrap();
    assert_eq!(history, &serde_json::json!({"source": source.label()}),
        "the prepare should save external provenance without a copy of the result");
    fs::write(&path, cut).unwrap();
    for _ in 0..2 {
        let (host, thread) = open_cut_transcript(cwd.path(), HistoryMode::Resume(id.clone())).unwrap();
        let snapshot = thread.snapshot().unwrap();
        assert_eq!(snapshot.conversation().external_reads(), std::slice::from_ref(&source));
        assert!(snapshot.messages().iter().any(|message| matches!(message,
            Message::Tool { content, .. } if marked_sources(content) == [source.clone()]
        )));
        host.shutdown().unwrap();
    }
}

#[test]
fn recovery_does_not_duplicate_an_unscoped_prompt_or_tool_result() {
    let home = tempfile::tempdir().unwrap();
    let _home = crate::history::redirect_test_deepanvil_home(home.path());
    let cwd = tempfile::tempdir().unwrap();
    fs::write(cwd.path().join("fixture.txt"), "saved tool output").unwrap();
    let prompt = "read fixture.txt";
    let (id, path, whole) = foreground_history_fixture(cwd.path(), prompt);
    let mut cut = Vec::new();
    let mut call_id = None;
    for (_, line, mut row) in crash_record_lines(&whole) {
        let message = &row["message"];
        let is_prompt = message["role"] == "user" && message["content"] == prompt;
        let is_result = message["role"] == "tool";
        if row["type"] == "conversation.message" && (is_prompt || is_result) {
            let record = row.as_object_mut().unwrap();
            assert!(record.remove("id").is_some());
            assert!(record.remove("turn_id").is_some());
            serde_json::to_writer(&mut cut, &row).unwrap();
            cut.push(b'\n');
            if is_result {
                call_id = Some(row["message"]["tool_call_id"].as_str().unwrap().to_owned());
                break;
            }
        } else {
            cut.extend_from_slice(line);
        }
    }
    let call_id = call_id.expect("the cut includes the ordinary tool result");
    fs::write(&path, cut).unwrap();
    for _ in 0..2 {
        let (host, thread) = open_cut_transcript(cwd.path(), HistoryMode::Resume(id.clone())).unwrap();
        let saved = fs::read(&path).unwrap();
        let count = |role: &str, key: &str, value: &str| crash_record_lines(&saved)
            .filter(|(_, _, row)| row["type"] == "conversation.message"
                && row["message"]["role"] == role && row["message"][key] == value)
            .count();
        assert_eq!(count("tool", "tool_call_id", &call_id), 1, "saved tool result rows");
        assert_eq!(count("user", "content", prompt), 1, "saved prompt rows");
        let snapshot = thread.snapshot().unwrap();
        assert!(snapshot.messages().iter().any(|message| matches!(message,
            Message::Tool { content, .. } if content.contains("saved tool output"))));
        host.shutdown().unwrap();
    }

    // The same text in an older unscoped row must not cover the missing
    // prompt of the new operation.
    let mut cut = Vec::new();
    let source = foreground_history_cut(&whole, "Item", "InputResolved");
    for (_, line, mut row) in crash_record_lines(source) {
        if row["type"] == "conversation.message" && row["message"]["content"] == "keep this earlier turn" {
            row["message"]["content"] = prompt.into();
            let record = row.as_object_mut().unwrap();
            record.remove("id");
            record.remove("turn_id");
            serde_json::to_writer(&mut cut, &row).unwrap();
            cut.push(b'\n');
        } else {
            cut.extend_from_slice(line);
        }
    }
    fs::write(&path, cut).unwrap();
    let (host, thread) = open_cut_transcript(cwd.path(), HistoryMode::Resume(id)).unwrap();
    assert_eq!(thread.snapshot().unwrap().messages().iter().filter(|message| matches!(message,
        Message::User { content, .. } if content == prompt
    )).count(), 2, "an earlier identical prompt must not suppress the missing one");
    host.shutdown().unwrap();
}

fn serve_crash_responses(content_type: &'static str, bodies: Vec<String>) -> (String, std::thread::JoinHandle<()>) {
    use std::io::{BufRead, BufReader, Read, Write};
    use std::net::TcpListener;

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let worker = std::thread::spawn(move || {
        for body in bodies {
            let (mut stream, _) = listener.accept().unwrap();
            stream.set_read_timeout(Some(SURFACE_TEST_TIMEOUT)).unwrap();
            let mut reader = BufReader::new(&mut stream);
            let mut length = 0;
            loop {
                let mut line = String::new();
                assert_ne!(reader.read_line(&mut line).unwrap(), 0);
                if line == "\r\n" { break; }
                if let Some((name, value)) = line.split_once(':')
                    && name.eq_ignore_ascii_case("content-length")
                {
                    length = value.trim().parse().unwrap();
                }
            }
            reader.read_exact(&mut vec![0; length]).unwrap();
            write!(stream, "HTTP/1.1 200 OK\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
        }
    });
    (url, worker)
}

#[test]
fn accepted_jsonl_steers_survive_a_cut_before_the_loop_reads_them() {
    check_jsonl_steer_recovery(false);
}

#[test]
fn steers_requeued_by_an_interrupted_turn_stay_in_the_queue() {
    check_jsonl_steer_recovery(true);
}

fn check_jsonl_steer_recovery(interrupt: bool) {
    let home = tempfile::tempdir().unwrap();
    let _home = crate::history::redirect_test_deepanvil_home(home.path());
    let cwd = tempfile::tempdir().unwrap();
    fs::write(cwd.path().join("fixture.txt"), "saved tool output").unwrap();
    let (host, thread) = open_cut_transcript(cwd.path(), HistoryMode::Record).unwrap();
    let id = thread.thread_id().to_string();
    let path = SessionStore::new().load_session(&id).unwrap().path;
    let release = ReleaseMarker(cwd.path().join("release-tool"));
    let connection = surface::SurfaceConnectionId::try_from_bytes(*uuid::Uuid::now_v7().as_bytes()).unwrap();
    let jsonl = thread.jsonl_surface_for_connection(connection).unwrap();
    let surface::AttachResult::FreshAttached { attachment } = jsonl.attach_fresh(surface::FreshAttachRequest {
        request_id: surface_request_id(),
        role: surface::SurfaceAttachmentRole::Jsonl,
        requested_capabilities: BTreeSet::from([
            surface::SurfaceCapability::ReadSnapshot,
            surface::SurfaceCapability::SubmitOperation,
            surface::SurfaceCapability::ControlBoundOperation,
        ]),
        interaction_capabilities: BTreeSet::new(),
    }) else { panic!("attach JSONL client") };
    let legacy_turn_id = surface::LegacyTurnId(surface::DisplayText::new(TurnId::new().to_string()));
    let mut intent = surface_user_turn_intent(&attachment.baseline.snapshot,
        &format!("mock_stream_tool_release_marker {}", serde_json::json!({
            "marker": release.0, "toolPrompt": "read fixture.txt",
        })));
    intent.correlation = surface::OperationIngressCorrelation::JsonlThreadTurn {
        rpc_id_digest: surface_sha256(b"steer recovery"), legacy_turn_id: legacy_turn_id.clone(),
    };
    let requests = crate::provider_turn::observe_provider_requests(&path);
    let reserved = committed_surface_value(attachment.client.reserve_operation(surface_request_id(), intent).unwrap());
    committed_surface_value(attachment.client.admit_reserved(
        surface_request_id(), reserved.operation_id.clone(), reserved.lease.lease_id,
    ).unwrap());
    requests.recv_timeout(SURFACE_TEST_TIMEOUT).unwrap();
    let mut accepted_ids = Vec::new();
    for _ in 0..2 {
        let input = surface_user_turn_intent(&attachment.baseline.snapshot, "identical steer").input.unwrap();
        let reply = host.handle().control_jsonl_turn(
            attachment.client.clone(), surface_request_id(), Some(attachment.client.thread_id().clone()),
            legacy_turn_id.clone(), surface::JsonlTurnControlAction::Steer { input },
        ).unwrap();
        assert!(matches!(reply, surface::JsonlTurnControlResult::Resolved {
            mutation: surface::MutationReply::Committed { value, .. },
        } if value.echo.status == surface::JsonlResolvedTurnControlStatus::Steered));
        let view = fresh_surface_attachment(&thread.surface());
        let steer = view.baseline.snapshot.items.iter().rev().find_map(|item| match item {
            surface::SurfaceItem::UserMessage {
                id, input: surface::SurfaceUserInputState::Resolved {
                    fact: surface::SurfaceResolvedInputFact::Replayable { input, .. },
                }, ..
            } if input.canonical_text.as_str() == "identical steer" => Some(id),
            _ => None,
        }).unwrap();
        accepted_ids.push(serde_json::json!(steer));
    }
    if interrupt {
        use crate::prompt_queue::PromptQueueAction;
        let queue = thread.prompt_queue(PromptQueueAction::List).unwrap();
        thread.prompt_queue(PromptQueueAction::Pause { expected_revision: queue.revision }).unwrap();
        let mut queue = thread.subscribe_prompt_queue();
        host.handle().control_jsonl_turn(
            attachment.client.clone(), surface_request_id(), Some(attachment.client.thread_id().clone()),
            legacy_turn_id, surface::JsonlTurnControlAction::Interrupt,
        ).unwrap();
        wait_for_kept_queue(&mut queue, |queue| queue.items.len() == 2);
        host.shutdown().unwrap();
        let (host, thread) = open_cut_transcript(cwd.path(), HistoryMode::Resume(id)).unwrap();
        assert!(!thread.snapshot().unwrap().messages().iter().any(|message| {
            message.content_str() == Some("identical steer")
        }));
        let queue = thread.prompt_queue(PromptQueueAction::List).unwrap();
        assert!(queue.paused);
        assert_eq!(queue.items.iter().map(|item| item.input.text.as_str()).collect::<Vec<_>>(),
            ["identical steer", "identical steer"]);
        host.shutdown().unwrap();
        return;
    }
    let pending = fs::read(&path).unwrap();
    release.release();
    attachment.client.wait_operation_terminal(surface_request_id(), reserved.operation_id).unwrap();
    host.shutdown().unwrap();
    let whole = fs::read(&path).unwrap();
    let saved_steers = crash_record_lines(&whole).filter(|(_, _, row)| {
        row["type"] == "conversation.message" && row["message"]["content"] == "identical steer"
    }).collect::<Vec<_>>();
    assert_eq!(saved_steers.len(), 2);
    assert_eq!(accepted_ids, saved_steers.iter().map(|(_, _, row)| row["id"].clone()).collect::<Vec<_>>());
    let (offset, line, mut row) = saved_steers[0].clone();
    let mut legacy = whole[..offset].to_vec();
    row["id"] = serde_json::json!(surface::SurfaceItemId::new());
    serde_json::to_writer(&mut legacy, &row).unwrap();
    legacy.push(b'\n');
    for cut in [
        pending.as_slice(), foreground_history_cut(&whole, "Tool", "Completed"),
        &whole[..offset + line.len()], legacy.as_slice(),
    ] {
        fs::write(&path, cut).unwrap();
        for open in 1..=2 {
            let (host, thread) = open_cut_transcript(cwd.path(), HistoryMode::Resume(id.clone())).unwrap();
            let snapshot = thread.snapshot().unwrap();
            let messages = snapshot.messages();
            let steers = messages.iter().enumerate().filter_map(|(index, message)| matches!(message,
                Message::User { content, origin: deepanvil_core::conversation::UserOrigin::Steer, pinned: false, .. }
                    if content == "identical steer"
            ).then_some(index)).collect::<Vec<_>>();
            assert_eq!(steers.len(), 2, "accepted steer messages on open {open}");
            if let Some(last_tool) = messages.iter().rposition(|message| matches!(message, Message::Tool { .. })) {
                assert!(last_tool < steers[0]);
            }
            host.shutdown().unwrap();
        }
    }
}

struct CrashSidecars {
    paths: Vec<PathBuf>,
    snapshots: Arc<Mutex<HashMap<surface::SurfaceCommitId, CrashSidecarContents>>>,
}

impl CrashSidecars {
    fn observe(home: &Path, transcript: &Path, thread_id: &str, goals: bool) -> Self {
        let mut paths = vec![home.join("task-sessions").join(thread_id).join("tasks.json")];
        if goals {
            paths.extend([home.join("goals.sqlite3"), home.join("goals.sqlite3-wal")]);
        }
        let snapshots = Arc::new(Mutex::new(HashMap::new()));
        let observe = Arc::clone(&snapshots);
        let files = paths.clone();
        surface::JsonlSurfaceCommitLedger::observe_prepared_batches_for_test(
            transcript.to_owned(), Some(Box::new(move |batch| {
                let surface::CommitClass::Recorded { commit_id, .. } = &batch.commit_class else {
                    panic!("prepared batch must be recorded");
                };
                let contents = files.iter().map(|file| match fs::read(file) {
                    Ok(bytes) => Some(bytes),
                    Err(error) if error.kind() == io::ErrorKind::NotFound => None,
                    Err(error) => panic!("read {}: {error}", file.display()),
                }).collect();
                observe.lock().unwrap().insert(commit_id.clone(), contents);
            })),
        );
        Self { paths, snapshots }
    }

    fn stop_observing(&self, transcript: &Path) {
        surface::JsonlSurfaceCommitLedger::observe_prepared_batches_for_test(transcript.to_owned(), None);
    }

    fn restore(&self, record: &serde_json::Value) {
        let snapshots = self.snapshots.lock().unwrap();
        let id: surface::SurfaceCommitId = serde_json::from_value(record["commit_id"].clone()).unwrap();
        let Some(snapshot) = snapshots.get(&id) else {
            return;
        };
        for (path, bytes) in self.paths.iter().zip(snapshot) {
            if let Some(bytes) = bytes {
                fs::create_dir_all(path.parent().unwrap()).unwrap();
                fs::write(path, bytes).unwrap();
            } else if let Err(error) = fs::remove_file(path) {
                assert_eq!(error.kind(), io::ErrorKind::NotFound);
            }
        }
    }
}

fn cut_background_transcript(decision: Option<surface::SurfaceAllowDeny>, text_only: bool, sample: bool) {
    let home = tempfile::tempdir().unwrap();
    let _home = crate::history::redirect_test_deepanvil_home(home.path());
    let cwd = tempfile::tempdir().unwrap();
    let (host, thread) = open_cut_transcript(cwd.path(), HistoryMode::Record).unwrap();
    let thread_id = thread.thread_id().to_string();
    let path = SessionStore::new().load_session(&thread_id).unwrap().path;
    let sidecars = CrashSidecars::observe(home.path(), &path, &thread_id, false);
    let handle = thread.surface();
    let origin = fresh_surface_attachment(&handle);
    let release = ReleaseMarker(cwd.path().join("background-release"));
    let prompt = if text_only {
        format!("mock_stream_release_marker {}", release.0.display())
    } else {
        let tool = serde_json::json!({"marker": release.0, "toolPrompt": "task_list"});
        format!("mock_stream_tool_release_marker {tool}")
    };
    let (operation, fence) = admit_surface_turn(&handle, &origin, &prompt);
    committed_surface_value(origin.client.transfer_background(
        surface_request_id(), surface::BackgroundTarget::ActiveGeneration { fence },
    ).unwrap());
    release.release();
    if !text_only {
        let interaction = wait_for_kept_surface_effect(&thread, |snapshot| {
            snapshot.interactions.iter().find(|interaction| {
                interaction.fence.operation_id == operation
                    && interaction.kind == surface::SurfaceInteractionKind::BackgroundApproval
                    && interaction.lifecycle == surface::SurfaceInteractionLifecycle::Requested
            }).map(|interaction| interaction.interaction_id.clone())
        });
        if let Some(decision) = decision {
            detach_surface_attachment(&handle, &origin);
            let responder = fresh_background_approval_attachment(&handle);
            let _ = responder.client.respond_interaction_by_id(
                surface_request_id(), interaction.clone(),
                surface::SurfaceClientInteractionAnswer::UserInput {
                    decision: surface::SurfaceUserInputDecision::Cancel,
                },
            ).unwrap();
            foreground_background_approval_task(&responder, &interaction);
            committed_surface_value(responder.client.respond_interaction_by_id(
                surface_request_id(), interaction,
                surface::SurfaceClientInteractionAnswer::BackgroundApproval {
                    decision, confirmed_mcp_definition_digest: None,
                },
            ).unwrap());
        }
    }
    if text_only || decision.is_some() {
        let terminal = wait_for_kept_surface_effect(&thread, |snapshot| {
            snapshot.operation_history.iter().find(|record| record.operation_id == operation)
                .and_then(|record| record.terminal.as_ref())
                .map(|record| record.terminal.clone())
        });
        assert!(match decision {
            Some(surface::SurfaceAllowDeny::Deny) => matches!(terminal, surface::OperationTerminal::Cancelled { .. }),
            _ => matches!(terminal, surface::OperationTerminal::Succeeded { .. }),
        }, "unexpected background terminal: {terminal:?}");
    }
    sidecars.stop_observing(&path);
    host.shutdown().unwrap();
    cut_prepared_transcript(cwd.path(), &path, &thread_id, sample, |record| {
        !sample || sample_crash_kinds(record, &["Operation.Suspended", "Interaction.Resolved", "Operation.GenerationReserved"])
    }, |record| {
        sidecars.restore(record);
    });
}

#[test]
fn background_text_opens_after_every_prepared_line() {
    cut_background_transcript(None, true, false);
}

#[test]
fn recorded_background_approval_opens_after_sampled_prepares() {
    cut_background_transcript(Some(surface::SurfaceAllowDeny::Allow), false, true);
}

#[test]
#[ignore = "full crash matrix, run by hand"]
fn background_waiting_opens_after_every_prepared_line() {
    cut_background_transcript(None, false, false);
}

#[test]
#[ignore = "full crash matrix, run by hand"]
fn background_allow_opens_after_every_prepared_line() {
    cut_background_transcript(Some(surface::SurfaceAllowDeny::Allow), false, false);
}

#[test]
#[ignore = "full crash matrix, run by hand"]
fn background_deny_opens_after_every_prepared_line() {
    cut_background_transcript(Some(surface::SurfaceAllowDeny::Deny), false, false);
}

#[test]
#[ignore = "full crash matrix, run by hand"]
fn approval_and_interrupt_open_after_every_prepared_line() {
    cut_approval_and_interrupt(false);
}

#[test]
fn recorded_approval_and_interrupt_open_after_sampled_prepares() {
    cut_approval_and_interrupt(true);
}

fn cut_approval_and_interrupt(sample: bool) {
    let home = tempfile::tempdir().unwrap();
    let _home = crate::history::redirect_test_deepanvil_home(home.path());
    let cwd = tempfile::tempdir().unwrap();
    let host = RuntimeHost::start().unwrap();
    let thread = host.start_thread(
        surface_test_config(cwd.path().to_owned(), HistoryMode::Record), "record approval cuts",
    ).unwrap();
    let handle = thread.surface();
    let (send_follow, follows) = mpsc::channel();
    thread.set_prompt_queue_surface_observer(Arc::new(|_: &deepanvil_core::event_schema::EventEnvelope| Ok(())), send_follow);
    for (index, decision) in [Some(surface::SurfaceAllowDeny::Allow), Some(surface::SurfaceAllowDeny::Deny), None].into_iter().enumerate() {
        let name = format!("witness-{index}.txt");
        fs::write(cwd.path().join(&name), "before").unwrap();
        thread.prompt_queue(crate::prompt_queue::PromptQueueAction::Add {
            input: crate::prompt_queue::PromptQueueInput::text(format!("edit {name} :: before => after")),
        }).unwrap();
        let mut follow = follows.recv_timeout(SURFACE_TEST_TIMEOUT).unwrap();
        let operation = follow.operation.clone();
        let approval = collect_requested_surface_interaction(&mut follow.subscription).interaction_id;
        if let Some(decision) = decision {
            committed_surface_value(follow.client.respond_interaction_by_id(
                surface_request_id(), approval, surface::SurfaceClientInteractionAnswer::ToolApproval { decision },
            ).unwrap());
        } else {
            assert!(thread.interrupt_active_with_completion().unwrap().is_some());
        }
        let terminal = wait_for_kept_surface_effect(&thread, |snapshot| {
            snapshot.operation_history.iter().find(|record| record.operation_id == operation)
                .and_then(|record| record.terminal.as_ref())
                .map(|record| record.terminal.clone())
        });
        if let Some(decision) = decision {
            let view = fresh_surface_attachment(&handle);
            assert!(view.baseline.snapshot.interactions.iter().any(|interaction| {
                interaction.fence.operation_id == operation && matches!(
                    &interaction.lifecycle,
                    surface::SurfaceInteractionLifecycle::Resolved { receipt }
                        if receipt.safe_projection == interaction_safe_projection(
                            &surface::SurfaceClientInteractionAnswer::ToolApproval { decision },
                        ),
                )
            }));
        } else {
            assert!(matches!(terminal, surface::OperationTerminal::Cancelled { .. }), "{terminal:?}");
        }
    }
    let thread_id = thread.thread_id().to_string();
    let path = SessionStore::new().load_session(&thread_id).unwrap().path;
    host.shutdown().unwrap();
    cut_prepared_transcript(cwd.path(), &path, &thread_id, sample, |record| {
        !sample || sample_crash_kinds(record, &["Interaction.Requested", "Interaction.Resolved", "Interaction.Cancelled"])
    }, |_| {});
}

#[test]
#[ignore = "full crash matrix, run by hand"]
fn compaction_and_fork_open_after_every_prepared_line() {
    cut_compaction_and_fork(false);
}

#[test]
fn recorded_compaction_and_fork_open_after_sampled_prepares() {
    cut_compaction_and_fork(true);
}

fn cut_compaction_and_fork(sample: bool) {
    let home = tempfile::tempdir().unwrap();
    let _home = crate::history::redirect_test_deepanvil_home(home.path());
    let cwd = tempfile::tempdir().unwrap();
    let (host, thread) = open_cut_transcript(cwd.path(), HistoryMode::Record).unwrap();
    cut_transcript_turn(&thread, "parent conversation").unwrap();
    let parent = thread.thread_id().to_string();
    host.shutdown().unwrap();
    let (host, thread) = open_cut_transcript(cwd.path(), HistoryMode::Fork(parent)).unwrap();
    cut_transcript_turn(&thread, "child conversation").unwrap();
    let handle = thread.surface();
    let attachment = fresh_surface_attachment(&handle);
    let output = committed_surface_value(attachment.client.manual_compact(
        surface_request_id(), attachment.baseline.snapshot.context.revision,
    ).unwrap());
    assert!(matches!(attachment.client.wait_operation_terminal(surface_request_id(), output.operation_id).unwrap(),
        surface::WaitOperationTerminalResult::Terminal { value }
            if matches!(value.terminal, surface::OperationTerminal::Succeeded { .. })));
    let thread_id = thread.thread_id().to_string();
    let path = SessionStore::new().load_session(&thread_id).unwrap().path;
    host.shutdown().unwrap();
    cut_prepared_transcript(cwd.path(), &path, &thread_id, sample, |record| {
        !sample || sample_crash_kinds(record, &["Context", "Operation.Requested"])
    }, |_| {});
}

#[test]
#[ignore = "full crash matrix, run by hand"]
fn queued_and_steered_turns_open_after_every_prepared_line() {
    cut_queued_and_steered_turns(false);
}

#[test]
fn recorded_queued_and_steered_turns_open_after_sampled_prepares() {
    cut_queued_and_steered_turns(true);
}

fn cut_queued_and_steered_turns(sample: bool) {
    let home = tempfile::tempdir().unwrap();
    let _home = crate::history::redirect_test_deepanvil_home(home.path());
    let cwd = tempfile::tempdir().unwrap();
    let (host, thread) = open_cut_transcript(cwd.path(), HistoryMode::Record).unwrap();
    let release = ReleaseMarker(cwd.path().join("release"));
    let turn = thread.start_turn(
        HostedTurnRequest::new(format!("mock_stream_release_marker {}", release.0.display())),
        io::sink(),
    ).unwrap();
    assert!(matches!(turn.steer("one more thing").unwrap(), SteerOperationResult::Accepted { .. }));
    let (send_follow, follows) = mpsc::channel();
    thread.set_prompt_queue_surface_observer(Arc::new(|_: &deepanvil_core::event_schema::EventEnvelope| Ok(())), send_follow);
    thread.prompt_queue(crate::prompt_queue::PromptQueueAction::Add {
        input: crate::prompt_queue::PromptQueueInput::text("queued message"),
    }).unwrap();
    release.release();
    assert_eq!(turn.wait_timeout(SURFACE_TEST_TIMEOUT).unwrap().outcome(),
        &OperationOutcome::Completed(RunStatus::Success));
    let follow = follows.recv_timeout(SURFACE_TEST_TIMEOUT).unwrap();
    assert!(matches!(follow.client.wait_operation_terminal(surface_request_id(), follow.operation).unwrap(),
        surface::WaitOperationTerminalResult::Terminal { value }
            if matches!(value.terminal, surface::OperationTerminal::Succeeded { .. })));
    let thread_id = thread.thread_id().to_string();
    let path = SessionStore::new().load_session(&thread_id).unwrap().path;
    host.shutdown().unwrap();
    cut_prepared_transcript(cwd.path(), &path, &thread_id, false, |record| {
        !sample || sample_crash_kinds(record, &["Operation.Admitted"])
    }, |_| {});
}

#[test]
#[ignore = "full crash matrix, run by hand"]
fn conversation_rewind_opens_after_every_prepared_line() {
    cut_rewound_transcript(deepanvil_core::rewind::RewindMode::Conversation, false);
}

#[test]
#[ignore = "full crash matrix, run by hand"]
fn summarize_from_rewind_opens_after_every_prepared_line() {
    cut_rewound_transcript(deepanvil_core::rewind::RewindMode::SummarizeFrom, false);
}

#[test]
#[ignore = "full crash matrix, run by hand"]
fn summarize_up_to_rewind_opens_after_every_prepared_line() {
    cut_rewound_transcript(deepanvil_core::rewind::RewindMode::SummarizeUpTo, false);
}

#[test]
fn recorded_rewind_opens_after_sampled_prepares() {
    cut_rewound_transcript(deepanvil_core::rewind::RewindMode::Conversation, true);
}

fn cut_rewound_transcript(mode: deepanvil_core::rewind::RewindMode, sample: bool) {
    let home = tempfile::tempdir().unwrap();
    let _home = crate::history::redirect_test_deepanvil_home(home.path());
    let cwd = tempfile::tempdir().unwrap();
    let (host, thread) = open_cut_transcript(cwd.path(), HistoryMode::Record).unwrap();
    cut_transcript_turn(&thread, "keep this").unwrap();
    cut_transcript_turn(&thread, "rewind this").unwrap();
    let checkpoint = thread.list_rewind_checkpoints().unwrap().into_iter()
        .find(|checkpoint| checkpoint.prompt_preview == "rewind this").unwrap();
    let thread_id = thread.thread_id().to_string();
    let path = SessionStore::new().load_session(&thread_id).unwrap().path;
    let before_rewind = fs::metadata(&path).unwrap().len();
    thread.rewind_checkpoint(&checkpoint.message_id, mode, false).unwrap();
    host.shutdown().unwrap();
    let whole = fs::read(&path).unwrap();
    let rewind_revision = crash_record_lines(&whole)
        .filter(|(offset, _, record)| *offset < before_rewind as usize && record["type"] == "runtime.surface_commit.prepared")
        .last().unwrap().2["durable_revision"].as_u64().unwrap();
    cut_prepared_transcript(cwd.path(), &path, &thread_id, sample, |record| {
        !sample || record["durable_revision"].as_u64().unwrap() > rewind_revision
    }, |_| {});
}

#[test]
#[ignore = "full crash matrix, run by hand"]
fn crash_matrix_alarm_turn() {
    cut_alarm_turn(false);
}

#[test]
fn recorded_alarm_opens_after_sampled_prepares() {
    cut_alarm_turn(true);
}

fn cut_alarm_turn(sample: bool) {
    let home = tempfile::tempdir().unwrap();
    let _home = crate::history::redirect_test_deepanvil_home(home.path());
    let cwd = tempfile::tempdir().unwrap();
    let host = RuntimeHost::start().unwrap();
    let mut config = surface_test_config(cwd.path().to_owned(), HistoryMode::Record);
    config.alarms.interactive = true;
    let thread = host.start_thread(config, "alarm crash cuts").unwrap();
    let alarms = thread.alarms().unwrap();
    alarms.set_clock(Arc::new(|| 0));
    let alarm = alarms.set(60_000, "crash matrix alarm").unwrap();
    thread.prompt_queue(crate::prompt_queue::PromptQueueAction::List).unwrap();
    let (send_follow, follows) = mpsc::channel();
    thread.set_prompt_queue_surface_observer(Arc::new(|_: &deepanvil_core::event_schema::EventEnvelope| Ok(())), send_follow);
    alarms.set_clock(Arc::new(move || alarm.due_at_ms));
    let follow = follows.recv_timeout(SURFACE_TEST_TIMEOUT).unwrap();
    assert_eq!(follow.wake, Some(RuntimeWake::Alarm));
    assert!(matches!(follow.client.wait_operation_terminal(surface_request_id(), follow.operation).unwrap(),
        surface::WaitOperationTerminalResult::Terminal { value }
            if matches!(value.terminal, surface::OperationTerminal::Succeeded { .. })));
    let thread_id = thread.thread_id().to_string();
    let path = SessionStore::new().load_session(&thread_id).unwrap().path;
    host.shutdown().unwrap();
    cut_prepared_transcript(cwd.path(), &path, &thread_id, sample, |record| {
        !sample || sample_crash_kinds(record, &["Operation.Admitted"])
    }, |_| {});
}

#[test]
#[ignore = "full crash matrix, run by hand"]
fn crash_matrix_reporting_agent() {
    cut_reporting_agent(false);
}

#[test]
fn recorded_reporting_agent_opens_after_sampled_prepares() {
    cut_reporting_agent(true);
}

fn cut_reporting_agent(sample: bool) {
    let home = tempfile::tempdir().unwrap();
    let _home = crate::history::redirect_test_deepanvil_home(home.path());
    let cwd = tempfile::tempdir().unwrap();
    let host = RuntimeHost::start().unwrap();
    host.handle().keep_subagents_in_process();
    let mut config = surface_test_config(cwd.path().to_owned(), HistoryMode::Record);
    config.approval_mode = ApprovalMode::FullAuto;
    let thread = host.start_thread(config, "reporting agent crash cuts").unwrap();
    let thread_id = thread.thread_id().to_string();
    let path = SessionStore::new().load_session(&thread_id).unwrap().path;
    let sidecars = CrashSidecars::observe(home.path(), &path, &thread_id, false);
    cut_transcript_turn_with_timeout(&thread, "subagent sync mock_usage", SURFACE_TEST_TIMEOUT).unwrap();
    wait_for_kept_surface_effect(&thread, |snapshot| {
        snapshot.subagents.iter().any(|agent| agent.status == surface::SurfaceSubagentStatus::Completed).then_some(())
    });
    sidecars.stop_observing(&path);
    host.shutdown().unwrap();
    cut_prepared_transcript(cwd.path(), &path, &thread_id, sample, |record| {
        !sample || sample_crash_kinds(record, &["Subagent.Started", "Subagent.Completed"])
    }, |record| {
        sidecars.restore(record);
    });
}

#[test]
#[ignore = "full crash matrix, run by hand"]
fn crash_matrix_background_workflow() {
    cut_background_workflow(false);
}

#[test]
fn recorded_background_workflow_opens_after_sampled_prepares() {
    cut_background_workflow(true);
}

fn cut_background_workflow(sample: bool) {
    let home = tempfile::tempdir().unwrap();
    let _home = crate::history::redirect_test_deepanvil_home(home.path());
    let cwd = tempfile::tempdir().unwrap();
    let directory = cwd.path().join(".deepanvil/workflows");
    fs::create_dir_all(&directory).unwrap();
    fs::write(directory.join("crash-workflow.js"),
        "export const meta = { name: 'crash-workflow', description: 'crash fixture', phases: ['main'] };\nexport default 'done';",
    ).unwrap();
    deepanvil_core::config::folder_trust::set_trust_with_config_dir(cwd.path(), home.path(),
        deepanvil_core::config::folder_trust::TrustLevel::Trusted,
    ).unwrap();
    let host = RuntimeHost::start().unwrap();
    let mut config = surface_test_config(cwd.path().to_owned(), HistoryMode::Record);
    config.approval_mode = ApprovalMode::FullAuto;
    let thread = host.start_thread(config, "background workflow crash cuts").unwrap();
    let thread_id = thread.thread_id().to_string();
    let path = SessionStore::new().load_session(&thread_id).unwrap().path;
    let sidecars = CrashSidecars::observe(home.path(), &path, &thread_id, false);
    let attachment = fresh_surface_attachment_with_capabilities(&thread.surface(), BTreeSet::from([
        surface::SurfaceCapability::ReadSnapshot, surface::SurfaceCapability::ManageWorkflow,
    ]));
    let output = committed_surface_value(attachment.client.workflow_control(
        surface_request_id(), surface::WorkflowControlAction::Launch {
            catalog_entry_id: surface::SurfaceCatalogEntryId::try_new("crash-workflow").unwrap(),
            observed_catalog_revision: surface::WorkflowCatalogRevision::try_new(1).unwrap(),
            args: Vec::new(), parent: None,
        },
    ).unwrap());
    assert!(matches!(attachment.client.wait_operation_terminal(surface_request_id(), output.operation_id.unwrap()).unwrap(),
        surface::WaitOperationTerminalResult::Terminal { value }
            if matches!(value.terminal, surface::OperationTerminal::Succeeded { .. })));
    sidecars.stop_observing(&path);
    host.shutdown().unwrap();
    cut_prepared_transcript(cwd.path(), &path, &thread_id, sample, |record| {
        !sample || sample_crash_kinds(record, &["Workflow.Started", "Workflow.PhaseCompleted", "Workflow.Completed"])
    }, |record| {
        sidecars.restore(record);
    });
}

#[test]
#[ignore = "full crash matrix, run by hand"]
fn crash_matrix_goal_continues_and_ends() {
    cut_goal_continuation(false);
}

#[test]
fn recorded_goal_opens_after_sampled_prepares() {
    cut_goal_continuation(true);
}

fn cut_goal_continuation(sample: bool) {
    let home = tempfile::tempdir().unwrap();
    let _home = crate::history::redirect_test_deepanvil_home(home.path());
    let cwd = tempfile::tempdir().unwrap();
    let executor = Arc::new(SurfaceGoalContinueThenUpdateExecutor { calls: AtomicUsize::new(0) });
    let host = RuntimeHost::start_with_executor(executor.clone()).unwrap();
    let thread = host.start_thread(surface_test_config(cwd.path().to_owned(), HistoryMode::Record),
        "goal continuation crash cuts",
    ).unwrap();
    let thread_id = thread.thread_id().to_string();
    let path = SessionStore::new().load_session(&thread_id).unwrap().path;
    let sidecars = CrashSidecars::observe(home.path(), &path, &thread_id, true);
    let attachment = fresh_surface_goal_approval_attachment(&thread.surface());
    let output = committed_surface_value(attachment.client.goal_mutation(
        surface_request_id(), surface::GoalMutationAction::SetAndRun {
            expected_goal: surface::ExpectedGoal::None,
            objective: surface::NonEmptyText::try_new("continue then complete").unwrap(),
            token_budget: None,
            input: supplied_surface_goal_input("make progress, then complete"),
        },
    ).unwrap());
    assert!(matches!(attachment.client.wait_operation_terminal(surface_request_id(), output.operation_id.unwrap()).unwrap(),
        surface::WaitOperationTerminalResult::Terminal { value }
            if matches!(value.terminal, surface::OperationTerminal::Succeeded { .. })));
    assert_eq!(executor.calls.load(Ordering::SeqCst), 2);
    sidecars.stop_observing(&path);
    host.shutdown().unwrap();
    cut_prepared_transcript(cwd.path(), &path, &thread_id, sample, |record| {
        !sample || sample_crash_kinds(record, &["Goal", "Operation.GenerationStopped"])
    }, |record| {
        sidecars.restore(record);
    });
}

#[test]
#[ignore = "full crash matrix, run by hand"]
fn crash_matrix_mixed_tool_calls() {
    cut_mixed_tool_calls(false);
}

#[test]
fn recorded_mixed_tool_calls_open_after_sampled_prepares() {
    cut_mixed_tool_calls(true);
}

fn cut_mixed_tool_calls(sample: bool) {
    let home = tempfile::tempdir().unwrap();
    let _home = crate::history::redirect_test_deepanvil_home(home.path());
    let cwd = tempfile::tempdir().unwrap();
    use std::io::{BufRead, BufReader, Read, Write};
    use std::net::TcpListener;

    fs::write(cwd.path().join("present.txt"), "mixed cut result").unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let mut config = surface_test_config(cwd.path().to_owned(), HistoryMode::Record);
    config.provider = ProviderKind::DeepSeek;
    config.api_key = Some("test-only".into());
    config.base_url = Some(format!("http://{}", listener.local_addr().unwrap()));
    let provider = std::thread::spawn(move || {
        for initial in [true, false] {
            let (mut stream, _) = listener.accept().unwrap();
            stream.set_read_timeout(Some(SURFACE_TEST_TIMEOUT)).unwrap();
            let mut reader = BufReader::new(&mut stream);
            let mut length = None;
            loop {
                let mut line = String::new();
                assert_ne!(reader.read_line(&mut line).unwrap(), 0);
                if line == "\r\n" {
                    break;
                }
                if let Some((name, value)) = line.split_once(':')
                    && name.eq_ignore_ascii_case("content-length")
                {
                    length = Some(value.trim().parse().unwrap());
                }
            }
            let mut request = vec![0; length.unwrap()];
            reader.read_exact(&mut request).unwrap();
            let reply = if initial {
                let calls = ["present.txt", "missing.txt"].map(|path| {
                    serde_json::json!({"path": path}).to_string()
                });
                serde_json::json!({"choices": [{"delta": {"tool_calls": [
                    {"index": 0, "id": "present", "type": "function", "function": {"name": "read_file", "arguments": calls[0]}},
                    {"index": 1, "id": "missing", "type": "function", "function": {"name": "read_file", "arguments": calls[1]}}
                ]}, "finish_reason": "tool_calls"}]})
            } else {
                serde_json::json!({"choices": [{"delta": {"content": "finished the mixed tool batch"}, "finish_reason": "stop"}]})
            };
            let body = format!("data: {reply}\n\ndata: [DONE]\n\n");
            write!(stream, "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
        }
    });
    let host = RuntimeHost::start().unwrap();
    let thread = host.start_thread(config, "mixed tool batch crash cuts").unwrap();
    let thread_id = thread.thread_id().to_string();
    let path = SessionStore::new().load_session(&thread_id).unwrap().path;
    cut_transcript_turn(&thread, "read one present file and one missing file").unwrap();
    provider.join().unwrap();
    let snapshot = fresh_surface_attachment(&thread.surface()).baseline.snapshot;
    assert_eq!(snapshot.tools.len(), 2);
    assert_ne!(snapshot.tools[0].result.as_ref().unwrap().terminal.kind,
        snapshot.tools[1].result.as_ref().unwrap().terminal.kind);
    host.shutdown().unwrap();
    cut_prepared_transcript(cwd.path(), &path, &thread_id, sample, |record| {
        !sample || prepared_event_kinds(record).matches("Tool.Requested").count() == 2
    }, |_| {});
}

#[test]
#[ignore = "full crash matrix, run by hand"]
fn crash_matrix_automatic_compaction_during_turn() {
    cut_automatic_compaction(false);
}

#[test]
fn recorded_automatic_compaction_opens_after_sampled_prepares() {
    cut_automatic_compaction(true);
}

fn cut_automatic_compaction(sample: bool) {
    let home = tempfile::tempdir().unwrap();
    let _home = crate::history::redirect_test_deepanvil_home(home.path());
    let cwd = tempfile::tempdir().unwrap();
    let (host, thread) = open_cut_transcript(cwd.path(), HistoryMode::Record).unwrap();
    fs::write(cwd.path().join("large.txt"), "large read output for compaction\n".repeat(900)).unwrap();
    for index in 1..=4 {
        cut_transcript_turn(&thread, &format!("earlier prompt {index} {}", "prior context ".repeat(700))).unwrap();
    }
    let thread_id = thread.thread_id().to_string();
    let path = SessionStore::new().load_session(&thread_id).unwrap().path;
    host.shutdown().unwrap();

    let host = RuntimeHost::start().unwrap();
    let mut config = surface_test_config(cwd.path().to_owned(), HistoryMode::Resume(thread_id.clone()));
    config.model_runtime.auto_compact_token_limit = Some(5_000);
    config.model_runtime.soft_compact_token_limit = Some(4_000);
    let thread = host.start_thread(config, "automatic compaction crash cuts").unwrap();
    cut_transcript_turn(&thread, "read large.txt").unwrap();
    host.shutdown().unwrap();
    let whole = fs::read(&path).unwrap();
    let (boundary, line, compacted) = crash_record_lines(&whole).find(|(_, _, record)| {
        record["type"] == "context.manual_compaction_snapshot"
    }).expect("the active turn must persist automatic compaction");
    assert!(compacted["before_messages"].is_u64());
    let (_, _, next) = crash_record_lines(&whole[boundary + line.len()..]).find(|(_, _, record)| {
        record["type"] == "runtime.surface_commit.prepared"
    }).expect("prepared line after automatic compaction");
    cut_prepared_transcript(cwd.path(), &path, &thread_id, sample, |record| {
        !sample || record["commit_id"] == next["commit_id"]
    }, |_| {});
}

#[test]
fn recorded_turn_and_idle_esc_open_after_sampled_partial_records() {
    cut_partial_records(true, 0);
}

#[test]
#[ignore = "full crash matrix, run by hand"]
fn crash_matrix_partial_records_odd() {
    cut_partial_records(false, 1);
}

#[test]
#[ignore = "full crash matrix, run by hand"]
fn crash_matrix_partial_records_even() {
    cut_partial_records(false, 0);
}

fn cut_partial_records(sample: bool, parity: usize) {
    let home = tempfile::tempdir().unwrap();
    let _home = crate::history::redirect_test_deepanvil_home(home.path());
    let (cwd, path, thread_id) = recorded_turn_and_idle_esc();
    let whole = fs::read(&path).unwrap();
    let mut failures = Vec::new();
    let mut sampled = HashSet::new();
    let mut cuts = 0;
    for (index, (offset, line, record)) in crash_record_lines(&whole).enumerate().skip(1) {
        let midpoint = if sample {
            matches!(record["type"].as_str(), Some("runtime.surface_commit.prepared" | "runtime.surface_commit.committed" | "conversation.message"))
                && sampled.insert(record["type"].as_str().unwrap().to_owned())
        } else {
            index % 2 == parity
        };
        let mut ends = Vec::new();
        if midpoint {
            ends.push(line.len() / 2);
        }
        if let Some(start) = line.windows(2).position(|bytes| bytes == "é".as_bytes())
            && if sample { sampled.insert("utf8".to_owned()) } else { midpoint }
        {
            ends.push(start + 1);
        }
        for end in ends {
            cuts += 1;
            if let Err(error) = assert_cut_transcript_gets_two_turns(
                cwd.path(), &path, &thread_id, &whole[..offset + end],
            ) {
                failures.push(format!("line {} at byte {end}: {error}", index + 1));
            }
        }
    }
    assert!(cuts > 0);
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[test]
fn recorded_turn_opens_after_sampled_prepared_lines_written_by_recovery() {
    cut_recovery_records(true, 0);
}

#[test]
#[ignore = "full crash matrix, run by hand"]
fn crash_matrix_second_crash_odd() {
    cut_recovery_records(false, 1);
}

#[test]
#[ignore = "full crash matrix, run by hand"]
fn crash_matrix_second_crash_even() {
    cut_recovery_records(false, 0);
}

fn cut_recovery_records(sample: bool, parity: usize) {
    let home = tempfile::tempdir().unwrap();
    let _home = crate::history::redirect_test_deepanvil_home(home.path());
    let (cwd, path, thread_id) = recorded_turn_and_idle_esc();
    let whole = fs::read(&path).unwrap();
    let mut recovery_cuts = 0;
    let mut sampled = HashSet::new();
    let mut failures = Vec::new();
    for (index, (offset, line, record)) in crash_record_lines(&whole).enumerate() {
        if record["type"] != "runtime.surface_commit.prepared" {
            continue;
        }
        let kind = prepared_event_kinds(&record);
        if if sample {
            !matches!(kind.as_str(), "Operation.Requested" | "Operation.GenerationStarted" | "Operation.Terminal")
                || !sampled.insert(kind)
        } else {
            index % 2 != parity
        } {
            continue;
        }
        let first_cut = offset + line.len();
        fs::write(&path, &whole[..first_cut]).unwrap();
        let (host, _) = open_cut_transcript(cwd.path(), HistoryMode::Resume(thread_id.clone()))
            .unwrap_or_else(|error| panic!("initial cut at line {}: {error}", index + 1));
        let recovered = fs::read(&path).unwrap();
        host.shutdown().unwrap();
        for (recovery_line, (offset, line, record)) in crash_record_lines(&recovered).enumerate() {
            if offset < first_cut || record["type"] != "runtime.surface_commit.prepared" {
                continue;
            }
            recovery_cuts += 1;
            if let Err(error) = assert_cut_transcript_gets_two_turns(
                cwd.path(), &path, &thread_id, &recovered[..offset + line.len()],
            ) {
                failures.push(format!("original line {}, recovery line {}: {error}",
                    index + 1, recovery_line + 1));
            }
            if sample {
                break;
            }
        }
    }
    if sample {
        assert_eq!(recovery_cuts, 3);
    } else {
        assert!(recovery_cuts > 0);
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// Runs one turn on the surface as soon as it takes one, and tells whether
/// it succeeded; an error when it takes none within five seconds.
fn next_surface_turn(thread: &RuntimeThreadHandle, prompt: &str) -> Result<bool, String> {
    let started = Instant::now();
    loop {
        let attachment = fresh_surface_attachment(&thread.surface());
        let reserved = attachment.client.reserve_operation(
            surface_request_id(),
            surface_user_turn_intent(&attachment.baseline.snapshot, prompt),
        );
        let admitted = reserved
            .map_err(|error| format!("reserve: {error:?}"))
            .and_then(|reserved| {
                let reserved = committed_surface_value(reserved);
                let operation_id = reserved.operation_id.clone();
                attachment
                    .client
                    .admit_reserved(
                        surface_request_id(),
                        operation_id.clone(),
                        reserved.lease.lease_id,
                    )
                    .map(|_| operation_id)
                    .map_err(|error| format!("admit: {error:?}"))
            });
        match admitted {
            Ok(operation_id) => {
                return match attachment
                    .client
                    .wait_operation_terminal(surface_request_id(), operation_id)
                    .expect("wait turn terminal")
                {
                    surface::WaitOperationTerminalResult::Terminal { value } => Ok(matches!(
                        value.terminal,
                        surface::OperationTerminal::Succeeded { .. }
                    )),
                    _ => Ok(false),
                };
            }
            Err(error) if started.elapsed() > Duration::from_secs(5) => return Err(error),
            Err(_) => std::thread::sleep(Duration::from_millis(50)),
        }
    }
}

/// No try of the end of Esc's Backtrack operation commits, and another
/// commit, a change of the settings, comes before the actor tries again: the
/// end is built again on the surface as it is then, and the next turn runs.
#[test]
fn a_backtracks_end_follows_a_commit_that_came_before_its_retry() {
    let _env = crate::history::lock_test_env();
    let home = tempfile::tempdir().unwrap();
    let _home = crate::history::redirect_test_deepanvil_home(home.path());
    let cwd = tempfile::tempdir().unwrap();
    let host = RuntimeHost::start().expect("start runtime host");
    let thread = host
        .start_thread(
            surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record),
            "a commit before the end",
        )
        .expect("start recorded runtime thread");
    let transcript_path = SessionStore::new()
        .load_session(thread.thread_id())
        .expect("load runtime transcript")
        .path;
    assert_eq!(next_surface_turn(&thread, "first"), Ok(true));
    assert_eq!(next_surface_turn(&thread, "second"), Ok(true));
    let settings = fresh_surface_attachment_with_capabilities(
        &thread.surface(),
        BTreeSet::from([
            surface::SurfaceCapability::ReadSnapshot,
            surface::SurfaceCapability::ManageThreadSettings,
        ]),
    );
    let revision = settings.baseline.snapshot.settings.thread_revision;

    surface::JsonlSurfaceCommitLedger::inject_terminal_append_failures(
        transcript_path,
        SURFACE_SEMANTIC_COMMIT_RETRY_ATTEMPTS,
    );
    let taken_back = thread.backtrack_last_user().expect("Esc");
    assert_eq!(
        taken_back.map(|prompt| prompt.text),
        Some("second".to_string())
    );
    settings
        .client
        .update_settings(
            surface_request_id(),
            revision,
            surface::NonEmptyVec::try_new(vec![surface::RuntimeSettingsPatch::SetReasoning {
                effort: surface::SurfaceReasoningEffort::Low,
            }])
            .unwrap(),
        )
        .expect("change the settings");

    assert_eq!(next_surface_turn(&thread, "third"), Ok(true));
    assert_eq!(
        surface_user_items(&thread),
        2,
        "the first and third turns stay"
    );
    host.shutdown().expect("shutdown runtime host");
}

/// A second Esc while the first one's Backtrack operation is still half
/// written: it finds the ledger held by that batch and starts no operation
/// of its own, so there is none to end once the ledger recovers, and the
/// next turn runs.
#[test]
fn a_second_esc_behind_a_half_written_backtrack_holds_no_later_turn() {
    let _env = crate::history::lock_test_env();
    let home = tempfile::tempdir().unwrap();
    let _home = crate::history::redirect_test_deepanvil_home(home.path());
    let cwd = tempfile::tempdir().unwrap();
    let host = RuntimeHost::start().expect("start runtime host");
    let thread = host
        .start_thread(
            surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record),
            "two backtracks",
        )
        .expect("start recorded runtime thread");
    let transcript_path = SessionStore::new()
        .load_session(thread.thread_id())
        .expect("load runtime transcript")
        .path;
    for prompt in ["first", "second", "third"] {
        assert_eq!(next_surface_turn(&thread, prompt), Ok(true));
    }

    // Longer than both Escs try; then the ledger recovers by itself.
    surface::JsonlSurfaceCommitLedger::inject_admission_checkpoint_failures(transcript_path, 14);
    for expected in ["third", "second"] {
        assert_eq!(
            thread
                .backtrack_last_user()
                .expect("Esc")
                .map(|prompt| prompt.text),
            Some(expected.to_string())
        );
    }

    assert_eq!(next_surface_turn(&thread, "fourth"), Ok(true));
    host.shutdown().expect("shutdown runtime host");
}

/// The person's messages on the thread's surface.
fn surface_user_items(thread: &RuntimeThreadHandle) -> usize {
    fresh_surface_attachment(&thread.surface())
        .baseline
        .snapshot
        .items
        .iter()
        .filter(|item| matches!(item, surface::SurfaceItem::UserMessage { .. }))
        .count()
}

/// How the last Backtrack operation on the surface ended, once it did.
fn ended_backtrack(snapshot: &surface::SurfaceSnapshot) -> Option<surface::OperationTerminal> {
    snapshot
        .operation_history
        .iter()
        .rev()
        .find(|operation| {
            matches!(
                operation.intent.kind,
                surface::OperationKind::Backtrack { .. }
            )
        })
        .and_then(|operation| operation.terminal.as_ref())
        .map(|record| record.terminal.clone())
}

#[test]
fn quitting_while_a_backtrack_cannot_end_returns_promptly() {
    let _env = crate::history::lock_test_env();
    let home = tempfile::tempdir().unwrap();
    let _home = crate::history::redirect_test_deepanvil_home(home.path());
    let cwd = tempfile::tempdir().unwrap();
    let host = RuntimeHost::start().expect("start runtime host");
    let thread = host
        .start_thread(
            surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record),
            "a backtrack that cannot end",
        )
        .expect("start recorded runtime thread");
    let thread_id = thread.thread_id().to_string();
    let transcript_path = SessionStore::new()
        .load_session(thread.thread_id())
        .expect("load runtime transcript")
        .path;
    let attachment = fresh_surface_attachment(&thread.surface());
    assert!(surface_turn_succeeds(&attachment, "first"));
    assert!(surface_turn_succeeds(&attachment, "second"));

    // Every try of the end of Esc's Backtrack operation fails, for as long
    // as the test runs.
    surface::JsonlSurfaceCommitLedger::inject_admission_repair_append_failures(
        transcript_path.clone(),
        usize::MAX,
    );
    assert_eq!(
        thread
            .backtrack_last_user()
            .expect("Esc")
            .map(|prompt| prompt.text),
        Some("second".to_string())
    );

    let (quit_tx, quit_rx) = std::sync::mpsc::channel();
    let quitting = std::thread::spawn(move || {
        let started = Instant::now();
        let quit = host.shutdown();
        let _ = quit_tx.send(started.elapsed());
        quit
    });
    let waited = quit_rx.recv_timeout(Duration::from_secs(10));
    // Let a quit that hangs end, so the test does not.
    surface::JsonlSurfaceCommitLedger::clear_admission_repair_append_failures(
        transcript_path.clone(),
    );
    let quit = quitting.join().expect("quit");
    let waited = waited.expect("quitting returns while the end keeps failing");
    assert!(waited < Duration::from_secs(5), "quitting took {waited:?}");
    // The end stays for the next open, as other recoveries that keep
    // failing do, and quitting says so.
    assert!(
        matches!(
            &quit,
            Err(RuntimeHostError::ThreadStartFailed { message })
                if message == "typed admission repair was retained for cold restart"
        ),
        "{quit:?}"
    );

    // The next open ends the operation, and the next turn runs.
    let host = RuntimeHost::start().expect("start runtime host again");
    let thread = host
        .start_thread(
            surface_test_config(cwd.path().to_path_buf(), HistoryMode::Resume(thread_id)),
            "a backtrack that cannot end",
        )
        .expect("open the conversation again");
    let snapshot = fresh_surface_attachment(&thread.surface())
        .baseline
        .snapshot;
    assert!(
        snapshot.foreground_operation.is_none() && snapshot.queued_operations.is_empty(),
        "{:?}",
        snapshot.foreground_operation
    );
    assert!(ended_backtrack(&snapshot).is_some());
    assert_eq!(surface_user_items(&thread), 1, "the second turn is cut");
    let attachment = fresh_surface_attachment(&thread.surface());
    assert!(surface_turn_succeeds(&attachment, "third"));
    host.shutdown().expect("shutdown runtime host");
}

#[test]
fn a_backtrack_that_cannot_end_as_the_conversation_opens_holds_no_later_turn() {
    let _env = crate::history::lock_test_env();
    let home = tempfile::tempdir().unwrap();
    let _home = crate::history::redirect_test_deepanvil_home(home.path());
    let cwd = tempfile::tempdir().unwrap();
    let host = RuntimeHost::start().expect("start runtime host");
    let thread = host
        .start_thread(
            surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record),
            "a backtrack ended after the open",
        )
        .expect("start recorded runtime thread");
    let thread_id = thread.thread_id().to_string();
    let transcript_path = SessionStore::new()
        .load_session(thread.thread_id())
        .expect("load runtime transcript")
        .path;
    let attachment = fresh_surface_attachment(&thread.surface());
    assert!(surface_turn_succeeds(&attachment, "first"));
    assert!(surface_turn_succeeds(&attachment, "second"));

    // Esc saves its rewind, but no try of the removal commits: the rows stay
    // until the conversation opens again.
    surface::JsonlSurfaceCommitLedger::inject_item_removal_append_failures(
        transcript_path.clone(),
        SURFACE_SEMANTIC_COMMIT_RETRY_ATTEMPTS,
    );
    assert_eq!(
        thread
            .backtrack_last_user()
            .expect("Esc")
            .map(|prompt| prompt.text),
        Some("second".to_string())
    );
    surface::JsonlSurfaceCommitLedger::clear_item_removal_append_failures(transcript_path.clone());
    assert!(matches!(
        ended_backtrack(
            &fresh_surface_attachment(&thread.surface())
                .baseline
                .snapshot
        ),
        Some(surface::OperationTerminal::Failed { .. })
    ));
    assert_eq!(surface_user_items(&thread), 2);
    drop(attachment);
    drop(thread);
    host.shutdown().expect("shutdown runtime host");

    // Opening it again cuts the rows, and no try of that cut's end commits.
    surface::JsonlSurfaceCommitLedger::inject_admission_repair_append_failures(
        transcript_path.clone(),
        SURFACE_SEMANTIC_COMMIT_RETRY_ATTEMPTS,
    );
    let host = RuntimeHost::start().expect("start runtime host again");
    let thread = host
        .start_thread(
            surface_test_config(cwd.path().to_path_buf(), HistoryMode::Resume(thread_id)),
            "a backtrack ended after the open",
        )
        .expect("open the conversation again");
    surface::JsonlSurfaceCommitLedger::clear_admission_repair_append_failures(
        transcript_path.clone(),
    );

    // The actor ends that operation, and the next turn runs.
    wait_for_kept_surface_effect(&thread, |snapshot| {
        matches!(
            ended_backtrack(snapshot),
            Some(surface::OperationTerminal::Succeeded { .. })
        )
        .then_some(())
    });
    assert_eq!(surface_user_items(&thread), 1, "the second turn is cut");
    let attachment = fresh_surface_attachment(&thread.surface());
    assert!(surface_turn_succeeds(&attachment, "third"));
    assert_eq!(
        surface_user_items(&thread),
        2,
        "the first and third turns stay"
    );
    host.shutdown().expect("shutdown runtime host");
}

fn test_absolute_path(name: &str) -> PathBuf {
    std::env::temp_dir().join(name)
}

#[derive(Clone, Copy, Debug)]
enum RecoveryMatrixCase {
    Valid,
    Missing,
    Executing,
    Unsafe,
    Unsupported,
    StaleContext,
}

fn recovery_matrix_fence() -> surface::SurfaceOperationFence {
    surface::SurfaceOperationFence {
        thread_id: surface::SurfaceThreadId::try_from_bytes(*uuid::Uuid::new_v4().as_bytes())
            .unwrap(),
        thread_owner_epoch: surface::ThreadOwnerEpoch::new(1),
        operation_id: surface::SurfaceOperationId::try_from_bytes(
            *uuid::Uuid::now_v7().as_bytes(),
        )
        .unwrap(),
        generation_id: surface::SurfaceGenerationId::new(0),
    }
}

fn recovery_matrix_authority(
    fence: &surface::SurfaceOperationFence,
) -> surface::AuthorityFingerprint {
    surface::AuthorityFingerprint::new(
        fence.operation_id.clone(),
        surface::Sha256Digest::new([1; 32]),
        surface::Sha256Digest::new([2; 32]),
        surface::CanonicalPath::try_new(test_absolute_path("deepanvil-t025-authority")).unwrap(),
        surface::Sha256Digest::new([3; 32]),
        surface::PolicyEpoch::try_new(1).unwrap(),
        surface::Sha256Digest::new([4; 32]),
        surface::Sha256Digest::new([5; 32]),
        surface::Sha256Digest::new([6; 32]),
    )
}

fn recovery_matrix_tool() -> surface::SurfaceToolRequest {
    surface::SurfaceToolRequest {
        tool_call_id: surface::SurfaceToolCallId::try_new("t025-call").unwrap(),
        source_response_id: None,
        turn_id: surface::SurfaceTurnId::new(),
        name: surface::NonEmptyText::try_new("bash").unwrap(),
        action: surface::SurfaceToolAction::Shell,
        target: Some(surface::DisplayText::new("cargo check")),
        raw_arguments: surface::DisplayText::new("{}"),
        arguments_digest: surface::Sha256Digest::new([7; 32]),
    }
}

fn recovery_matrix_request_and_intent(
    kind: surface::SurfaceInteractionKind,
    fence: &surface::SurfaceOperationFence,
) -> (
    surface::SurfaceInteractionRequest,
    surface::DurableInteractionContinuationIntent,
) {
    match kind {
        surface::SurfaceInteractionKind::ToolApproval => {
            let tool = recovery_matrix_tool();
            let authority = recovery_matrix_authority(fence);
            (
                surface::SurfaceInteractionRequest::ToolApproval {
                    tool: tool.clone(),
                    description: surface::DisplayText::new("run check"),
                    preview: None,
                    authority: authority.clone(),
                    mcp_definition_changed: false,
                },
                surface::DurableInteractionContinuationIntent::ToolInvocation(
                    surface::ToolInvocationIntent::before_invocation(tool, authority),
                ),
            )
        }
        surface::SurfaceInteractionKind::PermissionRequest => {
            let tool = recovery_matrix_tool();
            let authority = recovery_matrix_authority(fence);
            let permissions = surface::SurfacePermissionProfile::empty();
            (
                surface::SurfaceInteractionRequest::PermissionRequest {
                    tool_call_id: tool.tool_call_id.clone(),
                    context: surface::SurfacePermissionContext::foreground_for_tool(
                        &tool,
                        surface::SurfacePermissionOrigin::Unknown,
                    ),
                    reason: Some(surface::DisplayText::new("sandbox retry")),
                    permissions: permissions.clone(),
                    authority: authority.clone(),
                },
                surface::DurableInteractionContinuationIntent::PermissionRetry(
                    surface::PermissionRetryIntent::pre_side_effect(
                        tool,
                        permissions,
                        surface::PermissionRetryOverlay::empty(),
                        authority,
                    ),
                ),
            )
        }
        surface::SurfaceInteractionKind::UserInput => {
            let question = surface::NonEmptyText::try_new("continue?").unwrap();
            (
                surface::SurfaceInteractionRequest::UserInput {
                    question: question.clone(),
                    suggestions: vec![surface::DisplayText::new("yes")],
                },
                surface::DurableInteractionContinuationIntent::ContinuationTurn(
                    surface::ContinuationTurnIntent::user_input(
                        surface::NonEmptyText::try_new("t025-user-input").unwrap(),
                        question,
                        vec![surface::DisplayText::new("yes")],
                    ),
                ),
            )
        }
        surface::SurfaceInteractionKind::McpElicitation => {
            let server_name = surface::NonEmptyText::try_new("t025-server").unwrap();
            let request_id = surface::NonEmptyText::try_new("t025-mcp").unwrap();
            let message = surface::DisplayText::new("provide value");
            let request = surface::SurfaceMcpElicitationRequest::Form {
                requested_schema: None,
                supported_schema: None,
            };
            (
                surface::SurfaceInteractionRequest::McpElicitation {
                    server_name: server_name.clone(),
                    server_request_id: request_id.clone(),
                    message: message.clone(),
                    request: request.clone(),
                },
                surface::DurableInteractionContinuationIntent::ContinuationTurn(
                    surface::ContinuationTurnIntent::mcp_elicitation(
                        server_name,
                        request_id,
                        message,
                        request,
                    ),
                ),
            )
        }
        surface::SurfaceInteractionKind::BackgroundApproval => {
            unreachable!("background approval is outside the T025 matrix")
        }
    }
}

fn recovery_matrix_disposition(
    kind: surface::SurfaceInteractionKind,
    capsule: Vec<u8>,
) -> surface::InteractionUnavailableDisposition {
    match kind {
        surface::SurfaceInteractionKind::ToolApproval => {
            surface::InteractionUnavailableDisposition::RestartableToolApproval { capsule }
        }
        surface::SurfaceInteractionKind::PermissionRequest => {
            surface::InteractionUnavailableDisposition::RestartablePermissionRequest { capsule }
        }
        surface::SurfaceInteractionKind::UserInput => {
            surface::InteractionUnavailableDisposition::RestartableUserInput { capsule }
        }
        surface::SurfaceInteractionKind::McpElicitation => {
            surface::InteractionUnavailableDisposition::RestartableMcpElicitation { capsule }
        }
        surface::SurfaceInteractionKind::BackgroundApproval => {
            unreachable!("background approval is outside the T025 matrix")
        }
    }
}

fn recovery_matrix_interaction(
    kind: surface::SurfaceInteractionKind,
    case: RecoveryMatrixCase,
) -> (
    surface::SurfaceInteractionView,
    surface::Sha256Digest,
    Option<ColdRecoveryCheckpointFailure>,
) {
    let interaction_id =
        surface::SurfaceInteractionId::try_from_bytes(*uuid::Uuid::now_v7().as_bytes())
            .unwrap();
    let fence = recovery_matrix_fence();
    let (request, intent) = recovery_matrix_request_and_intent(kind, &fence);
    let captured_fingerprint = surface::Sha256Digest::new([25; 32]);
    let restartable = surface::DurableInteractionContinuationCapsule::try_new_restartable(
        interaction_id.clone(),
        fence.clone(),
        request.clone(),
        captured_fingerprint.clone(),
        intent,
    )
    .unwrap();
    let (capsule, observed_fingerprint, expected) = match case {
        RecoveryMatrixCase::Valid => {
            (restartable.encode().unwrap(), captured_fingerprint, None)
        }
        RecoveryMatrixCase::Missing => {
            let mut value: serde_json::Value =
                serde_json::from_slice(&restartable.encode().unwrap()).unwrap();
            value["intent"] = serde_json::Value::Null;
            (
                serde_json::to_vec(&value).unwrap(),
                captured_fingerprint,
                Some(ColdRecoveryCheckpointFailure::Missing),
            )
        }
        RecoveryMatrixCase::Executing
        | RecoveryMatrixCase::Unsafe
        | RecoveryMatrixCase::Unsupported => {
            let (disposition, expected) = match case {
                RecoveryMatrixCase::Executing => (
                    surface::DurableInteractionContinuationDisposition::Executing,
                    ColdRecoveryCheckpointFailure::Executing,
                ),
                RecoveryMatrixCase::Unsafe => (
                    surface::DurableInteractionContinuationDisposition::Unsafe,
                    ColdRecoveryCheckpointFailure::Unsafe,
                ),
                RecoveryMatrixCase::Unsupported => (
                    surface::DurableInteractionContinuationDisposition::Unsupported,
                    ColdRecoveryCheckpointFailure::Unsupported,
                ),
                _ => unreachable!(),
            };
            let fail_closed =
                surface::DurableInteractionContinuationCapsule::try_new_fail_closed(
                    interaction_id.clone(),
                    fence.clone(),
                    request.clone(),
                    disposition,
                )
                .unwrap();
            (
                fail_closed.encode().unwrap(),
                captured_fingerprint,
                Some(expected),
            )
        }
        RecoveryMatrixCase::StaleContext => (
            restartable.encode().unwrap(),
            surface::Sha256Digest::new([26; 32]),
            Some(ColdRecoveryCheckpointFailure::StaleContext),
        ),
    };
    (
        surface::SurfaceInteractionView {
            interaction_id,
            revision: surface::InteractionRevision::try_new(3).unwrap(),
            fence,
            kind,
            request,
            route: surface::SurfaceInteractionRoute::Unassigned {
                epoch: surface::ResponseRouteEpoch::try_new(7).unwrap(),
            },
            lifecycle: surface::SurfaceInteractionLifecycle::Requested,
            recovery_disposition: recovery_matrix_disposition(kind, capsule),
        },
        observed_fingerprint,
        expected,
    )
}

#[test]
fn cold_recovery_checkpoint_matrix_classifies_all_interactions() {
    let kinds = [
        surface::SurfaceInteractionKind::ToolApproval,
        surface::SurfaceInteractionKind::PermissionRequest,
        surface::SurfaceInteractionKind::UserInput,
        surface::SurfaceInteractionKind::McpElicitation,
    ];
    let cases = [
        RecoveryMatrixCase::Valid,
        RecoveryMatrixCase::Missing,
        RecoveryMatrixCase::Executing,
        RecoveryMatrixCase::Unsafe,
        RecoveryMatrixCase::Unsupported,
        RecoveryMatrixCase::StaleContext,
    ];

    for kind in kinds {
        for case in cases {
            let (interaction, observed_fingerprint, expected) =
                recovery_matrix_interaction(kind, case);
            let actual =
                classify_restartable_cold_recovery_capsule(&interaction, &observed_fingerprint)
                    .err();
            assert_eq!(actual, expected, "kind={kind:?} case={case:?}");
        }
    }
}

#[test]
fn cold_recovery_projection_dispositions_fail_closed() {
    assert_eq!(
        tool_checkpoint_projection_failure(
            surface::ToolInvocationRecoveryDisposition::RestartableBeforeInvocation,
        ),
        None
    );
    assert_eq!(
        tool_checkpoint_projection_failure(
            surface::ToolInvocationRecoveryDisposition::FailClosedStarted,
        ),
        Some(ColdRecoveryCheckpointFailure::Executing)
    );
    assert_eq!(
        tool_checkpoint_projection_failure(
            surface::ToolInvocationRecoveryDisposition::FailClosedExecuting,
        ),
        Some(ColdRecoveryCheckpointFailure::Executing)
    );
    assert_eq!(
        tool_checkpoint_projection_failure(
            surface::ToolInvocationRecoveryDisposition::FailClosedUnsafe,
        ),
        Some(ColdRecoveryCheckpointFailure::Unsafe)
    );
    assert_eq!(
        permission_checkpoint_projection_failure(
            surface::PermissionRetryRecoveryDisposition::RestartablePreSideEffect,
        ),
        None
    );
    assert_eq!(
        permission_checkpoint_projection_failure(
            surface::PermissionRetryRecoveryDisposition::FailClosedExecuting,
        ),
        Some(ColdRecoveryCheckpointFailure::Executing)
    );
    assert_eq!(
        permission_checkpoint_projection_failure(
            surface::PermissionRetryRecoveryDisposition::FailClosedUnsafe,
        ),
        Some(ColdRecoveryCheckpointFailure::Unsafe)
    );
}

#[test]
fn cold_recovery_failure_merge_is_idempotent_and_deterministic() {
    let operation_id = recovery_matrix_fence().operation_id;
    let mut failures = HashMap::new();
    for failure in [
        ColdRecoveryCheckpointFailure::Missing,
        ColdRecoveryCheckpointFailure::Missing,
        ColdRecoveryCheckpointFailure::Unsupported,
        ColdRecoveryCheckpointFailure::Unsafe,
        ColdRecoveryCheckpointFailure::StaleContext,
    ] {
        merge_cold_recovery_checkpoint_failure(&mut failures, operation_id.clone(), failure);
    }
    assert_eq!(failures.len(), 1);
    assert_eq!(
        failures.get(&operation_id),
        Some(&ColdRecoveryCheckpointFailure::Unsafe)
    );
    let diagnostic = failures[&operation_id].diagnostic();
    assert_eq!(
        diagnostic.as_str(),
        "cold recovery rejected durable interaction checkpoint: Unsafe"
    );
    assert!(!diagnostic.as_str().contains("answer"));
}

fn continuation_recovery_fixture() -> (
    surface::SurfaceSnapshot,
    surface::SurfaceInteractionId,
    surface::SurfaceOperationFence,
    surface::SurfaceInteractionResolutionReceipt,
    surface::DurableInteractionContinuationAnswer,
) {
    let config = surface_test_config(
        test_absolute_path("deepanvil-t022-continuation-recovery"),
        HistoryMode::Disabled,
    );
    let snapshot = initial_surface_snapshot(
        surface::SurfaceThreadId::try_from_bytes(*uuid::Uuid::new_v4().as_bytes()).unwrap(),
        surface::SurfaceIncarnation::try_from_bytes(*uuid::Uuid::now_v7().as_bytes()).unwrap(),
        surface::ThreadOwnerEpoch::new(1),
        surface::ThreadPersistence::EphemeralAttached,
        &config,
        "T022 continuation recovery",
        None,
    )
    .unwrap();
    let interaction_id =
        surface::SurfaceInteractionId::try_from_bytes(*uuid::Uuid::now_v7().as_bytes())
            .unwrap();
    let fence = surface::SurfaceOperationFence {
        thread_id: snapshot.thread.thread_id.clone(),
        thread_owner_epoch: snapshot.thread.owner_epoch,
        operation_id: surface::SurfaceOperationId::try_from_bytes(
            *uuid::Uuid::now_v7().as_bytes(),
        )
        .unwrap(),
        generation_id: surface::SurfaceGenerationId::new(0),
    };
    let request = surface::SurfaceInteractionRequest::UserInput {
        question: surface::NonEmptyText::try_new("continue after recovery?").unwrap(),
        suggestions: Vec::new(),
    };
    let capsule = surface::DurableInteractionContinuationCapsule::try_new(
        interaction_id.clone(),
        fence.clone(),
        request,
        surface::Sha256Digest::new([22; 32]),
    )
    .unwrap();
    let receipt = surface::SurfaceInteractionResolutionReceipt {
        response_id: surface::SurfaceResponseId::try_from_bytes(
            *uuid::Uuid::now_v7().as_bytes(),
        )
        .unwrap(),
        receipt_id: surface::SurfaceResponseReceiptId::try_from_bytes(
            *uuid::Uuid::now_v7().as_bytes(),
        )
        .unwrap(),
        kind: surface::SurfaceInteractionKind::UserInput,
        safe_projection: surface::SurfaceInteractionSafeProjection::UserInput {
            answered: true,
        },
    };
    let answer = surface::DurableInteractionContinuationAnswer::try_new(
        &capsule,
        &receipt,
        &surface::SurfaceClientInteractionAnswer::UserInput {
            decision: surface::SurfaceUserInputDecision::Answer(surface::DisplayText::new(
                "continue",
            )),
        },
    )
    .unwrap()
    .unwrap();
    (snapshot, interaction_id, fence, receipt, answer)
}

#[test]
fn continuation_resolution_crash_recovers_pending_durable_answer() {
    let (snapshot, interaction_id, fence, receipt, answer) = continuation_recovery_fixture();
    let resolved = runtime_surface_event_batch(
        &snapshot,
        vec![(
            surface::SurfaceScope::Generation { fence },
            surface::SurfaceEvent::Interaction(surface::InteractionPatch::Resolved {
                interaction_id: interaction_id.clone(),
                expected_revision: surface::InteractionRevision::try_new(1).unwrap(),
                next_revision: surface::InteractionRevision::try_new(2).unwrap(),
                receipt: receipt.clone(),
                continuation: Some(answer.clone()),
            }),
        )],
        None,
    );

    let recovered =
        recovered_continuation_resolutions_from_batches([Ok((true, resolved))]).unwrap();
    let recovered = recovered.get(&interaction_id).unwrap();
    assert_eq!(recovered.receipt, receipt);
    assert_eq!(recovered.answer.as_ref(), Some(&answer));
    assert_eq!(
        recovered.dispatch_state,
        RecoveredContinuationDispatchState::Pending
    );
}

#[test]
fn continuation_started_before_process_start_remains_retryable_with_one_identity() {
    let (mut snapshot, interaction_id, fence, receipt, answer) =
        continuation_recovery_fixture();
    let resolved = runtime_surface_event_batch(
        &snapshot,
        vec![(
            surface::SurfaceScope::Generation { fence },
            surface::SurfaceEvent::Interaction(surface::InteractionPatch::Resolved {
                interaction_id: interaction_id.clone(),
                expected_revision: surface::InteractionRevision::try_new(1).unwrap(),
                next_revision: surface::InteractionRevision::try_new(2).unwrap(),
                receipt: receipt.clone(),
                continuation: Some(answer),
            }),
        )],
        None,
    );
    snapshot.cursor = resolved.cursor_after.clone();
    let identity = surface::DurableInteractionContinuationOperationIdentity::try_new(
        &interaction_id,
        &receipt,
    )
    .unwrap();
    let started = runtime_surface_event_batch(
        &snapshot,
        vec![(
            surface::SurfaceScope::Thread,
            surface::SurfaceEvent::Interaction(
                surface::InteractionPatch::ContinuationDispatchStarted {
                    interaction_id: interaction_id.clone(),
                    expected_revision: surface::InteractionRevision::try_new(2).unwrap(),
                    next_revision: surface::InteractionRevision::try_new(3).unwrap(),
                    receipt_id: receipt.receipt_id.clone(),
                    dispatch_id: identity.dispatch_id().clone(),
                    operation_id: identity.operation_id().clone(),
                    turn_id: identity.turn_id().clone(),
                },
            ),
        )],
        None,
    );

    for batches in [
        vec![resolved.clone(), started.clone()],
        vec![resolved, started.clone(), started],
    ] {
        let recovered = recovered_continuation_resolutions_from_batches(
            batches.iter().cloned().map(|batch| Ok((true, batch))),
        )
        .unwrap();
        assert_eq!(
            recovered.get(&interaction_id).unwrap().dispatch_state,
            RecoveredContinuationDispatchState::Started {
                dispatch_id: identity.dispatch_id().clone(),
                operation_id: identity.operation_id().clone(),
                turn_id: identity.turn_id().clone(),
            }
        );
    }
}

#[test]
fn continuation_cancel_and_decline_do_not_request_dispatch() {
    for receipt in [
        surface::SurfaceInteractionResolutionReceipt {
            response_id: surface::SurfaceResponseId::try_from_bytes(
                *uuid::Uuid::now_v7().as_bytes(),
            )
            .unwrap(),
            receipt_id: surface::SurfaceResponseReceiptId::try_from_bytes(
                *uuid::Uuid::now_v7().as_bytes(),
            )
            .unwrap(),
            kind: surface::SurfaceInteractionKind::UserInput,
            safe_projection: surface::SurfaceInteractionSafeProjection::UserInput {
                answered: false,
            },
        },
        surface::SurfaceInteractionResolutionReceipt {
            response_id: surface::SurfaceResponseId::try_from_bytes(
                *uuid::Uuid::now_v7().as_bytes(),
            )
            .unwrap(),
            receipt_id: surface::SurfaceResponseReceiptId::try_from_bytes(
                *uuid::Uuid::now_v7().as_bytes(),
            )
            .unwrap(),
            kind: surface::SurfaceInteractionKind::McpElicitation,
            safe_projection: surface::SurfaceInteractionSafeProjection::McpElicitation {
                accepted: false,
            },
        },
    ] {
        assert!(!continuation_resolution_requires_dispatch(&receipt));
    }
}

#[cfg(unix)]
#[test]
fn session_listing_does_not_block_host_supervisor() {
    use std::ffi::CString;

    // Needs a private home so the FIFO fixture cannot affect another test,
    // and a lingering FIFO must never be left in the shared home.
    let _env = crate::history::lock_test_env();
    let home = tempfile::tempdir().unwrap();
    let _home = crate::history::redirect_test_deepanvil_home(home.path());
    let sessions = home.path().join("sessions");
    fs::create_dir_all(&sessions).unwrap();
    let fifo = sessions.join("blocked-session.jsonl");
    let fifo_path = CString::new(fifo.as_os_str().as_encoded_bytes()).unwrap();
    assert_eq!(unsafe { libc::mkfifo(fifo_path.as_ptr(), 0o600) }, 0);

    let host = RuntimeHost::start().expect("start runtime host");
    let handle = host.handle();
    let (list_tx, list_rx) = mpsc::sync_channel(1);
    let list_handle = handle.clone();
    let list_request = std::thread::spawn(move || {
        let result = list_handle.jsonl_list_sessions(
            None,
            10,
            ThreadListFilters::active(),
            ThreadSortKey::UpdatedAt,
            SortDirection::Desc,
            None,
        );
        let _ = list_tx.send(result);
    });

    let cwd = tempfile::tempdir().unwrap();
    let (start_tx, start_rx) = mpsc::sync_channel(1);
    let start_handle = handle.clone();
    let start_request = std::thread::spawn(move || {
        let result = start_handle.start_thread(
            surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record),
            "supervisor responsiveness",
        );
        let _ = start_tx.send(result);
    });
    // Wait for the concurrently started thread on a hard deadline rather
    // than a tight wall-clock budget. Session listing is already offloaded
    // to a blocking pool (`dispatch_host_store` -> `spawn_blocking`) and
    // skips non-regular entries via dirent d_type, so it cannot block the
    // host supervisor's control loop; the warm start_thread round-trip
    // (command -> spawn_blocking prepare -> PreparedThreadStart -> reply)
    // completes in ~100ms. On a cold or loaded CI runner that round-trip
    // can exceed 250ms due to runtime/SQLite spin-up and CPU contention,
    // which turned the old fixed 250ms budget into an intermittent
    // failure. A genuine supervisor block (the regression this guards
    // against) never replies, so the deadline still fails loudly instead
    // of flaking on scheduling jitter.
    const SUPERVISOR_RESPONSIVE_START_BUDGET: Duration = Duration::from_secs(5);
    let start_deadline = Instant::now() + SUPERVISOR_RESPONSIVE_START_BUDGET;
    let started_thread = loop {
        let Some(remaining) = start_deadline.checked_duration_since(Instant::now()) else {
            panic!("blocked session listing stalled the host supervisor");
        };
        match start_rx.recv_timeout(remaining) {
            Ok(result) => {
                break result.expect("unrelated runtime thread failed to start");
            }
            Err(mpsc::RecvTimeoutError::Disconnected) => {
                panic!("unrelated runtime thread failed to start");
            }
            Err(mpsc::RecvTimeoutError::Timeout) => continue,
        }
    };
    let started_thread_id = started_thread.thread_id().to_string();

    let page = list_rx
        .recv_timeout(SURFACE_TEST_TIMEOUT)
        .expect("session listing opened a non-regular history entry")
        .expect("session listing failed while ignoring a non-regular history entry");
    assert!(
        page.data
            .iter()
            .all(|summary| summary.thread_id == started_thread_id),
        "session listing returned an entry other than the concurrently created thread: {:?}",
        page.data
            .iter()
            .map(|summary| summary.thread_id.as_str())
            .collect::<Vec<_>>()
    );
    list_request.join().unwrap();
    start_request.join().unwrap();
    host.shutdown().expect("shutdown runtime host");
}

#[derive(Default)]
struct GoalCompletionObserver(Mutex<Vec<deepanvil_core::event_schema::EventEnvelope>>);

impl EventObserver for GoalCompletionObserver {
    fn observe(&self, event: &deepanvil_core::event_schema::EventEnvelope) -> io::Result<()> {
        if event.event_type == deepanvil_core::event_schema::EventType::SessionCompleted {
            self.0.lock().unwrap().push(event.clone());
        }
        Ok(())
    }
}

struct GoalCompletionContextExecutor {
    context: SyncSender<Value>,
    corrupt_history: bool,
}

impl ThreadOperationExecutor for GoalCompletionContextExecutor {
    fn run_turn(
        &self,
        thread: &mut RuntimeThread,
        request: &HostedTurnRequest,
        generation: &GenerationContext,
        events: &mut EventFactory,
        writer: &mut (dyn io::Write + Send),
        cancel: &CancelToken,
    ) -> io::Result<ThreadOperationOutcome> {
        let registry = thread.session().task_registry();
        let child = registry.create_subagent_with_parent(
            "completion blocker".to_string(),
            None,
            request.root_task_id.clone(),
        );
        registry
            .block_summary_with_usage(
                &child.id,
                deepanvil_core::goal_runtime::BlockerSummary {
                    question: None,
                    kind: deepanvil_core::goal_runtime::BlockerKind::MissingAuthority,
                    summary: "child still needs write permission".to_string(),
                    fingerprint: "goal-completion-context".to_string(),
                    evidence: Vec::new(),
                },
                None,
            )
            .map_err(io::Error::other)?;
        if self.corrupt_history {
            let path = thread
                .session_mut()
                .runtime_parts()
                .writer
                .unwrap()
                .path()
                .to_path_buf();
            // Keep event appends writable but remove the required metadata;
            // the real durable completion must reject this truncated log.
            let raw = fs::read_to_string(&path)?;
            let (_, records) = raw.split_once('\n').expect("history metadata line");
            fs::write(&path, records)?;
        }
        // Execute the real controller, which records completion context even
        // though GoalRun suppresses its own session.completed event.
        let outcome = LegacyThreadOperationExecutor
            .run_turn(thread, request, generation, events, writer, cancel)?;
        let mut context = serde_json::json!({});
        thread.session().apply_completion_context(&mut context);
        self.context.send(context).unwrap();
        Ok(outcome)
    }
}

fn assert_goal_run_completion_context(
    prompt: &str,
    plan_mode: bool,
    corrupt_history: bool,
    status: RunStatus,
) {
    let _env = crate::history::lock_test_env();
    let home = tempfile::tempdir().unwrap();
    let _home = crate::history::redirect_test_deepanvil_home(home.path());
    let cwd = tempfile::tempdir().unwrap();
    fs::write(cwd.path().join("note.txt"), "before").unwrap();
    let (context_tx, context_rx) = mpsc::sync_channel(1);
    let host = RuntimeHost::start_with_executor(Arc::new(GoalCompletionContextExecutor {
        context: context_tx,
        corrupt_history,
    }))
    .unwrap();
    let mut config = surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record);
    if plan_mode {
        config.approval_mode = ApprovalMode::Plan;
    }
    let thread = host
        .start_thread(config, "Goal completion context")
        .unwrap();
    let session_id = thread.session_id().unwrap().to_string();
    let runtime = thread.goal_runtime().unwrap();
    runtime
        .create(CreateGoalInput {
            session_id: session_id.clone(),
            objective: "inspect note.txt".to_string(),
            token_budget: None,
            now: 1,
        })
        .unwrap();
    let observer = Arc::new(GoalCompletionObserver::default());
    let operation = thread
        .start_turn(
            HostedTurnRequest::new(prompt)
                .with_operation_kind(HostedOperationKind::GoalRun)
                .with_goal_tools(true)
                .with_goal_usage_tracking(true)
                .with_session_completed_event(false)
                .with_event_observer(observer.clone()),
            io::sink(),
        )
        .unwrap();
    let terminal = operation.wait_timeout(SURFACE_TEST_TIMEOUT).unwrap();
    let context = context_rx.recv_timeout(SURFACE_TEST_TIMEOUT).unwrap();
    let completed = observer.0.lock().unwrap().clone();
    host.shutdown().unwrap();
    assert_eq!(terminal.outcome(), &OperationOutcome::Completed(status));
    assert_eq!(completed.len(), 1, "GoalRun must publish one completion");
    assert_eq!(context["resumable"], !corrupt_history);
    if corrupt_history {
        assert_eq!(context["resume_unavailable_reason"], "history_write_failed");
        assert!(context["resume"].is_null());
    } else {
        assert_eq!(context["resume"]["session_id"], session_id);
    }
    assert_eq!(context["blockers"].as_array().unwrap().len(), 1);
    assert_eq!(
        completed[0].payload["resumable"], context["resumable"],
        "GoalRun completion lost the controller's durable recovery context"
    );
    for key in [
        "resume",
        "resume_unavailable_reason",
        "workspace_observation",
        "blockers",
    ] {
        assert_eq!(
            completed[0].payload.get(key),
            context.get(key),
            "lost {key}"
        );
    }
    #[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
    {
        assert_eq!(context["workspace_observation"]["complete"], true);
        assert_eq!(context["workspace_observation"]["changed"], false);
    }
}

#[test]
fn goal_run_failed_completion_preserves_controller_context() {
    assert_goal_run_completion_context("mock_fail", false, false, RunStatus::Failed);
}

#[test]
fn goal_run_rejected_continuation_preserves_controller_context() {
    // A successful real read reaches legacy continuation admission. Plan
    // mode rejects the successor and clears goal context before completion.
    assert_goal_run_completion_context("read note.txt", true, false, RunStatus::Success);
}

#[test]
fn goal_run_failed_history_reports_actual_unavailable_reason() {
    assert_goal_run_completion_context("mock_fail", false, true, RunStatus::Failed);
}

#[test]
fn a_typed_steer_resets_the_shared_alarm_wake_count() {
    let cwd = tempfile::tempdir().unwrap();
    let marker = cwd.path().join("release");
    let mut config = surface_test_config(cwd.path().to_path_buf(), HistoryMode::Disabled);
    config.alarms.interactive = true;
    let host = RuntimeHost::start().unwrap();
    let thread = host.start_thread(config, "steer during a turn").unwrap();
    let store = thread.alarms().unwrap();
    let now = Arc::new(Mutex::new(0));
    let clock = Arc::clone(&now);
    store.set_clock(Arc::new(move || *clock.lock().unwrap()));
    let operation = thread
        .start_turn(
            HostedTurnRequest::new(format!("mock_stream_release_marker {}", marker.display())),
            io::sink(),
        )
        .unwrap();
    let alarm = store.set(60_000, "check CI").unwrap();
    *now.lock().unwrap() = alarm.due_at_ms;
    assert!(store.try_count_due_wake());
    assert_eq!(store.unattended_wakes(), 1);
    store.set_hold(Some(AlarmHold::Interrupted));
    let steered = operation.steer("one more thing").unwrap();
    let after_steer = (store.unattended_wakes(), store.view().hold);
    std::fs::write(marker, "").unwrap();
    let terminal = operation.wait_timeout(SURFACE_TEST_TIMEOUT).unwrap();
    assert!(matches!(steered, SteerOperationResult::Accepted { .. }));
    assert_eq!(after_steer, (0, None));
    assert_eq!(
        terminal.outcome(),
        &OperationOutcome::Completed(RunStatus::Success)
    );
    host.shutdown().unwrap();
}

fn alarm_gate_actor(cwd: &std::path::Path) -> (RuntimeHost, ThreadActor) {
    let mut config = surface_test_config(cwd.to_path_buf(), HistoryMode::Disabled);
    config.alarms.interactive = true;
    let host = RuntimeHost::start().unwrap();
    let handle = host.start_thread(config.clone(), "fixture handle").unwrap();
    let thread = RuntimeThread::start(&config, "alarm gate").unwrap();
    // This actor gets its own alarm store and is driven directly by the test.
    let actor = ThreadActor::new(
        thread,
        config,
        handle,
        Arc::new(LegacyThreadOperationExecutor),
        1,
        None,
        Duration::from_secs(30),
        0,
    );
    (host, actor)
}

#[test]
fn an_alarm_waits_for_a_blocking_goal() {
    let cwd = tempfile::tempdir().unwrap();
    let (host, mut actor) = alarm_gate_actor(cwd.path());
    let store = actor.handle.alarms().unwrap();
    let now = Arc::new(Mutex::new(0));
    let clock = Arc::clone(&now);
    store.set_clock(Arc::new(move || *clock.lock().unwrap()));
    let alarm = store.set(60_000, "check CI").unwrap();
    actor
        .handle
        .prompt_queue_dispatch_ready
        .store(true, Ordering::Release);
    let (follows, _received) = mpsc::channel();
    actor.handle.set_prompt_queue_surface_observer(
        Arc::new(|_: &deepanvil_core::event_schema::EventEnvelope| Ok(())),
        follows,
    );
    assert!(actor.goal_controller.begin_blocking());
    *now.lock().unwrap() = alarm.due_at_ms;
    actor.try_wake_for_due_alarms();
    assert_eq!(store.due(), [alarm.clone()]);
    assert_eq!(store.unattended_wakes(), 0);
    actor.goal_controller.finish_blocking();
    let runtime = Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let _runtime = runtime.enter();
    actor.try_wake_for_due_alarms();
    assert_eq!(store.unattended_wakes(), 1);
    assert_eq!(actor.last_alarm_wake_due, [alarm.id]);
    assert!(actor.active.is_some());
    host.shutdown().unwrap();
}

#[test]
fn an_alarm_waits_for_a_queued_prompt() {
    use crate::prompt_queue::{PromptQueueAction, PromptQueueInput};

    let cwd = tempfile::tempdir().unwrap();
    let (host, mut actor) = alarm_gate_actor(cwd.path());
    let store = actor.handle.alarms().unwrap();
    let now = Arc::new(Mutex::new(0));
    let clock = Arc::clone(&now);
    store.set_clock(Arc::new(move || *clock.lock().unwrap()));
    let alarm = store.set(60_000, "check CI").unwrap();
    actor
        .handle
        .prompt_queue_dispatch_ready
        .store(true, Ordering::Release);
    let (follows, received) = mpsc::channel();
    actor.handle.set_prompt_queue_surface_observer(
        Arc::new(|_: &deepanvil_core::event_schema::EventEnvelope| Ok(())),
        follows,
    );
    assert!(actor.can_wake_idle_thread());
    // Mutate this actor's queue directly, before its dispatch loop can run.
    let queue = actor
        .apply_prompt_queue_action(PromptQueueAction::Add {
            input: PromptQueueInput::text("queued first"),
        })
        .unwrap();
    assert!(!queue.paused);
    assert_eq!(queue.items.len(), 1);
    *now.lock().unwrap() = alarm.due_at_ms;
    actor.try_wake_for_due_alarms();
    assert!(actor.active.is_none());
    assert!(matches!(
        received.try_recv(),
        Err(mpsc::TryRecvError::Empty)
    ));
    assert_eq!(store.unattended_wakes(), 0);
    assert_eq!(store.due(), [alarm]);
    host.shutdown().unwrap();
}

#[test]
fn a_due_alarm_wakes_before_finished_agents_when_a_surface_attaches() {
    let cwd = tempfile::tempdir().unwrap();
    let (host, mut actor) = alarm_gate_actor(cwd.path());
    let store = actor.handle.alarms().unwrap();
    store.set_clock(Arc::new(|| 0));
    let alarm = store.set(60_000, "check CI").unwrap();
    store.set_clock(Arc::new(move || alarm.due_at_ms));
    let registry = actor
        .state
        .as_ref()
        .unwrap()
        .thread
        .session()
        .task_registry();
    let agent = registry.create_subagent("survey the crate".to_string(), None);
    registry.mark_subagent_result_pending(&agent.id);
    registry
        .complete(&agent.id, "survey the crate: done".to_string())
        .unwrap();
    assert_eq!(
        registry.root_subagent_results_that_wake_parent(),
        [agent.id]
    );
    actor
        .handle
        .prompt_queue_dispatch_ready
        .store(true, Ordering::Release);
    assert!(!actor.can_wake_idle_thread());

    let runtime = Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let _runtime = runtime.enter();
    actor.try_idle_wakes(|handle| {
        handle.set_prompt_queue_event_observer(Arc::new(
            |_: &deepanvil_core::event_schema::EventEnvelope| Ok(()),
        ));
    });
    assert_eq!(
        actor
            .active
            .as_ref()
            .map(|active| active.request.prompt.as_str()),
        None,
        "attaching between checks must defer the wake to the next pass"
    );
    assert_eq!(store.unattended_wakes(), 0);

    actor.try_idle_wakes(|_| {});
    assert_eq!(
        actor.active.as_ref().unwrap().request.prompt,
        ALARM_WAKE_PROMPT
    );
    assert_eq!(store.unattended_wakes(), 1);
    assert_eq!(actor.last_alarm_wake_due, [alarm.id]);
    host.shutdown().unwrap();
}

#[test]
fn goal_store_wait_does_not_block_thread_actor() {
    let _env = crate::history::lock_test_env();
    let home = tempfile::tempdir().unwrap();
    let _home = crate::history::redirect_test_deepanvil_home(home.path());
    let cwd = tempfile::tempdir().unwrap();
    let host = RuntimeHost::start().expect("start runtime host");
    let thread = host
        .handle()
        .start_thread(
            surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record),
            "goal actor responsiveness",
        )
        .expect("start runtime thread");
    let session_id = thread
        .session_id()
        .expect("recorded thread has a session id")
        .to_string();
    let runtime = thread.goal_runtime().expect("initialize Goal runtime");
    let delayed = runtime
        .delay_for_test(Duration::from_millis(200))
        .expect("start blocking Goal request");

    let goal_thread = thread.clone();
    let (started_tx, started_rx) = mpsc::sync_channel(1);
    let goal_request = std::thread::spawn(move || {
        goal_thread.set_goal_with_started(
            &session_id,
            "a responsive Goal command".to_string(),
            1,
            started_tx,
        )
    });
    started_rx
        .recv_timeout(Duration::from_secs(1))
        .expect("ThreadActor entered the Goal command");
    let snapshot_thread = thread.clone();
    let (snapshot_tx, snapshot_rx) = mpsc::sync_channel(1);
    let snapshot_request = std::thread::spawn(move || {
        let _ = snapshot_tx.send(snapshot_thread.snapshot());
    });
    let snapshot = snapshot_rx.recv_timeout(Duration::from_millis(100));

    delayed.join().unwrap();
    goal_request.join().unwrap().expect("Goal command settles");
    snapshot_request.join().unwrap();
    host.shutdown().expect("shutdown runtime host");
    assert!(
        matches!(snapshot, Ok(Ok(_))),
        "Goal Store wait stalled ThreadActor snapshot"
    );
}

#[test]
fn abandoned_ephemeral_reservation_expires_and_reaps_actor() {
    let cwd = tempfile::tempdir().unwrap();
    let host = RuntimeHost::start().unwrap();
    let mut request = RuntimeThreadStartRequest::new(
        surface_test_config(cwd.path().to_path_buf(), HistoryMode::Disabled),
        "abandoned stateless reservation",
    )
    .with_ephemeral_non_catalogued_one_shot(surface::FirstOperationCompletionPolicy::Terminal);
    request.ephemeral_reservation_timeout = Duration::from_millis(20);
    let thread = host
        .surface_handle()
        .start_thread_with_request(request)
        .unwrap();
    let attachment = fresh_surface_attachment(&thread.surface());
    let mut intent =
        surface_user_turn_intent(&attachment.baseline.snapshot, "abandoned stateless input");
    intent.replayability = surface::ReplayabilityRequest::NonReplayable {
        reason: surface::NonReplayableReason::HistoryDisabled,
    };
    let reserved = committed_surface_value(
        attachment
            .client
            .reserve_operation(surface_request_id(), intent)
            .unwrap(),
    );

    let terminal = attachment
        .client
        .wait_operation_terminal(surface_request_id(), reserved.operation_id)
        .unwrap();
    assert!(matches!(
        terminal,
        surface::WaitOperationTerminalResult::Terminal { value }
            if matches!(
                value.terminal,
                surface::OperationTerminal::NotAdmitted {
                    reason: surface::NotAdmittedReason::ReservationExpired,
                }
            )
    ));
    let deadline = Instant::now() + SURFACE_TEST_TIMEOUT;
    while thread.is_available() && Instant::now() < deadline {
        std::thread::yield_now();
    }
    assert!(!thread.is_available());
    host.shutdown().unwrap();
}

#[test]
fn exhausted_ephemeral_close_commit_failure_reaps_actor_and_seals_subscription() {
    let cwd = tempfile::tempdir().unwrap();
    let host = RuntimeHost::start().unwrap();
    let mut request = RuntimeThreadStartRequest::new(
        surface_test_config(cwd.path().to_path_buf(), HistoryMode::Disabled),
        "failed stateless close barrier",
    )
    .with_ephemeral_non_catalogued_one_shot(surface::FirstOperationCompletionPolicy::Terminal);
    request.ephemeral_close_commit_failures = SURFACE_SEMANTIC_COMMIT_RETRY_ATTEMPTS;
    let thread = host
        .surface_handle()
        .start_thread_with_request(request)
        .unwrap();
    let attachment = fresh_surface_attachment(&thread.surface());
    let mut subscription = thread
        .surface()
        .claim_subscription(&attachment.subscription)
        .unwrap();
    let mut intent =
        surface_user_turn_intent(&attachment.baseline.snapshot, "finish before close failure");
    intent.replayability = surface::ReplayabilityRequest::NonReplayable {
        reason: surface::NonReplayableReason::HistoryDisabled,
    };
    let reserved = committed_surface_value(
        attachment
            .client
            .reserve_operation(surface_request_id(), intent)
            .unwrap(),
    );
    let _ = attachment
        .client
        .admit_reserved(
            surface_request_id(),
            reserved.operation_id.clone(),
            reserved.lease.lease_id,
        )
        .unwrap();
    assert!(matches!(
        attachment
            .client
            .wait_operation_terminal(surface_request_id(), reserved.operation_id)
            .unwrap(),
        surface::WaitOperationTerminalResult::Terminal { .. }
    ));

    let deadline = Instant::now() + SURFACE_TEST_TIMEOUT;
    let mut sealed = false;
    while Instant::now() < deadline {
        if matches!(
            subscription.recv_timeout(Duration::from_millis(20)),
            Some(surface::SurfaceSubscriptionItem::Sealed {
                reason: surface::SurfaceSubscriptionSealReason::ThreadClosed,
            })
        ) {
            sealed = true;
            break;
        }
        if !thread.is_available() {
            std::thread::yield_now();
        }
    }
    let became_unavailable = !thread.is_available();

    let (shutdown_tx, shutdown_rx) = mpsc::sync_channel(1);
    std::thread::spawn(move || {
        let _ = shutdown_tx.send(host.shutdown());
    });
    let shutdown = shutdown_rx
        .recv_timeout(SURFACE_TEST_TIMEOUT)
        .expect("runtime host shutdown hung after close failure");

    assert!(
        became_unavailable,
        "failed close barrier left actor available"
    );
    assert!(sealed, "failed close barrier left subscription open");
    assert!(
        shutdown.is_ok(),
        "runtime host shutdown failed: {shutdown:?}"
    );
}

#[test]
fn surface_stream_redaction_is_chunk_boundary_safe() {
    assert_eq!(
        crate::runtime_actor::generation_context::stable_surface_stream_prefix_len(
            "restart-partial",
        ),
        "restart-partial".len(),
        "ordinary partial streams remain durable before completion"
    );
    for (chunks, secrets) in [
        (
            vec!["prefix sk", "-test-stream-secret-1234567890 suffix"],
            vec!["sk-test-stream-secret-1234567890"],
        ),
        (
            vec!["sk-", "opaquevalue1234567890 "],
            vec!["opaquevalue1234567890"],
        ),
        (
            vec!["api_", "key=opaque-value-1234567890 ", "suffix"],
            vec!["opaque-value-1234567890"],
        ),
        (
            vec![
                "authorization: ",
                "\"opaque-bearer-value-1234567890\" suffix",
            ],
            vec!["opaque-bearer-value-1234567890"],
        ),
        (
            vec!["password=", "opaque-password-value-1234567890", " suffix"],
            vec!["opaque-password-value-1234567890"],
        ),
    ] {
        let raw = chunks.concat();
        let expected = crate::thread_store::redact_sensitive_text(&raw);
        let mut tail = String::new();
        let mut projected = String::new();
        for chunk in chunks {
            tail.push_str(chunk);
            let stable_len =
                crate::runtime_actor::generation_context::stable_surface_stream_prefix_len(
                    &tail,
                );
            if stable_len > 0 {
                let stable = tail.drain(..stable_len).collect::<String>();
                projected.push_str(&crate::thread_store::redact_sensitive_text(&stable));
            }
        }
        projected.push_str(&crate::thread_store::redact_sensitive_text(&tail));

        assert_eq!(projected, expected);
        for secret in secrets {
            assert!(!projected.contains(secret));
        }
    }
}

struct GatedSuccessExecutor {
    entered: SyncSender<()>,
    release: Mutex<Receiver<()>>,
}

struct SuspendThenResumeExecutor {
    calls: AtomicUsize,
    entered: SyncSender<usize>,
}

/// Like `SuspendThenResumeExecutor`, but each run also reports whether its
/// turn offers `ask_user_question`.
struct SuspendThenReportQuestionOfferExecutor {
    calls: AtomicUsize,
    offered: SyncSender<(usize, bool)>,
}

struct CancelAwareShutdownExecutor {
    entered: SyncSender<()>,
    cancel_observed: SyncSender<()>,
    completed: SyncSender<()>,
}

#[cfg(unix)]
struct ForegroundTaskTreeCancelExecutor {
    ready: SyncSender<ForegroundTaskTreeFixture>,
}

#[cfg(unix)]
struct ForegroundTaskTreeFixture {
    registry: TaskRegistry,
    root_id: String,
    child_id: String,
    grandchild_id: String,
    detached_id: String,
    child_pid: u32,
    grandchild_pid: u32,
    detached_pid: u32,
}

#[cfg(unix)]
impl Drop for ForegroundTaskTreeFixture {
    fn drop(&mut self) {
        let _ = self.registry.request_stop_tree(&self.root_id);
        let _ = self.registry.request_stop(&self.detached_id);
    }
}

struct QueuedInteractionShutdownExecutor {
    entered: SyncSender<()>,
    release_interaction: Mutex<Receiver<()>>,
    interaction_result: SyncSender<io::Result<Option<String>>>,
    completed: SyncSender<()>,
}

struct RoundRobinShutdownExecutor {
    entered: SyncSender<String>,
    completed: SyncSender<String>,
}

struct DispatchFairShutdownExecutor {
    entered: SyncSender<String>,
    shutdown_observed: SyncSender<String>,
    completed: SyncSender<String>,
    blocked_release: Mutex<Receiver<()>>,
}

struct ExactSelectorUserInputExecutor {
    answer_tx: SyncSender<Option<String>>,
}

struct HeadlessMcpInteractionExecutor {
    response_tx: SyncSender<deepanvil_mcp::McpElicitationResponse>,
}

struct SequentialUserInputExecutor {
    first_answer_tx: SyncSender<Option<String>>,
    second_answer_tx: SyncSender<Option<String>>,
    continue_second: Mutex<Receiver<()>>,
}

struct ImmediateSecondUserInputExecutor {
    first_answer_tx: SyncSender<Option<String>>,
    second_result_tx: SyncSender<io::Result<Option<String>>>,
}

struct SlowSubscriberUserInputExecutor {
    entered: SyncSender<()>,
    release: Mutex<Receiver<()>>,
    answer_tx: SyncSender<Option<String>>,
}

fn user_input_text(
    response: Option<crate::lifecycle::RuntimeUserInputResponse>,
) -> Option<String> {
    match response {
        Some(crate::lifecycle::RuntimeUserInputResponse::Chat { message }) => Some(message),
        Some(crate::lifecycle::RuntimeUserInputResponse::Submitted { answers }) => {
            answers.into_iter().flat_map(|answer| answer.answers).next()
        }
        None => None,
    }
}

struct ProviderResponseCheckpointRetryExecutor;

struct RetainedCapabilityShutdownExecutor {
    result: SyncSender<(bool, io::ErrorKind)>,
}

struct WrongKindCapabilityExecutor {
    result: SyncSender<io::ErrorKind>,
}

struct OutputWriterExecutor;

struct SurfaceGoalUpdateExecutor;

struct SurfaceGoalContinueThenUpdateExecutor {
    calls: AtomicUsize,
}

struct SurfaceGoalPlanThenUpdateExecutor {
    calls: AtomicUsize,
}

/// Records whether each turn offers `ask_user_question`, then runs `inner`.
struct QuestionOfferRecordingExecutor<E> {
    inner: E,
    offers: Mutex<Vec<bool>>,
}

struct SurfaceGoalCostBudgetExecutor;

struct SurfaceGoalApprovalExecutor {
    marker_path: PathBuf,
}

struct SharedOutputWriter(Arc<Mutex<Vec<u8>>>);

impl io::Write for SharedOutputWriter {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        self.0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .extend_from_slice(buffer);
        Ok(buffer.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

struct SettingsConfigExecutor {
    observed_model: SyncSender<String>,
}

struct SettingsConfigSnapshotExecutor {
    observed: SyncSender<(String, ApprovalMode, deepanvil_core::config::ReasoningEffort)>,
}

struct DynamicExecutionPolicyExecutor {
    observed: SyncSender<(
        u64,
        ApprovalMode,
        deepanvil_core::capability::ExecutionProfile,
        crate::shell_session::ShellSandboxMode,
    )>,
    release: Mutex<Receiver<()>>,
}

#[derive(Clone, Copy)]
enum ExactSelectorCorruption {
    Revision,
    ResponseToken,
    RouteEpoch,
    OperationFence,
    GrantToken,
}

struct HeldToolImageExecutor {
    recorded: SyncSender<()>,
    release: Mutex<Receiver<()>>,
}

impl ThreadOperationExecutor for HeldToolImageExecutor {
    fn run_turn(
        &self,
        thread: &mut RuntimeThread,
        _request: &HostedTurnRequest,
        _generation: &GenerationContext,
        _events: &mut EventFactory,
        _writer: &mut (dyn io::Write + Send),
        _cancel: &CancelToken,
    ) -> io::Result<ThreadOperationOutcome> {
        let image = deepanvil_core::tool_images::tool_image(
            "image/png",
            "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII=".to_string(),
        ).unwrap();
        let request = deepanvil_core::tool_types::ToolRequest {
            id: "running-call".to_string(),
            name: deepanvil_core::tool_types::ToolName::ReadFile,
            action: deepanvil_core::approval_types::ActionKind::Read,
            target: None,
            raw_arguments: None,
        };
        let result = deepanvil_core::tool_types::ToolResult::completed(
            &request,
            "[1 image attached]".to_string(),
            false,
        )
        .with_images(vec![image]);
        assert!(thread.session().surface_commit_path().is_none());
        crate::session::record_tool_result_for_agent(
            thread.session_mut().conversation_mut(),
            None,
            &result,
            false,
        )?;
        self.recorded.send(()).unwrap();
        self.release
            .lock()
            .unwrap()
            .recv_timeout(SURFACE_TEST_TIMEOUT)
            .unwrap();
        thread.lifecycle_mut().finish_task(RunStatus::Success);
        Ok(RunStatus::Success.into())
    }
}

#[test]
fn tool_result_images_are_live_during_an_active_turn_without_history() {
    let cwd = tempfile::tempdir().unwrap();
    let (recorded_tx, recorded_rx) = mpsc::sync_channel(1);
    let (release_tx, release_rx) = mpsc::sync_channel(1);
    let host = RuntimeHost::start_with_executor(Arc::new(HeldToolImageExecutor {
        recorded: recorded_tx,
        release: Mutex::new(release_rx),
    }))
    .unwrap();
    let thread = host
        .start_thread(
            surface_test_config(cwd.path().to_path_buf(), HistoryMode::Disabled),
            "running screenshot without history",
        )
        .unwrap();
    let operation = thread
        .start_turn(HostedTurnRequest::new("capture and hold"), io::sink())
        .unwrap();
    recorded_rx.recv_timeout(SURFACE_TEST_TIMEOUT).unwrap();
    assert!(matches!(
        thread.state().unwrap(),
        RuntimeThreadState::Running { .. }
    ));
    let images = thread.tool_result_images("running-call").unwrap();
    assert!(matches!(
        thread.state().unwrap(),
        RuntimeThreadState::Running { .. }
    ));
    release_tx.send(()).unwrap();
    assert!(operation.wait_timeout(SURFACE_TEST_TIMEOUT).is_some());
    let expected = deepanvil_core::tool_images::tool_image(
        "image/png",
        "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII=".to_string(),
    ).unwrap();
    assert_eq!(images, vec![expected]);
    host.shutdown().unwrap();
}

struct ToolImageExecutor;

impl ThreadOperationExecutor for ToolImageExecutor {
    fn run_turn(
        &self,
        thread: &mut RuntimeThread,
        request: &HostedTurnRequest,
        _generation: &GenerationContext,
        _events: &mut EventFactory,
        _writer: &mut (dyn io::Write + Send),
        _cancel: &CancelToken,
    ) -> io::Result<ThreadOperationOutcome> {
        thread
            .session_mut()
            .writer_mut()
            .unwrap()
            .enter_turn(request.turn_id().clone());
        use base64::Engine as _;
        for index in 1..=4 {
            let message = Message::Tool {
                tool_call_id: format!("call-{index}"),
                content: "[1 image attached]".to_string(),
                images: vec![ImageInput {
                    source: ImageSource::Base64 {
                        media_type: "image/png".to_string(),
                        data: base64::engine::general_purpose::STANDARD.encode([index; 32]),
                    },
                    detail: ImageDetail::High,
                }],
                terminal: None,
                pinned: false,
            };
            thread
                .session_mut()
                .writer_mut()
                .unwrap()
                .append_message(&message)?;
            thread
                .session_mut()
                .conversation_mut()
                .messages
                .push(message);
            deepanvil_core::tool_images::keep_newest_tool_images(
                &mut thread.session_mut().conversation_mut().messages,
                deepanvil_core::tool_images::MAX_REQUEST_TOOL_IMAGES,
            );
        }
        thread.lifecycle_mut().finish_task(RunStatus::Success);
        Ok(RunStatus::Success.into())
    }
}

#[test]
fn tool_result_images_come_from_the_live_conversation_then_from_history() {
    use base64::Engine as _;
    let cwd = tempfile::tempdir().unwrap();
    let host = RuntimeHost::start_with_executor(Arc::new(ToolImageExecutor)).unwrap();
    let thread = host
        .start_thread(
            surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record),
            "tool image preview",
        )
        .unwrap();
    thread
        .start_turn(
            HostedTurnRequest::new("capture four screenshots"),
            io::sink(),
        )
        .unwrap()
        .wait();
    let snapshot = thread.snapshot().unwrap();
    let first = snapshot.conversation().messages.iter().find(|message| {
        matches!(message, Message::Tool { tool_call_id, .. } if tool_call_id == "call-1")
    }).unwrap();
    assert!(matches!(first, Message::Tool { images, .. } if images.is_empty()));
    for (call_id, byte) in [("call-4", 4), ("call-1", 1)] {
        let images = thread.tool_result_images(call_id).unwrap();
        assert_eq!(images.len(), 1);
        let ImageSource::Base64 { data, .. } = &images[0].source else {
            panic!("preview must return the image bytes");
        };
        assert_eq!(
            base64::engine::general_purpose::STANDARD
                .decode(data)
                .unwrap(),
            vec![byte; 32]
        );
    }
    assert!(
        thread
            .tool_result_images("missing-call")
            .unwrap()
            .is_empty()
    );
    let path = SessionStore::new()
        .load_session(thread.thread_id())
        .unwrap()
        .path;
    let saved = std::fs::read(&path).unwrap();
    std::fs::write(&path, b"invalid record\n").unwrap();
    // Recent images must still preview when the history cannot be read.
    assert_eq!(thread.tool_result_images("call-4").unwrap().len(), 1);
    assert!(thread.tool_result_images("call-1").is_err());
    std::fs::write(&path, saved).unwrap();
    host.shutdown().unwrap();
}

struct PanicExecutor;

impl ThreadOperationExecutor for PanicExecutor {
    fn run_turn(
        &self,
        _thread: &mut RuntimeThread,
        _request: &HostedTurnRequest,
        _generation: &GenerationContext,
        _events: &mut EventFactory,
        _writer: &mut (dyn io::Write + Send),
        _cancel: &CancelToken,
    ) -> io::Result<ThreadOperationOutcome> {
        panic!("recovered terminal operation must not execute")
    }
}

impl ThreadOperationExecutor for ProviderResponseCheckpointRetryExecutor {
    fn run_turn(
        &self,
        thread: &mut RuntimeThread,
        request: &HostedTurnRequest,
        generation: &GenerationContext,
        _events: &mut EventFactory,
        _writer: &mut (dyn io::Write + Send),
        _cancel: &CancelToken,
    ) -> io::Result<ThreadOperationOutcome> {
        let turn_request = request.thread_turn_request(generation);
        let ingress = turn_request
            .provider_response_ingress()
            .expect("typed generation installs provider response ingress");
        ingress.commit_response(&mut RuntimeModelResponse::new(
            ProviderResponse {
                steps: Vec::new(),
                assistant_content: Some("checkpoint retry succeeded".to_string()),
                assistant_reasoning: None,
                tool_calls: Vec::new(),
                usage: Some(deepanvil_core::provider_types::Usage {
                    input_tokens: 151_063,
                    output_tokens: 12_345,
                    cache_tokens: 140_000,
                }),
            },
            request.turn_id().clone(),
        ))?;
        thread.lifecycle_mut().finish_task(RunStatus::Success);
        Ok(RunStatus::Success.into())
    }
}

impl ThreadOperationExecutor for RetainedCapabilityShutdownExecutor {
    fn run_turn(
        &self,
        thread: &mut RuntimeThread,
        request: &HostedTurnRequest,
        generation: &GenerationContext,
        _events: &mut EventFactory,
        _writer: &mut (dyn io::Write + Send),
        cancel: &CancelToken,
    ) -> io::Result<ThreadOperationOutcome> {
        let path = test_absolute_path("deepanvil-runtime-host-notes.txt");
        let tool = ToolRequest {
            id: "retained-capability-shutdown".to_string(),
            name: ToolName::ReadFile,
            action: ActionKind::Read,
            target: Some(path.display().to_string()),
            raw_arguments: Some(serde_json::json!({ "path": path }).to_string()),
        };
        let turn_request = request.thread_turn_request(generation);
        let ingress = turn_request
            .provider_response_ingress()
            .expect("typed ACP operation provides response ingress");
        ingress.commit_response(&mut RuntimeModelResponse::new(
            ProviderResponse {
                steps: vec![ProviderStep::ToolCall(tool.clone())],
                assistant_content: None,
                assistant_reasoning: None,
                tool_calls: vec![deepanvil_core::conversation::RawToolCall {
                    id: tool.id.clone(),
                    function_name: tool.name.as_str().to_string(),
                    arguments: tool.raw_arguments.clone().unwrap_or_default(),
                }],
                usage: None,
            },
            request.turn_id().clone(),
        ))?;
        match generation.read_text_file_from_acp_client(&tool, path, None, None) {
            Ok(content) => {
                ingress.commit_tool_result(&ToolResult::completed(&tool, content, false))?;
                thread.lifecycle_mut().finish_task(RunStatus::Success);
                Ok(RunStatus::Success.into())
            }
            Err(error) => {
                let _ = self.result.send((cancel.is_cancelled(), error.kind()));
                if cancel.is_cancelled() {
                    Ok(RunStatus::Cancelled.into())
                } else {
                    Err(error)
                }
            }
        }
    }
}

impl ThreadOperationExecutor for WrongKindCapabilityExecutor {
    fn run_turn(
        &self,
        _thread: &mut RuntimeThread,
        request: &HostedTurnRequest,
        generation: &GenerationContext,
        _events: &mut EventFactory,
        _writer: &mut (dyn io::Write + Send),
        _cancel: &CancelToken,
    ) -> io::Result<ThreadOperationOutcome> {
        let tool = ToolRequest {
            id: "wrong-kind-capability".to_string(),
            name: ToolName::Bash,
            action: ActionKind::Shell,
            target: Some("printf".to_string()),
            raw_arguments: Some(r#"{"command":"printf","args":["hello"]}"#.to_string()),
        };
        let turn_request = request.thread_turn_request(generation);
        let ingress = turn_request
            .provider_response_ingress()
            .expect("typed ACP operation provides response ingress");
        ingress.commit_response(&mut RuntimeModelResponse::new(
            ProviderResponse {
                steps: vec![ProviderStep::ToolCall(tool.clone())],
                assistant_content: None,
                assistant_reasoning: None,
                tool_calls: vec![deepanvil_core::conversation::RawToolCall {
                    id: tool.id.clone(),
                    function_name: tool.name.as_str().to_string(),
                    arguments: tool.raw_arguments.clone().unwrap_or_default(),
                }],
                usage: None,
            },
            request.turn_id().clone(),
        ))?;
        let error = match generation.create_terminal_on_acp_client(
            &tool,
            "printf".to_string(),
            vec!["hello".to_string()],
            Vec::new(),
            None,
            None,
        ) {
            Ok(_) => panic!("terminal create should be failed by the test"),
            Err(error) => error,
        };
        let _ = self.result.send(error.kind());
        Err(error)
    }
}

impl ThreadOperationExecutor for OutputWriterExecutor {
    fn run_turn(
        &self,
        thread: &mut RuntimeThread,
        _request: &HostedTurnRequest,
        _generation: &GenerationContext,
        _events: &mut EventFactory,
        writer: &mut (dyn io::Write + Send),
        _cancel: &CancelToken,
    ) -> io::Result<ThreadOperationOutcome> {
        writer.write_all(b"typed output\n")?;
        thread.lifecycle_mut().finish_task(RunStatus::Success);
        Ok(RunStatus::Success.into())
    }
}

impl ThreadOperationExecutor for SurfaceGoalUpdateExecutor {
    fn run_turn(
        &self,
        thread: &mut RuntimeThread,
        request: &HostedTurnRequest,
        generation: &GenerationContext,
        events: &mut EventFactory,
        writer: &mut (dyn io::Write + Send),
        cancel: &CancelToken,
    ) -> io::Result<ThreadOperationOutcome> {
        let tool = ToolRequest {
            id: "surface-goal-complete".to_string(),
            name: ToolName::UpdateGoal,
            action: ActionKind::Read,
            target: None,
            raw_arguments: Some(
                r#"{"status":"complete","reason":"fixture verified","evidence":[{"kind":"observation","summary":"surface Goal integration fixture passed","target":"runtime_host"}]}"#
                    .to_string(),
            ),
        };
        let continuation = RuntimeTurnContinuation::from_response(
            ProviderResponse {
                steps: vec![ProviderStep::ToolCall(tool.clone())],
                assistant_content: Some("Completing the runtime-owned Goal.".to_string()),
                assistant_reasoning: None,
                tool_calls: vec![deepanvil_core::conversation::RawToolCall {
                    id: tool.id.clone(),
                    function_name: tool.name.as_str().to_string(),
                    arguments: tool.raw_arguments.clone().unwrap_or_default(),
                }],
                usage: None,
            },
            request.turn_id().clone(),
        );
        let turn_request = request
            .thread_turn_request(generation)
            .with_continuation(continuation);
        thread
            .run_request_with_event_factory_and_cancel_outcome_unbound(
                generation.config(),
                &turn_request,
                writer,
                events,
                cancel.clone(),
            )
            .map(|outcome| match outcome {
                crate::controller::ThreadTurnOutcome::Completed {
                    status,
                    end_reason,
                    background_workflows,
                    terminal,
                    verification,
                    writes_applied,
                } => ThreadOperationOutcome::Completed {
                    status,
                    end_reason,
                    background_workflows,
                    terminal,
                    verification,
                    writes_applied,
                },
                crate::controller::ThreadTurnOutcome::ProviderSuspended {
                    suspension,
                    background_workflows,
                } => ThreadOperationOutcome::ProviderSuspended {
                    suspension,
                    background_workflows,
                },
            })
    }
}

impl ThreadOperationExecutor for SurfaceGoalContinueThenUpdateExecutor {
    fn run_turn(
        &self,
        thread: &mut RuntimeThread,
        request: &HostedTurnRequest,
        generation: &GenerationContext,
        events: &mut EventFactory,
        writer: &mut (dyn io::Write + Send),
        cancel: &CancelToken,
    ) -> io::Result<ThreadOperationOutcome> {
        let call = self.calls.fetch_add(1, Ordering::SeqCst);
        assert!(
            call < 2,
            "Goal continuation admitted an unexpected third turn"
        );
        if call == 0 {
            thread.lifecycle_mut().finish_task(RunStatus::Failed);
            return Ok(ThreadOperationOutcome::Completed {
                status: RunStatus::Failed,
                end_reason: crate::lifecycle::TurnEndReason::Unclassified,
                background_workflows: RuntimeBackgroundWorkflows::from_vec(Vec::new()),
                terminal: Some(deepanvil_core::budget::OperationTerminal::Stopped {
                    reason: deepanvil_core::budget::StopReason::TurnBudget { max_turns: 1 },
                    usage: deepanvil_core::budget::BudgetUsage::default(),
                    checkpoint_id: "surface-goal-continuation".to_string(),
                    resumable: true,
                }),
                verification: None,
                writes_applied: false,
            });
        }
        SurfaceGoalUpdateExecutor.run_turn(thread, request, generation, events, writer, cancel)
    }
}

impl ThreadOperationExecutor for SurfaceGoalPlanThenUpdateExecutor {
    fn run_turn(
        &self,
        thread: &mut RuntimeThread,
        request: &HostedTurnRequest,
        generation: &GenerationContext,
        events: &mut EventFactory,
        writer: &mut (dyn io::Write + Send),
        cancel: &CancelToken,
    ) -> io::Result<ThreadOperationOutcome> {
        let call = self.calls.fetch_add(1, Ordering::SeqCst);
        assert!(
            call < 2,
            "plan-only Goal continuation admitted an unexpected third turn"
        );
        if call == 0 {
            thread
                .session_mut()
                .conversation_mut()
                .replace_plan_state("[in_progress] finish typed Goal projection".to_string());
            thread.lifecycle_mut().finish_task(RunStatus::Success);
            return Ok(RunStatus::Success.into());
        }
        SurfaceGoalUpdateExecutor.run_turn(thread, request, generation, events, writer, cancel)
    }
}

impl<E: ThreadOperationExecutor> ThreadOperationExecutor for QuestionOfferRecordingExecutor<E> {
    fn run_turn(
        &self,
        thread: &mut RuntimeThread,
        request: &HostedTurnRequest,
        generation: &GenerationContext,
        events: &mut EventFactory,
        writer: &mut (dyn io::Write + Send),
        cancel: &CancelToken,
    ) -> io::Result<ThreadOperationOutcome> {
        self.offers
            .lock()
            .unwrap()
            .push(generation_offers_ask_user_question(generation));
        self.inner
            .run_turn(thread, request, generation, events, writer, cancel)
    }
}

impl ThreadOperationExecutor for SurfaceGoalCostBudgetExecutor {
    fn run_turn(
        &self,
        thread: &mut RuntimeThread,
        _request: &HostedTurnRequest,
        _generation: &GenerationContext,
        _events: &mut EventFactory,
        _writer: &mut (dyn io::Write + Send),
        _cancel: &CancelToken,
    ) -> io::Result<ThreadOperationOutcome> {
        thread.lifecycle_mut().finish_task(RunStatus::Failed);
        Ok(ThreadOperationOutcome::Completed {
            status: RunStatus::Failed,
            end_reason: crate::lifecycle::TurnEndReason::CostBudgetExhausted,
            background_workflows: RuntimeBackgroundWorkflows::from_vec(Vec::new()),
            terminal: Some(deepanvil_core::budget::OperationTerminal::Stopped {
                reason: deepanvil_core::budget::StopReason::CostBudget {
                    max_cost_usd_micros: 1_000,
                },
                usage: deepanvil_core::budget::BudgetUsage::default(),
                checkpoint_id: String::new(),
                resumable: false,
            }),
            verification: None,
            writes_applied: false,
        })
    }
}

impl ThreadOperationExecutor for SurfaceGoalApprovalExecutor {
    fn run_turn(
        &self,
        thread: &mut RuntimeThread,
        request: &HostedTurnRequest,
        generation: &GenerationContext,
        events: &mut EventFactory,
        writer: &mut (dyn io::Write + Send),
        cancel: &CancelToken,
    ) -> io::Result<ThreadOperationOutcome> {
        thread
            .session_mut()
            .cost_tracker_mut()
            .add_usage(deepanvil_core::provider_types::Usage {
                input_tokens: 7,
                output_tokens: 3,
                cache_tokens: 0,
            });
        let turn_id = request.turn_id().as_str();
        let approval_tool = ToolRequest {
            id: format!("goal-approval-tool-{turn_id}"),
            name: ToolName::WriteFile,
            action: ActionKind::Write,
            target: Some(self.marker_path.display().to_string()),
            raw_arguments: Some(
                serde_json::json!({
                    "path": self.marker_path,
                    "content": "allowed"
                })
                .to_string(),
            ),
        };
        let update_goal_tool = ToolRequest {
            id: format!("goal-approval-complete-{turn_id}"),
            name: ToolName::UpdateGoal,
            action: ActionKind::Read,
            target: None,
            raw_arguments: Some(
                r#"{"status":"complete","reason":"approved Goal tool completed","evidence":[{"kind":"observation","summary":"typed Goal approval fixture passed","target":"runtime_host"}]}"#
                    .to_string(),
            ),
        };
        let continuation = RuntimeTurnContinuation::from_response(
            ProviderResponse {
                steps: vec![
                    ProviderStep::ToolCall(approval_tool.clone()),
                    ProviderStep::ToolCall(update_goal_tool.clone()),
                ],
                assistant_content: Some("Completing the approved Goal operation.".to_string()),
                assistant_reasoning: None,
                tool_calls: [&approval_tool, &update_goal_tool]
                    .into_iter()
                    .map(|tool| deepanvil_core::conversation::RawToolCall {
                        id: tool.id.clone(),
                        function_name: tool.name.as_str().to_string(),
                        arguments: tool.raw_arguments.clone().unwrap_or_default(),
                    })
                    .collect(),
                usage: None,
            },
            request.turn_id().clone(),
        );
        let turn_request = request
            .thread_turn_request(generation)
            .with_continuation(continuation);
        thread
            .run_request_with_event_factory_and_cancel_outcome_unbound(
                generation.config(),
                &turn_request,
                writer,
                events,
                cancel.clone(),
            )
            .map(|outcome| match outcome {
                crate::controller::ThreadTurnOutcome::Completed {
                    status,
                    end_reason,
                    background_workflows,
                    terminal,
                    verification,
                    writes_applied,
                } => ThreadOperationOutcome::Completed {
                    status,
                    end_reason,
                    background_workflows,
                    terminal,
                    verification,
                    writes_applied,
                },
                crate::controller::ThreadTurnOutcome::ProviderSuspended {
                    suspension,
                    background_workflows,
                } => ThreadOperationOutcome::ProviderSuspended {
                    suspension,
                    background_workflows,
                },
            })
    }
}

impl ThreadOperationExecutor for SettingsConfigExecutor {
    fn run_turn(
        &self,
        thread: &mut RuntimeThread,
        _request: &HostedTurnRequest,
        generation: &GenerationContext,
        _events: &mut EventFactory,
        _writer: &mut (dyn io::Write + Send),
        _cancel: &CancelToken,
    ) -> io::Result<ThreadOperationOutcome> {
        self.observed_model
            .send(generation.config().model.display_name().to_string())
            .map_err(|_| io::Error::other("settings config observer closed"))?;
        thread.lifecycle_mut().finish_task(RunStatus::Success);
        Ok(RunStatus::Success.into())
    }
}

impl ThreadOperationExecutor for SettingsConfigSnapshotExecutor {
    fn run_turn(
        &self,
        thread: &mut RuntimeThread,
        _request: &HostedTurnRequest,
        generation: &GenerationContext,
        _events: &mut EventFactory,
        _writer: &mut (dyn io::Write + Send),
        _cancel: &CancelToken,
    ) -> io::Result<ThreadOperationOutcome> {
        self.observed
            .send((
                generation.config().model.display_name().to_string(),
                generation.config().approval_mode,
                generation.config().reasoning_effort,
            ))
            .map_err(|_| io::Error::other("settings config snapshot observer closed"))?;
        thread.lifecycle_mut().finish_task(RunStatus::Success);
        Ok(RunStatus::Success.into())
    }
}

impl ThreadOperationExecutor for DynamicExecutionPolicyExecutor {
    fn run_turn(
        &self,
        thread: &mut RuntimeThread,
        _request: &HostedTurnRequest,
        generation: &GenerationContext,
        _events: &mut EventFactory,
        _writer: &mut (dyn io::Write + Send),
        _cancel: &CancelToken,
    ) -> io::Result<ThreadOperationOutcome> {
        let observe =
            |snapshot: &crate::runtime_execution_policy::RuntimeExecutionPolicySnapshot| {
                let sandbox = crate::server::bash_sandbox_for_cwd(
                    snapshot.config(),
                    generation
                        .config()
                        .cwd
                        .as_deref()
                        .unwrap_or_else(|| std::path::Path::new(".")),
                )
                .map_err(io::Error::other)?;
                Ok::<_, io::Error>((
                    snapshot.revision(),
                    snapshot.config().approval_mode,
                    snapshot.config().execution_profile,
                    sandbox.mode,
                ))
            };
        let admitted = generation.execution_policy().snapshot();
        self.observed
            .send(observe(&admitted)?)
            .map_err(|_| io::Error::other("dynamic policy observer closed"))?;
        self.release
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .recv()
            .map_err(|_| io::Error::other("dynamic policy release closed"))?;
        assert_eq!(admitted.config().approval_mode, ApprovalMode::Suggest);
        assert_eq!(
            admitted.config().execution_profile,
            deepanvil_core::capability::ExecutionProfile::Workspace
        );
        let next = generation.execution_policy().snapshot();
        self.observed
            .send(observe(&next)?)
            .map_err(|_| io::Error::other("dynamic policy observer closed"))?;
        thread.lifecycle_mut().finish_task(RunStatus::Success);
        Ok(RunStatus::Success.into())
    }
}

impl ThreadOperationExecutor for GatedSuccessExecutor {
    fn run_turn(
        &self,
        thread: &mut RuntimeThread,
        _request: &HostedTurnRequest,
        _generation: &GenerationContext,
        _events: &mut EventFactory,
        _writer: &mut (dyn io::Write + Send),
        _cancel: &CancelToken,
    ) -> io::Result<ThreadOperationOutcome> {
        self.entered.send(()).expect("report executor entry");
        self.release
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .recv()
            .expect("release successful executor");
        thread.lifecycle_mut().finish_task(RunStatus::Success);
        Ok(RunStatus::Success.into())
    }
}

impl ThreadOperationExecutor for SuspendThenResumeExecutor {
    fn run_turn(
        &self,
        thread: &mut RuntimeThread,
        _request: &HostedTurnRequest,
        _generation: &GenerationContext,
        _events: &mut EventFactory,
        _writer: &mut (dyn io::Write + Send),
        cancel: &CancelToken,
    ) -> io::Result<ThreadOperationOutcome> {
        let call = self.calls.fetch_add(1, Ordering::SeqCst);
        self.entered.send(call).expect("report executor entry");
        if call == 0 {
            while !cancel.is_cancelled() {
                std::thread::yield_now();
            }
            thread.lifecycle_mut().finish_task(RunStatus::Cancelled);
            return Ok(RunStatus::Cancelled.into());
        }
        thread.lifecycle_mut().finish_task(RunStatus::Success);
        Ok(RunStatus::Success.into())
    }
}

fn generation_offers_ask_user_question(generation: &GenerationContext) -> bool {
    let config = generation.config();
    crate::tool_invocation::provider_config_for_agent_loop(
        config,
        config.cwd.as_deref().expect("session cwd"),
        0,
        &deepanvil_core::subagent_types::SubagentType::General,
        crate::tool_invocation::AgentToolPolicyContext::unrestricted(),
        &deepanvil_mcp::McpRegistry::default(),
        &crate::extension::ExtensionData::new("question-offer-test"),
    )
    .tools_override
    .expect("tool list")
    .iter()
    .any(|tool| tool.name == "ask_user_question")
}

impl ThreadOperationExecutor for SuspendThenReportQuestionOfferExecutor {
    fn run_turn(
        &self,
        thread: &mut RuntimeThread,
        _request: &HostedTurnRequest,
        generation: &GenerationContext,
        _events: &mut EventFactory,
        _writer: &mut (dyn io::Write + Send),
        cancel: &CancelToken,
    ) -> io::Result<ThreadOperationOutcome> {
        let call = self.calls.fetch_add(1, Ordering::SeqCst);
        self.offered
            .send((call, generation_offers_ask_user_question(generation)))
            .expect("report question offer");
        if call == 0 {
            while !cancel.is_cancelled() {
                std::thread::yield_now();
            }
            thread.lifecycle_mut().finish_task(RunStatus::Cancelled);
            return Ok(RunStatus::Cancelled.into());
        }
        thread.lifecycle_mut().finish_task(RunStatus::Success);
        Ok(RunStatus::Success.into())
    }
}

impl ThreadOperationExecutor for CancelAwareShutdownExecutor {
    fn run_turn(
        &self,
        thread: &mut RuntimeThread,
        _request: &HostedTurnRequest,
        _generation: &GenerationContext,
        _events: &mut EventFactory,
        _writer: &mut (dyn io::Write + Send),
        cancel: &CancelToken,
    ) -> io::Result<ThreadOperationOutcome> {
        self.entered.send(()).expect("report executor entry");
        while !cancel.is_cancelled() {
            std::thread::sleep(Duration::from_millis(1));
        }
        self.cancel_observed
            .send(())
            .expect("report observed cancellation");
        thread.lifecycle_mut().finish_task(RunStatus::Cancelled);
        self.completed.send(()).expect("report worker completion");
        Ok(RunStatus::Cancelled.into())
    }
}

#[cfg(unix)]
impl ThreadOperationExecutor for ForegroundTaskTreeCancelExecutor {
    fn run_turn(
        &self,
        thread: &mut RuntimeThread,
        request: &HostedTurnRequest,
        _generation: &GenerationContext,
        _events: &mut EventFactory,
        _writer: &mut (dyn io::Write + Send),
        cancel: &CancelToken,
    ) -> io::Result<ThreadOperationOutcome> {
        let registry = thread.session().task_registry().clone();
        let root_id = request
            .root_task_id
            .clone()
            .expect("hosted foreground turn carries a task-tree root");
        let child = registry.create_subagent_with_parent(
            "foreground async child".to_string(),
            None,
            Some(root_id.clone()),
        );
        let grandchild = registry.create_subagent_with_parent(
            "foreground async grandchild".to_string(),
            None,
            Some(child.id.clone()),
        );
        let detached = registry.create_subagent("detached background child".to_string(), None);
        let child_pid = spawn_owned_task_tree_worker(&registry, &child.id)?;
        let grandchild_pid = spawn_owned_task_tree_worker(&registry, &grandchild.id)?;
        let detached_pid = spawn_owned_task_tree_worker(&registry, &detached.id)?;
        self.ready
            .send(ForegroundTaskTreeFixture {
                registry,
                root_id,
                child_id: child.id,
                grandchild_id: grandchild.id,
                detached_id: detached.id,
                child_pid,
                grandchild_pid,
                detached_pid,
            })
            .map_err(|_| io::Error::other("foreground task-tree observer closed"))?;
        while !cancel.is_cancelled() {
            std::thread::sleep(Duration::from_millis(1));
        }
        thread.lifecycle_mut().finish_task(RunStatus::Cancelled);
        Ok(RunStatus::Cancelled.into())
    }
}

#[cfg(unix)]
fn spawn_owned_task_tree_worker(registry: &TaskRegistry, task_id: &str) -> io::Result<u32> {
    use std::os::unix::process::CommandExt;

    let mut command = Command::new("sh");
    command
        .arg("-c")
        .arg("while :; do sleep 1; done")
        .arg0(crate::tasks::subagent_worker_process_name(task_id))
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .process_group(0);
    let child = command.spawn()?;
    let pid = child.id();
    registry
        .adopt_subagent_worker(task_id, child)
        .map_err(io::Error::other)?;
    Ok(pid)
}

#[cfg(unix)]
fn unix_process_exists(pid: u32) -> bool {
    let Ok(pid) = i32::try_from(pid) else {
        return false;
    };
    if unsafe { libc::kill(pid, 0) } == 0 {
        return true;
    }
    io::Error::last_os_error().raw_os_error() != Some(libc::ESRCH)
}

#[cfg(unix)]
#[test]
fn foreground_interrupt_stops_owned_subagent_process_tree_only() {
    let cwd = tempfile::tempdir().unwrap();
    let (ready_tx, ready_rx) = mpsc::sync_channel(1);
    let host = RuntimeHost::start_with_executor(Arc::new(ForegroundTaskTreeCancelExecutor {
        ready: ready_tx,
    }))
    .expect("start foreground task-tree runtime");
    let thread = host
        .start_thread(
            surface_test_config(cwd.path().to_path_buf(), HistoryMode::Disabled),
            "foreground task-tree cancellation",
        )
        .expect("start foreground task-tree thread");
    let operation = thread
        .start_turn(
            HostedTurnRequest::new("hold foreground task tree")
                .with_task_description("hold foreground task tree"),
            io::sink(),
        )
        .expect("start foreground task-tree turn");
    let fixture = ready_rx
        .recv_timeout(SURFACE_TEST_TIMEOUT)
        .expect("foreground task-tree workers did not start");

    assert_eq!(
        fixture
            .registry
            .get(&fixture.child_id)
            .unwrap()
            .parent_task_id,
        Some(fixture.root_id.clone())
    );
    assert_eq!(
        fixture
            .registry
            .get(&fixture.grandchild_id)
            .unwrap()
            .parent_task_id,
        Some(fixture.child_id.clone())
    );
    assert!(unix_process_exists(fixture.child_pid));
    assert!(unix_process_exists(fixture.grandchild_pid));
    assert!(unix_process_exists(fixture.detached_pid));

    assert!(matches!(
        operation
            .interrupt()
            .expect("interrupt foreground task tree"),
        InterruptOperationResult::Requested { .. }
    ));
    let late_child = fixture.registry.create_subagent_with_parent(
        "late foreground child".to_string(),
        None,
        Some(fixture.root_id.clone()),
    );
    assert_eq!(
        fixture.registry.get(&late_child.id).unwrap().status,
        TaskStatus::Stopping,
        "a child created after cancellation must inherit the cancelled root"
    );

    let terminal = operation
        .wait_timeout(SURFACE_TEST_TIMEOUT)
        .expect("foreground operation did not settle after interruption");
    assert_eq!(
        terminal.outcome(),
        &OperationOutcome::Completed(RunStatus::Cancelled)
    );
    assert_eq!(operation.completion().try_terminal(), Some(terminal));

    let deadline = Instant::now() + SURFACE_TEST_TIMEOUT;
    while Instant::now() < deadline {
        let child = fixture.registry.get(&fixture.child_id).unwrap();
        let grandchild = fixture.registry.get(&fixture.grandchild_id).unwrap();
        if child.status == TaskStatus::Stopped
            && grandchild.status == TaskStatus::Stopped
            && !unix_process_exists(fixture.child_pid)
            && !unix_process_exists(fixture.grandchild_pid)
        {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(
        fixture.registry.get(&fixture.child_id).unwrap().status,
        TaskStatus::Stopped
    );
    assert_eq!(
        fixture.registry.get(&fixture.grandchild_id).unwrap().status,
        TaskStatus::Stopped
    );
    assert!(!unix_process_exists(fixture.child_pid));
    assert!(!unix_process_exists(fixture.grandchild_pid));
    assert_eq!(
        fixture.registry.get(&fixture.detached_id).unwrap().status,
        TaskStatus::Running
    );
    assert!(
        unix_process_exists(fixture.detached_pid),
        "detached background work must survive foreground interruption"
    );

    fixture
        .registry
        .request_stop(&fixture.detached_id)
        .expect("clean up detached worker");
    assert!(!unix_process_exists(fixture.detached_pid));
    host.shutdown()
        .expect("shutdown foreground task-tree runtime");
}

impl ThreadOperationExecutor for QueuedInteractionShutdownExecutor {
    fn run_turn(
        &self,
        thread: &mut RuntimeThread,
        _request: &HostedTurnRequest,
        generation: &GenerationContext,
        _events: &mut EventFactory,
        _writer: &mut (dyn io::Write + Send),
        _cancel: &CancelToken,
    ) -> io::Result<ThreadOperationOutcome> {
        self.entered.send(()).expect("report executor entry");
        self.release_interaction
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .recv()
            .expect("release queued interaction");
        let result = generation
            .user_input_handler()
            .expect("runtime installs typed user-input broker")
            .request_user_input(&crate::lifecycle::RuntimeUserInputRequest::single(
                "queued-during-host-shutdown",
                "Reject interaction behind shutdown?",
                Vec::new(),
            ))
            .map(user_input_text);
        self.interaction_result
            .send(result)
            .expect("report rejected interaction");
        thread.lifecycle_mut().finish_task(RunStatus::Cancelled);
        self.completed.send(()).expect("report worker completion");
        Ok(RunStatus::Cancelled.into())
    }
}

impl ThreadOperationExecutor for RoundRobinShutdownExecutor {
    fn run_turn(
        &self,
        thread: &mut RuntimeThread,
        request: &HostedTurnRequest,
        _generation: &GenerationContext,
        _events: &mut EventFactory,
        _writer: &mut (dyn io::Write + Send),
        cancel: &CancelToken,
    ) -> io::Result<ThreadOperationOutcome> {
        let label = request.prompt.clone();
        self.entered
            .send(label.clone())
            .expect("report executor entry");
        while !cancel.is_cancelled() {
            std::thread::sleep(Duration::from_millis(1));
        }
        thread.lifecycle_mut().finish_task(RunStatus::Cancelled);
        self.completed
            .send(label)
            .expect("report worker completion");
        Ok(RunStatus::Cancelled.into())
    }
}

impl ThreadOperationExecutor for DispatchFairShutdownExecutor {
    fn run_turn(
        &self,
        thread: &mut RuntimeThread,
        request: &HostedTurnRequest,
        _generation: &GenerationContext,
        _events: &mut EventFactory,
        _writer: &mut (dyn io::Write + Send),
        cancel: &CancelToken,
    ) -> io::Result<ThreadOperationOutcome> {
        let label = request.prompt.clone();
        self.entered
            .send(label.clone())
            .expect("report executor entry");
        while !cancel.is_cancelled() {
            std::thread::sleep(Duration::from_millis(1));
        }
        self.shutdown_observed
            .send(label.clone())
            .expect("report shutdown cancellation");
        if label == "blocked-actor" {
            self.blocked_release
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .recv()
                .expect("release blocked shutdown actor");
        }
        thread.lifecycle_mut().finish_task(RunStatus::Cancelled);
        self.completed
            .send(label)
            .expect("report worker completion");
        Ok(RunStatus::Cancelled.into())
    }
}

impl ThreadOperationExecutor for ExactSelectorUserInputExecutor {
    fn run_turn(
        &self,
        thread: &mut RuntimeThread,
        _request: &HostedTurnRequest,
        generation: &GenerationContext,
        _events: &mut EventFactory,
        _writer: &mut (dyn io::Write + Send),
        _cancel: &CancelToken,
    ) -> io::Result<ThreadOperationOutcome> {
        let answer = generation
            .user_input_handler()
            .expect("runtime installs typed user-input broker")
            .request_user_input(&crate::lifecycle::RuntimeUserInputRequest::single(
                "exact-selector-input",
                "Accept exact selector?",
                Vec::new(),
            ))?;
        self.answer_tx
            .send(user_input_text(answer))
            .expect("report typed answer");
        thread.lifecycle_mut().finish_task(RunStatus::Success);
        Ok(RunStatus::Success.into())
    }
}

impl ThreadOperationExecutor for HeadlessMcpInteractionExecutor {
    fn run_turn(
        &self,
        thread: &mut RuntimeThread,
        _request: &HostedTurnRequest,
        generation: &GenerationContext,
        _events: &mut EventFactory,
        _writer: &mut (dyn io::Write + Send),
        _cancel: &CancelToken,
    ) -> io::Result<ThreadOperationOutcome> {
        let response = generation
            .mcp_elicitation_handler()
            .expect("runtime installs typed MCP elicitation broker")
            .handle_elicitation(deepanvil_mcp::McpElicitationRequest {
                server_name: "docs".to_string(),
                id: "headless-matrix-mcp".to_string(),
                mode: deepanvil_mcp::McpElicitationMode::Url,
                message: "Authorize Headless matrix?".to_string(),
                url: Some("https://example.test/headless-matrix".to_string()),
                requested_schema: None,
            })
            .map_err(io::Error::other)?;
        self.response_tx
            .send(response)
            .expect("report typed Headless MCP response");
        thread.lifecycle_mut().finish_task(RunStatus::Success);
        Ok(RunStatus::Success.into())
    }
}

impl ThreadOperationExecutor for SequentialUserInputExecutor {
    fn run_turn(
        &self,
        thread: &mut RuntimeThread,
        _request: &HostedTurnRequest,
        generation: &GenerationContext,
        _events: &mut EventFactory,
        _writer: &mut (dyn io::Write + Send),
        _cancel: &CancelToken,
    ) -> io::Result<ThreadOperationOutcome> {
        let handler = generation
            .user_input_handler()
            .expect("runtime installs typed user-input broker");
        let first =
            handler.request_user_input(&crate::lifecycle::RuntimeUserInputRequest::single(
                "private-input-1",
                "First private answer?",
                Vec::new(),
            ))?;
        self.first_answer_tx
            .send(user_input_text(first))
            .expect("report first typed answer");
        self.continue_second
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .recv()
            .expect("release second typed interaction");
        let second =
            handler.request_user_input(&crate::lifecycle::RuntimeUserInputRequest::single(
                "private-input-2",
                "Second private answer?",
                Vec::new(),
            ))?;
        self.second_answer_tx
            .send(user_input_text(second))
            .expect("report second typed answer");
        thread.lifecycle_mut().finish_task(RunStatus::Success);
        Ok(RunStatus::Success.into())
    }
}

impl ThreadOperationExecutor for ImmediateSecondUserInputExecutor {
    fn run_turn(
        &self,
        thread: &mut RuntimeThread,
        _request: &HostedTurnRequest,
        generation: &GenerationContext,
        _events: &mut EventFactory,
        _writer: &mut (dyn io::Write + Send),
        _cancel: &CancelToken,
    ) -> io::Result<ThreadOperationOutcome> {
        let handler = generation
            .user_input_handler()
            .expect("runtime installs typed user-input broker");
        let first =
            handler.request_user_input(&crate::lifecycle::RuntimeUserInputRequest::single(
                "cancel-private-input-1",
                "First answer before cancellation?",
                Vec::new(),
            ))?;
        self.first_answer_tx
            .send(user_input_text(first))
            .expect("report first typed answer");
        let second = handler
            .request_user_input(&crate::lifecycle::RuntimeUserInputRequest::single(
                "cancel-private-input-2",
                "Second answer after cancellation starts?",
                Vec::new(),
            ))
            .map(user_input_text);
        self.second_result_tx
            .send(second)
            .expect("report second typed interaction result");
        thread.lifecycle_mut().finish_task(RunStatus::Cancelled);
        Ok(RunStatus::Cancelled.into())
    }
}

impl ThreadOperationExecutor for SlowSubscriberUserInputExecutor {
    fn run_turn(
        &self,
        thread: &mut RuntimeThread,
        _request: &HostedTurnRequest,
        generation: &GenerationContext,
        _events: &mut EventFactory,
        _writer: &mut (dyn io::Write + Send),
        _cancel: &CancelToken,
    ) -> io::Result<ThreadOperationOutcome> {
        self.entered.send(()).expect("report executor entry");
        self.release
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .recv()
            .expect("release user-input request");
        let answer = generation
            .user_input_handler()
            .expect("runtime installs typed user-input broker")
            .request_user_input(&crate::lifecycle::RuntimeUserInputRequest::single(
                "slow-subscriber-input",
                "Reroute slow responder?",
                Vec::new(),
            ))?;
        self.answer_tx
            .send(user_input_text(answer))
            .expect("report typed answer");
        thread.lifecycle_mut().finish_task(RunStatus::Success);
        Ok(RunStatus::Success.into())
    }
}

fn surface_test_config(cwd: PathBuf, history_mode: HistoryMode) -> RunConfig {
    // Every recorded-surface test resolves DEEPANVIL_HOME to the process-wide
    // isolated home so parallel tests never contend with live `deepanvil`
    // processes or each other's deleted temp dirs; an explicitly provided
    // home (recovery child fixture) is preserved.
    let _ = crate::history::claim_isolated_test_deepanvil_home_if_unset();
    RunConfig {
        app_version: "test".to_string(),
        prompt: String::new(),
        cwd: Some(cwd),
        output_format: OutputFormat::Jsonl,
        approval_mode: ApprovalMode::Suggest,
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
        history_mode,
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
        tools: ToolConfig {
            shell_enforcement_decision: Some(
                deepanvil_core::capability::SandboxEnforcementDecision::new(
                    deepanvil_core::capability::EnforcementState::Enforced,
                    "test-sandbox",
                    Vec::new(),
                ),
            ),
            ..ToolConfig::default()
        },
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

#[test]
fn cold_start_restores_subagent_role_depth_and_parent_task_scope() {
    let cwd = tempfile::tempdir().unwrap();
    crate::history::with_redirected_deepanvil_home("cold-agent-scope", |_| {
        let registry = TaskRegistry::new_for_cwd("parent-task-session".into(), cwd.path());
        let task = registry.create_subagent("cold child".into(), Some("general".into()));
        registry
            .bind_subagent_thread(&task.id, "child-thread")
            .unwrap();
        let mut meta = crate::history::create_meta(cwd.path(), "mock", None, "cold child");
        meta.session_id = "child-thread".into();
        meta.parent_id = Some("parent-thread".into());
        meta.agent_scope = Some(crate::thread_store::StoredAgentScope {
            root_thread_id: "root-thread".into(),
            depth: 2,
            subagent_type: deepanvil_core::subagent_types::SubagentType::General,
            task_id: task.id.clone(),
            task_registry_session_id: registry.session_id().to_string(),
        });

        let mut request = RuntimeThreadStartRequest::new(
            surface_test_config(cwd.path().to_path_buf(), HistoryMode::Disabled),
            "restore child",
        );
        request.restore_agent_scope_from_meta(&meta).unwrap();

        assert_eq!(request.agent_root_thread_id.as_deref(), Some("root-thread"));
        assert_eq!(request.agent_depth, 2);
        assert_eq!(
            request.agent_type,
            Some(deepanvil_core::subagent_types::SubagentType::General)
        );
        assert_eq!(request.agent_task_id.as_deref(), Some(task.id.as_str()));
        assert_eq!(
            request.agent_task_registry.as_ref().unwrap().session_id(),
            registry.session_id()
        );
    });
}

#[test]
fn headless_attachment_has_distinct_role_and_typed_interaction_grant() {
    let cwd = tempfile::tempdir().unwrap();
    let host = RuntimeHost::start_with_executor(Arc::new(PanicExecutor)).unwrap();
    let thread = host
        .start_thread_with_request(
            RuntimeThreadStartRequest::new(
                surface_test_config(cwd.path().to_path_buf(), HistoryMode::Disabled),
                "headless attachment",
            )
            .with_ephemeral_non_catalogued_one_shot(
                surface::FirstOperationCompletionPolicy::Terminal,
            ),
        )
        .unwrap();

    let interactive = thread.attach_headless_surface(true).unwrap();
    assert_eq!(
        interactive.client.grant().role,
        surface::SurfaceAttachmentRole::Headless
    );
    assert!(
        interactive
            .client
            .grant()
            .capabilities
            .as_set()
            .contains(&surface::SurfaceCapability::RespondGrantedInteraction)
    );

    let non_interactive = thread.attach_headless_surface(false).unwrap();
    assert_eq!(
        non_interactive.client.grant().role,
        surface::SurfaceAttachmentRole::Headless
    );
    assert!(
        !non_interactive
            .client
            .grant()
            .capabilities
            .as_set()
            .contains(&surface::SurfaceCapability::RespondGrantedInteraction)
    );

    host.shutdown().unwrap();
}

fn wait_headless_checkpoint(
    session: &mut HeadlessSurfaceSession,
) -> HeadlessInteractionCheckpoint {
    let deadline = Instant::now() + SURFACE_TEST_TIMEOUT;
    loop {
        if let Some(checkpoint) = session.try_next_interaction().unwrap() {
            return checkpoint;
        }
        assert!(
            Instant::now() < deadline,
            "Headless interaction checkpoint was not projected"
        );
        std::thread::yield_now();
    }
}

fn wait_headless_terminal(
    operation: &HeadlessOperationHandle,
) -> surface::OperationTerminalAtCursor {
    let deadline = Instant::now() + SURFACE_TEST_TIMEOUT;
    loop {
        if let Some(terminal) = operation.try_terminal().unwrap() {
            return terminal;
        }
        assert!(
            Instant::now() < deadline,
            "Headless operation terminal was not projected"
        );
        std::thread::yield_now();
    }
}

#[test]
fn headless_capabilities_cover_four_checkpoint_kinds_without_background_approval() {
    assert_eq!(
        headless_interaction_capabilities(),
        BTreeSet::from([
            surface::SurfaceInteractionKind::ToolApproval,
            surface::SurfaceInteractionKind::PermissionRequest,
            surface::SurfaceInteractionKind::UserInput,
            surface::SurfaceInteractionKind::McpElicitation,
        ])
    );
    assert!(
        !headless_interaction_capabilities()
            .contains(&surface::SurfaceInteractionKind::BackgroundApproval)
    );
}

#[test]
fn headless_four_checkpoint_matrix_projects_exact_selectors_and_routes_typed_answers() {
    for kind in [
        surface::SurfaceInteractionKind::ToolApproval,
        surface::SurfaceInteractionKind::PermissionRequest,
        surface::SurfaceInteractionKind::UserInput,
        surface::SurfaceInteractionKind::McpElicitation,
    ] {
        let cwd = tempfile::tempdir().unwrap();
        let (host, mcp_response_rx) = if kind == surface::SurfaceInteractionKind::McpElicitation
        {
            let (response_tx, response_rx) = mpsc::sync_channel(1);
            (
                RuntimeHost::start_with_executor(Arc::new(HeadlessMcpInteractionExecutor {
                    response_tx,
                }))
                .unwrap(),
                Some(response_rx),
            )
        } else {
            (RuntimeHost::start().unwrap(), None)
        };
        let thread = host
            .start_thread(
                surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record),
                &format!("Headless interaction matrix {kind:?}"),
            )
            .unwrap();
        let mut session = thread.attach_headless_surface(true).unwrap();
        let prompt = match kind {
            surface::SurfaceInteractionKind::ToolApproval => {
                "bash printf headless-matrix-approval"
            }
            surface::SurfaceInteractionKind::PermissionRequest => {
                "request_network_permissions_then_done example.com"
            }
            surface::SurfaceInteractionKind::UserInput => "ask continue?",
            surface::SurfaceInteractionKind::McpElicitation => "headless MCP matrix",
            surface::SurfaceInteractionKind::BackgroundApproval => unreachable!(),
        };
        let operation = session.start_turn(prompt, io::sink()).unwrap();
        let checkpoint = wait_headless_checkpoint(&mut session);
        assert_eq!(checkpoint.interaction.kind, kind);
        let surface::InteractionSelector::Exact {
            interaction_id,
            expected_revision,
            kind: selector_kind,
            operation_fence,
            ..
        } = &checkpoint.selector
        else {
            panic!("Headless matrix requires an exact selector for {kind:?}")
        };
        assert_eq!(interaction_id, &checkpoint.interaction.interaction_id);
        assert_eq!(expected_revision, &checkpoint.interaction.revision);
        assert_eq!(*selector_kind, kind);
        assert_eq!(operation_fence, &checkpoint.interaction.fence);

        let answer = match &checkpoint.interaction.request {
            surface::SurfaceInteractionRequest::ToolApproval { .. } => {
                surface::SurfaceClientInteractionAnswer::ToolApproval {
                    decision: surface::SurfaceAllowDeny::Allow,
                }
            }
            surface::SurfaceInteractionRequest::PermissionRequest { permissions, .. } => {
                surface::SurfaceClientInteractionAnswer::PermissionRequest {
                    decision: surface::SurfacePermissionClientDecision::Allow {
                        scope: surface::PermissionGrantScope::Turn,
                        permissions: permissions.clone(),
                        strict_auto_review: false,
                    },
                }
            }
            surface::SurfaceInteractionRequest::UserInput { .. } => {
                surface::SurfaceClientInteractionAnswer::UserInput {
                    decision: surface::SurfaceUserInputDecision::Answer(
                        surface::DisplayText::new("yes"),
                    ),
                }
            }
            surface::SurfaceInteractionRequest::UserQuestionnaire { questionnaire } => {
                let question = &questionnaire.questions.as_slice()[0];
                surface::SurfaceClientInteractionAnswer::UserInput {
                    decision: surface::SurfaceUserInputDecision::Submitted(
                        surface::SurfaceUserInputResponse {
                            answers: vec![surface::SurfaceUserInputQuestionAnswer {
                                question_id: question.id.clone(),
                                answers: vec![surface::DisplayText::new("yes")],
                            }],
                        },
                    ),
                }
            }
            surface::SurfaceInteractionRequest::McpElicitation { .. } => {
                surface::SurfaceClientInteractionAnswer::McpElicitation {
                    decision: surface::SurfaceMcpElicitationDecision::Decline,
                }
            }
            surface::SurfaceInteractionRequest::BackgroundApproval { .. } => unreachable!(),
        };
        session.respond_interaction(&checkpoint, answer).unwrap();
        if let Some(response_rx) = mcp_response_rx {
            assert_eq!(
                response_rx.recv_timeout(SURFACE_TEST_TIMEOUT).unwrap(),
                deepanvil_mcp::McpElicitationResponse::Decline
            );
        }
        let snapshot = fresh_surface_attachment(&thread.surface())
            .baseline
            .snapshot;
        assert!(matches!(
            snapshot
                .interactions
                .iter()
                .find(|interaction| {
                    interaction.interaction_id == checkpoint.interaction.interaction_id
                })
                .map(|interaction| &interaction.lifecycle),
            Some(surface::SurfaceInteractionLifecycle::Resolved { .. })
        ));
        let _ = operation.try_terminal();
        match host.shutdown() {
            Ok(()) | Err(RuntimeHostError::ThreadUnavailable) => {}
            Err(error) => panic!("Headless matrix shutdown failed for {kind:?}: {error}"),
        }
    }
}

#[test]
fn headless_exact_selector_response_and_no_handler_fail_closed() {
    let cwd = tempfile::tempdir().unwrap();
    let (answer_tx, answer_rx) = mpsc::sync_channel(1);
    let host = RuntimeHost::start_with_executor(Arc::new(ExactSelectorUserInputExecutor {
        answer_tx,
    }))
    .unwrap();
    let thread = host
        .start_thread(
            surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record),
            "Headless exact selector",
        )
        .unwrap();
    let mut session = thread.attach_headless_surface(true).unwrap();
    let operation = session
        .start_turn("Headless exact selector", io::sink())
        .unwrap();
    let checkpoint = wait_headless_checkpoint(&mut session);
    assert!(matches!(
        (&checkpoint.interaction.request, &checkpoint.selector),
        (
            surface::SurfaceInteractionRequest::UserInput { .. }
                | surface::SurfaceInteractionRequest::UserQuestionnaire { .. },
            surface::InteractionSelector::Exact {
                interaction_id,
                expected_revision,
                kind: surface::SurfaceInteractionKind::UserInput,
                operation_fence,
                ..
            }
        ) if interaction_id == &checkpoint.interaction.interaction_id
            && expected_revision == &checkpoint.interaction.revision
            && operation_fence == &checkpoint.interaction.fence
    ));
    session
        .respond_interaction(
            &checkpoint,
            surface::SurfaceClientInteractionAnswer::UserInput {
                decision: surface::SurfaceUserInputDecision::Answer(surface::DisplayText::new(
                    "typed Headless answer",
                )),
            },
        )
        .unwrap();
    assert_eq!(
        answer_rx.recv_timeout(SURFACE_TEST_TIMEOUT).unwrap(),
        Some("typed Headless answer".to_string())
    );
    assert!(matches!(
        wait_headless_terminal(&operation).terminal,
        surface::OperationTerminal::Succeeded { .. }
    ));
    host.shutdown().unwrap();

    // A question nobody can answer fails only the tool call (see
    // `a_question_nobody_can_answer_fails_the_tool_and_the_turn_goes_on`);
    // other interactions still fail the turn closed.
    let cwd = tempfile::tempdir().unwrap();
    let (response_tx, response_rx) = mpsc::sync_channel(1);
    let host =
        RuntimeHost::start_with_executor(Arc::new(HeadlessMcpInteractionExecutor { response_tx }))
            .unwrap();
    let thread = host
        .start_thread(
            surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record),
            "Headless fail closed",
        )
        .unwrap();
    let session = thread.attach_headless_surface(false).unwrap();
    let operation = session
        .start_turn("Headless fail closed", io::sink())
        .unwrap();
    assert_eq!(
        response_rx.recv_timeout(SURFACE_TEST_TIMEOUT).unwrap(),
        deepanvil_mcp::McpElicitationResponse::Decline
    );
    assert!(matches!(
        wait_headless_terminal(&operation).terminal,
        surface::OperationTerminal::Failed {
            class: surface::FailureClass::ClientCapabilityUnavailable,
            ..
        }
    ));
    host.shutdown().unwrap();
}

#[test]
fn a_question_nobody_can_answer_fails_the_tool_and_the_turn_goes_on() {
    let cwd = tempfile::tempdir().unwrap();
    let host = RuntimeHost::start().unwrap();
    let thread = host
        .start_thread(
            surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record),
            "question nobody can answer",
        )
        .unwrap();
    let surface = thread.surface();
    // The only attachment cannot answer user input.
    let attachment = fresh_surface_attachment(&surface);
    let _subscription = surface
        .claim_subscription(&attachment.subscription)
        .expect("claim observer subscription");
    let reserved = committed_surface_value(
        attachment
            .client
            .reserve_operation(
                surface_request_id(),
                surface_user_turn_intent(&attachment.baseline.snapshot, "ask Continue?"),
            )
            .unwrap(),
    );
    let operation_id = reserved.operation_id.clone();
    let _ = committed_surface_value(
        attachment
            .client
            .admit_reserved(
                surface_request_id(),
                operation_id.clone(),
                reserved.lease.lease_id,
            )
            .unwrap(),
    );
    let surface::WaitOperationTerminalResult::Terminal { value } = attachment
        .client
        .wait_operation_terminal(surface_request_id(), operation_id)
        .unwrap()
    else {
        panic!("the question turn has no terminal");
    };
    assert!(
        matches!(value.terminal, surface::OperationTerminal::Succeeded { .. }),
        "the turn should go on after the failed question: {:?}",
        value.terminal
    );
    let snapshot = fresh_surface_attachment(&surface).baseline.snapshot;
    assert!(
        snapshot.interactions.is_empty(),
        "a question nobody can answer is not recorded as an interaction"
    );
    let result = snapshot
        .tools
        .iter()
        .find(|tool| tool.request.name.as_str() == "ask_user_question")
        .and_then(|tool| tool.result.as_ref())
        .expect("finished question tool call");
    assert_eq!(result.terminal.kind, surface::SurfaceToolResultKind::Failed);
    assert_eq!(
        result.error.as_ref().map(surface::DisplayText::as_str),
        Some(deepanvil_tools::registry::ASK_USER_QUESTION_UNANSWERED)
    );
    host.shutdown().unwrap();
}

#[test]
fn headless_baseline_requested_checkpoint_is_projected_after_route_recovery() {
    let cwd = tempfile::tempdir().unwrap();
    let (answer_tx, answer_rx) = mpsc::sync_channel(1);
    let host = RuntimeHost::start_with_executor(Arc::new(ExactSelectorUserInputExecutor {
        answer_tx,
    }))
    .unwrap();
    let thread = host
        .start_thread(
            surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record),
            "Headless recovered baseline",
        )
        .unwrap();
    let surface = thread.surface();
    let tui = fresh_surface_interaction_attachment(&surface);
    let mut tui_subscription = surface
        .claim_subscription(&tui.subscription)
        .expect("claim TUI interaction subscription");
    let reserved = committed_surface_value(
        tui.client
            .reserve_operation(
                surface_request_id(),
                surface_user_turn_intent(&tui.baseline.snapshot, "Headless recovered baseline"),
            )
            .unwrap(),
    );
    let operation_id = reserved.operation_id.clone();
    let _ = committed_surface_value(
        tui.client
            .admit_reserved(
                surface_request_id(),
                operation_id.clone(),
                reserved.lease.lease_id,
            )
            .unwrap(),
    );
    let requested = collect_requested_surface_interaction(&mut tui_subscription);
    let mut headless = thread.attach_headless_surface(true).unwrap();
    assert!(
        headless
            .pending_interactions
            .iter()
            .any(|interaction_id| interaction_id == &requested.interaction_id),
        "Requested checkpoint from the attachment baseline must be retained"
    );
    detach_surface_attachment(&surface, &tui);
    let checkpoint = wait_headless_checkpoint(&mut headless);
    assert_eq!(
        checkpoint.interaction.interaction_id,
        requested.interaction_id
    );
    headless
        .respond_interaction(
            &checkpoint,
            surface::SurfaceClientInteractionAnswer::UserInput {
                decision: surface::SurfaceUserInputDecision::Cancel,
            },
        )
        .unwrap();
    assert_eq!(answer_rx.recv_timeout(SURFACE_TEST_TIMEOUT).unwrap(), None);
    let _ = headless
        .client
        .wait_operation_terminal(surface_request_id(), operation_id)
        .unwrap();
    host.shutdown().unwrap();
}

fn surface_request_id() -> surface::SurfaceRequestId {
    surface::SurfaceRequestId::try_from_bytes(*uuid::Uuid::now_v7().as_bytes())
        .expect("generated UUID is v7")
}

fn test_goal_finish_input() -> FinishGoalOuterTurnForSurfaceInput {
    let goal_id = deepanvil_core::goal_runtime::GoalId::new();
    let goal_run_id = deepanvil_core::goal_runtime::GoalRunId::new();
    let operation_fence = surface::SurfaceOperationFence {
        thread_id: surface::SurfaceThreadId::try_from_bytes(*uuid::Uuid::new_v4().as_bytes())
            .unwrap(),
        thread_owner_epoch: surface::ThreadOwnerEpoch::new(1),
        operation_id: surface::SurfaceOperationId::try_from_bytes(
            *uuid::Uuid::now_v7().as_bytes(),
        )
        .unwrap(),
        generation_id: surface::SurfaceGenerationId::new(0),
    };
    FinishGoalOuterTurnForSurfaceInput {
        session_id: "goal-finish-digest".to_string(),
        expected_goal_id: goal_id.clone(),
        expected_goal_revision: 7,
        identity: Box::new(surface::SurfaceGoalGenerationIdentity {
            goal_id: surface::SurfaceGoalId::try_new(goal_id.to_string()).unwrap(),
            goal_run_id: surface::SurfaceGoalRunId::try_new(goal_run_id.to_string()).unwrap(),
            operation_fence,
            goal_outer_turn_id: surface::SurfaceGoalOuterTurnId::try_new(
                deepanvil_core::goal_runtime::GoalOuterTurnId::new().to_string(),
            )
            .unwrap(),
            logical_turn_id: TurnId::new(),
            canonical_input_item_id: surface::SurfaceItemId::new(),
            outer_turn_origin: surface::GoalOuterTurnOrigin::User,
            attempt: surface::GenerationAttempt::Initial,
            predecessor_fence: None,
            objective_revision: surface::GoalObjectiveRevision::new(3),
            outer_turn_count: 1,
        }),
        status: surface::GoalOuterTurnStatus::Success,
        usage: surface::GoalUsage {
            charged_input_tokens: 11,
            output_tokens: 2,
            cache_tokens: 3,
            verifier_tokens: 0,
            cost_micros: 5,
            elapsed_seconds: 1,
        },
        progress: GoalSurfaceTurnProgress {
            tool_count: 1,
            model_response_count: 1,
            gap_fingerprint: None,
        },
        next_action: surface::GoalOuterTurnNextAction::Pause,
        verification: None,
        continuation: None,
        stop_reason: surface::GoalContinuationStopReason::GoalInactive {
            state: surface::SurfaceGoalState::Paused {
                reason: surface::SurfaceGoalPauseReason::NoProgress,
                message: surface::DisplayText::new("pause after finish"),
            },
        },
        terminal: surface::OperationTerminal::Succeeded {
            usage: surface::UsageTotals {
                input_tokens: 11,
                output_tokens: 2,
                cache_tokens: 3,
                estimated_cost_usd_micros: 5,
                service: Default::default(),
            },
        },
        pause_message: "pause after finish".to_string(),
        finished_at: 99,
    }
}

fn surface_user_turn_intent(
    snapshot: &surface::SurfaceSnapshot,
    text: &str,
) -> surface::OperationRequestIntent {
    surface::OperationRequestIntent {
        correlation: surface::OperationIngressCorrelation::TuiUser,
        kind: surface::OperationKind::UserTurn,
        input: Some(surface::SurfaceInputRequest {
            blocks: surface::NonEmptyVec::try_new(vec![
                surface::SurfaceInputRequestBlock::Text {
                    text: surface::DisplayText::new(text),
                },
            ])
            .unwrap(),
            typed: None,
        }),
        replayability: surface::ReplayabilityRequest::CaptureReplayableCapsule,
        settings_preparation: surface::OperationSettingsPreparation::UseCurrent {
            expected_settings_revision: snapshot.settings.thread_revision,
            expected_policy_epoch: snapshot.settings.effective.policy_epoch,
        },
    }
}

fn surface_acp_turn_intent(
    snapshot: &surface::SurfaceSnapshot,
    session_id: &str,
    text: &str,
) -> surface::OperationRequestIntent {
    surface_acp_turn_intent_with_seq(snapshot, session_id, 1, text)
}

fn surface_acp_turn_intent_with_seq(
    snapshot: &surface::SurfaceSnapshot,
    session_id: &str,
    inbound_seq: u64,
    text: &str,
) -> surface::OperationRequestIntent {
    let mut intent = surface_user_turn_intent(snapshot, text);
    intent.correlation = surface::OperationIngressCorrelation::AcpPrompt {
        session_id: surface::NonEmptyText::try_new(session_id).unwrap(),
        inbound_seq: surface::SequenceNumber::new(inbound_seq),
        rpc_request_id: surface::AcpRequestId::Integer(1),
    };
    intent
}

fn committed_surface_value<T>(reply: surface::MutationReply<T>) -> T {
    match reply {
        surface::MutationReply::Committed { value, .. } => value,
        surface::MutationReply::Deferred { .. } => panic!("surface mutation was deferred"),
        surface::MutationReply::Uncommitted { .. } => {
            panic!("surface mutation was not committed")
        }
    }
}

fn terminal_failure_child_check(condition: bool, message: &str) {
    if !condition {
        eprintln!("{message}");
        std::process::exit(101);
    }
}

fn fresh_surface_attachment(
    handle: &surface::RuntimeSurfaceHandle,
) -> surface::FreshSurfaceAttachment {
    fresh_surface_attachment_with_capabilities(
        handle,
        BTreeSet::from([
            surface::SurfaceCapability::ReadSnapshot,
            surface::SurfaceCapability::SubmitOperation,
            surface::SurfaceCapability::ControlBoundOperation,
            surface::SurfaceCapability::ManageThreadSettings,
        ]),
    )
}

fn fresh_surface_attachment_with_capabilities(
    handle: &surface::RuntimeSurfaceHandle,
    requested_capabilities: BTreeSet<surface::SurfaceCapability>,
) -> surface::FreshSurfaceAttachment {
    match handle.attach_fresh(surface::FreshAttachRequest {
        request_id: surface_request_id(),
        role: surface::SurfaceAttachmentRole::Tui,
        requested_capabilities,
        interaction_capabilities: BTreeSet::new(),
    }) {
        surface::AttachResult::FreshAttached { attachment } => attachment,
        _ => panic!("fresh TUI attachment failed"),
    }
}

fn fresh_surface_interaction_attachment(
    handle: &surface::RuntimeSurfaceHandle,
) -> surface::FreshSurfaceAttachment {
    match handle.attach_fresh(surface::FreshAttachRequest {
        request_id: surface_request_id(),
        role: surface::SurfaceAttachmentRole::Tui,
        requested_capabilities: BTreeSet::from([
            surface::SurfaceCapability::ReadSnapshot,
            surface::SurfaceCapability::SubmitOperation,
            surface::SurfaceCapability::ControlBoundOperation,
            surface::SurfaceCapability::RespondGrantedInteraction,
        ]),
        interaction_capabilities: BTreeSet::from([surface::SurfaceInteractionKind::UserInput]),
    }) {
        surface::AttachResult::FreshAttached { attachment } => attachment,
        _ => panic!("fresh interaction attachment failed"),
    }
}

fn fresh_background_approval_attachment(
    handle: &surface::RuntimeSurfaceHandle,
) -> surface::FreshSurfaceAttachment {
    match handle.attach_fresh(surface::FreshAttachRequest {
        request_id: surface_request_id(),
        role: surface::SurfaceAttachmentRole::Tui,
        requested_capabilities: BTreeSet::from([
            surface::SurfaceCapability::ReadSnapshot,
            surface::SurfaceCapability::ManageTask,
            surface::SurfaceCapability::ControlBoundOperation,
            surface::SurfaceCapability::RespondGrantedInteraction,
        ]),
        interaction_capabilities: BTreeSet::from([
            surface::SurfaceInteractionKind::BackgroundApproval,
        ]),
    }) {
        surface::AttachResult::FreshAttached { attachment } => attachment,
        _ => panic!("fresh background approval attachment failed"),
    }
}

fn foreground_background_approval_task(
    attachment: &surface::FreshSurfaceAttachment,
    interaction_id: &surface::SurfaceInteractionId,
) {
    let interaction = attachment
        .baseline
        .snapshot
        .interactions
        .iter()
        .find(|interaction| &interaction.interaction_id == interaction_id)
        .expect("background approval interaction is visible");
    let surface::SurfaceInteractionRequest::BackgroundApproval { task, .. } =
        &interaction.request
    else {
        panic!("background approval interaction has the expected request kind");
    };
    let projected = attachment
        .baseline
        .snapshot
        .tasks
        .iter()
        .find(|candidate| candidate.task_id == task.task_id)
        .expect("background approval task is visible");
    let _ = committed_surface_value(
        attachment
            .client
            .task_control(
                surface_request_id(),
                surface::TaskControlAction::Foreground {
                    fence: surface::SurfaceTaskFence {
                        task_id: projected.task_id.clone(),
                        task_revision: projected.revision,
                        background_owner: projected.background_fence.clone(),
                    },
                },
            )
            .expect("explicitly foreground background approval task"),
    );
}

/// Reserves and admits a user turn from the current snapshot: its operation
/// and first generation.
fn admit_surface_turn(
    handle: &surface::RuntimeSurfaceHandle,
    attachment: &surface::FreshSurfaceAttachment,
    prompt: &str,
) -> (surface::SurfaceOperationId, surface::SurfaceOperationFence) {
    let snapshot = fresh_surface_attachment_with_capabilities(
        handle,
        BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
    )
    .baseline
    .snapshot;
    let reserved = committed_surface_value(
        attachment
            .client
            .reserve_operation(
                surface_request_id(),
                surface_user_turn_intent(&snapshot, prompt),
            )
            .expect("reserve surface turn"),
    );
    let admitted = committed_surface_value(
        attachment
            .client
            .admit_reserved(
                surface_request_id(),
                reserved.operation_id.clone(),
                reserved.lease.lease_id,
            )
            .expect("admit surface turn"),
    );
    let surface::AdmissionOutput::Admitted {
        first_generation, ..
    } = admitted
    else {
        panic!("surface turn was queued");
    };
    (reserved.operation_id, first_generation)
}

/// Runs a user turn in the foreground until it succeeds.
fn run_surface_turn_to_success(
    handle: &surface::RuntimeSurfaceHandle,
    attachment: &surface::FreshSurfaceAttachment,
    prompt: &str,
) {
    let (operation_id, _) = admit_surface_turn(handle, attachment, prompt);
    assert!(matches!(
        attachment
            .client
            .wait_operation_terminal(surface_request_id(), operation_id)
            .expect("wait surface turn"),
        surface::WaitOperationTerminalResult::Terminal { value }
            if matches!(value.terminal, surface::OperationTerminal::Succeeded { .. })
    ));
}

fn detach_surface_attachment(
    handle: &surface::RuntimeSurfaceHandle,
    attachment: &surface::FreshSurfaceAttachment,
) {
    assert!(matches!(
        handle.detach(
            &attachment.client,
            surface::DetachRequest {
                request_id: surface_request_id(),
            },
        ),
        surface::DetachResult::Detached { .. } | surface::DetachResult::AlreadyDetached { .. }
    ));
}

struct WorkflowCancelShutdownFixture {
    host: RuntimeHost,
    thread: RuntimeThreadHandle,
    _home: tempfile::TempDir,
    _home_guard: crate::history::TestDeepAnvilHomeGuard,
    cwd: tempfile::TempDir,
    transcript_path: PathBuf,
    workflow_operation_id: surface::SurfaceOperationId,
    task_id: surface::SurfaceTaskId,
    workflow_run_id: surface::SurfaceWorkflowRunId,
    prepared_control: surface::SurfaceCommitBatch,
    foreground_cancel_observed: Receiver<()>,
    foreground_completed: Receiver<()>,
}

fn checkpoint_failed_workflow_cancel_with_active_foreground(
    checkpoint_failures: usize,
) -> WorkflowCancelShutdownFixture {
    let home = tempfile::tempdir().unwrap();
    let _home = crate::history::redirect_test_deepanvil_home(home.path());
    let cwd = tempfile::tempdir().unwrap();
    let workflow_dir = cwd.path().join(".deepanvil").join("workflows");
    std::fs::create_dir_all(&workflow_dir).unwrap();
    std::fs::write(
        workflow_dir.join("shutdown-cancel.js"),
        "export const meta = { name: 'shutdown-cancel', description: 'shutdown cancel', phases: ['main'] };\nexport default await phase('main', async () => agent('mock_stream_delay_ms 30000'));",
    )
    .unwrap();
    deepanvil_core::config::folder_trust::set_trust_with_config_dir(
        cwd.path(),
        home.path(),
        deepanvil_core::config::folder_trust::TrustLevel::Trusted,
    )
    .unwrap();
    let (entered_tx, entered_rx) = mpsc::sync_channel(1);
    let (cancel_observed_tx, cancel_observed_rx) = mpsc::sync_channel(1);
    let (completed_tx, completed_rx) = mpsc::sync_channel(1);
    let host = RuntimeHost::start_with_executor(Arc::new(CancelAwareShutdownExecutor {
        entered: entered_tx,
        cancel_observed: cancel_observed_tx,
        completed: completed_tx,
    }))
    .expect("start workflow shutdown runtime");
    let mut config = surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record);
    config.approval_mode = ApprovalMode::FullAuto;
    let thread = host
        .start_thread(config, "workflow cancel during shutdown")
        .expect("start recorded workflow shutdown thread");
    let transcript_path = SessionStore::new()
        .load_session(thread.thread_id())
        .expect("load workflow shutdown transcript")
        .path;
    let surface_handle = thread.surface();
    let attachment = fresh_surface_attachment_with_capabilities(
        &surface_handle,
        BTreeSet::from([
            surface::SurfaceCapability::ReadSnapshot,
            surface::SurfaceCapability::SubmitOperation,
            surface::SurfaceCapability::ControlBoundOperation,
            surface::SurfaceCapability::ManageWorkflow,
        ]),
    );
    let workflow = committed_surface_value(
        attachment
            .client
            .workflow_control(
                surface_request_id(),
                surface::WorkflowControlAction::Launch {
                    catalog_entry_id: surface::SurfaceCatalogEntryId::try_new(
                        "shutdown-cancel",
                    )
                    .unwrap(),
                    observed_catalog_revision: surface::WorkflowCatalogRevision::try_new(1)
                        .unwrap(),
                    args: Vec::new(),
                    parent: None,
                },
            )
            .expect("launch workflow for shutdown cancellation"),
    );
    let workflow_operation_id = workflow.operation_id.expect("workflow operation");
    let task_id = workflow.workflow.task_id;
    let workflow_run_id = workflow.workflow.workflow_run_id;
    let foreground = committed_surface_value(
        attachment
            .client
            .reserve_operation(
                surface_request_id(),
                surface_user_turn_intent(
                    &attachment.baseline.snapshot,
                    "keep active until host shutdown",
                ),
            )
            .expect("reserve active foreground turn"),
    );
    let _ = committed_surface_value(
        attachment
            .client
            .admit_reserved(
                surface_request_id(),
                foreground.operation_id,
                foreground.lease.lease_id,
            )
            .expect("admit active foreground turn"),
    );
    entered_rx
        .recv_timeout(SURFACE_TEST_TIMEOUT)
        .expect("foreground turn did not enter executor");
    surface::JsonlSurfaceCommitLedger::inject_terminal_checkpoint_failures(
        transcript_path.clone(),
        checkpoint_failures,
    );
    assert!(matches!(
        attachment
            .client
            .cancel_operation(surface_request_id(), workflow_operation_id.clone()),
        Err(surface::SurfaceClientCommandError::RuntimeUnavailable)
    ));
    let prepared_control =
        surface::JsonlSurfaceCommitLedger::new(&transcript_path, attachment.baseline.cursor)
            .recover_batches()
            .expect("read prepared workflow control")
            .prepared
            .expect("workflow cancellation checkpoint failure must retain its exact batch");
    WorkflowCancelShutdownFixture {
        host,
        thread,
        _home: home,
        _home_guard: _home,
        cwd,
        transcript_path,
        workflow_operation_id,
        task_id,
        workflow_run_id,
        prepared_control,
        foreground_cancel_observed: cancel_observed_rx,
        foreground_completed: completed_rx,
    }
}

fn collect_requested_surface_interaction(
    receiver: &mut surface::SurfaceSubscriptionReceiver,
) -> surface::SurfaceInteractionView {
    let deadline = Instant::now() + SURFACE_TEST_TIMEOUT;
    loop {
        while let Some(item) = receiver.try_recv() {
            if let surface::SurfaceSubscriptionItem::Batch { batch } = item {
                for event in batch.events.as_slice() {
                    if let surface::SurfaceEvent::Interaction(
                        surface::InteractionPatch::Requested { interaction },
                    ) = &event.event
                    {
                        return interaction.clone();
                    }
                }
            }
        }
        assert!(
            Instant::now() < deadline,
            "typed interaction request was not published"
        );
        std::thread::yield_now();
    }
}

fn fresh_surface_goal_approval_attachment(
    handle: &surface::RuntimeSurfaceHandle,
) -> surface::FreshSurfaceAttachment {
    match handle.attach_fresh(surface::FreshAttachRequest {
        request_id: surface_request_id(),
        role: surface::SurfaceAttachmentRole::Tui,
        requested_capabilities: BTreeSet::from([
            surface::SurfaceCapability::ReadSnapshot,
            surface::SurfaceCapability::SubmitOperation,
            surface::SurfaceCapability::ControlBoundOperation,
            surface::SurfaceCapability::ManageGoal,
            surface::SurfaceCapability::RespondGrantedInteraction,
        ]),
        interaction_capabilities: BTreeSet::from([
            surface::SurfaceInteractionKind::ToolApproval,
        ]),
    }) {
        surface::AttachResult::FreshAttached { attachment } => attachment,
        _ => panic!("attach Goal approval client"),
    }
}

fn supplied_surface_goal_input(text: &str) -> surface::GoalRunInput {
    surface::GoalRunInput::Supplied {
        request: surface::SurfaceInputRequest {
            blocks: surface::NonEmptyVec::try_new(vec![
                surface::SurfaceInputRequestBlock::Text {
                    text: surface::DisplayText::new(text),
                },
            ])
            .unwrap(),
            typed: None,
        },
    }
}

fn collect_surface_interaction_route(
    receiver: &mut surface::SurfaceSubscriptionReceiver,
    interaction_id: &surface::SurfaceInteractionId,
) -> surface::SurfaceInteractionRoute {
    let deadline = Instant::now() + SURFACE_TEST_TIMEOUT;
    loop {
        while let Some(item) = receiver.try_recv() {
            if let surface::SurfaceSubscriptionItem::Batch { batch } = item {
                for event in batch.events.as_slice() {
                    if let surface::SurfaceEvent::Interaction(
                        surface::InteractionPatch::RouteChanged {
                            interaction_id: candidate,
                            route,
                            ..
                        },
                    ) = &event.event
                        && candidate == interaction_id
                    {
                        return route.clone();
                    }
                }
            }
        }
        assert!(
            Instant::now() < deadline,
            "typed interaction route change was not published"
        );
        std::thread::yield_now();
    }
}

fn corrupt_exact_selector(
    mut selector: surface::InteractionSelector,
    corruption: ExactSelectorCorruption,
) -> surface::InteractionSelector {
    let surface::InteractionSelector::Exact {
        expected_revision,
        response_token,
        response_route_epoch,
        response_grant_token,
        operation_fence,
        ..
    } = &mut selector
    else {
        panic!("actor probe returned an opaque selector")
    };
    match corruption {
        ExactSelectorCorruption::Revision => {
            *expected_revision =
                surface::InteractionRevision::try_new(expected_revision.get() + 1)
                    .expect("test interaction revision did not exhaust");
        }
        ExactSelectorCorruption::ResponseToken => {
            let mut bytes = *response_token.key_bytes();
            bytes[0] ^= 0xff;
            *response_token = surface::SurfaceResponseToken::new(bytes);
        }
        ExactSelectorCorruption::RouteEpoch => {
            *response_route_epoch =
                surface::ResponseRouteEpoch::try_new(response_route_epoch.get() + 1)
                    .expect("test route epoch did not exhaust");
        }
        ExactSelectorCorruption::OperationFence => {
            operation_fence.generation_id =
                surface::SurfaceGenerationId::new(operation_fence.generation_id.get() + 1);
        }
        ExactSelectorCorruption::GrantToken => {
            let mut bytes = *response_grant_token.key_bytes();
            bytes[0] ^= 0xff;
            *response_grant_token = surface::SurfaceResponseGrantToken::new(bytes);
        }
    }
    selector
}

fn assert_exact_selector_rejection_is_non_consuming(
    corruption: ExactSelectorCorruption,
    expected_stale: bool,
    expected_code: surface::SurfaceMutationErrorCode,
) {
    let cwd = tempfile::tempdir().unwrap();
    let (answer_tx, answer_rx) = mpsc::sync_channel(1);
    let host = RuntimeHost::start_with_executor(Arc::new(ExactSelectorUserInputExecutor {
        answer_tx,
    }))
    .expect("start runtime host");
    let thread = host
        .start_thread(
            surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record),
            "validate exact interaction selector",
        )
        .expect("start recorded runtime thread");
    let surface = thread.surface();
    let attachment = fresh_surface_interaction_attachment(&surface);
    let _subscription = surface
        .claim_subscription(&attachment.subscription)
        .expect("claim interaction subscription");
    let reserved = committed_surface_value(
        attachment
            .client
            .reserve_operation(
                surface_request_id(),
                surface_user_turn_intent(
                    &attachment.baseline.snapshot,
                    "request exact interaction",
                ),
            )
            .expect("reserve typed operation"),
    );
    let operation_id = reserved.operation_id.clone();
    let _ = committed_surface_value(
        attachment
            .client
            .admit_reserved(
                surface_request_id(),
                operation_id.clone(),
                reserved.lease.lease_id,
            )
            .expect("admit typed operation"),
    );
    let deadline = Instant::now() + SURFACE_TEST_TIMEOUT;
    let exact_selector = loop {
        let probe = thread
            .surface_actor_probe_for_test(operation_id.clone())
            .expect("probe resident interaction");
        if let Some(selector) = probe.exact_interaction_selector {
            break selector;
        }
        assert!(
            Instant::now() < deadline,
            "typed interaction did not become resident"
        );
        std::thread::yield_now();
    };
    let response = surface::BoundInteractionResponse::new(
        surface::SurfaceResponseId::try_from_bytes(*uuid::Uuid::now_v7().as_bytes())
            .expect("generated UUID is v7"),
        surface::SurfaceClientInteractionAnswer::UserInput {
            decision: surface::SurfaceUserInputDecision::Answer(surface::DisplayText::new(
                "accepted",
            )),
        },
        surface::BrokerInteractionAnswerPolicy::NativeStrict,
        surface::ApplicableAuthorityFingerprint::not_applicable(),
    );
    let rejected = thread
        .respond_surface_interaction_for_test(
            attachment.client.clone(),
            surface_request_id(),
            corrupt_exact_selector(exact_selector.clone(), corruption),
            response.clone(),
        )
        .expect("actor returns typed selector rejection");
    let (actual_stale, actual_code) = match rejected {
        surface::MutationReply::Uncommitted {
            mutation: surface::UncommittedMutation::Invalid { error, .. },
        } => (false, error.error().code),
        surface::MutationReply::Uncommitted {
            mutation: surface::UncommittedMutation::Stale { error, .. },
        } => (true, error.error().code),
        _ => panic!("invalid exact selector consumed or deferred the interaction"),
    };
    assert_eq!(actual_stale, expected_stale);
    assert_eq!(actual_code, expected_code);
    assert!(
        answer_rx.try_recv().is_err(),
        "invalid exact selector woke the native waiter"
    );

    let _ = committed_surface_value(
        thread
            .respond_surface_interaction_for_test(
                attachment.client.clone(),
                surface_request_id(),
                exact_selector,
                response,
            )
            .expect("valid exact selector remains usable"),
    );
    assert_eq!(
        answer_rx.recv_timeout(SURFACE_TEST_TIMEOUT).unwrap(),
        Some("accepted".to_string())
    );
    let _ = attachment
        .client
        .wait_operation_terminal(surface_request_id(), operation_id)
        .expect("wait exact-selector operation terminal");
    host.shutdown().expect("shutdown runtime host");
}

#[test]
fn typed_workflow_launch_while_foreground_running_is_invalid() {
    let cwd = tempfile::tempdir().unwrap();
    let (entered_tx, entered_rx) = mpsc::sync_channel(1);
    let (release_tx, release_rx) = mpsc::sync_channel(1);
    let host = RuntimeHost::start_with_executor(Arc::new(GatedSuccessExecutor {
        entered: entered_tx,
        release: Mutex::new(release_rx),
    }))
    .expect("start runtime host");
    let thread = host
        .start_thread(
            surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record),
            "busy workflow launch",
        )
        .expect("start thread");
    let handle = thread.surface();
    let attachment = fresh_surface_attachment_with_capabilities(
        &handle,
        BTreeSet::from([
            surface::SurfaceCapability::ReadSnapshot,
            surface::SurfaceCapability::SubmitOperation,
            surface::SurfaceCapability::ManageWorkflow,
        ]),
    );
    let (operation_id, _) = admit_surface_turn(&handle, &attachment, "hold foreground turn");
    entered_rx
        .recv_timeout(SURFACE_TEST_TIMEOUT)
        .expect("foreground entered");
    let snapshot = || {
        fresh_surface_attachment_with_capabilities(
            &handle,
            BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
        )
        .baseline
        .snapshot
    };
    let before = snapshot();
    let reply = attachment.client.workflow_control(
        surface_request_id(),
        surface::WorkflowControlAction::Launch {
            catalog_entry_id: surface::SurfaceCatalogEntryId::try_new("probe").unwrap(),
            observed_catalog_revision: surface::WorkflowCatalogRevision::try_new(1).unwrap(),
            args: Vec::new(),
            parent: None,
        },
    );
    let after = snapshot();
    release_tx.send(()).expect("release foreground");
    attachment
        .client
        .wait_operation_terminal(surface_request_id(), operation_id)
        .expect("wait foreground terminal");
    host.shutdown().expect("shutdown runtime host");
    let surface::MutationReply::Uncommitted {
        mutation: surface::UncommittedMutation::Invalid { error, .. },
    } = reply.expect("typed workflow refusal")
    else {
        panic!("expected invalid launch while foreground is running");
    };
    assert_eq!(
        error.error().code,
        surface::SurfaceMutationErrorCode::IllegalState
    );
    assert_eq!(
        error.error().message.as_str(),
        "another operation is running; run the workflow after it finishes"
    );
    assert!(before.foreground_operation.is_some());
    assert!(after.tasks == before.tasks);
    assert!(after.workflows == before.workflows);
    assert!(after.queued_operations == before.queued_operations);
    assert!(after.operation_history == before.operation_history);
    assert!(after.foreground_operation == before.foreground_operation);
}

#[test]
fn fix4_foreign_request_at_a_gapped_follow_does_not_cancel_the_active_turn() {
    let cwd = tempfile::tempdir().unwrap();
    let marker = ReleaseMarker(cwd.path().join("release-follow"));
    let host = RuntimeHost::start().unwrap();
    let config = surface_test_config(cwd.path().to_owned(), HistoryMode::Record);
    let thread = host.start_thread(config, "foreign request").unwrap();
    let (sender, follows) = mpsc::channel();
    thread.set_prompt_queue_surface_observer(
        Arc::new(|_: &deepanvil_core::event_schema::EventEnvelope| Ok(())),
        sender,
    );
    thread
        .prompt_queue(crate::prompt_queue::PromptQueueAction::Add {
            input: crate::prompt_queue::PromptQueueInput::text(format!(
                "mock_stream_release_marker {}",
                marker.0.display()
            )),
        })
        .unwrap();
    let mut follow = follows.recv_timeout(SURFACE_TEST_TIMEOUT).unwrap();
    let fence = loop {
        let Some(surface::SurfaceSubscriptionItem::Batch { batch }) =
            follow.subscription.recv_timeout(SURFACE_TEST_TIMEOUT)
        else {
            panic!("no followed start")
        };
        if let Some(fence) = batch
            .events
            .as_slice()
            .iter()
            .find_map(|envelope| match &envelope.event {
                surface::SurfaceEvent::Operation(
                    surface::OperationPatch::AgentLoopTurnStarted { turn },
                ) => Some(turn.fence.clone()),
                _ => None,
            })
        {
            break fence;
        }
    };
    follow
        .subscription
        .gap_signal()
        .store(true, std::sync::atomic::Ordering::Release);
    let foreign = surface::SurfaceOperationFence {
        operation_id: surface::SurfaceOperationId::try_from_bytes(
            *uuid::Uuid::now_v7().as_bytes(),
        )
        .unwrap(),
        ..fence
    };
    let (reply, answer) = mpsc::sync_channel(1);
    thread
        .command_tx
        .try_send(ThreadCommand::SurfaceRequestUserInput {
            fence: foreign,
            request: crate::lifecycle::RuntimeUserInputRequest::single(
                "foreign",
                "?",
                Vec::new(),
            ),
            reply,
        })
        .unwrap();
    assert!(answer.recv_timeout(SURFACE_TEST_TIMEOUT).unwrap().is_err());
    marker.release();
    let receipt = follow
        .client
        .wait_operation_terminal(surface_request_id(), follow.operation.clone())
        .unwrap();
    host.shutdown().unwrap();
    assert!(
        matches!(receipt, surface::WaitOperationTerminalResult::Terminal { value } if matches!(value.terminal, surface::OperationTerminal::Succeeded {..})),
        "foreign request cancelled main"
    );
}

#[test]
fn queued_surface_request_is_committed_and_granted_to_the_follower() {
    followed_queued_approval(false);
}

#[test]
fn host_interrupt_commits_followed_request_cancellation_before_terminal() {
    followed_queued_approval(true);
}

fn followed_queued_approval(interrupt: bool) {
    let cwd = tempfile::tempdir().unwrap();
    std::fs::write(cwd.path().join("witness.txt"), "before").unwrap();
    let mut config = surface_test_config(cwd.path().to_owned(), HistoryMode::Record);
    config.approval_mode = deepanvil_core::approval_types::ApprovalMode::Suggest;
    let host = RuntimeHost::start().unwrap();
    let thread = host.start_thread(config, "queued approval").unwrap();
    let (sender, follows) = mpsc::channel();
    thread.set_prompt_queue_surface_observer(
        Arc::new(|_: &deepanvil_core::event_schema::EventEnvelope| Ok(())),
        sender,
    );
    thread
        .prompt_queue(crate::prompt_queue::PromptQueueAction::Add {
            input: crate::prompt_queue::PromptQueueInput::text(
                "edit witness.txt :: before => after",
            ),
        })
        .unwrap();
    let mut follow = follows.recv_timeout(SURFACE_TEST_TIMEOUT).unwrap();
    let deadline = Instant::now() + SURFACE_TEST_TIMEOUT;
    let mut requested = None;
    while let Some(surface::SurfaceSubscriptionItem::Batch { batch }) = follow
        .subscription
        .recv_timeout(deadline.saturating_duration_since(Instant::now()))
    {
        if let Some(interaction) =
            batch
                .events
                .as_slice()
                .iter()
                .find_map(|envelope| match &envelope.event {
                    surface::SurfaceEvent::Interaction(
                        surface::InteractionPatch::Requested { interaction },
                    ) if interaction.fence.operation_id == follow.operation => {
                        Some(interaction.clone())
                    }
                    _ => None,
                })
        {
            requested = Some(interaction);
            break;
        }
        if Instant::now() >= deadline {
            break;
        }
    }
    let request = requested.expect("missing committed request for queued edit");
    assert!(
        matches!(&request.route, surface::SurfaceInteractionRoute::Exclusive { attachment_id, .. } if attachment_id == follow.client.attachment_id())
    );
    if interrupt {
        assert!(thread.interrupt_active_with_completion().unwrap().is_some());
        let mut cancelled_at = None;
        'terminal: loop {
            let Some(surface::SurfaceSubscriptionItem::Batch { batch }) =
                follow.subscription.recv_timeout(SURFACE_TEST_TIMEOUT)
            else {
                panic!("missing committed terminal")
            };
            for envelope in batch.events.as_slice() {
                match &envelope.event {
                    surface::SurfaceEvent::Interaction(
                        surface::InteractionPatch::Cancelled {
                            interaction_id,
                            reason:
                                surface::InteractionCancelReason::OperationCancelled {
                                    reason: surface::CancelReason::User,
                                },
                            ..
                        },
                    ) if interaction_id == &request.interaction_id => {
                        cancelled_at = Some(batch.cursor_after.next_seq)
                    }
                    surface::SurfaceEvent::Operation(surface::OperationPatch::Terminal {
                        record,
                    }) if record.operation_id == follow.operation => {
                        assert!(matches!(
                            record.terminal,
                            surface::OperationTerminal::Cancelled {
                                reason: surface::CancelReason::User
                            }
                        ));
                        assert!(
                            cancelled_at.is_some_and(|seq| seq < batch.cursor_after.next_seq),
                            "request cancellation must be committed before the operation terminal"
                        );
                        break 'terminal;
                    }
                    _ => {}
                }
            }
        }
    } else {
        committed_surface_value(
            follow
                .client
                .respond_interaction_by_id(
                    surface_request_id(),
                    request.interaction_id,
                    surface::SurfaceClientInteractionAnswer::ToolApproval {
                        decision: surface::SurfaceAllowDeny::Deny,
                    },
                )
                .unwrap(),
        );
    }
    assert!(matches!(
        follow
            .client
            .wait_operation_terminal(surface_request_id(), follow.operation.clone())
            .unwrap(),
        surface::WaitOperationTerminalResult::Terminal { .. }
    ));
    drop(follow);
    host.shutdown().unwrap();
    assert_eq!(
        std::fs::read_to_string(cwd.path().join("witness.txt")).unwrap(),
        "before"
    );
}

#[test]
fn queued_surface_follower_receives_the_repaired_final_commit() {
    let cwd = tempfile::tempdir().unwrap();
    let host = RuntimeHost::start().unwrap();
    let thread = host
        .start_thread(
            surface_test_config(cwd.path().to_owned(), HistoryMode::Record),
            "queued repair",
        )
        .unwrap();
    let path = SessionStore::new()
        .load_session(thread.thread_id())
        .unwrap()
        .path;
    let (send, follows) = mpsc::channel();
    let (raw, observed) = mpsc::channel();
    thread.set_prompt_queue_surface_observer(
        Arc::new(move |_: &deepanvil_core::event_schema::EventEnvelope| {
            let _ = raw.send(());
            Ok(())
        }),
        send,
    );
    surface::JsonlSurfaceCommitLedger::inject_generation_append_failure_once(path.clone());
    surface::JsonlSurfaceCommitLedger::inject_terminal_append_failure_once(path);
    thread
        .prompt_queue(crate::prompt_queue::PromptQueueAction::Add {
            input: crate::prompt_queue::PromptQueueInput::text("queued repair"),
        })
        .unwrap();
    let mut follow = follows.recv_timeout(SURFACE_TEST_TIMEOUT).unwrap();
    let mut cursor = follow.baseline.cursor;
    loop {
        let Some(surface::SurfaceSubscriptionItem::Batch { batch }) =
            follow.subscription.recv_timeout(SURFACE_TEST_TIMEOUT)
        else {
            panic!("no repaired terminal on queue subscription")
        };
        assert_eq!(batch.cursor_before, cursor);
        cursor = batch.cursor_after.clone();
        if let Some(record) =
            batch
                .events
                .as_slice()
                .iter()
                .find_map(|event| match &event.event {
                    surface::SurfaceEvent::Operation(surface::OperationPatch::Terminal {
                        record,
                    }) if record.operation_id == follow.operation => Some(record),
                    _ => None,
                })
        {
            assert!(matches!(
                record.terminal,
                surface::OperationTerminal::Failed {
                    class: surface::FailureClass::Persistence,
                    ..
                }
            ));
            break;
        }
    }
    host.shutdown().unwrap();
    assert!(
        observed.try_iter().next().is_none(),
        "the repaired typed operation must not also run through the legacy observer"
    );
}

#[test]
fn failed_typed_admission_is_terminal_and_allows_next_turn_without_restart() {
    let cwd = tempfile::tempdir().unwrap();
    let (entered_tx, entered_rx) = mpsc::sync_channel(1);
    let (release_tx, release_rx) = mpsc::sync_channel(1);
    let host = RuntimeHost::start_with_executor(Arc::new(GatedSuccessExecutor {
        entered: entered_tx,
        release: Mutex::new(release_rx),
    }))
    .expect("start runtime host");
    let thread = host
        .start_thread(
            surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record),
            "repair failed typed admission",
        )
        .expect("start recorded runtime thread");
    let transcript_path = SessionStore::new()
        .load_session(thread.thread_id())
        .expect("load runtime transcript")
        .path;
    let surface = thread.surface();
    let attachment = fresh_surface_attachment(&surface);
    let first = committed_surface_value(
        attachment
            .client
            .reserve_operation(
                surface_request_id(),
                surface_user_turn_intent(&attachment.baseline.snapshot, "first turn"),
            )
            .expect("reserve first typed operation"),
    );
    surface::JsonlSurfaceCommitLedger::inject_generation_append_failure_once(
        transcript_path.clone(),
    );
    surface::JsonlSurfaceCommitLedger::inject_admission_repair_append_failure_once(
        transcript_path.clone(),
    );
    assert!(
        attachment
            .client
            .admit_reserved(
                surface_request_id(),
                first.operation_id.clone(),
                first.lease.lease_id,
            )
            .is_err(),
        "admission should report the injected durable failure"
    );
    let failed = attachment
        .client
        .wait_operation_terminal(surface_request_id(), first.operation_id.clone())
        .expect("wait repaired admission terminal");
    assert!(matches!(
        failed,
        surface::WaitOperationTerminalResult::Terminal { value }
            if matches!(
                value.terminal,
                surface::OperationTerminal::Failed {
                    class: surface::FailureClass::Persistence,
                    ..
                }
            )
    ));

    let second = committed_surface_value(
        attachment
            .client
            .reserve_operation(
                surface_request_id(),
                surface_user_turn_intent(&attachment.baseline.snapshot, "second turn"),
            )
            .expect("reserve second typed operation after repair"),
    );
    let admitted = committed_surface_value(
        attachment
            .client
            .admit_reserved(
                surface_request_id(),
                second.operation_id.clone(),
                second.lease.lease_id,
            )
            .expect("admit second typed operation after repair"),
    );
    assert!(matches!(
        admitted,
        surface::AdmissionOutput::Admitted { .. }
    ));
    entered_rx
        .recv_timeout(SURFACE_TEST_TIMEOUT)
        .expect("second turn did not reach executor");
    release_tx.send(()).expect("release second turn");
    let second_terminal = attachment
        .client
        .wait_operation_terminal(surface_request_id(), second.operation_id)
        .expect("wait second turn terminal");
    assert!(matches!(
        second_terminal,
        surface::WaitOperationTerminalResult::Terminal { value }
            if matches!(value.terminal, surface::OperationTerminal::Succeeded { .. })
    ));
    host.shutdown().expect("shutdown repaired runtime host");
}

#[test]
fn typed_manual_compaction_cancel_settles_context_before_cancelled_terminal() {
    let cwd = tempfile::tempdir().unwrap();
    let (entered_tx, entered_rx) = mpsc::sync_channel(1);
    let (cancel_observed_tx, cancel_observed_rx) = mpsc::sync_channel(1);
    let (completed_tx, completed_rx) = mpsc::sync_channel(1);
    let host = RuntimeHost::start_with_executor(Arc::new(CancelAwareShutdownExecutor {
        entered: entered_tx,
        cancel_observed: cancel_observed_tx,
        completed: completed_tx,
    }))
    .expect("start runtime host");
    let thread = host
        .start_thread(
            surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record),
            "cancel typed manual compaction",
        )
        .expect("start recorded runtime thread");
    let surface = thread.surface();
    let attachment = fresh_surface_attachment(&surface);
    let initial_window_id = attachment.baseline.snapshot.context.window_id.clone();
    let output = committed_surface_value(
        attachment
            .client
            .manual_compact(
                surface_request_id(),
                attachment.baseline.snapshot.context.revision,
            )
            .expect("start typed manual compaction"),
    );
    entered_rx
        .recv_timeout(SURFACE_TEST_TIMEOUT)
        .expect("manual compaction entered executor");

    let _ = committed_surface_value(
        attachment
            .client
            .cancel_operation(surface_request_id(), output.operation_id.clone())
            .expect("cancel typed manual compaction"),
    );
    cancel_observed_rx
        .recv_timeout(SURFACE_TEST_TIMEOUT)
        .expect("executor observed manual compaction cancel");
    completed_rx
        .recv_timeout(SURFACE_TEST_TIMEOUT)
        .expect("manual compaction executor completed");
    let terminal = attachment
        .client
        .wait_operation_terminal(surface_request_id(), output.operation_id.clone())
        .expect("wait manual compaction terminal");
    assert!(matches!(
        terminal,
        surface::WaitOperationTerminalResult::Terminal { value }
            if matches!(
                value.terminal,
                surface::OperationTerminal::Cancelled {
                    reason: surface::CancelReason::User
                }
            )
    ));
    let refreshed = fresh_surface_attachment(&surface);
    assert_eq!(
        refreshed.baseline.snapshot.context.compaction,
        surface::CompactionState::Idle
    );
    assert_ne!(
        refreshed.baseline.snapshot.context.window_id, initial_window_id,
        "successful compaction must advance the model-visible context identity"
    );

    host.shutdown().expect("shutdown runtime host");
}

#[test]
fn typed_manual_compaction_completion_append_failure_retries_before_terminal() {
    let cwd = tempfile::tempdir().unwrap();
    let (entered_tx, entered_rx) = mpsc::sync_channel(2);
    let (release_tx, release_rx) = mpsc::sync_channel(1);
    let host = RuntimeHost::start_with_executor(Arc::new(GatedSuccessExecutor {
        entered: entered_tx,
        release: Mutex::new(release_rx),
    }))
    .expect("start runtime host");
    let thread = host
        .start_thread(
            surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record),
            "retry typed manual compaction completion",
        )
        .expect("start recorded runtime thread");
    let transcript_path = SessionStore::new()
        .load_session(thread.thread_id())
        .expect("load runtime transcript")
        .path;
    let surface = thread.surface();
    let attachment = fresh_surface_attachment(&surface);
    let mut subscription = surface
        .claim_subscription(&attachment.subscription)
        .expect("claim manual compaction subscription");
    let compact_request_id = surface_request_id();
    let output = committed_surface_value(
        attachment
            .client
            .manual_compact(
                compact_request_id.clone(),
                attachment.baseline.snapshot.context.revision,
            )
            .expect("start typed manual compaction"),
    );
    entered_rx
        .recv_timeout(SURFACE_TEST_TIMEOUT)
        .expect("manual compaction entered executor");
    surface::JsonlSurfaceCommitLedger::inject_manual_compaction_completion_append_failures(
        transcript_path,
        2,
    );
    release_tx.send(()).expect("release manual compaction");
    let deadline = Instant::now() + SURFACE_TEST_TIMEOUT;
    loop {
        let probe = thread
            .surface_actor_probe_for_test(output.operation_id.clone())
            .expect("probe retained manual compaction completion");
        if probe.pending_manual_compaction_completion {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "manual compaction completion was not retained for retry"
        );
        std::thread::yield_now();
    }
    assert!(matches!(
        attachment.client.reserve_operation(
            surface_request_id(),
            surface_user_turn_intent(
                &attachment.baseline.snapshot,
                "must not advance the cursor during compaction retry",
            ),
        ),
        Err(surface::SurfaceClientCommandError::RuntimeUnavailable)
    ));

    let terminal = attachment
        .client
        .wait_operation_terminal(surface_request_id(), output.operation_id.clone())
        .expect("wait retried manual compaction terminal");
    assert!(matches!(
        terminal,
        surface::WaitOperationTerminalResult::Terminal { value }
            if matches!(value.terminal, surface::OperationTerminal::Succeeded { .. })
    ));
    assert!(
        entered_rx.try_recv().is_err(),
        "completion retry must not execute compaction again"
    );
    let replayed = committed_surface_value(
        attachment
            .client
            .manual_compact(
                compact_request_id,
                attachment.baseline.snapshot.context.revision,
            )
            .expect("replay typed manual compaction request"),
    );
    assert_eq!(replayed.operation_id, output.operation_id);
    assert_eq!(replayed.admitted_cursor, output.admitted_cursor);
    assert!(
        entered_rx.try_recv().is_err(),
        "idempotent request replay must not execute compaction again"
    );

    let deadline = Instant::now() + SURFACE_TEST_TIMEOUT;
    let mut events = Vec::new();
    loop {
        while let Some(item) = subscription.try_recv() {
            if let surface::SurfaceSubscriptionItem::Batch { batch } = item {
                events.extend(batch.events.as_slice().iter().cloned());
            }
        }
        if events.iter().any(|envelope| {
            matches!(
                &envelope.event,
                surface::SurfaceEvent::Operation(surface::OperationPatch::Terminal {
                    record
                }) if record.operation_id == output.operation_id
            )
        }) {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "manual compaction subscription did not publish terminal"
        );
        std::thread::yield_now();
    }
    let completed = events
        .iter()
        .enumerate()
        .filter_map(|(index, envelope)| {
            matches!(
                &envelope.event,
                surface::SurfaceEvent::Context(surface::SurfaceContextSnapshot {
                    compaction: surface::CompactionState::Completed {
                        operation_id,
                        ..
                    },
                    ..
                }) if operation_id == &output.operation_id
            )
            .then_some(index)
        })
        .collect::<Vec<_>>();
    assert_eq!(
        completed.len(),
        1,
        "completion batch must commit exactly once"
    );
    let terminal_index = events
        .iter()
        .position(|envelope| {
            matches!(
                &envelope.event,
                surface::SurfaceEvent::Operation(surface::OperationPatch::Terminal {
                    record
                }) if record.operation_id == output.operation_id
            )
        })
        .expect("terminal event");
    assert!(
        completed[0] < terminal_index,
        "completion fact must be durable before terminal"
    );

    host.shutdown().expect("shutdown runtime host");
}

#[test]
fn host_shutdown_bounds_persistent_workflow_completion_failure() {
    if !crate::workflow::host::WorkflowHost::node_available() {
        return;
    }
    let _env = crate::history::lock_test_env();
    let home = tempfile::tempdir().unwrap();
    let _home = crate::history::redirect_test_deepanvil_home(home.path());
    let cwd = tempfile::tempdir().unwrap();
    let workflow_dir = cwd.path().join(".deepanvil").join("workflows");
    std::fs::create_dir_all(&workflow_dir).unwrap();
    std::fs::write(
        workflow_dir.join("bounded-shutdown.js"),
        "export const meta = { name: 'bounded-shutdown', description: 'bounded shutdown', phases: ['main'] };\nexport default 'done';",
    )
    .unwrap();
    deepanvil_core::config::folder_trust::set_trust_with_config_dir(
        cwd.path(),
        home.path(),
        deepanvil_core::config::folder_trust::TrustLevel::Trusted,
    )
    .unwrap();
    let mut config = surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record);
    config.approval_mode = ApprovalMode::FullAuto;
    let host = RuntimeHost::start().expect("start workflow runtime");
    let thread = host
        .start_thread(config, "bounded workflow shutdown")
        .expect("start workflow thread");
    let transcript_path = SessionStore::new()
        .load_session(thread.thread_id())
        .expect("load workflow transcript")
        .path;
    surface::JsonlSurfaceCommitLedger::inject_workflow_completion_append_failures(
        transcript_path,
        100,
    );
    let attachment = fresh_surface_attachment_with_capabilities(
        &thread.surface(),
        BTreeSet::from([
            surface::SurfaceCapability::ReadSnapshot,
            surface::SurfaceCapability::ManageWorkflow,
        ]),
    );
    let output = committed_surface_value(
        attachment
            .client
            .workflow_control(
                surface_request_id(),
                surface::WorkflowControlAction::Launch {
                    catalog_entry_id: surface::SurfaceCatalogEntryId::try_new(
                        "bounded-shutdown",
                    )
                    .unwrap(),
                    observed_catalog_revision: surface::WorkflowCatalogRevision::try_new(1)
                        .unwrap(),
                    args: Vec::new(),
                    parent: None,
                },
            )
            .expect("launch typed workflow"),
    );
    let operation_id = output.operation_id.expect("workflow operation");
    let deadline = Instant::now() + SURFACE_TEST_TIMEOUT;
    while !thread
        .surface_actor_probe_for_test(operation_id.clone())
        .expect("probe workflow completion")
        .pending_workflow_completion
    {
        assert!(
            Instant::now() < deadline,
            "workflow completion failure was not retained for retry"
        );
        std::thread::yield_now();
    }

    let shutdown_started = Instant::now();
    assert!(
        host.shutdown().is_err(),
        "persistent workflow completion failure must fail shutdown"
    );
    assert!(
        shutdown_started.elapsed() < Duration::from_secs(3),
        "workflow completion recovery must not keep HostShutdown pending forever"
    );
}

#[test]
fn workflow_cancel_checkpoint_failure_retries_exact_batch_before_signalling_worker() {
    if !crate::workflow::host::WorkflowHost::node_available() {
        return;
    }
    let _env = crate::history::lock_test_env();
    let home = tempfile::tempdir().unwrap();
    let _home = crate::history::redirect_test_deepanvil_home(home.path());
    let cwd = tempfile::tempdir().unwrap();
    let workflow_dir = cwd.path().join(".deepanvil").join("workflows");
    std::fs::create_dir_all(&workflow_dir).unwrap();
    std::fs::write(
        workflow_dir.join("retry-cancel.js"),
        "export const meta = { name: 'retry-cancel', description: 'retry cancel', phases: ['main'] };\nexport default await phase('main', async () => new Promise((resolve) => setTimeout(() => resolve('done'), 30000)));",
    )
    .unwrap();
    deepanvil_core::config::folder_trust::set_trust_with_config_dir(
        cwd.path(),
        home.path(),
        deepanvil_core::config::folder_trust::TrustLevel::Trusted,
    )
    .unwrap();
    let (foreground_entered_tx, foreground_entered_rx) = mpsc::sync_channel(1);
    let (foreground_release_tx, foreground_release_rx) = mpsc::sync_channel(1);
    let host = RuntimeHost::start_with_executor(Arc::new(GatedSuccessExecutor {
        entered: foreground_entered_tx,
        release: Mutex::new(foreground_release_rx),
    }))
    .expect("start workflow cancel retry runtime");
    let mut config = surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record);
    config.approval_mode = ApprovalMode::FullAuto;
    let thread = host
        .start_thread(config, "retry workflow cancellation")
        .expect("start recorded workflow thread");
    let transcript_path = SessionStore::new()
        .load_session(thread.thread_id())
        .expect("load workflow transcript")
        .path;
    let surface_handle = thread.surface();
    let attachment = fresh_surface_attachment_with_capabilities(
        &surface_handle,
        BTreeSet::from([
            surface::SurfaceCapability::ReadSnapshot,
            surface::SurfaceCapability::SubmitOperation,
            surface::SurfaceCapability::ControlBoundOperation,
            surface::SurfaceCapability::ManageWorkflow,
        ]),
    );
    let initial_cursor = attachment.baseline.cursor.clone();
    let mut subscription = surface_handle
        .claim_subscription(&attachment.subscription)
        .expect("claim workflow cancellation subscription");
    let workflow = committed_surface_value(
        attachment
            .client
            .workflow_control(
                surface_request_id(),
                surface::WorkflowControlAction::Launch {
                    catalog_entry_id: surface::SurfaceCatalogEntryId::try_new("retry-cancel")
                        .unwrap(),
                    observed_catalog_revision: surface::WorkflowCatalogRevision::try_new(1)
                        .unwrap(),
                    args: Vec::new(),
                    parent: None,
                },
            )
            .expect("launch cancellable workflow"),
    );
    let workflow_operation_id = workflow.operation_id.expect("workflow operation");
    let foreground = committed_surface_value(
        attachment
            .client
            .reserve_operation(
                surface_request_id(),
                surface_user_turn_intent(
                    &attachment.baseline.snapshot,
                    "keep foreground active during workflow cancel recovery",
                ),
            )
            .expect("reserve foreground turn"),
    );
    let _ = committed_surface_value(
        attachment
            .client
            .admit_reserved(
                surface_request_id(),
                foreground.operation_id.clone(),
                foreground.lease.lease_id,
            )
            .expect("admit foreground turn"),
    );
    foreground_entered_rx
        .recv_timeout(SURFACE_TEST_TIMEOUT)
        .expect("foreground turn did not enter executor");

    surface::JsonlSurfaceCommitLedger::inject_terminal_checkpoint_failure_once(
        transcript_path.clone(),
    );
    assert!(matches!(
        attachment
            .client
            .cancel_operation(surface_request_id(), workflow_operation_id.clone()),
        Err(surface::SurfaceClientCommandError::RuntimeUnavailable)
    ));

    let deadline = Instant::now() + SURFACE_TEST_TIMEOUT;
    let recovered_control = loop {
        let mut found = None;
        while let Some(item) = subscription.try_recv() {
            let surface::SurfaceSubscriptionItem::Batch { batch } = item else {
                continue;
            };
            if batch.events.as_slice().iter().any(|event| {
                matches!(
                    &event.event,
                    surface::SurfaceEvent::Operation(
                        surface::OperationPatch::ControlIntentCommitted {
                            operation_id,
                            intent: surface::PendingControlIntent::Terminalize {
                                cause: surface::TerminalizationCause::UserCancel,
                                ..
                            },
                            ..
                        }
                    ) if operation_id == &workflow_operation_id
                )
            }) {
                found = Some(batch);
                break;
            }
        }
        if found.is_some() || Instant::now() >= deadline {
            break found;
        }
        std::thread::yield_now();
    };
    if recovered_control.is_none() {
        foreground_release_tx
            .send(())
            .expect("release foreground after failed assertion");
        let _ = host.shutdown();
        panic!("prepared workflow cancellation was not retried");
    }
    let recovered_control = recovered_control.expect("checked recovered workflow control");
    let during_cancel = fresh_surface_attachment_with_capabilities(
        &surface_handle,
        BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
    )
    .baseline
    .snapshot;
    assert_eq!(
        during_cancel
            .foreground_operation
            .as_ref()
            .map(|operation| &operation.operation_id),
        Some(&foreground.operation_id),
        "background recovery must not cancel the active foreground operation"
    );
    let terminal = attachment
        .client
        .wait_operation_terminal(surface_request_id(), workflow_operation_id.clone())
        .expect("wait recovered workflow cancellation");
    assert!(matches!(
        terminal,
        surface::WaitOperationTerminalResult::Terminal {
            value: surface::OperationTerminalAtCursor {
                terminal: surface::OperationTerminal::Cancelled {
                    reason: surface::CancelReason::User
                },
                ..
            }
        }
    ));
    foreground_release_tx
        .send(())
        .expect("release foreground after background cancellation");
    let _ = attachment
        .client
        .wait_operation_terminal(surface_request_id(), foreground.operation_id)
        .expect("wait foreground terminal");
    let recovered =
        surface::JsonlSurfaceCommitLedger::new(transcript_path, initial_cursor.clone())
            .recover_batches()
            .expect("read recovered workflow cancellation ledger");
    let exact = recovered
        .committed
        .iter()
        .filter(|batch| {
            batch.events.as_slice().iter().any(|event| {
                matches!(
                    &event.event,
                    surface::SurfaceEvent::Operation(
                        surface::OperationPatch::ControlIntentCommitted {
                            operation_id,
                            ..
                        }
                    ) if operation_id == &workflow_operation_id
                )
            })
        })
        .collect::<Vec<_>>();
    assert_eq!(exact.len(), 1);
    assert_eq!(exact[0].commit_class, recovered_control.commit_class);
    assert_eq!(exact[0].cursor_before, recovered_control.cursor_before);
    assert_eq!(exact[0].cursor_after, recovered_control.cursor_after);
    assert_eq!(exact[0].batch_digest, recovered_control.batch_digest);

    host.shutdown()
        .expect("shutdown workflow cancel retry host");
}

#[test]
fn active_host_shutdown_settles_prepared_workflow_cancel_before_terminalizing_foreground() {
    if !crate::workflow::host::WorkflowHost::node_available() {
        return;
    }
    let _env = crate::history::lock_test_env();
    let fixture = checkpoint_failed_workflow_cancel_with_active_foreground(2);
    let shutdown_started = Instant::now();
    fixture
        .host
        .shutdown()
        .expect("transient prepared workflow cancel must settle during host shutdown");
    assert!(
        shutdown_started.elapsed() < Duration::from_secs(3),
        "prepared workflow cancel must not make host shutdown unbounded"
    );
    fixture
        .foreground_cancel_observed
        .recv_timeout(SURFACE_TEST_TIMEOUT)
        .expect("foreground executor did not observe host shutdown");
    fixture
        .foreground_completed
        .recv_timeout(SURFACE_TEST_TIMEOUT)
        .expect("foreground executor did not join during host shutdown");
    let recovered = surface::JsonlSurfaceCommitLedger::new(
        fixture.transcript_path,
        fixture.prepared_control.cursor_before.clone(),
    )
    .recover_batches()
    .expect("read settled workflow cancel");
    assert!(recovered.prepared.is_none());
    assert_eq!(
        recovered
            .committed
            .iter()
            .filter(|batch| {
                batch.commit_class == fixture.prepared_control.commit_class
                    && batch.batch_digest == fixture.prepared_control.batch_digest
            })
            .count(),
        1
    );
}

#[test]
fn persistent_workflow_cancel_wins_completed_before_reap_during_cold_restart() {
    if !crate::workflow::host::WorkflowHost::node_available() {
        return;
    }
    let _env = crate::history::lock_test_env();
    let fixture = checkpoint_failed_workflow_cancel_with_active_foreground(100);
    let session_id = fixture.thread.thread_id().to_string();
    let resume_cwd = fixture.cwd.path().to_path_buf();
    let transcript_path = fixture.transcript_path.clone();
    let operation_id = fixture.workflow_operation_id.clone();
    let task_id = fixture.task_id.clone();
    let workflow_run_id = fixture.workflow_run_id.clone();
    let prepared = fixture.prepared_control.clone();
    let shutdown_started = Instant::now();
    let error = fixture
        .host
        .shutdown()
        .expect_err("persistent workflow cancel recovery must retain cold-restart ownership");
    assert!(
        shutdown_started.elapsed() < Duration::from_secs(3),
        "persistent workflow cancel recovery must leave live shutdown in bounded time"
    );
    assert!(
        matches!(
            error,
            RuntimeHostError::ThreadStartFailed { ref message }
                if message.contains(
                    "typed workflow cancellation recovery was retained for cold restart"
                )
        ),
        "unexpected cold-handoff error: {error}"
    );
    fixture
        .foreground_cancel_observed
        .recv_timeout(SURFACE_TEST_TIMEOUT)
        .expect("foreground executor did not observe bounded host shutdown");
    fixture
        .foreground_completed
        .recv_timeout(SURFACE_TEST_TIMEOUT)
        .expect("foreground executor did not join before cold handoff");

    surface::JsonlSurfaceCommitLedger::clear_terminal_checkpoint_failures(
        transcript_path.clone(),
    );
    TaskRegistry::new_persistent(
        session_id.clone(),
        fixture._home.path().join("task-sessions"),
    )
    .expect("reopen durable workflow task registry")
    .complete(
        task_id.as_str(),
        "worker completed before actor reaped the outcome".to_string(),
    )
    .expect("persist completed-before-reap workflow outcome");
    let resumed_host = RuntimeHost::start_with_executor(Arc::new(PanicExecutor))
        .expect("start cold recovery runtime");
    let resumed = resumed_host
        .start_thread(
            surface_test_config(resume_cwd, HistoryMode::Resume(session_id)),
            "recover prepared workflow cancellation",
        )
        .expect("resume prepared workflow cancellation");
    let snapshot = fresh_surface_attachment_with_capabilities(
        &resumed.surface(),
        BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
    )
    .baseline
    .snapshot;
    let operation = snapshot
        .foreground_operation
        .iter()
        .chain(snapshot.queued_operations.iter())
        .chain(snapshot.operation_history.iter())
        .find(|operation| operation.operation_id == operation_id)
        .expect("cold recovery must retain the workflow operation");
    assert!(matches!(
        operation
            .terminal
            .as_ref()
            .map(|terminal| &terminal.terminal),
        Some(surface::OperationTerminal::Cancelled {
            reason: surface::CancelReason::User
        })
    ));
    assert!(snapshot.tasks.iter().any(|task| {
        task.task_id == task_id && task.status == surface::SurfaceTaskStatus::Stopped
    }));
    assert!(snapshot.workflows.iter().any(|workflow| {
        workflow.workflow_run_id == workflow_run_id
            && workflow.status == surface::SurfaceWorkflowStatus::Stopped
    }));
    let recovered =
        surface::JsonlSurfaceCommitLedger::new(transcript_path, prepared.cursor_before.clone())
            .recover_batches()
            .expect("read cold-recovered workflow cancellation");
    assert!(recovered.prepared.is_none());
    let exact = recovered
        .committed
        .iter()
        .filter(|batch| {
            batch.commit_class == prepared.commit_class
                && batch.batch_digest == prepared.batch_digest
        })
        .collect::<Vec<_>>();
    assert_eq!(exact.len(), 1);
    assert_eq!(exact[0].cursor_before, prepared.cursor_before);
    assert_eq!(exact[0].cursor_after, prepared.cursor_after);
    resumed_host
        .shutdown()
        .expect("shutdown cold recovery runtime");
}

#[test]
fn typed_manual_compaction_history_failure_keeps_conversation_and_context_recoverable() {
    let cwd = tempfile::tempdir().unwrap();
    let config = surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record);
    let host = RuntimeHost::start().expect("start runtime host");
    let thread = host
        .start_thread(config.clone(), "fail manual compaction history")
        .expect("start recorded runtime thread");
    let thread_id = thread.thread_id().to_string();
    let transcript = SessionStore::new()
        .load_session(&thread_id)
        .expect("load runtime transcript");
    let before_messages = transcript.messages.clone();
    crate::thread_store::SessionWriter::inject_manual_compaction_snapshot_failure_once(
        transcript.path,
    );
    let surface = thread.surface();
    let attachment = fresh_surface_attachment(&surface);
    let output = committed_surface_value(
        attachment
            .client
            .manual_compact(
                surface_request_id(),
                attachment.baseline.snapshot.context.revision,
            )
            .expect("start typed manual compaction"),
    );
    let terminal = attachment
        .client
        .wait_operation_terminal(surface_request_id(), output.operation_id)
        .expect("wait failed manual compaction terminal");
    assert!(matches!(
        terminal,
        surface::WaitOperationTerminalResult::Terminal { value }
            if matches!(value.terminal, surface::OperationTerminal::Failed { .. })
    ));
    let settled = fresh_surface_attachment(&surface);
    assert!(matches!(
        settled.baseline.snapshot.context.compaction,
        surface::CompactionState::Idle
    ));
    thread
        .shutdown()
        .expect("shutdown failed compaction thread");
    host.shutdown().expect("shutdown failed compaction host");

    let recovered = SessionStore::new()
        .load_session(&thread_id)
        .expect("reload failed compaction transcript");
    assert_eq!(
        format!("{:?}", recovered.messages),
        format!("{before_messages:?}")
    );
    let resumed_host = RuntimeHost::start().expect("start recovery host");
    let resumed = resumed_host
        .start_thread(
            RunConfig {
                history_mode: HistoryMode::Resume(thread_id),
                ..config
            },
            "recover failed manual compaction",
        )
        .expect("resume failed manual compaction thread");
    assert_eq!(
        resumed
            .snapshot()
            .expect("read recovered runtime snapshot")
            .messages()
            .len(),
        before_messages.len()
    );
    resumed.shutdown().expect("shutdown recovered thread");
    resumed_host.shutdown().expect("shutdown recovered host");
}

#[test]
fn a_resumed_turn_offers_ask_user_question_only_when_a_client_can_answer() {
    // A resumed turn starts again, so it checks the attached clients again.
    for can_answer in [false, true] {
        let cwd = tempfile::tempdir().unwrap();
        let (offered_tx, offered_rx) = mpsc::sync_channel(2);
        let host =
            RuntimeHost::start_with_executor(Arc::new(SuspendThenReportQuestionOfferExecutor {
                calls: AtomicUsize::new(0),
                offered: offered_tx,
            }))
            .expect("start runtime host");
        let thread = host
            .start_thread(
                surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record),
                "resume and check the question offer",
            )
            .expect("start recorded runtime thread");
        let surface = thread.surface();
        let attachment = if can_answer {
            fresh_surface_interaction_attachment(&surface)
        } else {
            fresh_surface_attachment(&surface)
        };
        let _subscription = surface
            .claim_subscription(&attachment.subscription)
            .expect("claim subscription");
        let reserved = committed_surface_value(
            attachment
                .client
                .reserve_operation(
                    surface_request_id(),
                    surface_user_turn_intent(&attachment.baseline.snapshot, "resume me"),
                )
                .expect("reserve typed operation"),
        );
        let operation_id = reserved.operation_id.clone();
        let _ = committed_surface_value(
            attachment
                .client
                .admit_reserved(
                    surface_request_id(),
                    operation_id.clone(),
                    reserved.lease.lease_id,
                )
                .expect("admit typed operation"),
        );
        assert_eq!(
            offered_rx.recv_timeout(SURFACE_TEST_TIMEOUT).unwrap(),
            (0, can_answer),
            "first turn, client can answer: {can_answer}"
        );
        thread
            .suspend_surface_operation_for_test(operation_id.clone())
            .expect("suspend typed operation");
        let deadline = Instant::now() + SURFACE_TEST_TIMEOUT;
        loop {
            let recovery = fresh_surface_attachment_with_capabilities(
                &surface,
                BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
            )
            .baseline
            .snapshot
            .recoverable_user_operation()
            .expect("suspended operation is recoverable");
            match attachment
                .client
                .resume_recoverable(surface_request_id(), recovery)
            {
                Ok(resumed) => {
                    let _ = committed_surface_value(resumed);
                    break;
                }
                Err(surface::SurfaceClientCommandError::RuntimeUnavailable)
                    if Instant::now() < deadline =>
                {
                    std::thread::yield_now();
                }
                Err(error) => panic!("resume failed: {error:?}"),
            }
        }
        assert_eq!(
            offered_rx.recv_timeout(SURFACE_TEST_TIMEOUT).unwrap(),
            (1, can_answer),
            "resumed turn, client can answer: {can_answer}"
        );
        let terminal = attachment
            .client
            .wait_operation_terminal(surface_request_id(), operation_id)
            .expect("wait resumed operation terminal");
        assert!(matches!(
            terminal,
            surface::WaitOperationTerminalResult::Terminal { value }
                if matches!(value.terminal, surface::OperationTerminal::Succeeded { .. })
        ));
        host.shutdown().expect("shutdown runtime host");
    }
}

#[test]
fn suspended_surface_operation_resumes_same_identity_after_durable_barriers() {
    let cwd = tempfile::tempdir().unwrap();
    let (entered_tx, entered_rx) = mpsc::sync_channel(2);
    let host = RuntimeHost::start_with_executor(Arc::new(SuspendThenResumeExecutor {
        calls: AtomicUsize::new(0),
        entered: entered_tx,
    }))
    .expect("start runtime host");
    let thread = host
        .start_thread(
            surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record),
            "resume suspended typed operation",
        )
        .expect("start recorded runtime thread");
    let transcript_path = SessionStore::new()
        .load_session(thread.thread_id())
        .expect("load recorded suspended operation")
        .path;
    let surface = thread.surface();
    let attachment = fresh_surface_attachment(&surface);
    let reserved = committed_surface_value(
        attachment
            .client
            .reserve_operation(
                surface_request_id(),
                surface_user_turn_intent(
                    &attachment.baseline.snapshot,
                    "resume the same operation",
                ),
            )
            .expect("reserve typed operation"),
    );
    let operation_id = reserved.operation_id.clone();
    let admitted = committed_surface_value(
        attachment
            .client
            .admit_reserved(
                surface_request_id(),
                operation_id.clone(),
                reserved.lease.lease_id,
            )
            .expect("admit typed operation"),
    );
    let surface::AdmissionOutput::Admitted { .. } = admitted else {
        panic!("operation was queued instead of admitted");
    };
    assert_eq!(entered_rx.recv_timeout(SURFACE_TEST_TIMEOUT).unwrap(), 0);
    thread
        .suspend_surface_operation_for_test(operation_id.clone())
        .expect("suspend typed operation");

    let suspended_snapshot = fresh_surface_attachment_with_capabilities(
        &surface,
        BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
    )
    .baseline
    .snapshot;
    let recovery = suspended_snapshot
        .recoverable_user_operation()
        .expect("suspended operation is publicly recoverable");
    assert_eq!(recovery.operation_id(), &operation_id);
    surface::JsonlSurfaceCommitLedger::inject_generation_append_failure_once(transcript_path);
    let retry_deadline = Instant::now() + SURFACE_TEST_TIMEOUT;
    let rebased = loop {
        let current = fresh_surface_attachment_with_capabilities(
            &surface,
            BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
        )
        .baseline
        .snapshot;
        let recovery = current
            .recoverable_user_operation()
            .expect("suspended operation remains publicly recoverable");
        assert_eq!(
            attachment
                .client
                .resume_recoverable(surface_request_id(), recovery)
                .err(),
            Some(surface::SurfaceClientCommandError::RuntimeUnavailable)
        );
        let rebased = fresh_surface_attachment_with_capabilities(
            &surface,
            BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
        )
        .baseline
        .snapshot;
        let rebased_operation = rebased
            .foreground_operation
            .as_ref()
            .filter(|operation| operation.operation_id == operation_id)
            .expect("failed resume remains a recoverable foreground operation");
        if matches!(
            rebased_operation.phase,
            surface::OperationPhase::Suspended {
                cause: surface::SuspensionCause::RecoveryRequired { .. }
            }
        ) {
            break rebased;
        }
        assert!(
            matches!(
                rebased_operation.phase,
                surface::OperationPhase::Suspended {
                    cause: surface::SuspensionCause::Interrupted { .. }
                }
            ),
            "resume before generation join changed durable state: {rebased_operation:#?}"
        );
        assert!(
            Instant::now() < retry_deadline,
            "generation did not settle before resume retry deadline"
        );
        std::thread::yield_now();
    };
    let rebased_operation = rebased
        .foreground_operation
        .as_ref()
        .filter(|operation| operation.operation_id == operation_id)
        .expect("failed resume remains a recoverable foreground operation");
    assert!(
        matches!(
            rebased_operation.phase,
            surface::OperationPhase::Suspended {
                cause: surface::SuspensionCause::RecoveryRequired { .. }
            }
        ),
        "failed resume state: {rebased_operation:#?}"
    );
    assert!(rebased_operation.pending_control.is_none());
    assert_eq!(rebased_operation.generations.len(), 2);
    assert!(matches!(
        rebased_operation.generations[1].stop_reason,
        Some(surface::GenerationStopReason::NotStarted {
            reason: surface::NotStartedReason::RuntimeRestart,
        })
    ));
    let recovery = rebased
        .recoverable_user_operation()
        .expect("failed resume is publicly recoverable again");
    let resumed = committed_surface_value(
        attachment
            .client
            .resume_recoverable(surface_request_id(), recovery)
            .expect("retry rebased typed operation"),
    );
    assert_eq!(resumed.operation_id, operation_id);
    assert_eq!(resumed.generation.generation_id.get(), 2);
    assert_eq!(
        resumed.resume_starting.role,
        surface::ResumeTransitionRole::ResumeStarting
    );
    assert_eq!(
        resumed.generation_reserved.role,
        surface::ResumeTransitionRole::GenerationReserved
    );
    assert_eq!(
        resumed.generation_started.role,
        surface::ResumeTransitionRole::GenerationStarted
    );
    assert_eq!(entered_rx.recv_timeout(SURFACE_TEST_TIMEOUT).unwrap(), 1);
    let terminal = attachment
        .client
        .wait_operation_terminal(surface_request_id(), operation_id.clone())
        .expect("wait resumed operation terminal");
    let snapshot = fresh_surface_attachment_with_capabilities(
        &surface,
        BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
    )
    .baseline
    .snapshot;
    host.shutdown().expect("shutdown runtime host");

    assert!(matches!(
        terminal,
        surface::WaitOperationTerminalResult::Terminal { value }
            if value.operation_id == operation_id
                && matches!(value.terminal, surface::OperationTerminal::Succeeded { .. })
    ));
    let operation = snapshot
        .foreground_operation
        .iter()
        .chain(snapshot.queued_operations.iter())
        .chain(snapshot.operation_history.iter())
        .find(|operation| operation.operation_id == operation_id)
        .expect("resumed operation reached history");
    assert_eq!(operation.generations.len(), 3);
    assert!(matches!(
        operation.generations[2].attempt,
        surface::GenerationAttempt::RecoveryReplacement
    ));
}

type SuspendedOperationFixture = (
    String,
    surface::SurfaceOperationId,
    surface::SurfaceGenerationId,
    surface::Sha256Digest,
);

fn suspended_operation_fixture_path() -> PathBuf {
    PathBuf::from(std::env::var_os("DEEPANVIL_HOME").expect("DEEPANVIL_HOME for recovery child"))
        .join("suspended-operation-recovery.json")
}

fn run_suspended_operation_seed_child() -> ! {
    let cwd = tempfile::tempdir().unwrap();
    let (entered_tx, entered_rx) = mpsc::sync_channel(1);
    let host = RuntimeHost::start_with_executor(Arc::new(SuspendThenResumeExecutor {
        calls: AtomicUsize::new(0),
        entered: entered_tx,
    }))
    .expect("start suspended-operation seed host");
    let thread = host
        .start_thread(
            surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record),
            "seed suspended operation",
        )
        .expect("start suspended-operation seed thread");
    let surface = thread.surface();
    let attachment = fresh_surface_attachment(&surface);
    let reserved = committed_surface_value(
        attachment
            .client
            .reserve_operation(
                surface_request_id(),
                surface_user_turn_intent(
                    &attachment.baseline.snapshot,
                    "recover this operation after restart",
                ),
            )
            .expect("reserve suspended-operation fixture"),
    );
    let operation_id = reserved.operation_id.clone();
    let admitted = committed_surface_value(
        attachment
            .client
            .admit_reserved(
                surface_request_id(),
                operation_id.clone(),
                reserved.lease.lease_id,
            )
            .expect("admit suspended-operation fixture"),
    );
    let surface::AdmissionOutput::Admitted {
        first_generation, ..
    } = admitted
    else {
        panic!("fixture operation was queued");
    };
    entered_rx
        .recv_timeout(SURFACE_TEST_TIMEOUT)
        .expect("fixture executor did not start");
    thread
        .suspend_surface_operation_for_test(operation_id.clone())
        .expect("durably suspend fixture operation");
    let snapshot = fresh_surface_attachment_with_capabilities(
        &surface,
        BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
    )
    .baseline
    .snapshot;
    let operation = snapshot
        .foreground_operation
        .as_ref()
        .filter(|operation| operation.operation_id == operation_id)
        .expect("fixture operation remains suspended");
    let fixture: SuspendedOperationFixture = (
        thread.thread_id().to_string(),
        operation_id,
        first_generation.generation_id,
        surface::canonical_replayability_digest(&operation.intent.initial_replayability),
    );
    std::fs::write(
        suspended_operation_fixture_path(),
        serde_json::to_vec(&fixture).unwrap(),
    )
    .expect("write suspended operation fixture");
    std::mem::forget(host);
    std::process::exit(0)
}

fn run_suspended_operation_recovery_child(resume: bool) -> ! {
    let (thread_id, operation_id, _generation_id, _replayability_digest):
        SuspendedOperationFixture = serde_json::from_slice(
        &std::fs::read(suspended_operation_fixture_path())
            .expect("read suspended operation fixture"),
    )
    .unwrap();
    let cwd = tempfile::tempdir().unwrap();
    let (entered_tx, entered_rx) = mpsc::sync_channel(1);
    let executor = SuspendThenResumeExecutor {
        calls: AtomicUsize::new(1),
        entered: entered_tx,
    };
    let host = RuntimeHost::start_with_executor(Arc::new(executor))
        .expect("start suspended-operation recovery host");
    let thread = host
        .start_thread(
            surface_test_config(cwd.path().to_path_buf(), HistoryMode::Resume(thread_id)),
            "recover suspended operation",
        )
        .expect("resume suspended-operation thread");
    let surface = thread.surface();
    let attachment = fresh_surface_attachment(&surface);
    let operation = attachment
        .baseline
        .snapshot
        .foreground_operation
        .as_ref()
        .filter(|operation| operation.operation_id == operation_id)
        .expect("cold-recovered operation remains visible");
    assert!(matches!(
        operation.phase,
        surface::OperationPhase::Suspended { .. }
    ));

    if resume {
        let recovery = attachment
            .baseline
            .snapshot
            .recoverable_user_operation()
            .expect("cold-recovered operation is publicly recoverable");
        assert_eq!(recovery.operation_id(), &operation_id);
        let resumed = committed_surface_value(
            attachment
                .client
                .resume_recoverable(surface_request_id(), recovery)
                .expect("resume cold-recovered operation"),
        );
        assert_eq!(resumed.operation_id, operation_id);
        assert_eq!(entered_rx.recv_timeout(SURFACE_TEST_TIMEOUT).unwrap(), 1);
        let terminal = attachment
            .client
            .wait_operation_terminal(surface_request_id(), operation_id)
            .expect("wait resumed cold-recovered operation");
        assert!(matches!(
            terminal,
            surface::WaitOperationTerminalResult::Terminal { value }
                if matches!(value.terminal, surface::OperationTerminal::Succeeded { .. })
        ));
    } else {
        let cancelled = committed_surface_value(
            attachment
                .client
                .cancel_operation(surface_request_id(), operation_id.clone())
                .expect("cancel cold-recovered operation"),
        );
        assert!(matches!(
            cancelled,
            surface::CancelOperationOutput::Accepted { .. }
        ));
        let terminal = attachment
            .client
            .wait_operation_terminal(surface_request_id(), operation_id)
            .expect("wait cancelled cold-recovered operation");
        assert!(matches!(
            terminal,
            surface::WaitOperationTerminalResult::Terminal { value }
                if matches!(
                    value.terminal,
                    surface::OperationTerminal::Cancelled {
                        reason: surface::CancelReason::User,
                    }
                )
        ));
        assert!(entered_rx.try_recv().is_err());
    }
    host.shutdown().expect("shutdown recovery host");
    std::process::exit(0)
}

#[test]
fn cold_restart_exposes_exact_resume_and_cancel_for_suspended_operation() {
    if let Some(phase) = std::env::var_os(SUSPENDED_OPERATION_RECOVERY_CHILD_ENV) {
        match phase.to_string_lossy().as_ref() {
            "seed" => run_suspended_operation_seed_child(),
            "resume" => run_suspended_operation_recovery_child(true),
            "cancel" => run_suspended_operation_recovery_child(false),
            phase => panic!("unknown suspended-operation recovery phase: {phase}"),
        }
    }

    let home = tempfile::tempdir().unwrap();
    for recovery in ["resume", "cancel"] {
        for phase in ["seed", recovery] {
            let status = Command::new(std::env::current_exe().unwrap())
                .arg("--exact")
                .arg(
                    "runtime_host::tests::cold_restart_exposes_exact_resume_and_cancel_for_suspended_operation",
                )
                .arg("--nocapture")
                .arg("--test-threads=1")
                .env(SUSPENDED_OPERATION_RECOVERY_CHILD_ENV, phase)
                .env("DEEPANVIL_HOME", home.path())
                .env(crate::test_home_guard::FIXTURE_HOME, home.path())
                .env_remove("DEEPANVIL_HOME")
                .env_remove("DEEPANVIL_INVOKED_AS")
                .env_remove("DEEPANVIL_NPM_BRIDGE")
                .status()
                .expect("start suspended-operation recovery child");
            assert!(
                status.success(),
                "suspended-operation recovery child failed during {phase}"
            );
        }
    }
}

#[test]
fn typed_admission_with_output_routes_writer_through_runtime_operation() {
    let cwd = tempfile::tempdir().unwrap();
    let output = Arc::new(Mutex::new(Vec::new()));
    let host = RuntimeHost::start_with_executor(Arc::new(OutputWriterExecutor))
        .expect("start runtime host");
    let thread = host
        .start_thread(
            surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record),
            "typed output writer",
        )
        .expect("start recorded runtime thread");
    let attachment = fresh_surface_attachment(&thread.surface());
    let reserved = committed_surface_value(
        attachment
            .client
            .reserve_operation(
                surface_request_id(),
                surface_user_turn_intent(&attachment.baseline.snapshot, "writer turn"),
            )
            .expect("reserve typed operation"),
    );
    let writer = PassthroughHostedOperationWriter::new(SharedOutputWriter(Arc::clone(&output)));
    let admitted = committed_surface_value(
        attachment
            .client
            .admit_reserved_with_output(
                surface_request_id(),
                reserved.operation_id.clone(),
                reserved.lease.lease_id,
                writer,
            )
            .expect("admit typed operation with output"),
    );
    assert!(matches!(
        admitted,
        surface::AdmissionOutput::Admitted { .. }
    ));
    let terminal = attachment
        .client
        .wait_operation_terminal(surface_request_id(), reserved.operation_id)
        .expect("wait typed output operation");
    assert!(matches!(
        terminal,
        surface::WaitOperationTerminalResult::Terminal { value }
            if matches!(value.terminal, surface::OperationTerminal::Succeeded { .. })
    ));
    assert_eq!(
        output.lock().unwrap().as_slice(),
        b"typed output\n",
        "the supplied writer must be owned by the admitted runtime operation"
    );
    host.shutdown().expect("shutdown typed output host");
}

#[test]
fn admitted_batch_checkpoint_failure_retries_exact_batch_before_terminal_repair() {
    let cwd = tempfile::tempdir().unwrap();
    let (entered_tx, _entered_rx) = mpsc::sync_channel(1);
    let (_release_tx, release_rx) = mpsc::sync_channel(1);
    let host = RuntimeHost::start_with_executor(Arc::new(GatedSuccessExecutor {
        entered: entered_tx,
        release: Mutex::new(release_rx),
    }))
    .expect("start runtime host");
    let thread = host
        .start_thread(
            surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record),
            "retry admitted batch",
        )
        .expect("start recorded runtime thread");
    let transcript_path = SessionStore::new()
        .load_session(thread.thread_id())
        .expect("load runtime transcript")
        .path;
    let surface = thread.surface();
    let attachment = fresh_surface_attachment(&surface);
    let reserved = committed_surface_value(
        attachment
            .client
            .reserve_operation(
                surface_request_id(),
                surface_user_turn_intent(&attachment.baseline.snapshot, "checkpoint retry"),
            )
            .expect("reserve typed operation"),
    );
    surface::JsonlSurfaceCommitLedger::inject_admission_checkpoint_failures(
        transcript_path,
        SURFACE_SEMANTIC_COMMIT_RETRY_ATTEMPTS,
    );
    assert!(
        attachment
            .client
            .admit_reserved(
                surface_request_id(),
                reserved.operation_id.clone(),
                reserved.lease.lease_id,
            )
            .is_err(),
        "checkpoint failure must return a recoverable admission error"
    );

    let wait_client = attachment.client.clone();
    let wait_operation_id = reserved.operation_id.clone();
    let (wait_tx, wait_rx) = mpsc::sync_channel(1);
    std::thread::spawn(move || {
        let _ = wait_tx
            .send(wait_client.wait_operation_terminal(surface_request_id(), wait_operation_id));
    });
    let terminal = wait_rx
        .recv_timeout(SURFACE_TEST_TIMEOUT)
        .expect("admission repair did not settle after checkpoint retries")
        .expect("terminal wait failed");
    assert!(matches!(
        terminal,
        surface::WaitOperationTerminalResult::Terminal { value }
            if matches!(value.terminal, surface::OperationTerminal::Failed {
                class: surface::FailureClass::Persistence,
                ..
            })
    ));
    host.shutdown().expect("shutdown retry runtime host");
}

#[test]
fn background_transfer_checkpoint_failure_keeps_live_owner_until_exact_retry() {
    let cwd = tempfile::tempdir().unwrap();
    let host = RuntimeHost::start().expect("start runtime host");
    let thread = host
        .start_thread(
            surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record),
            "retry typed provider transfer",
        )
        .expect("start recorded runtime thread");
    let transcript_path = SessionStore::new()
        .load_session(thread.thread_id())
        .expect("load runtime transcript")
        .path;
    let surface = thread.surface();
    let attachment = fresh_surface_attachment(&surface);
    let reserved = committed_surface_value(
        attachment
            .client
            .reserve_operation(
                surface_request_id(),
                surface_user_turn_intent(
                    &attachment.baseline.snapshot,
                    "mock_stream_delay_ms 1000",
                ),
            )
            .expect("reserve typed provider operation"),
    );
    let admitted = committed_surface_value(
        attachment
            .client
            .admit_reserved(
                surface_request_id(),
                reserved.operation_id.clone(),
                reserved.lease.lease_id,
            )
            .expect("admit typed provider operation"),
    );
    let surface::AdmissionOutput::Admitted {
        first_generation, ..
    } = admitted
    else {
        panic!("typed provider operation was queued");
    };
    surface::JsonlSurfaceCommitLedger::inject_background_transfer_checkpoint_failures(
        transcript_path,
        1,
    );
    let transferred = committed_surface_value(
        attachment
            .client
            .transfer_background(
                surface_request_id(),
                surface::BackgroundTarget::ActiveGeneration {
                    fence: first_generation.clone(),
                },
            )
            .expect("exact transfer retry must keep the client request alive"),
    );
    let surface::TransferBackgroundOutput::HandedOff {
        background_fence, ..
    } = transferred
    else {
        panic!("active provider transfer returned a queued intent");
    };
    let snapshot = fresh_surface_attachment_with_capabilities(
        &surface,
        BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
    )
    .baseline
    .snapshot;
    let background = snapshot
        .background_operations
        .iter()
        .find(|background| background.operation_id == reserved.operation_id)
        .expect("retried transfer materialized the background owner");
    assert!(background.fence == background_fence);
    let task = snapshot
        .tasks
        .iter()
        .find(|task| task.task_id == background.task_id.clone().unwrap())
        .expect("retried transfer materialized its task");
    assert!(task.background_fence.as_ref() == Some(&background_fence));

    let _ = attachment
        .client
        .cancel_operation(surface_request_id(), reserved.operation_id.clone())
        .expect("cancel retried provider background");
    let terminal = attachment
        .client
        .wait_operation_terminal(surface_request_id(), reserved.operation_id)
        .expect("wait retried provider background terminal");
    assert!(matches!(
        terminal,
        surface::WaitOperationTerminalResult::Terminal { value }
            if matches!(value.terminal, surface::OperationTerminal::Cancelled { .. })
    ));
    host.shutdown().expect("shutdown retry runtime host");
}

type BackgroundProviderRecoveryFixture =
    (String, surface::SurfaceOperationId, surface::SurfaceTaskId);

fn background_provider_recovery_fixture_path() -> PathBuf {
    PathBuf::from(std::env::var_os("DEEPANVIL_HOME").expect("DEEPANVIL_HOME for provider recovery child"))
        .join("background-provider-recovery.json")
}

fn run_background_provider_recovery_seed_child() -> ! {
    let cwd = tempfile::tempdir().unwrap();
    let host = RuntimeHost::start().expect("start provider recovery seed host");
    let thread = host
        .start_thread(
            surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record),
            "seed typed provider background",
        )
        .expect("start provider recovery seed thread");
    let surface = thread.surface();
    let attachment = fresh_surface_attachment(&surface);
    let reserved = committed_surface_value(
        attachment
            .client
            .reserve_operation(
                surface_request_id(),
                surface_user_turn_intent(
                    &attachment.baseline.snapshot,
                    "mock_stream_delay_ms 30000",
                ),
            )
            .expect("reserve provider recovery operation"),
    );
    let admitted = committed_surface_value(
        attachment
            .client
            .admit_reserved(
                surface_request_id(),
                reserved.operation_id.clone(),
                reserved.lease.lease_id,
            )
            .expect("admit provider recovery operation"),
    );
    let surface::AdmissionOutput::Admitted {
        first_generation, ..
    } = admitted
    else {
        panic!("provider recovery operation was queued");
    };
    let transferred = committed_surface_value(
        attachment
            .client
            .transfer_background(
                surface_request_id(),
                surface::BackgroundTarget::ActiveGeneration {
                    fence: first_generation,
                },
            )
            .expect("transfer provider recovery operation"),
    );
    let surface::TransferBackgroundOutput::HandedOff { .. } = transferred else {
        panic!("provider recovery operation did not hand off");
    };
    let snapshot = fresh_surface_attachment_with_capabilities(
        &surface,
        BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
    )
    .baseline
    .snapshot;
    let background = snapshot
        .background_operations
        .iter()
        .find(|background| background.operation_id == reserved.operation_id)
        .expect("seed background owner is durable");
    let task_id = background
        .task_id
        .clone()
        .expect("seed background owns a main-session task");
    let fixture: BackgroundProviderRecoveryFixture = (
        thread.thread_id().to_string(),
        reserved.operation_id,
        task_id,
    );
    std::fs::write(
        background_provider_recovery_fixture_path(),
        serde_json::to_vec(&fixture).unwrap(),
    )
    .expect("write provider recovery fixture");
    std::mem::forget(host);
    std::process::exit(0)
}

fn run_background_provider_recovery_child() -> ! {
    let (thread_id, operation_id, task_id): BackgroundProviderRecoveryFixture =
        serde_json::from_slice(
            &std::fs::read(background_provider_recovery_fixture_path())
                .expect("read provider recovery fixture"),
        )
        .unwrap();
    let cwd = tempfile::tempdir().unwrap();
    let host = RuntimeHost::start().expect("start provider recovery host");
    let thread = host
        .start_thread(
            surface_test_config(cwd.path().to_path_buf(), HistoryMode::Resume(thread_id)),
            "recover typed provider background",
        )
        .expect("resume provider recovery thread");
    let snapshot = fresh_surface_attachment_with_capabilities(
        &thread.surface(),
        BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
    )
    .baseline
    .snapshot;
    let operation = snapshot
        .operation_history
        .iter()
        .find(|operation| operation.operation_id == operation_id)
        .expect("cold recovery keeps provider operation history");
    assert!(operation.terminal.is_some());
    let task = snapshot
        .tasks
        .iter()
        .find(|task| task.task_id == task_id)
        .expect("cold recovery keeps provider task");
    assert!(matches!(
        task.status,
        surface::SurfaceTaskStatus::Stopped
            | surface::SurfaceTaskStatus::Cancelled
            | surface::SurfaceTaskStatus::Failed
    ));
    assert!(!task.backgrounded || task.background_fence.is_some());
    host.shutdown().expect("shutdown provider recovery host");
    std::process::exit(0)
}

#[test]
fn cold_restart_terminalizes_transferred_provider_and_main_session_task() {
    if let Some(phase) = std::env::var_os(BACKGROUND_PROVIDER_RECOVERY_CHILD_ENV) {
        match phase.to_string_lossy().as_ref() {
            "seed" => run_background_provider_recovery_seed_child(),
            "recover" => run_background_provider_recovery_child(),
            phase => panic!("unknown provider recovery phase: {phase}"),
        }
    }
    let home = tempfile::tempdir().unwrap();
    for phase in ["seed", "recover"] {
        let status = Command::new(std::env::current_exe().unwrap())
            .arg("--exact")
            .arg(
                "runtime_host::tests::cold_restart_terminalizes_transferred_provider_and_main_session_task",
            )
            .arg("--nocapture")
            .arg("--test-threads=1")
            .env(BACKGROUND_PROVIDER_RECOVERY_CHILD_ENV, phase)
            .env("DEEPANVIL_HOME", home.path())
            .env(crate::test_home_guard::FIXTURE_HOME, home.path())
            .env_remove("DEEPANVIL_HOME")
            .env_remove("DEEPANVIL_INVOKED_AS")
            .env_remove("DEEPANVIL_NPM_BRIDGE")
            .status()
            .expect("start provider recovery child");
        assert!(
            status.success(),
            "provider recovery child failed during {phase}"
        );
    }
}

type DurableProviderOutcomeRecoveryFixture = (
    String,
    surface::SurfaceOperationId,
    surface::SurfaceTaskId,
    String,
);

#[test]
fn a_background_history_write_failure_allows_the_next_turn() {
    let cwd = tempfile::tempdir().unwrap();
    let host = RuntimeHost::start().unwrap();
    let thread = host.start_thread(
        surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record),
        "background history write failure",
    ).unwrap();
    let path = SessionStore::new().load_session(thread.thread_id()).unwrap().path;
    let surface = thread.surface();
    let attachment = fresh_surface_attachment(&surface);
    let release = ReleaseMarker(cwd.path().join("release-background"));
    let (operation, fence) = admit_surface_turn(&surface, &attachment,
        &format!("mock_stream_release_marker {}", release.0.display()));
    committed_surface_value(attachment.client.transfer_background(
        surface_request_id(), surface::BackgroundTarget::ActiveGeneration { fence },
    ).unwrap());
    crate::thread_store::SessionWriter::fail_background_reply_writes(&path, true);
    release.release();
    assert!(matches!(
        attachment.client.wait_operation_terminal(surface_request_id(), operation).unwrap(),
        surface::WaitOperationTerminalResult::Terminal { .. },
    ));
    assert!(matches!(thread.backtrack_last_user(), Err(RuntimeHostError::RewindFailed { .. })),
        "Esc must preserve the prompt of a reply still waiting for history");
    assert!(thread.snapshot().unwrap().messages().iter().any(|message| {
        message.content_str() == Some(RELEASE_MARKER_REPLY_COMPLETE)
    }), "the next turn must see the live background reply while history is still failing");
    let requests = crate::provider_turn::observe_provider_requests(&path);
    let (next, _) = admit_surface_turn(&surface, &attachment, "Next question.");
    assert!(matches!(attachment.client.wait_operation_terminal(surface_request_id(), next).unwrap(),
        surface::WaitOperationTerminalResult::Terminal { .. }));
    let (_, sent) = requests.recv_timeout(SURFACE_TEST_TIMEOUT).unwrap();
    let replies = |messages: &[Message]| messages.iter().filter(|message| {
        message.content_str() == Some(RELEASE_MARKER_REPLY_COMPLETE)
    }).count();
    assert_eq!(replies(&sent), 1, "the next request must contain the unsaved reply once");
    assert_eq!(replies(&crate::thread_store::read_transcript(&path).unwrap().messages), 0);
    assert_eq!(thread.backtrack_last_user().unwrap().unwrap().text, "Next question.");
    assert_eq!(replies(thread.snapshot().unwrap().messages()), 1,
        "taking back the later prompt must keep the already visible reply");
    crate::thread_store::SessionWriter::fail_background_reply_writes(&path, false);
    let deadline = Instant::now() + SURFACE_TEST_TIMEOUT;
    loop {
        let saved = crate::thread_store::read_transcript(&path).unwrap();
        if replies(&saved.messages) != 0 {
            assert_eq!(replies(&saved.messages), 1, "the retry must save the reply once");
            break;
        }
        assert!(Instant::now() < deadline, "the background history retry did not land");
        std::thread::yield_now();
    }
    assert_eq!(replies(thread.snapshot().unwrap().messages()), 1,
        "the retried reply must appear in memory exactly once");
    host.shutdown().unwrap();
}

#[test]
fn shutdown_reports_an_unsaved_background_reply_and_reopen_restores_it() {
    let cwd = tempfile::tempdir().unwrap();
    let host = RuntimeHost::start().unwrap();
    let mut config = surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record);
    let thread = host.start_thread(config.clone(), "unsaved background reply").unwrap();
    let id = thread.thread_id().to_owned();
    let path = SessionStore::new().load_session(&id).unwrap().path;
    let surface = thread.surface();
    let attachment = fresh_surface_attachment(&surface);
    let release = ReleaseMarker(cwd.path().join("release-background"));
    let (operation, fence) = admit_surface_turn(&surface, &attachment,
        &format!("mock_stream_release_marker {}", release.0.display()));
    committed_surface_value(attachment.client.transfer_background(
        surface_request_id(), surface::BackgroundTarget::ActiveGeneration { fence },
    ).unwrap());
    crate::thread_store::SessionWriter::fail_background_reply_writes(&path, true);
    release.release();
    assert!(matches!(attachment.client.wait_operation_terminal(surface_request_id(), operation).unwrap(),
        surface::WaitOperationTerminalResult::Terminal { .. }));
    let result = host.shutdown();
    crate::thread_store::SessionWriter::fail_background_reply_writes(&path, false);
    let error = result.expect_err("shutdown succeeded with an unsaved background reply");
    assert!(error.to_string().contains("unsaved background reply"), "{error}");

    config.history_mode = HistoryMode::Resume(id.clone());
    for _ in 0..2 {
        let host = RuntimeHost::start().unwrap();
        let thread = host.start_thread(config.clone(), "reopen background reply").unwrap();
        let count = |messages: &[Message]| messages.iter().filter(|message|
            message.content_str() == Some(RELEASE_MARKER_REPLY_COMPLETE)
        ).count();
        assert_eq!(count(thread.snapshot().unwrap().messages()), 1);
        assert_eq!(count(&SessionStore::new().load_session(&id).unwrap().messages), 1);
        host.shutdown().unwrap();
    }
}

#[test]
fn a_background_reply_retry_uses_the_context_of_its_written_position() {
    for (first_write_landed, separated) in [(true, false), (true, true), (false, false)] {
        let cwd = tempfile::tempdir().unwrap();
        let config = surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record);
        let mut thread = RuntimeThread::start(&config, "retry a background reply").unwrap();
        let turn = TurnId::new();
        let reply = crate::model_response::RuntimeModelResponse::from_parts(
            deepanvil_core::provider_types::ProviderResponse {
                steps: Vec::new(), assistant_content: Some("Background answer.".into()),
                assistant_reasoning: None, tool_calls: Vec::new(), usage: None,
            }, deepanvil_core::thread_item_projection::ModelResponseIdentity::new(turn.clone()),
        );
        let prompt = "First question.";
        let later_prompt = "Later question.";
        let writer = thread.session_mut().writer_mut().unwrap();
        writer.enter_turn(turn.clone());
        writer.append_message(&Message::user(prompt.into())).unwrap();
        let path = writer.path().to_path_buf();
        thread.session_mut().conversation_mut().messages.push(Message::user(prompt.into()));
        let mut snapshot = initial_surface_snapshot(
            surface::SurfaceThreadId::try_from_bytes(*uuid::Uuid::new_v4().as_bytes()).unwrap(),
            surface::SurfaceIncarnation::try_from_bytes(*uuid::Uuid::now_v7().as_bytes()).unwrap(),
            surface::ThreadOwnerEpoch::new(1), surface::ThreadPersistence::EphemeralAttached,
            &config, "retry a background reply", None,
        ).unwrap();
        let user_item = |turn_id, text: &str| surface::SurfaceItem::UserMessage {
            id: surface::SurfaceItemId::new(), turn_id, pinned: false,
            input: surface::SurfaceUserInputState::Pending {
                presentation: surface::SurfaceInputPresentation::Visible {
                    text: surface::DisplayText::new(text),
                },
                correlation_id: surface::SurfaceInputCorrelationId::try_from_bytes(
                    *uuid::Uuid::now_v7().as_bytes(),
                ).unwrap(),
            },
            origin: surface::SurfaceItemOrigin::UserInput,
        };
        snapshot.items.push(user_item(turn, prompt));
        let add_later_prompt = |thread: &mut RuntimeThread, snapshot: &mut surface::SurfaceSnapshot| {
            let turn = TurnId::new();
            let writer = thread.session_mut().writer_mut().unwrap();
            writer.enter_turn(turn.clone());
            writer.append_message(&Message::user(later_prompt.into())).unwrap();
            thread.session_mut().conversation_mut().messages.push(Message::user(later_prompt.into()));
            snapshot.items.push(user_item(turn, later_prompt));
        };
        if separated {
            add_later_prompt(&mut thread, &mut snapshot);
        }
        let mut events = thread.event_factory();
        if first_write_landed {
            crate::thread_store::SessionWriter::fail_background_reply_after_write_once(&path);
        } else {
            crate::thread_store::SessionWriter::fail_background_reply_writes(&path, true);
        }
        let error = journal_background_provider_reply(
            &mut thread, &mut events, &snapshot, &reply, false, false,
        ).unwrap_err();
        crate::thread_store::SessionWriter::fail_background_reply_writes(&path, false);
        let failure = if first_write_landed { "sync" } else { "write" };
        assert!(error.to_string().contains(&format!("injected background reply {failure} failure")));
        if !separated {
            add_later_prompt(&mut thread, &mut snapshot);
        }
        if !first_write_landed {
            let live = thread.session().conversation().clone();
            let identity = crate::session::ManualCompactionPersistenceIdentity {
                operation_id: surface::SurfaceOperationId::try_from_bytes(
                    *uuid::Uuid::now_v7().as_bytes(),
                ).unwrap(),
                snapshot_id: uuid::Uuid::now_v7().to_string(),
            };
            thread.session_mut().writer_mut().unwrap().append_manual_compaction_snapshot(
                &identity, live.messages.len(), "local_truncation", &live,
            ).unwrap();
        }
        journal_background_provider_reply(
            &mut thread, &mut events, &snapshot, &reply, true, true,
        ).unwrap();
        let reply_and_note = |messages: &[Message]| messages.iter()
            .filter(|message| message.background_reply_prompt().is_some()
                || message.content_str() == Some("Background answer."))
            .map(|message| message.content_str().unwrap().to_owned())
            .collect::<Vec<_>>();
        let saved = crate::thread_store::read_transcript(&path).unwrap();
        let mut expected = Vec::new();
        if separated || !first_write_landed {
            expected.push(Message::background_reply_context(Some(prompt)));
        }
        expected.push("Background answer.".into());
        assert_eq!(reply_and_note(&saved.messages), expected,
            "retry must use the context where the reply was written (first write landed: {first_write_landed})");
        let reply_position = saved.messages.iter().position(|message|
            message.content_str() == Some("Background answer.")
        ).unwrap();
        let later_position = saved.messages.iter().position(|message|
            message.content_str() == Some(later_prompt)
        ).unwrap();
        assert_eq!(reply_position < later_position, first_write_landed && !separated);
        if separated || !first_write_landed {
            assert_eq!(saved.messages[reply_position - 1].background_reply_prompt(), Some(Some(prompt)));
        }
        let mut live_expected = Vec::new();
        if separated {
            live_expected.push(Message::background_reply_context(Some(prompt)));
        }
        live_expected.push("Background answer.".into());
        assert_eq!(reply_and_note(&thread.session().conversation().messages), live_expected,
            "retry changed the context of the live reply");
        let live = &thread.session().conversation().messages;
        let live_reply = live.iter().position(|message|
            message.content_str() == Some("Background answer.")
        ).unwrap();
        let live_later = live.iter().position(|message|
            message.content_str() == Some(later_prompt)
        ).unwrap();
        assert_eq!(live_reply < live_later, !separated, "retry moved the live reply");
        let records = thread.session().conversation_records().unwrap();
        let written_messages = records.into_iter().map(|record| Message::from(record.message))
            .collect::<Vec<_>>();
        assert_eq!(reply_and_note(&written_messages), expected);
    }
}

fn durable_provider_outcome_recovery_fixture_path() -> PathBuf {
    PathBuf::from(
        std::env::var_os("DEEPANVIL_HOME").expect("DEEPANVIL_HOME for durable provider outcome child"),
    )
    .join("durable-provider-outcome-recovery.json")
}

fn run_durable_provider_outcome_seed_child(mode: &str) -> ! {
    let cwd = tempfile::tempdir().unwrap();
    let host = RuntimeHost::start().expect("start durable provider outcome seed host");
    let thread = host
        .start_thread(
            surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record),
            "seed durable provider outcome",
        )
        .expect("start durable provider outcome seed thread");
    let surface = thread.surface();
    let attachment = fresh_surface_attachment(&surface);
    let release = ReleaseMarker(cwd.path().join("release-provider"));
    let prompt = match mode {
        "completed" | "completed-projected" | "completed-terminal" | "cancelled-ready" => {
            format!("mock_stream_release_marker {}", release.0.display())
        }
        "approval"
        | "approval-finalizing"
        | "approval-resolved"
        | "approval-denied"
        | "approval-reused-id"
        | "approval-mcp"
        | "approval-two-calls"
        | "approval-refused"
        | "approval-invalid" => {
            let fixture = serde_json::json!({"marker": release.0, "toolPrompt": "task_list"});
            format!("mock_stream_tool_release_marker {fixture}")
        }
        _ => panic!("unknown durable provider outcome mode: {mode}"),
    };
    let mut intent_snapshot = attachment.baseline.snapshot.clone();
    if mode == "approval-reused-id" {
        // An earlier turn commits the mock's fixed tool call id, which the
        // durable (not yet completed) response reuses.
        run_surface_turn_to_success(&surface, &attachment, "task_list");
        intent_snapshot = fresh_surface_attachment_with_capabilities(
            &surface,
            BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
        )
        .baseline
        .snapshot;
    }
    let reserved = committed_surface_value(
        attachment
            .client
            .reserve_operation(
                surface_request_id(),
                surface_user_turn_intent(&intent_snapshot, &prompt),
            )
            .expect("reserve durable provider outcome"),
    );
    // These scenarios restart from a durable outcome before the actor sees it.
    let _hold_notification = matches!(
        mode,
        "completed"
            | "cancelled-ready"
            | "approval"
            | "approval-reused-id"
            | "approval-mcp"
            | "approval-two-calls"
            | "approval-refused"
            | "approval-invalid"
    )
    .then(|| hold_provider_completion_notification(&reserved.operation_id));
    let admitted = committed_surface_value(
        attachment
            .client
            .admit_reserved(
                surface_request_id(),
                reserved.operation_id.clone(),
                reserved.lease.lease_id,
            )
            .expect("admit durable provider outcome"),
    );
    let surface::AdmissionOutput::Admitted {
        first_generation, ..
    } = admitted
    else {
        panic!("durable provider outcome operation was queued");
    };
    if mode == "cancelled-ready" {
        wait_for_background_cancel_race_prefix(&surface, &first_generation);
    }
    let _ = committed_surface_value(
        attachment
            .client
            .transfer_background(
                surface_request_id(),
                surface::BackgroundTarget::ActiveGeneration {
                    fence: first_generation,
                },
            )
            .expect("transfer durable provider outcome"),
    );
    if mode == "approval-finalizing" {
        let transcript_path = SessionStore::new()
            .load_session(thread.thread_id())
            .expect("load durable provider outcome transcript")
            .path;
        surface::JsonlSurfaceCommitLedger::inject_provider_completion_checkpoint_failures(
            transcript_path,
            1_000,
        );
    }
    let snapshot = fresh_surface_attachment_with_capabilities(
        &surface,
        BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
    )
    .baseline
    .snapshot;
    let background = snapshot
        .background_operations
        .iter()
        .find(|background| background.operation_id == reserved.operation_id)
        .expect("durable provider outcome background is visible");
    let task_id = background
        .task_id
        .clone()
        .expect("durable provider outcome owns a task");
    let foreground_hold = if matches!(mode, "completed-projected" | "completed-terminal") {
        let foreground = ReleaseMarker(cwd.path().join("hold-foreground"));
        let prompt = format!("mock_stream_release_marker {}", foreground.0.display());
        let (_, fence) = admit_surface_turn(&surface, &attachment, &prompt);
        wait_for_background_cancel_race_prefix(&surface, &fence);
        Some(foreground)
    } else {
        None
    };
    let expected_status = if matches!(mode, "completed" | "completed-projected" | "completed-terminal" | "cancelled-ready") {
        TaskStatus::Completed
    } else {
        TaskStatus::ApprovalRequired
    };
    release.release();
    // Resolved and denied approvals wait for the committed interaction below.
    // Its publication consumes the raw outcome, which can disappear between polls.
    if !matches!(mode, "approval-resolved" | "approval-denied") {
        let outcome =
            wait_for_durable_provider_task_outcome(&thread, &task_id, expected_status);
        if mode == "cancelled-ready" {
            assert_eq!(
                outcome
                    .response
                    .unwrap()
                    .response
                    .assistant_content
                    .as_deref(),
                Some(RELEASE_MARKER_REPLY_COMPLETE),
            );
            let cancelled = committed_surface_value(
                attachment
                    .client
                    .cancel_operation(surface_request_id(), reserved.operation_id.clone())
                    .expect("cancel ready durable provider outcome"),
            );
            assert!(matches!(
                cancelled,
                surface::CancelOperationOutput::Accepted { .. }
            ));
        }
    }
    if foreground_hold.is_some() {
        let deadline = Instant::now() + SURFACE_TEST_TIMEOUT;
        loop {
            let view = fresh_surface_attachment_with_capabilities(
                &surface, BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
            );
            let snapshot = &view.baseline.snapshot;
            let projected = !snapshot.background_reply_items.is_empty();
            let terminal = snapshot.operation_history.iter().any(|operation| {
                operation.operation_id == reserved.operation_id && operation.terminal.is_some()
            });
            detach_surface_attachment(&surface, &view);
            if projected && (mode != "completed-terminal" || terminal) {
                break;
            }
            assert!(Instant::now() < deadline, "{mode} did not complete while the foreground turn still held its state");
            std::thread::yield_now();
        }
        let transcript = SessionStore::new().load_session(thread.thread_id()).unwrap();
        assert!(!transcript.messages.iter().any(|message| {
            message.content_str() == Some(RELEASE_MARKER_REPLY_COMPLETE)
        }));
        if mode == "completed-terminal" {
            assert_eq!(thread.task_registry().get(task_id.as_str()).unwrap().status, TaskStatus::Completed);
            assert!(thread.task_registry().typed_provider_outcome(task_id.as_str()).is_some(), "durable reply must survive the terminal until history has it");
            assert!(matches!(
                attachment.client.manual_compact(surface_request_id(), attachment.baseline.snapshot.context.revision),
                Err(surface::SurfaceClientCommandError::RuntimeUnavailable),
            ));
        }
        let checkpoint = crate::saved_view::read_saved_messages(&transcript.path)
            .unwrap()
            .into_iter()
            .find(|saved| saved.message.content_str() == Some(prompt.as_str()))
            .and_then(|saved| saved.id)
            .expect("the background prompt checkpoint");
        assert!(matches!(
            thread.backtrack_last_user(),
            Err(RuntimeHostError::OperationActive { .. }),
        ));
        assert!(matches!(
            thread.rewind_checkpoint(
                &checkpoint, deepanvil_core::rewind::RewindMode::Conversation, false,
            ),
            Err(RuntimeHostError::OperationActive { .. }),
        ));
    }
    #[cfg(unix)]
    if mode == "approval-mcp" {
        let registry = thread.task_registry();
        let mut outcome = registry.typed_provider_outcome(task_id.as_str()).unwrap();
        let response = outcome.response.as_mut().unwrap();
        for step in &mut response.response.steps {
            if let deepanvil_core::provider_types::ProviderStep::ToolCall(request) = step {
                request.name = deepanvil_core::tool_types::ToolName::Mcp("mcp__slow__wait".into());
            }
        }
        for call in &mut response.response.tool_calls {
            call.function_name = "mcp__slow__wait".into();
        }
        registry
            .record_typed_provider_outcome(task_id.as_str(), outcome)
            .unwrap();
    }
    if mode == "approval-two-calls" {
        // A reply with two calls, as one saved by a version that could not
        // park it: the outcome is durable, and no suspension was committed.
        let registry = thread.task_registry();
        let mut outcome = registry.typed_provider_outcome(task_id.as_str()).unwrap();
        let response = outcome.response.as_mut().unwrap();
        let second_step = response
            .response
            .steps
            .iter()
            .find_map(|step| match step {
                deepanvil_core::provider_types::ProviderStep::ToolCall(request) => {
                    let mut request = request.clone();
                    request.id = "mock-tool-2".into();
                    Some(deepanvil_core::provider_types::ProviderStep::ToolCall(request))
                }
                _ => None,
            })
            .expect("the reply holds a call");
        response.response.steps.push(second_step);
        let mut second_call = response.response.tool_calls[0].clone();
        second_call.id = "mock-tool-2".into();
        response.response.tool_calls.push(second_call);
        registry
            .record_typed_provider_outcome(task_id.as_str(), outcome)
            .unwrap();
    }
    if mode == "approval-finalizing" {
        let snapshot = fresh_surface_attachment_with_capabilities(
            &surface,
            BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
        )
        .baseline
        .snapshot;
        let operation = snapshot
            .operation_history
            .iter()
            .find(|operation| operation.operation_id == reserved.operation_id)
            .expect("approval provider operation remains in history");
        assert!(
            !matches!(
                operation.phase,
                surface::OperationPhase::Suspended {
                    cause: surface::SuspensionCause::ProviderSuspended { .. }
                }
            ),
            "injected checkpoint failures must leave suspension prepared for restart"
        );
    }
    if mode == "approval-resolved" {
        let deadline = Instant::now() + SURFACE_TEST_TIMEOUT;
        let interaction_id = loop {
            let snapshot = fresh_surface_attachment_with_capabilities(
                &surface,
                BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
            )
            .baseline
            .snapshot;
            if let Some(interaction) = snapshot.interactions.iter().find(|interaction| {
                interaction.fence.operation_id == reserved.operation_id
                    && interaction.kind == surface::SurfaceInteractionKind::BackgroundApproval
                    && matches!(
                        interaction.lifecycle,
                        surface::SurfaceInteractionLifecycle::Requested
                    )
            }) {
                break interaction.interaction_id.clone();
            }
            assert!(
                Instant::now() < deadline,
                "resolved approval fixture did not request interaction"
            );
            std::thread::yield_now();
        };
        let transcript_path = SessionStore::new()
            .load_session(thread.thread_id())
            .expect("reload resolved approval fixture transcript")
            .path;
        surface::JsonlSurfaceCommitLedger::inject_background_approval_resume_checkpoint_failures(
            transcript_path,
            1_000,
        );
        detach_surface_attachment(&surface, &attachment);
        let responder = fresh_background_approval_attachment(&surface);
        foreground_background_approval_task(&responder, &interaction_id);
        let response = committed_surface_value(
            responder
                .client
                .respond_interaction_by_id(
                    surface_request_id(),
                    interaction_id,
                    surface::SurfaceClientInteractionAnswer::BackgroundApproval {
                        decision: surface::SurfaceAllowDeny::Allow,
                        confirmed_mcp_definition_digest: None,
                    },
                )
                .expect("resolve approval before crash"),
        );
        assert!(matches!(
            response.disposition,
            surface::RespondInteractionDisposition::Resolved { .. }
        ));
    }
    if mode == "approval-denied" {
        let deadline = Instant::now() + SURFACE_TEST_TIMEOUT;
        let interaction_id = loop {
            let snapshot = fresh_surface_attachment_with_capabilities(
                &surface,
                BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
            )
            .baseline
            .snapshot;
            if let Some(interaction) = snapshot.interactions.iter().find(|interaction| {
                interaction.fence.operation_id == reserved.operation_id
                    && interaction.kind == surface::SurfaceInteractionKind::BackgroundApproval
                    && matches!(
                        interaction.lifecycle,
                        surface::SurfaceInteractionLifecycle::Requested
                    )
            }) {
                break interaction.interaction_id.clone();
            }
            assert!(
                Instant::now() < deadline,
                "denied approval fixture did not request interaction"
            );
            std::thread::yield_now();
        };
        let transcript_path = SessionStore::new()
            .load_session(thread.thread_id())
            .expect("reload denied approval fixture transcript")
            .path;
        surface::JsonlSurfaceCommitLedger::inject_terminal_checkpoint_failures(
            transcript_path,
            1_000,
        );
        let responder = fresh_background_approval_attachment(&surface);
        let response = committed_surface_value(
            responder
                .client
                .respond_interaction_by_id(
                    surface_request_id(),
                    interaction_id,
                    surface::SurfaceClientInteractionAnswer::BackgroundApproval {
                        decision: surface::SurfaceAllowDeny::Deny,
                        confirmed_mcp_definition_digest: None,
                    },
                )
                .expect("deny approval before crash"),
        );
        assert!(matches!(
            response.disposition,
            surface::RespondInteractionDisposition::Resolved { .. }
        ));
    }
    let fixture: DurableProviderOutcomeRecoveryFixture = (
        thread.thread_id().to_string(),
        reserved.operation_id,
        task_id,
        mode.to_string(),
    );
    std::fs::write(
        durable_provider_outcome_recovery_fixture_path(),
        serde_json::to_vec(&fixture).unwrap(),
    )
    .expect("write durable provider outcome fixture");
    std::mem::forget(host);
    std::process::exit(0)
}

fn run_durable_provider_outcome_recovery_child(mode: &str) -> ! {
    let (thread_id, operation_id, task_id, fixture_mode):
        DurableProviderOutcomeRecoveryFixture = serde_json::from_slice(
        &std::fs::read(durable_provider_outcome_recovery_fixture_path())
            .expect("read durable provider outcome fixture"),
    )
    .unwrap();
    assert_eq!(fixture_mode, mode);
    let cwd = tempfile::tempdir().unwrap();
    // Reopen the completed fixtures in their original workspace so a new
    // cwd system-prompt update does not add a message after the prompt.
    let recovery_cwd = if matches!(mode, "completed" | "completed-projected" | "completed-terminal") {
        PathBuf::from(SessionStore::new().load_session(&thread_id).unwrap().meta.cwd)
    } else {
        cwd.path().to_path_buf()
    };
    let host = RuntimeHost::start().expect("start durable provider outcome recovery host");
    if mode == "approval-refused" {
        crate::background_turn::refuse_parking_for_test(&thread_id);
    }
    if mode == "approval-invalid" {
        crate::background_turn::refuse_parking_as_for_test(
            &thread_id,
            crate::background_turn::ParkingRefusalForTest::Invalid,
            None,
        );
    }
    let config = surface_test_config(recovery_cwd, HistoryMode::Resume(thread_id));
    let thread = if mode == "approval-mcp" {
        #[cfg(unix)]
        {
            let (server, hold) = held_mcp_server("slow", cwd.path());
            let config = RunConfig {
                mcp_servers: vec![server],
                ..config
            };
            let other = host
                .start_thread(
                    surface_test_config(cwd.path().to_path_buf(), HistoryMode::Disabled),
                    "unrelated thread",
                )
                .unwrap();
            let handle = host.handle();
            let recovering = std::thread::spawn(move || {
                handle
                    .start_thread(config, "recover durable provider outcome")
                    .unwrap()
            });
            let marker =
                catalog_mcp_server_dir("slow", cwd.path()).join("server.sh.initializing");
            let deadline = Instant::now() + SURFACE_TEST_TIMEOUT;
            while !marker.exists() {
                assert!(Instant::now() < deadline, "slow MCP never started");
                std::thread::sleep(Duration::from_millis(5));
            }
            host.handle()
                .resolve_live_thread(other.thread_id())
                .unwrap();
            fs::remove_file(hold).expect("release initialize after the supervisor replies");
            let recovered = recovering.join().unwrap();
            assert!(
                recovered
                    .mcp_registry()
                    .resolve_tool("mcp__slow__wait")
                    .is_some(),
                "the supervisor must reply before the held initialize times out"
            );
            recovered
        }
        #[cfg(not(unix))]
        unreachable!("MCP recovery fixture requires Unix");
    } else {
        host.start_thread(config, "recover durable provider outcome")
            .expect("resume durable provider outcome thread")
    };
    let snapshot = fresh_surface_attachment_with_capabilities(
        &thread.surface(),
        BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
    )
    .baseline
    .snapshot;
    let operation = snapshot
        .foreground_operation
        .iter()
        .chain(snapshot.queued_operations.iter())
        .chain(snapshot.operation_history.iter())
        .find(|operation| operation.operation_id == operation_id)
        .expect("durable provider outcome operation remains visible");
    let task = snapshot
        .tasks
        .iter()
        .find(|task| task.task_id == task_id)
        .expect("durable provider outcome task remains projected");
    match mode {
        "cancelled-ready" => {
            assert!(matches!(
                operation.terminal.as_ref().map(|record| &record.terminal),
                Some(surface::OperationTerminal::Cancelled {
                    reason: surface::CancelReason::User,
                })
            ));
            assert_eq!(task.status, surface::SurfaceTaskStatus::Cancelled);
            assert_background_cancel_race_reply(&snapshot, &thread);
        }
        "completed" | "completed-projected" | "completed-terminal" => {
            assert!(snapshot.background_operations.is_empty());
            assert!(matches!(
                operation.terminal.as_ref().map(|record| &record.terminal),
                Some(surface::OperationTerminal::Succeeded { .. })
            ));
            assert_eq!(task.status, surface::SurfaceTaskStatus::Completed);
            assert!(snapshot.items.iter().any(|item| {
                matches!(
                    item,
                    surface::SurfaceItem::AssistantMessage { text, .. }
                        if text.as_str() == RELEASE_MARKER_REPLY_COMPLETE
                )
            }));
            let transcript = SessionStore::new().load_session(thread.thread_id()).unwrap();
            assert_eq!(
                transcript.messages.iter().filter(|message| matches!(
                    message,
                    deepanvil_core::conversation::Message::Assistant { content: Some(text), .. }
                        if text == RELEASE_MARKER_REPLY_COMPLETE
                )).count(),
                1,
                "the durable reply must reach the saved conversation exactly once",
            );
            let position = transcript.messages.iter().position(|message| {
                message.content_str() == Some(RELEASE_MARKER_REPLY_COMPLETE)
            }).unwrap();
            if matches!(mode, "completed-projected" | "completed-terminal") {
                let context = &transcript.messages[position - 1];
                assert!(context.background_reply_prompt().is_some());
                assert!(transcript.messages[..position - 1].iter().any(|message| {
                    matches!(message, Message::User { content, .. } if content.contains("hold-foreground"))
                }));
            } else {
                assert!(transcript.messages[position - 1].background_reply_prompt().is_none());
            }
        }
        "approval" | "approval-finalizing" | "approval-mcp" | "approval-two-calls" => {
            assert!(
                snapshot
                    .background_operations
                    .iter()
                    .any(|background| background.operation_id == operation_id)
            );
            assert!(operation.terminal.is_none());
            assert!(matches!(
                operation.phase,
                surface::OperationPhase::Suspended {
                    cause: surface::SuspensionCause::ProviderSuspended { .. }
                }
            ));
            assert_eq!(task.status, surface::SurfaceTaskStatus::ApprovalRequired);
            let pending_tool = snapshot
                .tools
                .iter()
                .find(|tool| {
                    tool.request.tool_call_id.as_str() == "mock-tool-1"
                        && operation
                            .agent_loop_turns
                            .iter()
                            .any(|turn| turn.turn_id == tool.request.turn_id)
                })
                .expect("approval recovery keeps its typed provider tool request");
            let (name, action) = if mode == "approval-mcp" {
                ("mcp__slow__wait", surface::SurfaceToolAction::Write)
            } else {
                ("task_list", surface::SurfaceToolAction::Read)
            };
            assert_eq!(pending_tool.request.name.as_str(), name);
            assert_eq!(pending_tool.request.action, action);
            assert_eq!(pending_tool.request.raw_arguments.as_str(), "{}");
            assert!(pending_tool.result.is_none());
            if mode == "approval-two-calls" {
                assert!(
                    snapshot.tools.iter().any(|tool| {
                        tool.request.tool_call_id.as_str() == "mock-tool-2"
                            && tool.result.is_none()
                            && operation
                                .agent_loop_turns
                                .iter()
                                .any(|turn| turn.turn_id == tool.request.turn_id)
                    }),
                    "the recovered reply keeps its second call"
                );
            }
            let interaction = snapshot
                .interactions
                .iter()
                .find(|interaction| {
                    interaction.fence.operation_id == operation_id
                        && interaction.kind
                            == surface::SurfaceInteractionKind::BackgroundApproval
                })
                .expect("approval recovery keeps its typed background interaction");
            assert!(matches!(
                interaction.lifecycle,
                surface::SurfaceInteractionLifecycle::Requested
            ));
            assert!(matches!(
                interaction.route,
                surface::SurfaceInteractionRoute::Unassigned { .. }
            ));
        }
        "approval-refused" | "approval-invalid" => {
            // A saved reply whose call the runtime refuses to park, as a
            // rule that never changes its mind would, or takes for an
            // invalid one: the turn ends as failed and says why, without
            // the reply, which could not be recorded either, and the
            // conversation opens.
            assert!(snapshot.background_operations.is_empty());
            assert!(
                snapshot.tools.iter().all(|tool| operation
                    .agent_loop_turns
                    .iter()
                    .all(|turn| turn.turn_id != tool.request.turn_id)),
                "the reply is left out"
            );
            assert!(matches!(
                operation.terminal.as_ref().map(|record| &record.terminal),
                Some(surface::OperationTerminal::Failed { message, .. })
                    if message.as_str() == TURN_THAT_CANNOT_PARK
            ));
            assert_eq!(task.status, surface::SurfaceTaskStatus::Failed);
            assert!(snapshot.interactions.iter().all(|interaction| {
                interaction.fence.operation_id != operation_id
                    || !matches!(
                        interaction.lifecycle,
                        surface::SurfaceInteractionLifecycle::Requested
                    )
            }));
        }
        "approval-resolved" => {
            let deadline = Instant::now() + SURFACE_TEST_TIMEOUT;
            let snapshot = loop {
                let snapshot = fresh_surface_attachment_with_capabilities(
                    &thread.surface(),
                    BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
                )
                .baseline
                .snapshot;
                if snapshot.operation_history.iter().any(|operation| {
                    operation.operation_id == operation_id
                        && matches!(
                            operation.terminal.as_ref().map(|record| &record.terminal),
                            Some(surface::OperationTerminal::Succeeded { .. })
                        )
                }) {
                    break snapshot;
                }
                assert!(
                    Instant::now() < deadline,
                    "resolved approval did not resume after restart: foreground={:?} background={:?} history={:?} interactions={:?}",
                    snapshot.foreground_operation.as_ref().map(|operation| {
                        (
                            &operation.phase,
                            operation
                                .generations
                                .iter()
                                .map(|generation| {
                                    (
                                        generation.fence.generation_id,
                                        &generation.phase,
                                        generation
                                            .predecessor
                                            .as_ref()
                                            .map(|fence| fence.generation_id),
                                    )
                                })
                                .collect::<Vec<_>>(),
                        )
                    }),
                    snapshot
                        .background_operations
                        .iter()
                        .map(|background| &background.operation_id)
                        .collect::<Vec<_>>(),
                    snapshot
                        .operation_history
                        .iter()
                        .map(|operation| (&operation.operation_id, &operation.phase))
                        .collect::<Vec<_>>(),
                    snapshot
                        .interactions
                        .iter()
                        .map(|interaction| {
                            (
                                &interaction.interaction_id,
                                match interaction.lifecycle {
                                    surface::SurfaceInteractionLifecycle::Requested => {
                                        "requested"
                                    }
                                    surface::SurfaceInteractionLifecycle::Resolved {
                                        ..
                                    } => "resolved",
                                    surface::SurfaceInteractionLifecycle::Cancelled {
                                        ..
                                    } => "cancelled",
                                    surface::SurfaceInteractionLifecycle::Expired {
                                        ..
                                    } => "expired",
                                    surface::SurfaceInteractionLifecycle::Transferred {
                                        ..
                                    } => "transferred",
                                },
                            )
                        })
                        .collect::<Vec<_>>(),
                );
                std::thread::yield_now();
            };
            let task = snapshot
                .tasks
                .iter()
                .find(|task| task.task_id == task_id)
                .expect("resolved approval recovery task remains projected");
            assert_eq!(task.status, surface::SurfaceTaskStatus::Completed);
            let interaction_id = snapshot
                .interactions
                .iter()
                .find(|interaction| {
                    interaction.fence.operation_id == operation_id
                        && matches!(
                            interaction.lifecycle,
                            surface::SurfaceInteractionLifecycle::Resolved { .. }
                        )
                })
                .expect("resolved approval remains replayable after recovery")
                .interaction_id
                .clone();
            let responder = fresh_background_approval_attachment(&thread.surface());
            let replay = committed_surface_value(
                responder
                    .client
                    .respond_interaction_by_id(
                        surface_request_id(),
                        interaction_id,
                        surface::SurfaceClientInteractionAnswer::BackgroundApproval {
                            decision: surface::SurfaceAllowDeny::Allow,
                            confirmed_mcp_definition_digest: None,
                        },
                    )
                    .expect("replay resolved approval after restart"),
            );
            assert!(matches!(
                replay.disposition,
                surface::RespondInteractionDisposition::AlreadyResolved { .. }
            ));
        }
        "approval-reused-id" => {
            assert!(matches!(
                operation.phase,
                surface::OperationPhase::Suspended {
                    cause: surface::SuspensionCause::ProviderSuspended { .. }
                }
            ));
            let interaction = snapshot
                .interactions
                .iter()
                .find(|interaction| {
                    interaction.fence.operation_id == operation_id
                        && interaction.kind
                            == surface::SurfaceInteractionKind::BackgroundApproval
                })
                .expect("recovery parks the reused-id response for approval");
            let surface::SurfaceInteractionRequest::BackgroundApproval { tool, .. } =
                &interaction.request
            else {
                panic!("recovered interaction is not a background approval");
            };
            assert!(
                tool.tool_call_id.as_str().starts_with("mock-tool-1@"),
                "recovery renames the reused id: {}",
                tool.tool_call_id.as_str()
            );
            let responder = fresh_background_approval_attachment(&thread.surface());
            foreground_background_approval_task(&responder, &interaction.interaction_id);
            let _ = committed_surface_value(
                responder
                    .client
                    .respond_interaction_by_id(
                        surface_request_id(),
                        interaction.interaction_id.clone(),
                        surface::SurfaceClientInteractionAnswer::BackgroundApproval {
                            decision: surface::SurfaceAllowDeny::Allow,
                            confirmed_mcp_definition_digest: None,
                        },
                    )
                    .expect("approve the recovered tool call"),
            );
            assert!(matches!(
                responder
                    .client
                    .wait_operation_terminal(surface_request_id(), operation_id.clone())
                    .expect("wait recovered turn"),
                surface::WaitOperationTerminalResult::Terminal { value }
                    if matches!(value.terminal, surface::OperationTerminal::Succeeded { .. })
            ));
        }
        "approval-denied" => {
            let deadline = Instant::now() + SURFACE_TEST_TIMEOUT;
            let snapshot = loop {
                let snapshot = fresh_surface_attachment_with_capabilities(
                    &thread.surface(),
                    BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
                )
                .baseline
                .snapshot;
                if snapshot.operation_history.iter().any(|operation| {
                    operation.operation_id == operation_id
                        && matches!(
                            operation.terminal.as_ref().map(|record| &record.terminal),
                            Some(surface::OperationTerminal::Cancelled {
                                reason: surface::CancelReason::User,
                            })
                        )
                }) {
                    break snapshot;
                }
                assert!(
                    Instant::now() < deadline,
                    "denied approval did not terminalize after restart"
                );
                std::thread::yield_now();
            };
            let task = snapshot
                .tasks
                .iter()
                .find(|task| task.task_id == task_id)
                .expect("denied approval recovery task remains projected");
            assert_eq!(task.status, surface::SurfaceTaskStatus::Cancelled);
        }
        _ => panic!("unknown durable provider outcome mode: {mode}"),
    }
    host.shutdown()
        .expect("shutdown durable provider outcome recovery host");
    std::process::exit(0)
}

#[test]
fn cold_restart_preserves_durable_provider_completed_and_approval_outcomes() {
    if let Some(phase) = std::env::var_os(DURABLE_PROVIDER_OUTCOME_RECOVERY_CHILD_ENV) {
        let phase = phase.to_string_lossy();
        if let Some(mode) = phase.strip_prefix("seed-") {
            run_durable_provider_outcome_seed_child(mode);
        }
        if let Some(mode) = phase.strip_prefix("recover-") {
            run_durable_provider_outcome_recovery_child(mode);
        }
        panic!("unknown durable provider outcome recovery phase: {phase}");
    }
    let home = tempfile::tempdir().unwrap();
    for mode in [
        "completed",
        "completed-projected",
        "completed-terminal",
        "cancelled-ready",
        "approval",
        "approval-finalizing",
        "approval-resolved",
        "approval-denied",
        "approval-reused-id",
        #[cfg(unix)]
        "approval-mcp",
        "approval-two-calls",
        "approval-refused",
        "approval-invalid",
    ] {
        let phases: &[_] = if matches!(mode, "completed" | "completed-projected" | "completed-terminal") {
            &["seed", "recover", "recover"]
        } else {
            &["seed", "recover"]
        };
        for phase in phases {
            let phase = format!("{phase}-{mode}");
            let status = Command::new(std::env::current_exe().unwrap())
                .arg("--exact")
                .arg(
                    "runtime_host::tests::cold_restart_preserves_durable_provider_completed_and_approval_outcomes",
                )
                .arg("--nocapture")
                .arg("--test-threads=1")
                .env(DURABLE_PROVIDER_OUTCOME_RECOVERY_CHILD_ENV, &phase)
                .env("DEEPANVIL_HOME", home.path())
                .env(crate::test_home_guard::FIXTURE_HOME, home.path())
                .env_remove("DEEPANVIL_HOME")
                .env_remove("DEEPANVIL_INVOKED_AS")
                .env_remove("DEEPANVIL_NPM_BRIDGE")
                .status()
                .expect("start durable provider outcome recovery child");
            assert!(
                status.success(),
                "durable provider outcome child failed during {phase}"
            );
        }
    }
}

#[test]
fn background_approval_resolution_failure_retries_with_background_authority() {
    let cwd = tempfile::tempdir().unwrap();
    let host = RuntimeHost::start().expect("start approval retry host");
    let thread = host
        .start_thread(
            surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record),
            "retry typed provider approval",
        )
        .expect("start approval retry thread");
    let transcript_path = SessionStore::new()
        .load_session(thread.thread_id())
        .expect("load approval retry transcript")
        .path;
    let surface = thread.surface();
    let attachment = fresh_surface_attachment(&surface);
    let reserved = committed_surface_value(
        attachment
            .client
            .reserve_operation(
                surface_request_id(),
                surface_user_turn_intent(
                    &attachment.baseline.snapshot,
                    "mock_stream_tool_delay_ms 500 task_list",
                ),
            )
            .expect("reserve approval retry operation"),
    );
    let admitted = committed_surface_value(
        attachment
            .client
            .admit_reserved(
                surface_request_id(),
                reserved.operation_id.clone(),
                reserved.lease.lease_id,
            )
            .expect("admit approval retry operation"),
    );
    let surface::AdmissionOutput::Admitted {
        first_generation, ..
    } = admitted
    else {
        panic!("approval retry operation was queued");
    };
    let _ = committed_surface_value(
        attachment
            .client
            .transfer_background(
                surface_request_id(),
                surface::BackgroundTarget::ActiveGeneration {
                    fence: first_generation,
                },
            )
            .expect("transfer approval retry operation"),
    );
    surface::JsonlSurfaceCommitLedger::inject_provider_completion_checkpoint_failures(
        transcript_path,
        1,
    );
    let deadline = Instant::now() + SURFACE_TEST_TIMEOUT;
    let snapshot = loop {
        let snapshot = fresh_surface_attachment_with_capabilities(
            &surface,
            BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
        )
        .baseline
        .snapshot;
        let suspended = snapshot.operation_history.iter().any(|operation| {
            operation.operation_id == reserved.operation_id
                && operation.terminal.is_none()
                && matches!(
                    operation.phase,
                    surface::OperationPhase::Suspended {
                        cause: surface::SuspensionCause::ProviderSuspended { .. }
                    }
                )
        });
        let requested = snapshot.interactions.iter().any(|interaction| {
            interaction.fence.operation_id == reserved.operation_id
                && interaction.kind == surface::SurfaceInteractionKind::BackgroundApproval
                && matches!(
                    interaction.lifecycle,
                    surface::SurfaceInteractionLifecycle::Requested
                )
        });
        if suspended && requested {
            break snapshot;
        }
        assert!(
            Instant::now() < deadline,
            "background approval did not reach exact durable suspension"
        );
        std::thread::yield_now();
    };
    let task = snapshot
        .tasks
        .iter()
        .find(|task| task.parent_operation.as_ref() == Some(&reserved.operation_id))
        .expect("approval retry keeps its main-session task");
    assert_eq!(task.status, surface::SurfaceTaskStatus::ApprovalRequired);
    assert!(
        snapshot
            .background_operations
            .iter()
            .any(|background| background.operation_id == reserved.operation_id)
    );
    let interaction_id = snapshot
        .interactions
        .iter()
        .find(|interaction| {
            interaction.fence.operation_id == reserved.operation_id
                && interaction.kind == surface::SurfaceInteractionKind::BackgroundApproval
        })
        .expect("approval retry keeps its background interaction")
        .interaction_id
        .clone();
    let transcript_path = SessionStore::new()
        .load_session(thread.thread_id())
        .expect("reload approval retry transcript")
        .path;
    surface::JsonlSurfaceCommitLedger::inject_background_approval_resume_checkpoint_failures(
        transcript_path.clone(),
        1,
    );
    detach_surface_attachment(&surface, &attachment);
    let responder = fresh_background_approval_attachment(&surface);
    let route_only = responder
        .client
        .respond_interaction_by_id(
            surface_request_id(),
            interaction_id.clone(),
            surface::SurfaceClientInteractionAnswer::UserInput {
                decision: surface::SurfaceUserInputDecision::Cancel,
            },
        )
        .expect("assign background approval route before validating answer kind");
    assert!(
        matches!(route_only, surface::MutationReply::Uncommitted { .. }),
        "wrong-kind response must only commit the route"
    );
    foreground_background_approval_task(&responder, &interaction_id);
    let backup_path = transcript_path.with_extension("jsonl.background-resolution-backup");
    std::fs::rename(&transcript_path, &backup_path).expect("hide surface ledger");
    std::fs::create_dir(&transcript_path).expect("replace surface ledger with directory");
    assert_eq!(
        responder
            .client
            .respond_interaction_by_id(
                surface_request_id(),
                interaction_id.clone(),
                surface::SurfaceClientInteractionAnswer::BackgroundApproval {
                    decision: surface::SurfaceAllowDeny::Allow,
                    confirmed_mcp_definition_digest: None,
                },
            )
            .err(),
        Some(surface::SurfaceClientCommandError::RuntimeUnavailable),
        "resolution append failure must retain the exact private winner and batch"
    );
    assert_eq!(
        thread
            .surface_actor_probe_for_test(reserved.operation_id.clone())
            .expect("probe retained background approval winner")
            .secret_bearing_interaction_count,
        1,
        "failed background resolution did not retain its private winner"
    );
    std::fs::remove_dir(&transcript_path).expect("remove blocking ledger directory");
    std::fs::rename(&backup_path, &transcript_path).expect("restore surface ledger");
    let deadline = Instant::now() + SURFACE_TEST_TIMEOUT;
    loop {
        if thread
            .surface_actor_probe_for_test(reserved.operation_id.clone())
            .expect("probe background approval retry")
            .secret_bearing_interaction_count
            == 0
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "background approval resolution did not retry automatically"
        );
        std::thread::yield_now();
    }
    let terminal = responder
        .client
        .wait_operation_terminal(surface_request_id(), reserved.operation_id.clone())
        .expect("wait automatically retried background continuation");
    assert!(matches!(
        terminal,
        surface::WaitOperationTerminalResult::Terminal { value }
            if matches!(value.terminal, surface::OperationTerminal::Succeeded { .. })
    ));
    let replay = committed_surface_value(
        responder
            .client
            .respond_interaction_by_id(
                surface_request_id(),
                interaction_id,
                surface::SurfaceClientInteractionAnswer::BackgroundApproval {
                    decision: surface::SurfaceAllowDeny::Allow,
                    confirmed_mcp_definition_digest: None,
                },
            )
            .expect("replay committed background interaction"),
    );
    assert!(matches!(
        replay.disposition,
        surface::RespondInteractionDisposition::AlreadyResolved { .. }
    ));
    host.shutdown().expect("shutdown approval retry host");
}

#[test]
fn a_cancelled_reply_with_text_is_kept() {
    assert_kept_reply(
        KeptReplyFixture::Mock("mock_stream_delay_ms 30000"),
        1,
        Some(("Mock slow stream started.", None, "interrupted")),
    );
}

#[test]
fn kept_a_cancel_mid_tool_call_keeps_only_the_text() {
    assert_kept_reply(
        KeptReplyFixture::DeepSeek {
            partial_tool: true,
            length: false,
        },
        1,
        Some(("First point.", Some("Thinking"), "interrupted")),
    );
}

#[test]
fn kept_a_cancel_with_reasoning_only_is_discarded() {
    assert_kept_reply(
        KeptReplyFixture::Mock("mock_stream_usage_delay_ms 30000"),
        1,
        None,
    );
}

#[test]
fn kept_a_double_cancel_keeps_the_reply_once() {
    assert_cancel_while_second_delta_is_pending(true);
}

#[test]
fn a_reply_at_the_output_limit_is_kept_and_the_turn_still_fails() {
    assert_kept_reply(
        KeptReplyFixture::DeepSeek {
            partial_tool: true,
            length: true,
        },
        0,
        Some(("First point", Some("Thinking"), "output_limit")),
    );
}

#[test]
fn a_background_turn_cancelled_after_text_keeps_it() {
    assert_kept_reply(
        KeptReplyFixture::BackgroundCancelled,
        1,
        Some(("First point.", Some("Thinking"), "interrupted")),
    );
}

#[test]
fn a_foregrounded_background_turn_keeps_text_published_after_handoff() {
    assert_kept_reply(
        KeptReplyFixture::ForegroundedBackgroundCancelled,
        1,
        Some((
            "First point. Second point.",
            Some("Thinking"),
            "interrupted",
        )),
    );
}

#[test]
fn a_cancel_between_delta_batches_keeps_the_published_prefix() {
    assert_cancel_while_second_delta_is_pending(false);
}

fn assert_cancel_while_second_delta_is_pending(cancel_twice: bool) {
    #[derive(Debug)]
    struct HoldSecondBatch {
        reached: mpsc::SyncSender<bool>,
        release: Mutex<mpsc::Receiver<()>>,
    }

    impl surface::RuntimeProviderResponseIngress for HoldSecondBatch {
        fn commit_response(&self, _: &mut RuntimeModelResponse) -> io::Result<()> {
            Ok(())
        }

        fn commit_provider_step(
            &self,
            _: &ModelResponseIdentity,
            step: &ProviderStep,
        ) -> io::Result<()> {
            if let ProviderStep::MessageDelta(text) = step {
                let second = text.ends_with("completed.");
                self.reached.send(second).unwrap();
                if second {
                    self.release
                        .lock()
                        .unwrap()
                        .recv_timeout(SURFACE_TEST_TIMEOUT)
                        .unwrap();
                    return Err(io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        "turn was cancelled",
                    ));
                }
            }
            Ok(())
        }

        fn commit_tool_results(&self, _: &[ToolResult]) -> io::Result<()> {
            Ok(())
        }
    }

    let cwd = tempfile::tempdir().unwrap();
    let marker = cwd.path().join("send-second-delta");
    let host = RuntimeHost::start().unwrap();
    let thread = host
        .start_thread(
            surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record),
            "cancel between batches",
        )
        .unwrap();
    let (reached, batches) = mpsc::sync_channel(1);
    let (resume, release) = mpsc::channel();
    let ingress = Arc::new(HoldSecondBatch {
        reached,
        release: Mutex::new(release),
    });
    let operation = thread
        .start_turn(
            HostedTurnRequest::new(format!("mock_stream_release_marker {}", marker.display()))
                .with_generation_handlers(move |_, _| {
                    HostedGenerationHandlers::default()
                        .with_provider_response_ingress(ingress.clone())
                }),
            io::sink(),
        )
        .unwrap();
    assert!(!batches.recv_timeout(SURFACE_TEST_TIMEOUT).unwrap());
    std::fs::write(&marker, "").unwrap();
    assert!(batches.recv_timeout(SURFACE_TEST_TIMEOUT).unwrap());
    assert!(matches!(
        operation.interrupt().unwrap(),
        InterruptOperationResult::Requested { .. }
    ));
    if cancel_twice {
        assert!(matches!(
            operation.interrupt().unwrap(),
            InterruptOperationResult::AlreadyRequested { .. }
        ));
    }
    resume.send(()).unwrap();
    let terminal = operation.wait_timeout(SURFACE_TEST_TIMEOUT).unwrap();
    assert_eq!(
        terminal.outcome(),
        &OperationOutcome::Completed(RunStatus::Cancelled)
    );
    let transcript = SessionStore::new()
        .load_session(thread.thread_id())
        .unwrap();
    let replies: Vec<_> = transcript
        .messages
        .iter()
        .filter_map(|message| match message {
            Message::Assistant {
                content, cut_short, ..
            } => Some((content.as_deref(), *cut_short)),
            _ => None,
        })
        .collect();
    assert_eq!(
        replies,
        [(
            Some("Mock release-marker stream started."),
            Some(deepanvil_core::conversation::CutShort::Interrupted)
        )]
    );
    assert_eq!(
        transcript
            .semantic_events
            .iter()
            .filter(|event| event.payload.get("cut_short").is_some())
            .count(),
        1
    );
    host.shutdown().unwrap();
}

#[test]
fn a_background_reply_at_the_output_limit_is_kept() {
    assert_kept_reply(
        KeptReplyFixture::BackgroundAtLimit,
        0,
        Some(("First point", Some("Thinking"), "output_limit")),
    );
}

#[test]
fn kept_reply_records_are_readable_by_the_v0_5_23_schema() {
    assert_kept_reply_with_transcript(
        KeptReplyFixture::Mock("mock_stream_delay_ms 30000"),
        1,
        Some(("Mock slow stream started.", None, "interrupted")),
        |path| assert_v0_5_23_can_read_kept_reply(path, "Mock slow stream started.", None),
    );
    assert_kept_reply_with_transcript(
        KeptReplyFixture::DeepSeek {
            partial_tool: true,
            length: true,
        },
        0,
        Some(("First point", Some("Thinking"), "output_limit")),
        |path| assert_v0_5_23_can_read_kept_reply(path, "First point", Some("Thinking")),
    );
}

fn assert_v0_5_23_can_read_kept_reply(
    path: &std::path::Path,
    expected_text: &str,
    expected_reasoning: Option<&str>,
) {
    use serde::{Deserialize, Serialize};
    use surface::Sha256Digest;

    // v0.5.23 (11d90cee) wire and canonical digest schemas for the
    // foreground completion records exercised by these fixtures.
    #[derive(Deserialize, Serialize)]
    struct PreviousSurfaceCompletedModelResponse {
        response_id: surface::UuidV7,
        turn_id: surface::SurfaceTurnId,
        message_item: Option<surface::SurfaceAssistantMessageItem>,
        reasoning_item: Option<surface::SurfaceAssistantReasoningItem>,
        plan_item: Option<surface::SurfaceAssistantPlanItem>,
        tool_calls: Vec<surface::SurfaceRawToolCall>,
    }

    #[derive(Deserialize, Serialize)]
    enum PreviousAssistantPatch {
        StreamOpened {
            stream: surface::SurfaceAssistantStream,
        },
        Delta {
            stream_id: surface::SurfaceStreamId,
            offset: surface::ByteOffset,
            text: surface::DisplayText,
        },
        ResponseCompleted {
            response: PreviousSurfaceCompletedModelResponse,
        },
        StreamDiscarded {
            stream_id: surface::SurfaceStreamId,
            reason: surface::AssistantDiscardReason,
        },
    }

    #[derive(Deserialize)]
    struct PreviousCompletedModelResponse {
        identity: deepanvil_core::thread_item_projection::ModelResponseIdentity,
        assistant_content: Option<String>,
        assistant_reasoning: Option<String>,
        tool_calls: Vec<deepanvil_core::conversation::RawToolCall>,
    }

    #[derive(Deserialize, Serialize)]
    enum PreviousSurfaceEvent {
        Assistant(PreviousAssistantPatch),
        Context(surface::SurfaceContextSnapshot),
    }

    #[derive(Deserialize, Serialize)]
    enum PreviousScope {
        Generation {
            fence: surface::SurfaceOperationFence,
        },
    }

    #[derive(Deserialize)]
    struct PreviousEnvelope {
        scope: PreviousScope,
        event: PreviousSurfaceEvent,
    }

    #[derive(Deserialize)]
    struct PreviousBatch {
        version: u8,
        commit_class: surface::CommitClass,
        event_count: u32,
        batch_digest: Sha256Digest,
        events: Vec<PreviousEnvelope>,
    }

    #[derive(Serialize)]
    struct PreviousCanonicalEventDigest<'a> {
        version: u8,
        scope: &'a PreviousScope,
        event: &'a PreviousSurfaceEvent,
    }

    #[derive(Serialize)]
    struct PreviousCanonicalBatchDigest<'a> {
        version: u8,
        event_digests: &'a [Sha256Digest],
        event_count: u32,
        commit_class: &'a surface::CommitClass,
    }

    #[derive(Deserialize)]
    #[serde(tag = "type")]
    enum PreviousSemanticEvent {
        #[serde(rename = "model.response.completed")]
        ModelResponseCompleted {
            payload: PreviousCompletedModelResponse,
        },
    }

    #[derive(Deserialize)]
    #[serde(tag = "type")]
    enum PreviousRecord {
        #[serde(rename = "event.semantic")]
        SemanticEvent { event: PreviousSemanticEvent },
        #[serde(rename = "runtime.surface_commit.prepared")]
        SurfaceCommitPrepared {
            event_count: u32,
            batch_digest: Vec<u8>,
            batch: PreviousBatch,
        },
    }

    let mut previous_completion = None;
    let mut previous_response = None;
    for line in std::fs::read_to_string(path).unwrap().lines() {
        let record: serde_json::Value = serde_json::from_str(line).unwrap();
        let is_completion_batch = record["batch"]["events"].as_array().is_some_and(|events| {
            events.iter().any(|envelope| {
                let assistant = &envelope["event"]["Assistant"];
                envelope.get("cut_short").is_some()
                    || assistant.get("ResponseCompleted").is_some()
                    || assistant.get("ResponseKept").is_some()
            })
        });
        if record["event"]["type"] != "model.response.completed" && !is_completion_batch {
            continue;
        }

        match serde_json::from_str::<PreviousRecord>(line)
            .expect("v0.5.23 must decode the persisted completion record")
        {
            PreviousRecord::SemanticEvent {
                event: PreviousSemanticEvent::ModelResponseCompleted { payload },
            } => {
                assert!(record["event"]["payload"]["cut_short"].is_string());
                assert_eq!(payload.assistant_content.as_deref(), Some(expected_text));
                assert_eq!(payload.assistant_reasoning.as_deref(), expected_reasoning);
                assert!(payload.tool_calls.is_empty());
                assert!(previous_completion.replace(payload.identity).is_none());
            }
            PreviousRecord::SurfaceCommitPrepared {
                event_count,
                batch_digest,
                batch,
            } => {
                assert_eq!(batch.version, 1);
                assert_eq!(batch.events.len(), event_count as usize);
                assert_eq!(batch.event_count, event_count);
                assert_eq!(batch.batch_digest.as_bytes().as_slice(), batch_digest);

                let event_digests: Vec<_> = batch
                    .events
                    .iter()
                    .map(|envelope| {
                        let canonical = PreviousCanonicalEventDigest {
                            version: 1,
                            scope: &envelope.scope,
                            event: &envelope.event,
                        };
                        Sha256Digest::digest(serde_json::to_vec(&canonical).unwrap())
                    })
                    .collect();
                let canonical = PreviousCanonicalBatchDigest {
                    version: 1,
                    event_digests: &event_digests,
                    event_count,
                    commit_class: &batch.commit_class,
                };
                assert_eq!(
                    Sha256Digest::digest(serde_json::to_vec(&canonical).unwrap()),
                    batch.batch_digest,
                    "v0.5.23 must reproduce the persisted completion batch digest"
                );
                let mut responses =
                    batch
                        .events
                        .into_iter()
                        .filter_map(|envelope| match envelope.event {
                            PreviousSurfaceEvent::Assistant(
                                PreviousAssistantPatch::ResponseCompleted { response },
                            ) => Some(response),
                            _ => None,
                        });
                let response = responses.next().expect("v0.5.23 surface completion");
                assert!(responses.next().is_none());
                assert!(previous_response.replace(response).is_none());
            }
        }
    }
    let identity = previous_completion.expect("v0.5.23 semantic completion");
    let response = previous_response.expect("v0.5.23 surface completion");
    let item = response
        .message_item
        .expect("v0.5.23 assistant message item");
    assert_eq!(item.text.as_str(), expected_text);
    assert_eq!(
        response
            .reasoning_item
            .as_ref()
            .map(|item| item.content.as_str()),
        expected_reasoning,
    );
    assert!(response.tool_calls.is_empty());
    assert_eq!(
        serde_json::to_value(item.id).unwrap(),
        serde_json::to_value(identity.item_ids.conversation_item_id).unwrap(),
    );
}

#[test]
fn an_empty_plan_at_the_output_limit_fails_as_before() {
    assert_kept_reply(KeptReplyFixture::EmptyPlanAtLimit, 0, None);
}

#[test]
fn a_cancelled_reply_keeps_only_the_text_published_before_a_pending_plan() {
    assert_kept_reply(
        KeptReplyFixture::PendingPlanOnCancel,
        1,
        Some(("First point.", Some("Thinking"), "interrupted")),
    );
}

enum KeptReplyFixture {
    Mock(&'static str),
    DeepSeek { partial_tool: bool, length: bool },
    BackgroundAtLimit,
    BackgroundCancelled,
    ForegroundedBackgroundCancelled,
    EmptyPlanAtLimit,
    PendingPlanOnCancel,
}

fn assert_kept_reply(
    fixture: KeptReplyFixture,
    cancels: usize,
    kept: Option<(&str, Option<&str>, &str)>,
) {
    assert_kept_reply_with_transcript(fixture, cancels, kept, |_| {});
}

fn assert_kept_reply_with_transcript(
    fixture: KeptReplyFixture,
    cancels: usize,
    kept: Option<(&str, Option<&str>, &str)>,
    check_transcript: impl FnOnce(&std::path::Path),
) {
    use std::io::{Read, Write};
    use std::net::TcpListener;

    let cwd = tempfile::tempdir().unwrap();
    let mut config = surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record);
    let (release, hold) = mpsc::channel();
    let foreground = matches!(fixture, KeptReplyFixture::ForegroundedBackgroundCancelled);
    let background = matches!(
        fixture,
        KeptReplyFixture::BackgroundAtLimit | KeptReplyFixture::BackgroundCancelled
    ) || foreground;
    let (prompt, server) = match fixture {
        KeptReplyFixture::Mock(prompt) => (prompt, None),
        KeptReplyFixture::DeepSeek { .. }
        | KeptReplyFixture::BackgroundAtLimit
        | KeptReplyFixture::BackgroundCancelled
        | KeptReplyFixture::ForegroundedBackgroundCancelled
        | KeptReplyFixture::EmptyPlanAtLimit
        | KeptReplyFixture::PendingPlanOnCancel => {
            let (partial_tool, length) = match fixture {
                KeptReplyFixture::DeepSeek {
                    partial_tool,
                    length,
                } => (partial_tool, length),
                KeptReplyFixture::BackgroundAtLimit => (true, true),
                KeptReplyFixture::EmptyPlanAtLimit => (false, true),
                _ => (true, false),
            };
            let text = match fixture {
                KeptReplyFixture::EmptyPlanAtLimit => "<proposed_plan></proposed_plan>",
                KeptReplyFixture::PendingPlanOnCancel => "First point.<proposed_plan>pending",
                _ if length => "First point",
                _ => "First point.",
            };
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            config.provider = ProviderKind::DeepSeek;
            config.api_key = Some("test-only".into());
            config.base_url = Some(format!("http://{}", listener.local_addr().unwrap()));
            let server = std::thread::spawn(move || {
                let (mut stream, _) = listener.accept().unwrap();
                stream.set_read_timeout(Some(SURFACE_TEST_TIMEOUT)).unwrap();
                let mut request = Vec::new();
                let mut chunk = [0u8; 4096];
                loop {
                    let read = stream.read(&mut chunk).unwrap();
                    assert!(read > 0);
                    request.extend_from_slice(&chunk[..read]);
                    if let Some(end) = request.windows(4).position(|part| part == b"\r\n\r\n") {
                        let headers = String::from_utf8_lossy(&request[..end]);
                        let length = headers
                            .lines()
                            .find_map(|line| {
                                let (key, value) = line.split_once(':')?;
                                key.eq_ignore_ascii_case("content-length")
                                    .then(|| value.trim().parse::<usize>().unwrap())
                            })
                            .unwrap();
                        if request.len() >= end + 4 + length {
                            break;
                        }
                    }
                }
                let mut body = String::from(
                    "data: {\"choices\":[{\"delta\":{\"reasoning_content\":\"Thinking\"},\"finish_reason\":null}]}\n\n",
                );
                if partial_tool {
                    body.push_str("data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"call_1\",\"function\":{\"name\":\"task_list\",\"arguments\":\"{\"}}]},\"finish_reason\":null}]}\n\n");
                }
                body.push_str(&format!(
                    "data: {}\n\n",
                    serde_json::json!({
                        "choices": [{ "delta": { "content": text }, "finish_reason": null }]
                    })
                ));
                if length && !background {
                    body.push_str("data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"length\"}]}\n\ndata: [DONE]\n\n");
                }
                write!(stream, "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n{body}").unwrap();
                if !length || background {
                    let _ = hold.recv_timeout(SURFACE_TEST_TIMEOUT);
                }
                if foreground {
                    stream.write_all(b"data: {\"choices\":[{\"delta\":{\"content\":\" Second point.\"},\"finish_reason\":null}]}\n\n").unwrap();
                    let _ = hold.recv_timeout(SURFACE_TEST_TIMEOUT);
                }
                if background && length {
                    stream.write_all(b"data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"length\"}]}\n\ndata: [DONE]\n\n").unwrap();
                }
            });
            ("Explain in detail", Some(server))
        }
    };
    let host = RuntimeHost::start().unwrap();
    let thread = host.start_thread(config, "cut short reply").unwrap();
    let surface = thread.surface();
    let attachment = if foreground {
        fresh_surface_attachment_with_capabilities(
            &surface,
            BTreeSet::from([
                surface::SurfaceCapability::ReadSnapshot,
                surface::SurfaceCapability::SubmitOperation,
                surface::SurfaceCapability::ControlBoundOperation,
                surface::SurfaceCapability::ManageTask,
            ]),
        )
    } else {
        fresh_surface_attachment(&surface)
    };
    let (operation_id, fence) = admit_surface_turn(&surface, &attachment, prompt);
    let snapshot = || {
        fresh_surface_attachment_with_capabilities(
            &surface,
            BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
        )
        .baseline
        .snapshot
    };
    if cancels > 0 || background {
        let deadline = Instant::now() + SURFACE_TEST_TIMEOUT;
        let channel = if kept.is_some() {
            surface::AssistantChannel::Message
        } else {
            surface::AssistantChannel::Reasoning
        };
        while !snapshot().assistant_streams.iter().any(|stream| {
            stream.fence == fence
                && stream.channel == channel
                && !stream.text.as_str().is_empty()
        }) {
            assert!(Instant::now() < deadline, "provider stream never arrived");
            std::thread::sleep(Duration::from_millis(10));
        }
        if background {
            committed_surface_value(
                attachment
                    .client
                    .transfer_background(
                        surface_request_id(),
                        surface::BackgroundTarget::ActiveGeneration {
                            fence: fence.clone(),
                        },
                    )
                    .unwrap(),
            );
            if cancels == 0 {
                release.send(()).unwrap();
            }
        }
        if foreground {
            let task = snapshot()
                .tasks
                .iter()
                .find(|task| task.parent_operation.as_ref() == Some(&operation_id))
                .cloned()
                .expect("transferred task");
            committed_surface_value(
                attachment
                    .client
                    .task_control(
                        surface_request_id(),
                        surface::TaskControlAction::Foreground {
                            fence: surface::SurfaceTaskFence {
                                task_id: task.task_id,
                                task_revision: task.revision,
                                background_owner: task.background_fence,
                            },
                        },
                    )
                    .unwrap(),
            );
            release.send(()).unwrap();
            while !snapshot().assistant_streams.iter().any(|stream| {
                stream.fence == fence && stream.text.as_str() == "First point. Second point."
            }) {
                assert!(
                    Instant::now() < deadline,
                    "foregrounded delta never arrived"
                );
                std::thread::sleep(Duration::from_millis(10));
            }
        }
        for n in 0..cancels {
            if foreground {
                let task = snapshot()
                    .tasks
                    .iter()
                    .find(|task| task.parent_operation.as_ref() == Some(&operation_id))
                    .cloned()
                    .expect("foregrounded task");
                committed_surface_value(
                    attachment
                        .client
                        .task_control(
                            surface_request_id(),
                            surface::TaskControlAction::Stop {
                                fence: surface::SurfaceTaskFence {
                                    task_id: task.task_id,
                                    task_revision: task.revision,
                                    background_owner: task.background_fence,
                                },
                            },
                        )
                        .unwrap(),
                );
                continue;
            }
            let result = attachment
                .client
                .cancel_operation(surface_request_id(), operation_id.clone());
            if n == 0 {
                assert!(matches!(
                    committed_surface_value(result.unwrap()),
                    surface::CancelOperationOutput::Accepted { .. }
                ));
            }
        }
    }
    let surface::WaitOperationTerminalResult::Terminal { value } = attachment
        .client
        .wait_operation_terminal(surface_request_id(), operation_id)
        .unwrap()
    else {
        panic!("turn reached no terminal");
    };
    let _ = release.send(());
    if let Some(server) = server {
        server.join().unwrap();
    }
    if cancels > 0 {
        assert!(matches!(
            value.terminal,
            surface::OperationTerminal::Cancelled {
                reason: surface::CancelReason::User
            }
        ));
    } else {
        let surface::OperationTerminal::Failed { class, message } = value.terminal else {
            panic!("unexpected terminal: {:?}", value.terminal);
        };
        assert_eq!(class, surface::FailureClass::Provider);
        assert!(message.as_str().contains("Response truncated: model hit max_tokens limit (finish_reason=length)"), "{message:?}");
    }
    let snapshot = snapshot();
    assert!(snapshot.tools.is_empty());
    // A background terminal can arrive before the idle actor journals the reply.
    thread.snapshot().expect("the idle actor has settled history");
    let transcript = SessionStore::new()
        .load_session(thread.thread_id())
        .unwrap();
    let assistant: Vec<_> = transcript
        .messages
        .iter()
        .filter(|message| matches!(message, Message::Assistant { .. }))
        .collect();
    if let Some((text, reasoning, reason)) = kept {
        assert_eq!(assistant.len(), 1);
        let Message::Assistant {
            content,
            reasoning_content,
            tool_calls,
            ..
        } = assistant[0]
        else {
            unreachable!()
        };
        assert_eq!(content.as_deref(), Some(text));
        assert_eq!(reasoning_content.as_deref(), reasoning);
        assert!(tool_calls.is_empty());
        let event = transcript
            .semantic_events
            .iter()
            .find(|event| event.payload["assistant_content"] == text)
            .expect("durable assistant response");
        assert_eq!(event.payload["cut_short"], reason);
    } else {
        assert!(assistant.is_empty());
        assert!(
            snapshot
                .assistant_streams
                .iter()
                .filter(|stream| stream.fence == fence)
                .all(|stream| stream.state == surface::SurfaceAssistantStreamState::Discarded)
        );
    }
    let thread_id = thread.thread_id().to_string();
    thread.shutdown().unwrap();
    host.shutdown().unwrap();
    check_transcript(&transcript.path);

    if let Some((expected_text, _, expected_reason)) = kept {
        let resumed_host = RuntimeHost::start().unwrap();
        let resumed = resumed_host
            .start_thread(
                surface_test_config(cwd.path().to_path_buf(), HistoryMode::Resume(thread_id)),
                "resume cut short reply",
            )
            .unwrap();
        let snapshot = fresh_surface_attachment(&resumed.surface())
            .baseline
            .snapshot;
        let kept_items = snapshot
            .items
            .iter()
            .filter_map(|item| match item {
                surface::SurfaceItem::AssistantMessage {
                    text,
                    cut_short: Some(reason),
                    ..
                } => Some((text.as_str(), *reason)),
                _ => None,
            })
            .collect::<Vec<_>>();
        let reason = serde_json::from_value(serde_json::json!(expected_reason)).unwrap();
        assert_eq!(kept_items, [(expected_text, reason)]);
        resumed_host.shutdown().unwrap();
    }
}

#[test]
fn cancelling_a_turn_ends_its_running_sync_agent_as_cancelled() {
    // Cancelled mid-answer, as an Esc while the agent thinks is.
    cancel_a_turn_running_a_sync_agent(|agent| agent.child_thread_id.is_some());
}

#[test]
fn cancelling_a_turn_as_its_sync_agent_starts_ends_the_agent_as_cancelled() {
    cancel_a_turn_running_a_sync_agent(|_| true);
}

fn cancel_a_turn_running_a_sync_agent(ready: impl Fn(&surface::SurfaceSubagent) -> bool) {
    let cwd = tempfile::tempdir().unwrap();
    let mut config = surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record);
    config.approval_mode = ApprovalMode::FullAuto;
    let host = RuntimeHost::start().expect("start cancelled agent host");
    let thread = host
        .start_thread(config, "cancelled sync agent")
        .expect("start cancelled agent thread");
    let surface = thread.surface();
    let attachment = fresh_surface_attachment(&surface);
    let (operation_id, _) = admit_surface_turn(
        &surface,
        &attachment,
        "subagent sync mock_stream_delay_ms 10000",
    );
    let snapshot = || {
        fresh_surface_attachment_with_capabilities(
            &surface,
            BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
        )
        .baseline
        .snapshot
    };
    let deadline = Instant::now() + SURFACE_TEST_TIMEOUT;
    while !snapshot()
        .subagents
        .iter()
        .any(|agent| agent.status == surface::SurfaceSubagentStatus::Running && ready(agent))
    {
        assert!(Instant::now() < deadline, "the agent never started");
        std::thread::sleep(Duration::from_millis(20));
    }

    assert!(matches!(
        committed_surface_value(
            attachment
                .client
                .cancel_operation(surface_request_id(), operation_id.clone())
                .expect("cancel the turn"),
        ),
        surface::CancelOperationOutput::Accepted { .. }
    ));
    let surface::WaitOperationTerminalResult::Terminal { value } = attachment
        .client
        .wait_operation_terminal(surface_request_id(), operation_id)
        .expect("wait for the cancelled turn")
    else {
        panic!("the cancelled turn reached no terminal");
    };

    assert!(
        matches!(
            value.terminal,
            surface::OperationTerminal::Cancelled {
                reason: surface::CancelReason::User,
            }
        ),
        "{:?}",
        value.terminal
    );
    let snapshot = snapshot();
    assert!(
        snapshot
            .subagents
            .iter()
            .all(|agent| agent.status == surface::SurfaceSubagentStatus::Cancelled),
        "{:?}",
        snapshot.subagents
    );
    assert!(
        snapshot
            .tasks
            .iter()
            .filter(|task| task.task_type == surface::SurfaceTaskType::Subagent)
            .all(|task| task.status == surface::SurfaceTaskStatus::Cancelled),
        "{:?}",
        snapshot
            .tasks
            .iter()
            .map(|task| task.status)
            .collect::<Vec<_>>()
    );
    host.shutdown().expect("shutdown cancelled agent host");
}

#[test]
fn a_finished_agents_session_is_read_without_taking_its_thread() {
    let cwd = tempfile::tempdir().unwrap();
    let mut config = surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record);
    config.approval_mode = ApprovalMode::FullAuto;
    let host = RuntimeHost::start().unwrap();
    host.handle().keep_subagents_in_process();
    let parent = host.start_thread(config, "parent").unwrap();
    let surface = parent.surface();
    let attachment = fresh_surface_attachment(&surface);
    run_surface_turn_to_success(&surface, &attachment, "subagent sync mock_usage");
    let marker = cwd.path().join("release-main");
    let (operation, _) = admit_surface_turn(
        &surface,
        &attachment,
        &format!("mock_stream_release_marker {}", marker.display()),
    );
    let snapshot = fresh_surface_attachment_with_capabilities(
        &surface,
        BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
    )
    .baseline
    .snapshot;
    let child = &snapshot.subagents[0];
    let id =
        uuid::Uuid::from_bytes(*child.child_thread_id.as_ref().unwrap().as_bytes()).to_string();
    assert_eq!(
        snapshot.foreground_operation.as_ref().unwrap().operation_id,
        operation
    );
    let transcript = surface::RuntimeSurfaceHostHandle::load_saved_session(&id).unwrap();
    assert_eq!(transcript.meta.session_id, id);
    assert_eq!(
        transcript.meta.parent_id.as_deref(),
        Some(parent.thread_id())
    );
    assert!(transcript.messages.iter().any(|message| matches!(message, deepanvil_core::conversation::Message::Assistant {content:Some(text),..} if text.contains("usage accounting"))));
    std::fs::write(marker, "done").unwrap();
    assert!(
        matches!(attachment.client.wait_operation_terminal(surface_request_id(), operation).unwrap(), surface::WaitOperationTerminalResult::Terminal {value} if matches!(value.terminal, surface::OperationTerminal::Succeeded {..}))
    );
    run_surface_turn_to_success(&surface, &attachment, "mock_usage");
    host.shutdown().unwrap();
}

#[test]
fn a_finished_sync_agents_transcript_is_read_from_its_child_session() {
    let cwd = tempfile::tempdir().unwrap();
    let mut config = surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record);
    config.approval_mode = ApprovalMode::FullAuto;
    let host = RuntimeHost::start().expect("start finished agent host");
    let thread = host
        .start_thread(config, "finished agent transcript")
        .expect("start finished agent thread");
    let surface = thread.surface();
    let attachment = fresh_surface_attachment(&surface);
    run_surface_turn_to_success(&surface, &attachment, "subagent sync mock_usage");

    let deadline = Instant::now() + SURFACE_TEST_TIMEOUT;
    let agent = loop {
        let snapshot = fresh_surface_attachment_with_capabilities(
            &surface,
            BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
        )
        .baseline
        .snapshot;
        if let Some(agent) = snapshot.tasks.iter().find(|task| {
            task.task_type == surface::SurfaceTaskType::Subagent
                && task.status == surface::SurfaceTaskStatus::Completed
        }) {
            break agent.clone();
        }
        assert!(Instant::now() < deadline, "the agent never finished");
        std::thread::sleep(Duration::from_millis(20));
    };
    let transcript = attachment
        .client
        .read_task_transcript(surface_request_id(), agent.task_id.clone(), agent.revision)
        .expect("read the agent's transcript");
    match transcript {
        // A sync agent keeps no continuation: its child thread's recorded
        // conversation is the transcript.
        surface::SurfaceReadResult::Found { value, .. } => {
            assert!(value.complete);
            // It opens with the task, as the parent delegated it, not the
            // role context the runtime pins ahead of it.
            assert!(matches!(
                value.items.iter().find(|item| matches!(
                    item,
                    surface::TaskTranscriptItem::User { .. }
                )),
                Some(surface::TaskTranscriptItem::User { content })
                    if content.as_str() == "mock_usage"
            ));
            assert!(
                value
                    .items
                    .iter()
                    .any(|item| matches!(item, surface::TaskTranscriptItem::Assistant { .. }))
            );
        }
        surface::SurfaceReadResult::NotFound { error, .. }
        | surface::SurfaceReadResult::Invalid { error, .. }
        | surface::SurfaceReadResult::Stale { error, .. }
        | surface::SurfaceReadResult::Unavailable { error, .. } => {
            panic!("transcript read failed: {}", error.message.as_str())
        }
    }
    host.shutdown().expect("shutdown finished agent host");
}

#[test]
fn a_backgrounded_turn_that_reuses_an_earlier_tool_call_id_suspends_and_resumes() {
    let cwd = tempfile::tempdir().unwrap();
    let host = RuntimeHost::start().expect("start reused tool id host");
    let thread = host
        .start_thread(
            surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record),
            "reused tool call id",
        )
        .expect("start reused tool id thread");
    let surface = thread.surface();
    let attachment = fresh_surface_attachment(&surface);

    // The mock names every tool call "mock-tool-1": the first turn
    // commits that id to the surface.
    run_surface_turn_to_success(&surface, &attachment, "task_list");

    // The second reuses it, and is moved to the background mid-request.
    let (second, generation) = admit_surface_turn(
        &surface,
        &attachment,
        "mock_stream_tool_delay_ms 500 task_list",
    );
    let _ = committed_surface_value(
        attachment
            .client
            .transfer_background(
                surface_request_id(),
                surface::BackgroundTarget::ActiveGeneration { fence: generation },
            )
            .expect("transfer second turn"),
    );
    let deadline = Instant::now() + SURFACE_TEST_TIMEOUT;
    let interaction = loop {
        let snapshot = fresh_surface_attachment_with_capabilities(
            &surface,
            BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
        )
        .baseline
        .snapshot;
        let parked = snapshot.interactions.iter().find(|interaction| {
            interaction.fence.operation_id == second
                && interaction.kind == surface::SurfaceInteractionKind::BackgroundApproval
        });
        if let Some(parked) = parked {
            break parked.clone();
        }
        assert!(
            Instant::now() < deadline,
            "the backgrounded turn never parked: its completion could not be committed"
        );
        std::thread::yield_now();
    };
    let surface::SurfaceInteractionRequest::BackgroundApproval { tool, .. } =
        &interaction.request
    else {
        panic!("parked on something other than a background approval");
    };
    assert!(
        tool.tool_call_id.as_str().starts_with("mock-tool-1@"),
        "the reused id is renamed: {}",
        tool.tool_call_id.as_str()
    );

    detach_surface_attachment(&surface, &attachment);
    let responder = fresh_background_approval_attachment(&surface);
    foreground_background_approval_task(&responder, &interaction.interaction_id);
    let _ = committed_surface_value(
        responder
            .client
            .respond_interaction_by_id(
                surface_request_id(),
                interaction.interaction_id.clone(),
                surface::SurfaceClientInteractionAnswer::BackgroundApproval {
                    decision: surface::SurfaceAllowDeny::Allow,
                    confirmed_mcp_definition_digest: None,
                },
            )
            .expect("approve the parked tool call"),
    );
    assert!(matches!(
        responder
            .client
            .wait_operation_terminal(surface_request_id(), second)
            .expect("wait resumed turn"),
        surface::WaitOperationTerminalResult::Terminal { value }
            if matches!(value.terminal, surface::OperationTerminal::Succeeded { .. })
    ));
    host.shutdown().expect("shutdown reused tool id host");
}

#[test]
fn denied_background_approval_retries_exact_terminal_batch() {
    let _test_env = crate::history::lock_test_env();
    let cwd = tempfile::tempdir().unwrap();
    let host = RuntimeHost::start().expect("start denied approval retry host");
    let thread = host
        .start_thread(
            surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record),
            "retry denied background approval",
        )
        .expect("start denied approval retry thread");
    let transcript_path = SessionStore::new()
        .load_session(thread.thread_id())
        .expect("load denied approval retry transcript")
        .path;
    let surface = thread.surface();
    let attachment = fresh_surface_attachment(&surface);
    let reserved = committed_surface_value(
        attachment
            .client
            .reserve_operation(
                surface_request_id(),
                surface_user_turn_intent(
                    &attachment.baseline.snapshot,
                    "mock_stream_tool_delay_ms 250 task_list",
                ),
            )
            .expect("reserve denied approval operation"),
    );
    let admitted = committed_surface_value(
        attachment
            .client
            .admit_reserved(
                surface_request_id(),
                reserved.operation_id.clone(),
                reserved.lease.lease_id,
            )
            .expect("admit denied approval operation"),
    );
    let surface::AdmissionOutput::Admitted {
        first_generation, ..
    } = admitted
    else {
        panic!("denied approval operation was queued");
    };
    let _ = committed_surface_value(
        attachment
            .client
            .transfer_background(
                surface_request_id(),
                surface::BackgroundTarget::ActiveGeneration {
                    fence: first_generation,
                },
            )
            .expect("transfer denied approval operation"),
    );
    let deadline = Instant::now() + SURFACE_TEST_TIMEOUT;
    let (interaction_id, task_id) = loop {
        let snapshot = fresh_surface_attachment_with_capabilities(
            &surface,
            BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
        )
        .baseline
        .snapshot;
        if let Some(interaction) = snapshot.interactions.iter().find(|interaction| {
            interaction.fence.operation_id == reserved.operation_id
                && interaction.kind == surface::SurfaceInteractionKind::BackgroundApproval
                && matches!(
                    interaction.lifecycle,
                    surface::SurfaceInteractionLifecycle::Requested
                )
        }) {
            let task = snapshot
                .tasks
                .iter()
                .find(|task| {
                    task.parent_operation.as_ref() == Some(&reserved.operation_id)
                        && task.status == surface::SurfaceTaskStatus::ApprovalRequired
                })
                .expect("denied approval task is projected");
            break (interaction.interaction_id.clone(), task.task_id.clone());
        }
        assert!(
            Instant::now() < deadline,
            "denied background approval did not become durable"
        );
        std::thread::yield_now();
    };
    surface::JsonlSurfaceCommitLedger::inject_terminal_append_failure_once(transcript_path);
    detach_surface_attachment(&surface, &attachment);
    let responder = fresh_background_approval_attachment(&surface);
    foreground_background_approval_task(&responder, &interaction_id);
    let response = committed_surface_value(
        responder
            .client
            .respond_interaction_by_id(
                surface_request_id(),
                interaction_id,
                surface::SurfaceClientInteractionAnswer::BackgroundApproval {
                    decision: surface::SurfaceAllowDeny::Deny,
                    confirmed_mcp_definition_digest: None,
                },
            )
            .expect("commit denied background interaction"),
    );
    assert!(matches!(
        response.disposition,
        surface::RespondInteractionDisposition::Resolved { .. }
    ));
    let terminal = responder
        .client
        .wait_operation_terminal(surface_request_id(), reserved.operation_id.clone())
        .expect("wait checkpoint-retried denial terminal");
    assert!(matches!(
        terminal,
        surface::WaitOperationTerminalResult::Terminal { value }
            if matches!(
                value.terminal,
                surface::OperationTerminal::Cancelled {
                    reason: surface::CancelReason::User,
                }
            )
    ));
    let snapshot = fresh_surface_attachment_with_capabilities(
        &surface,
        BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
    )
    .baseline
    .snapshot;
    let task = snapshot
        .tasks
        .iter()
        .find(|task| task.task_id == task_id)
        .expect("denied approval task remains projected");
    assert_eq!(task.status, surface::SurfaceTaskStatus::Cancelled);
    host.shutdown()
        .expect("shutdown denied approval retry host");
}

#[test]
fn older_incomplete_background_completion_cannot_orphan_a_new_transfer() {
    let cwd = tempfile::tempdir().unwrap();
    let host = RuntimeHost::start().expect("start transfer ordering host");
    let thread = host
        .start_thread(
            surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record),
            "serialize provider completion before transfer",
        )
        .expect("start transfer ordering thread");
    let transcript_path = SessionStore::new()
        .load_session(thread.thread_id())
        .expect("load transfer ordering transcript")
        .path;
    let surface = thread.surface();
    let attachment = fresh_surface_attachment(&surface);

    let first = committed_surface_value(
        attachment
            .client
            .reserve_operation(
                surface_request_id(),
                surface_user_turn_intent(
                    &attachment.baseline.snapshot,
                    "mock_stream_tool_delay_ms 800 task_list",
                ),
            )
            .expect("reserve first provider operation"),
    );
    let first_admission = committed_surface_value(
        attachment
            .client
            .admit_reserved(
                surface_request_id(),
                first.operation_id.clone(),
                first.lease.lease_id,
            )
            .expect("admit first provider operation"),
    );
    let surface::AdmissionOutput::Admitted {
        first_generation, ..
    } = first_admission
    else {
        panic!("first provider operation was queued");
    };
    let _ = committed_surface_value(
        attachment
            .client
            .transfer_background(
                surface_request_id(),
                surface::BackgroundTarget::ActiveGeneration {
                    fence: first_generation,
                },
            )
            .expect("transfer first provider operation"),
    );
    surface::JsonlSurfaceCommitLedger::inject_provider_completion_checkpoint_failures(
        transcript_path,
        5,
    );

    let baseline = fresh_surface_attachment_with_capabilities(
        &surface,
        BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
    )
    .baseline
    .snapshot;
    let second = committed_surface_value(
        attachment
            .client
            .reserve_operation(
                surface_request_id(),
                surface_user_turn_intent(
                    &baseline,
                    "mock_stream_delay_ms 2000 test_surface_suspension_delay_ms=1000",
                ),
            )
            .expect("reserve second provider operation"),
    );
    let second_admission = committed_surface_value(
        attachment
            .client
            .admit_reserved(
                surface_request_id(),
                second.operation_id.clone(),
                second.lease.lease_id,
            )
            .expect("admit second provider operation"),
    );
    let surface::AdmissionOutput::Admitted {
        first_generation, ..
    } = second_admission
    else {
        panic!("second provider operation was queued");
    };
    let second_transfer = committed_surface_value(
        attachment
            .client
            .transfer_background(
                surface_request_id(),
                surface::BackgroundTarget::ActiveGeneration {
                    fence: first_generation,
                },
            )
            .expect("older exact retry must retain the second transfer owner"),
    );
    assert!(matches!(
        second_transfer,
        surface::TransferBackgroundOutput::HandedOff { background_fence, .. }
            if background_fence.operation_fence.operation_id == second.operation_id
    ));

    let deadline = Instant::now() + SURFACE_TEST_TIMEOUT;
    let first_interaction = loop {
        let snapshot = fresh_surface_attachment_with_capabilities(
            &surface,
            BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
        )
        .baseline
        .snapshot;
        if let Some(interaction) = snapshot.interactions.iter().find(|interaction| {
            interaction.fence.operation_id == first.operation_id
                && interaction.kind == surface::SurfaceInteractionKind::BackgroundApproval
                && matches!(
                    interaction.lifecycle,
                    surface::SurfaceInteractionLifecycle::Requested
                )
        }) {
            break interaction.interaction_id.clone();
        }
        assert!(
            Instant::now() < deadline,
            "older incomplete approval did not settle before the newer transfer"
        );
        std::thread::yield_now();
    };
    let responder = fresh_background_approval_attachment(&surface);
    let _ = committed_surface_value(
        responder
            .client
            .respond_interaction_by_id(
                surface_request_id(),
                first_interaction,
                surface::SurfaceClientInteractionAnswer::BackgroundApproval {
                    decision: surface::SurfaceAllowDeny::Deny,
                    confirmed_mcp_definition_digest: None,
                },
            )
            .expect("deny older approval after newer transfer"),
    );
    let first_terminal = responder
        .client
        .wait_operation_terminal(surface_request_id(), first.operation_id)
        .expect("wait first provider terminal");
    assert!(matches!(
        first_terminal,
        surface::WaitOperationTerminalResult::Terminal { value }
            if matches!(
                value.terminal,
                surface::OperationTerminal::Cancelled {
                    reason: surface::CancelReason::User,
                }
            )
    ));
    let second_terminal = attachment
        .client
        .wait_operation_terminal(surface_request_id(), second.operation_id)
        .expect("wait second provider terminal");
    assert!(matches!(
        second_terminal,
        surface::WaitOperationTerminalResult::Terminal { value }
            if matches!(value.terminal, surface::OperationTerminal::Succeeded { .. })
    ));
    host.shutdown().expect("shutdown transfer ordering host");
}

const RELEASE_MARKER_REPLY_PREFIX: &str = "Mock release-marker stream started.";
const RELEASE_MARKER_REPLY_COMPLETE: &str =
    "Mock release-marker stream started.Mock release-marker stream completed.";

#[test]
fn the_background_reply_waits_to_be_saved_until_the_foreground_turn_ends() {
    let cwd = tempfile::tempdir().unwrap();
    let host = RuntimeHost::start().unwrap();
    let thread = host.start_thread(
        surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record),
        "background reply order",
    ).unwrap();
    let handle = thread.surface();
    let attachment = fresh_surface_attachment(&handle);
    let background_release = ReleaseMarker(cwd.path().join("release-background"));
    let foreground_release = ReleaseMarker(cwd.path().join("release-foreground"));
    let background_prompt = format!("mock_stream_release_marker {}", background_release.0.display());
    let foreground_prompt = format!("mock_stream_release_marker {}", foreground_release.0.display());
    let (background, fence) = admit_surface_turn(&handle, &attachment, &background_prompt);
    let _ = committed_surface_value(attachment.client.transfer_background(
        surface_request_id(), surface::BackgroundTarget::ActiveGeneration { fence },
    ).unwrap());
    let (foreground, fence) = admit_surface_turn(&handle, &attachment, &foreground_prompt);
    wait_for_background_cancel_race_prefix(&handle, &fence);
    background_release.release();
    let deadline = Instant::now() + SURFACE_TEST_TIMEOUT;
    loop {
        let attached = fresh_surface_attachment_with_capabilities(
            &handle, BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
        );
        let landed = attached.baseline.snapshot.items.iter().any(|item| matches!(
            item, surface::SurfaceItem::AssistantMessage { text, .. }
            if text.as_str() == RELEASE_MARKER_REPLY_COMPLETE
        ));
        detach_surface_attachment(&handle, &attached);
        if landed {
            break;
        }
        assert!(Instant::now() < deadline, "the surface did not show the background reply");
        std::thread::yield_now();
    }
    let saved = || SessionStore::new().load_session(thread.thread_id()).unwrap().messages;
    assert!(!saved().iter().any(|message| matches!(message, Message::Assistant { .. })));
    foreground_release.release();
    for operation in [foreground, background] {
        assert!(matches!(attachment.client.wait_operation_terminal(surface_request_id(), operation).unwrap(),
            surface::WaitOperationTerminalResult::Terminal { value }
            if matches!(value.terminal, surface::OperationTerminal::Succeeded { .. })
        ));
    }
    thread.snapshot().expect("the idle actor has settled history");
    let saved = saved();
    let foreground = saved.iter().position(|message| message.content_str() == Some(&foreground_prompt)).unwrap();
    let kept = &saved[foreground + 1..];
    assert!(matches!(kept, [Message::Assistant { .. }, Message::System { .. }, Message::Assistant { .. }]));
    assert_eq!(kept[0].content_str(), Some(RELEASE_MARKER_REPLY_COMPLETE));
    assert_eq!(kept[2].content_str(), Some(RELEASE_MARKER_REPLY_COMPLETE));
    let prompt: String = background_prompt.chars().take(80).collect();
    assert_eq!(kept[1].content_str(), Some(format!(
        "[The next message is your reply to an earlier message of the user: \"{prompt}\". That turn ran in the background while the conversation went on.]"
    ).as_str()));
    host.shutdown().unwrap();
}

// Dropping the sender lets the worker report the already durable outcome.
fn hold_provider_completion_notification(
    operation_id: &surface::SurfaceOperationId,
) -> mpsc::Sender<()> {
    let (release, gate) = mpsc::channel();
    held_provider_completion_notifications()
        .lock()
        .unwrap()
        .insert(operation_id.clone(), gate);
    release
}

#[test]
fn accepted_provider_background_cancel_wins_a_ready_completion() {
    let cwd = tempfile::tempdir().unwrap();
    let host = RuntimeHost::start().expect("start provider cancel race host");
    let thread = host
        .start_thread(
            surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record),
            "cancel ready provider completion",
        )
        .expect("start provider cancel race thread");
    let release = ReleaseMarker(cwd.path().join("release-provider"));
    let surface = thread.surface();
    let attachment = fresh_surface_attachment(&surface);
    let reserved = committed_surface_value(
        attachment
            .client
            .reserve_operation(
                surface_request_id(),
                surface_user_turn_intent(
                    &attachment.baseline.snapshot,
                    &format!("mock_stream_release_marker {}", release.0.display()),
                ),
            )
            .expect("reserve provider cancel race operation"),
    );
    let hold_notification = hold_provider_completion_notification(&reserved.operation_id);
    let admitted = committed_surface_value(
        attachment
            .client
            .admit_reserved(
                surface_request_id(),
                reserved.operation_id.clone(),
                reserved.lease.lease_id,
            )
            .expect("admit provider cancel race operation"),
    );
    let surface::AdmissionOutput::Admitted {
        first_generation, ..
    } = admitted
    else {
        panic!("provider cancel race operation was queued");
    };
    wait_for_background_cancel_race_prefix(&surface, &first_generation);
    let _ = committed_surface_value(
        attachment
            .client
            .transfer_background(
                surface_request_id(),
                surface::BackgroundTarget::ActiveGeneration {
                    fence: first_generation,
                },
            )
            .expect("transfer provider cancel race operation"),
    );
    let task_id = fresh_surface_attachment(&surface)
        .baseline
        .snapshot
        .background_operations[0]
        .task_id
        .clone()
        .expect("transferred task");
    release.release();
    let outcome =
        wait_for_durable_provider_task_outcome(&thread, &task_id, TaskStatus::Completed);
    assert_eq!(
        outcome
            .response
            .unwrap()
            .response
            .assistant_content
            .as_deref(),
        Some(RELEASE_MARKER_REPLY_COMPLETE),
    );
    let cancelled = committed_surface_value(
        attachment
            .client
            .cancel_operation(surface_request_id(), reserved.operation_id.clone())
            .expect("cancel ready provider completion"),
    );
    assert!(matches!(
        cancelled,
        surface::CancelOperationOutput::Accepted { .. }
    ));
    drop(hold_notification);
    let terminal = attachment
        .client
        .wait_operation_terminal(surface_request_id(), reserved.operation_id.clone())
        .expect("wait provider cancel race terminal");
    assert!(matches!(
        terminal,
        surface::WaitOperationTerminalResult::Terminal { value }
            if matches!(value.terminal, surface::OperationTerminal::Cancelled { .. })
    ));
    let snapshot = fresh_surface_attachment_with_capabilities(
        &surface,
        BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
    )
    .baseline
    .snapshot;
    let operation = snapshot
        .operation_history
        .iter()
        .find(|operation| operation.operation_id == reserved.operation_id)
        .expect("cancelled provider operation remains in history");
    assert!(
        operation.pending_control.is_none(),
        "terminal provider cancel must consume its control intent"
    );
    let task = snapshot
        .tasks
        .iter()
        .find(|task| task.parent_operation.as_ref() == Some(&reserved.operation_id))
        .expect("cancelled provider task remains projected");
    assert_eq!(task.status, surface::SurfaceTaskStatus::Cancelled);
    assert_background_cancel_race_reply(&snapshot, &thread);
    host.shutdown().expect("shutdown provider cancel race host");
}

fn wait_for_durable_provider_task_outcome(
    thread: &RuntimeThreadHandle,
    task_id: &surface::SurfaceTaskId,
    status: TaskStatus,
) -> DurableTypedProviderOutcome {
    let deadline = Instant::now() + SURFACE_TEST_TIMEOUT;
    loop {
        if let Some(outcome) = thread
            .task_registry()
            .typed_provider_outcome(task_id.as_str())
            && outcome.status == status
        {
            return outcome;
        }
        assert!(
            Instant::now() < deadline,
            "provider outcome did not become durable"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn wait_for_background_cancel_race_prefix(
    surface: &surface::RuntimeSurfaceHandle,
    fence: &surface::SurfaceOperationFence,
) {
    let deadline = Instant::now() + SURFACE_TEST_TIMEOUT;
    loop {
        let snapshot = fresh_surface_attachment_with_capabilities(
            surface,
            BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
        )
        .baseline
        .snapshot;
        if snapshot.assistant_streams.iter().any(|stream| {
            &stream.fence == fence && stream.text.as_str() == RELEASE_MARKER_REPLY_PREFIX
        }) {
            break;
        }
        assert!(Instant::now() < deadline, "provider prefix did not arrive");
        std::thread::sleep(Duration::from_millis(5));
    }
}

fn assert_background_cancel_race_reply(
    snapshot: &surface::SurfaceSnapshot,
    thread: &RuntimeThreadHandle,
) {
    let replies: Vec<_> = snapshot
        .items
        .iter()
        .filter_map(|item| match item {
            surface::SurfaceItem::AssistantMessage {
                text, cut_short, ..
            } => Some((text.as_str(), *cut_short)),
            _ => None,
        })
        .collect();
    let expected = [(
        RELEASE_MARKER_REPLY_PREFIX,
        Some(deepanvil_core::conversation::CutShort::Interrupted),
    )];
    assert_eq!(replies, expected);
    thread.snapshot().expect("the idle actor has settled history");
    let transcript = SessionStore::new()
        .load_session(thread.thread_id())
        .unwrap();
    let replies: Vec<_> = transcript
        .messages
        .iter()
        .filter_map(|message| match message {
            Message::Assistant {
                content: Some(text),
                cut_short,
                ..
            } => Some((text.as_str(), *cut_short)),
            _ => None,
        })
        .collect();
    assert_eq!(replies, expected);
    assert_eq!(
        transcript
            .semantic_events
            .iter()
            .filter(|event| event.payload["cut_short"] == "interrupted")
            .count(),
        1
    );
}

#[test]
fn typed_task_foreground_commits_ownership_before_registry_visibility() {
    let cwd = tempfile::tempdir().unwrap();
    let host = RuntimeHost::start().expect("start typed task foreground host");
    let thread = host
        .start_thread(
            surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record),
            "foreground typed provider task",
        )
        .expect("start typed task foreground thread");
    let release = ReleaseMarker(cwd.path().join("release-provider"));
    let surface = thread.surface();
    let attachment = fresh_surface_attachment_with_capabilities(
        &surface,
        BTreeSet::from([
            surface::SurfaceCapability::ReadSnapshot,
            surface::SurfaceCapability::SubmitOperation,
            surface::SurfaceCapability::ControlBoundOperation,
            surface::SurfaceCapability::ManageTask,
        ]),
    );
    let mut subscription = surface
        .claim_subscription(&attachment.subscription)
        .expect("claim typed task foreground subscription");
    let reserved = committed_surface_value(
        attachment
            .client
            .reserve_operation(
                surface_request_id(),
                surface_user_turn_intent(
                    &attachment.baseline.snapshot,
                    &format!("mock_stream_release_marker {}", release.0.display()),
                ),
            )
            .expect("reserve typed task foreground operation"),
    );
    let hold_notification = hold_provider_completion_notification(&reserved.operation_id);
    let admitted = committed_surface_value(
        attachment
            .client
            .admit_reserved(
                surface_request_id(),
                reserved.operation_id.clone(),
                reserved.lease.lease_id,
            )
            .expect("admit typed task foreground operation"),
    );
    let surface::AdmissionOutput::Admitted {
        first_generation, ..
    } = admitted
    else {
        panic!("typed task foreground operation was queued");
    };
    wait_for_background_cancel_race_prefix(&surface, &first_generation);
    let _ = committed_surface_value(
        attachment
            .client
            .transfer_background(
                surface_request_id(),
                surface::BackgroundTarget::ActiveGeneration {
                    fence: first_generation.clone(),
                },
            )
            .expect("transfer typed task foreground operation"),
    );
    let snapshot = fresh_surface_attachment_with_capabilities(
        &surface,
        BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
    )
    .baseline
    .snapshot;
    let task = snapshot
        .tasks
        .iter()
        .find(|task| task.parent_operation.as_ref() == Some(&reserved.operation_id))
        .cloned()
        .expect("typed provider task is projected");
    assert!(task.backgrounded);
    let foregrounded = committed_surface_value(
        attachment
            .client
            .task_control(
                surface_request_id(),
                surface::TaskControlAction::Foreground {
                    fence: surface::SurfaceTaskFence {
                        task_id: task.task_id.clone(),
                        task_revision: task.revision,
                        background_owner: task.background_fence.clone(),
                    },
                },
            )
            .expect("foreground typed provider task"),
    );
    assert!(!foregrounded.task.backgrounded);
    assert!(foregrounded.cursor.next_seq > snapshot.cursor.next_seq);
    assert!(
        !thread
            .task_registry()
            .get(task.task_id.as_str())
            .expect("runtime task registry keeps provider task")
            .is_backgrounded,
        "registry visibility must follow the durable surface ownership commit"
    );
    release.release();
    let delta_deadline = Instant::now() + SURFACE_TEST_TIMEOUT;
    loop {
        let saw_foreground_delta = subscription.try_recv().is_some_and(|item| {
            matches!(
                item,
                surface::SurfaceSubscriptionItem::Batch { batch }
                    if batch.events.as_slice().iter().any(|event| {
                        matches!(
                            &event.event,
                            surface::SurfaceEvent::Assistant(
                                surface::AssistantPatch::Delta { text, .. }
                            ) if text.as_str() == "Mock release-marker stream completed."
                        )
                    })
            )
        });
        if saw_foreground_delta {
            break;
        }
        assert!(
            Instant::now() < delta_deadline,
            "foregrounded provider delta must commit through the typed surface before completion notification"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    let preterminal = fresh_surface_attachment_with_capabilities(
        &surface,
        BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
    )
    .baseline
    .snapshot;
    assert!(
        preterminal
            .operation_history
            .iter()
            .find(|operation| operation.operation_id == reserved.operation_id)
            .is_some_and(|operation| operation.terminal.is_none()),
        "foreground delta must be visible before provider terminalization"
    );
    let duplicate = attachment
        .client
        .task_control(
            surface_request_id(),
            surface::TaskControlAction::Foreground {
                fence: surface::SurfaceTaskFence {
                    task_id: foregrounded.task.task_id.clone(),
                    task_revision: foregrounded.task.revision,
                    background_owner: foregrounded.task.background_fence.clone(),
                },
            },
        )
        .expect("duplicate foreground returns typed mutation");
    assert!(matches!(
        duplicate,
        surface::MutationReply::Uncommitted { .. }
    ));
    let rebackgrounded = committed_surface_value(
        attachment
            .client
            .transfer_background(
                surface_request_id(),
                surface::BackgroundTarget::ActiveGeneration {
                    fence: first_generation,
                },
            )
            .expect("re-background foregrounded provider task"),
    );
    let surface::TransferBackgroundOutput::HandedOff {
        background_fence, ..
    } = rebackgrounded
    else {
        panic!("foregrounded provider re-background was queued");
    };
    let rebackgrounded_snapshot = fresh_surface_attachment_with_capabilities(
        &surface,
        BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
    )
    .baseline
    .snapshot;
    let rebackgrounded_task = rebackgrounded_snapshot
        .tasks
        .iter()
        .find(|candidate| candidate.task_id == task.task_id)
        .expect("re-backgrounded task remains projected");
    assert!(rebackgrounded_task.backgrounded);
    assert!(
        rebackgrounded_task.background_fence.as_ref() == Some(&background_fence),
        "task must recover the retained runtime background owner"
    );
    drop(hold_notification);
    let wait_client = attachment.client.clone();
    let wait_operation_id = reserved.operation_id;
    let (wait_tx, wait_rx) = mpsc::sync_channel(1);
    std::thread::spawn(move || {
        let _ = wait_tx
            .send(wait_client.wait_operation_terminal(surface_request_id(), wait_operation_id));
    });
    let terminal = wait_rx
        .recv_timeout(SURFACE_TEST_TIMEOUT)
        .expect("foregrounded provider terminal timed out")
        .expect("wait foregrounded provider terminal");
    assert!(matches!(
        terminal,
        surface::WaitOperationTerminalResult::Terminal { value }
            if matches!(value.terminal, surface::OperationTerminal::Succeeded { .. })
    ));
    let completed_snapshot = fresh_surface_attachment_with_capabilities(
        &surface,
        BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
    )
    .baseline
    .snapshot;
    assert!(completed_snapshot.items.iter().any(|item| {
        matches!(
            item,
            surface::SurfaceItem::AssistantMessage { text, .. }
                if text.as_str().contains("Mock release-marker stream completed.")
        )
    }));
    host.shutdown()
        .expect("shutdown typed task foreground host");
}

#[test]
fn foreground_task_checkpoint_failure_remains_actor_owned_until_committed() {
    let cwd = tempfile::tempdir().unwrap();
    let host = RuntimeHost::start().expect("start foreground retry host");
    let thread = host
        .start_thread(
            surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record),
            "retry foreground task ownership",
        )
        .expect("start foreground retry thread");
    let transcript_path = SessionStore::new()
        .load_session(thread.thread_id())
        .expect("load foreground retry transcript")
        .path;
    let surface = thread.surface();
    let attachment = fresh_surface_attachment_with_capabilities(
        &surface,
        BTreeSet::from([
            surface::SurfaceCapability::ReadSnapshot,
            surface::SurfaceCapability::SubmitOperation,
            surface::SurfaceCapability::ControlBoundOperation,
            surface::SurfaceCapability::ManageTask,
        ]),
    );
    let reserved = committed_surface_value(
        attachment
            .client
            .reserve_operation(
                surface_request_id(),
                surface_user_turn_intent(
                    &attachment.baseline.snapshot,
                    "mock_stream_delay_ms 30000",
                ),
            )
            .expect("reserve foreground retry operation"),
    );
    let admitted = committed_surface_value(
        attachment
            .client
            .admit_reserved(
                surface_request_id(),
                reserved.operation_id.clone(),
                reserved.lease.lease_id,
            )
            .expect("admit foreground retry operation"),
    );
    let surface::AdmissionOutput::Admitted {
        first_generation, ..
    } = admitted
    else {
        panic!("foreground retry operation was queued");
    };
    let _ = committed_surface_value(
        attachment
            .client
            .transfer_background(
                surface_request_id(),
                surface::BackgroundTarget::ActiveGeneration {
                    fence: first_generation,
                },
            )
            .expect("transfer foreground retry operation"),
    );
    let snapshot = fresh_surface_attachment_with_capabilities(
        &surface,
        BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
    )
    .baseline
    .snapshot;
    let task = snapshot
        .tasks
        .iter()
        .find(|task| task.parent_operation.as_ref() == Some(&reserved.operation_id))
        .cloned()
        .expect("foreground retry task");
    surface::JsonlSurfaceCommitLedger::inject_task_ownership_checkpoint_failures(
        transcript_path,
        SURFACE_SEMANTIC_COMMIT_RETRY_ATTEMPTS + 2,
    );

    assert!(matches!(
        attachment.client.task_control(
            surface_request_id(),
            surface::TaskControlAction::Foreground {
                fence: surface::SurfaceTaskFence {
                    task_id: task.task_id.clone(),
                    task_revision: task.revision,
                    background_owner: task.background_fence.clone(),
                },
            },
        ),
        Err(surface::SurfaceClientCommandError::RuntimeUnavailable)
    ));

    let retry_deadline = Instant::now() + Duration::from_secs(2);
    loop {
        let snapshot = fresh_surface_attachment_with_capabilities(
            &surface,
            BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
        )
        .baseline
        .snapshot;
        let foregrounded = snapshot
            .tasks
            .iter()
            .find(|candidate| candidate.task_id == task.task_id)
            .is_some_and(|candidate| {
                !candidate.backgrounded && candidate.background_fence.is_none()
            });
        let legacy_foregrounded = thread
            .task_registry()
            .get(task.task_id.as_str())
            .is_some_and(|candidate| !candidate.is_backgrounded);
        if foregrounded && legacy_foregrounded {
            break;
        }
        assert!(
            Instant::now() < retry_deadline,
            "actor must retain and retry the exact foreground ownership batch"
        );
        std::thread::sleep(Duration::from_millis(10));
    }

    let _ = attachment
        .client
        .cancel_operation(surface_request_id(), reserved.operation_id.clone());
    let _ = attachment
        .client
        .wait_operation_terminal(surface_request_id(), reserved.operation_id);
    host.shutdown().expect("shutdown foreground retry host");
}

#[test]
fn prepared_foreground_ownership_recovers_before_provider_terminalization() {
    let cwd = tempfile::tempdir().unwrap();
    let config = surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record);
    let host = RuntimeHost::start().expect("start foreground recovery host");
    let thread = host
        .start_thread(config.clone(), "recover foreground task ownership")
        .expect("start foreground recovery thread");
    let thread_id = thread.thread_id().to_string();
    let transcript_path = SessionStore::new()
        .load_session(thread.thread_id())
        .expect("load foreground recovery transcript")
        .path;
    let surface = thread.surface();
    let attachment = fresh_surface_attachment_with_capabilities(
        &surface,
        BTreeSet::from([
            surface::SurfaceCapability::ReadSnapshot,
            surface::SurfaceCapability::SubmitOperation,
            surface::SurfaceCapability::ControlBoundOperation,
            surface::SurfaceCapability::ManageTask,
        ]),
    );
    let reserved = committed_surface_value(
        attachment
            .client
            .reserve_operation(
                surface_request_id(),
                surface_user_turn_intent(
                    &attachment.baseline.snapshot,
                    "mock_stream_delay_ms 30000",
                ),
            )
            .expect("reserve foreground recovery operation"),
    );
    let admitted = committed_surface_value(
        attachment
            .client
            .admit_reserved(
                surface_request_id(),
                reserved.operation_id.clone(),
                reserved.lease.lease_id,
            )
            .expect("admit foreground recovery operation"),
    );
    let surface::AdmissionOutput::Admitted {
        first_generation, ..
    } = admitted
    else {
        panic!("foreground recovery operation was queued");
    };
    let _ = committed_surface_value(
        attachment
            .client
            .transfer_background(
                surface_request_id(),
                surface::BackgroundTarget::ActiveGeneration {
                    fence: first_generation,
                },
            )
            .expect("transfer foreground recovery operation"),
    );
    let background_snapshot = fresh_surface_attachment_with_capabilities(
        &surface,
        BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
    )
    .baseline
    .snapshot;
    let task = background_snapshot
        .tasks
        .iter()
        .find(|task| task.parent_operation.as_ref() == Some(&reserved.operation_id))
        .cloned()
        .expect("foreground recovery task");
    surface::JsonlSurfaceCommitLedger::inject_task_ownership_checkpoint_failures(
        transcript_path.clone(),
        128,
    );

    assert!(matches!(
        attachment.client.task_control(
            surface_request_id(),
            surface::TaskControlAction::Foreground {
                fence: surface::SurfaceTaskFence {
                    task_id: task.task_id.clone(),
                    task_revision: task.revision,
                    background_owner: task.background_fence.clone(),
                },
            },
        ),
        Err(surface::SurfaceClientCommandError::RuntimeUnavailable)
    ));
    assert!(
        host.shutdown().is_err(),
        "shutdown must retain the prepared ownership batch for cold recovery"
    );
    surface::JsonlSurfaceCommitLedger::clear_task_ownership_checkpoint_failures(
        transcript_path,
    );

    let resumed_host = RuntimeHost::start_with_executor(Arc::new(PanicExecutor))
        .expect("start resumed foreground recovery host");
    let resumed_thread = resumed_host
        .start_thread(
            surface_test_config(cwd.path().to_path_buf(), HistoryMode::Resume(thread_id)),
            "resume foreground task ownership",
        )
        .expect("resume foreground recovery thread");
    let resumed_snapshot = fresh_surface_attachment_with_capabilities(
        &resumed_thread.surface(),
        BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
    )
    .baseline
    .snapshot;
    let recovered_task = resumed_snapshot
        .tasks
        .iter()
        .find(|candidate| candidate.task_id == task.task_id)
        .expect("recovered foreground task");
    assert!(
        !recovered_task.backgrounded && recovered_task.background_fence.is_none(),
        "prepared foreground ownership must commit before recovery terminalizes the provider"
    );
    assert!(
        matches!(
            recovered_task.status,
            surface::SurfaceTaskStatus::Completed
                | surface::SurfaceTaskStatus::Failed
                | surface::SurfaceTaskStatus::Stopped
                | surface::SurfaceTaskStatus::Cancelled
        ),
        "interrupted provider recovery must terminalize the recovered task"
    );
    assert!(resumed_snapshot.operation_history.iter().any(|operation| {
        operation.operation_id == reserved.operation_id && operation.terminal.is_some()
    }));
    let legacy = resumed_thread
        .task_registry()
        .get(task.task_id.as_str())
        .expect("recovered legacy task mirror");
    assert!(!legacy.is_backgrounded);
    assert!(matches!(
        legacy.status,
        TaskStatus::Completed
            | TaskStatus::Failed
            | TaskStatus::Cancelled
            | TaskStatus::Stopped
    ));
    resumed_host
        .shutdown()
        .expect("shutdown resumed foreground recovery host");
}

#[test]
fn recorded_restart_reconciles_registry_only_terminal_main_session_task_once() {
    let _env = crate::history::lock_test_env();
    let home = tempfile::tempdir().expect("create isolated DEEPANVIL_HOME");
    crate::history::with_test_deepanvil_home(home.path(), |home| {
        let cwd = tempfile::tempdir().expect("create runtime cwd");
        let config = surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record);
        let host = RuntimeHost::start_with_executor(Arc::new(PanicExecutor))
            .expect("start recorded runtime host");
        let thread = host
            .start_thread(config.clone(), "legacy terminal reconciliation")
            .expect("start recorded runtime thread");
        let session_id = thread.thread_id().to_string();
        let initial_cursor = fresh_surface_attachment_with_capabilities(
            &thread.surface(),
            BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
        )
        .baseline
        .snapshot
        .cursor
        .clone();
        let transcript_path = SessionStore::new()
            .load_session(&session_id)
            .expect("load recorded reconciliation transcript")
            .path;
        host.shutdown().expect("shutdown recorded runtime host");

        let registry =
            TaskRegistry::new_persistent(session_id.clone(), home.join("task-sessions"))
                .expect("open recorded task registry");
        let legacy = registry.create_main_session("completed before surface ownership".into());
        registry
            .complete(&legacy.id, "durable legacy result".into())
            .expect("complete registry-only task");

        let resumed_host = RuntimeHost::start_with_executor(Arc::new(PanicExecutor))
            .expect("start first recovery host");
        let resumed = resumed_host
            .start_thread(
                RunConfig {
                    history_mode: HistoryMode::Resume(session_id.clone()),
                    ..config.clone()
                },
                "first legacy terminal reconciliation",
            )
            .expect("resume registry-only terminal task");
        let first_snapshot = fresh_surface_attachment_with_capabilities(
            &resumed.surface(),
            BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
        )
        .baseline
        .snapshot;
        let imported = first_snapshot
            .tasks
            .iter()
            .find(|task| task.task_id.as_str() == legacy.id)
            .expect("registry-only terminal task must be projected");
        assert_eq!(imported.revision.get(), 1);
        assert_eq!(imported.task_type, surface::SurfaceTaskType::MainSession);
        assert_eq!(imported.status, surface::SurfaceTaskStatus::Completed);
        assert_eq!(
            imported.description.as_str(),
            "completed before surface ownership"
        );
        assert_eq!(
            imported.result.as_ref().map(|result| result.as_str()),
            Some("durable legacy result")
        );
        assert!(imported.completed_at.is_some());
        assert!(!imported.backgrounded);
        assert!(imported.parent_operation.is_none());
        assert!(imported.background_fence.is_none());
        resumed_host
            .shutdown()
            .expect("shutdown first recovery host");

        let second_host = RuntimeHost::start_with_executor(Arc::new(PanicExecutor))
            .expect("start second recovery host");
        let second = second_host
            .start_thread(
                RunConfig {
                    history_mode: HistoryMode::Resume(session_id),
                    ..config
                },
                "second legacy terminal reconciliation",
            )
            .expect("resume already reconciled terminal task");
        let second_snapshot = fresh_surface_attachment_with_capabilities(
            &second.surface(),
            BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
        )
        .baseline
        .snapshot;
        assert_eq!(
            second_snapshot
                .tasks
                .iter()
                .filter(|task| task.task_id.as_str() == legacy.id)
                .count(),
            1,
            "repeated restart must not duplicate an imported terminal task"
        );
        let recovered = surface::JsonlSurfaceCommitLedger::new(transcript_path, initial_cursor)
            .recover_batches()
            .expect("recover terminal reconciliation batches");
        assert_eq!(
            recovered
                .committed
                .iter()
                .flat_map(|batch| batch.events.as_slice().iter())
                .filter(|envelope| {
                    matches!(
                        envelope.event,
                        surface::SurfaceEvent::Task(surface::TaskPatch::Reconciled { .. })
                    )
                })
                .count(),
            1,
            "repeated restart must not commit another reconciliation batch"
        );
        second_host
            .shutdown()
            .expect("shutdown second recovery host");
    });
}

fn remove_owner_stamp_for_legacy_fixture(home: &std::path::Path, session_id: &str, id: &str) {
    let path = home
        .join("task-sessions")
        .join(session_id)
        .join("tasks.json");
    let mut records: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    let stamp = records[id]
        .as_object_mut()
        .unwrap()
        .remove("registry_owner")
        .unwrap();
    assert_eq!(stamp["session"], session_id);
    std::fs::write(path, serde_json::to_vec(&records).unwrap()).unwrap();
}

#[test]
fn recorded_restart_adopts_and_stops_registry_only_running_main_session_once() {
    let _env = crate::history::lock_test_env();
    let home = tempfile::tempdir().expect("create isolated DEEPANVIL_HOME");
    crate::history::with_test_deepanvil_home(home.path(), |home| {
        let cwd = tempfile::tempdir().expect("create runtime cwd");
        let config = surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record);
        let host = RuntimeHost::start_with_executor(Arc::new(PanicExecutor))
            .expect("start recorded runtime host");
        let thread = host
            .start_thread(config.clone(), "legacy active adoption")
            .expect("start recorded runtime thread");
        let session_id = thread.thread_id().to_string();
        let initial_cursor = fresh_surface_attachment_with_capabilities(
            &thread.surface(),
            BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
        )
        .baseline
        .snapshot
        .cursor
        .clone();
        let transcript_path = SessionStore::new()
            .load_session(&session_id)
            .expect("load active-adoption transcript")
            .path;
        host.shutdown().expect("shutdown recorded runtime host");

        let registry =
            TaskRegistry::new_persistent(session_id.clone(), home.join("task-sessions"))
                .expect("open recorded task registry");
        let legacy = registry.create_main_session("running before surface ownership".into());
        registry
            .mark_running(&legacy.id)
            .expect("mark registry-only task running");
        registry
            .mark_output_truncated(&legacy.id)
            .expect("preserve registry-only truncation");
        let before = registry
            .get(&legacy.id)
            .expect("active task before adoption");
        let stamped = registry.create_main_session("crashed stamped main task".into());
        registry.mark_running(&stamped.id).unwrap();
        drop(registry);
        remove_owner_stamp_for_legacy_fixture(home, &session_id, &legacy.id);

        let resumed_host = RuntimeHost::start_with_executor(Arc::new(PanicExecutor))
            .expect("start first active-adoption host");
        let resumed = resumed_host
            .start_thread(
                RunConfig {
                    history_mode: HistoryMode::Resume(session_id.clone()),
                    ..config.clone()
                },
                "first active adoption",
            )
            .expect("resume registry-only active task");
        let ended = resumed.task_registry().get(&stamped.id).unwrap();
        assert_eq!(ended.status, TaskStatus::Failed);
        assert_eq!(
            ended.error.as_deref(),
            Some(
                "main session interrupted before completion; async task execution is process-local"
            )
        );
        let first_snapshot = fresh_surface_attachment_with_capabilities(
            &resumed.surface(),
            BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
        )
        .baseline
        .snapshot;
        let adopted = first_snapshot
            .tasks
            .iter()
            .find(|task| task.task_id.as_str() == legacy.id)
            .expect("registry-only active task must be adopted");
        assert_eq!(adopted.revision.get(), 2);
        assert_eq!(adopted.task_type, surface::SurfaceTaskType::MainSession);
        assert_eq!(adopted.status, surface::SurfaceTaskStatus::Stopped);
        assert_eq!(
            adopted.description.as_str(),
            "running before surface ownership"
        );
        assert_eq!(adopted.created_at.get(), before.created_at_ms);
        assert_eq!(
            adopted.started_at.map(|started| started.get()),
            before.started_at_ms
        );
        assert_eq!(adopted.retry_count, before.retry_count);
        assert!(adopted.output_truncated);
        assert_eq!(
            adopted.result.as_ref().map(|result| result.as_str()),
            Some("Background turn stopped during runtime recovery")
        );
        let parent_operation = adopted
            .parent_operation
            .as_ref()
            .expect("adopted task parent operation");
        let historical_fence = adopted
            .background_fence
            .as_ref()
            .expect("adopted task historical background fence");
        assert_eq!(
            &historical_fence.operation_fence.operation_id,
            parent_operation
        );
        let operation = first_snapshot
            .operation_history
            .iter()
            .find(|operation| &operation.operation_id == parent_operation)
            .expect("adopted parent operation history");
        assert_eq!(operation.generations.len(), 1);
        assert_eq!(operation.generations[0].fence.generation_id.get(), 0);
        assert_eq!(
            operation.generations[0].phase,
            surface::GenerationPhase::Stopped
        );
        assert!(matches!(
            operation.terminal.as_ref().map(|terminal| &terminal.terminal),
            Some(surface::OperationTerminal::AbortedByRuntimeRestart {
                last_generation
            }) if last_generation.get() == 0
        ));
        assert!(first_snapshot.background_operations.is_empty());
        let mirrored =
            TaskRegistry::new_persistent(session_id.clone(), home.join("task-sessions"))
                .expect("reopen mirrored active task registry")
                .get(&legacy.id)
                .expect("mirrored active task");
        assert_eq!(mirrored.status, TaskStatus::Stopped);
        assert_eq!(
            mirrored.result.as_deref(),
            Some("Background turn stopped during runtime recovery")
        );
        resumed_host
            .shutdown()
            .expect("shutdown first active-adoption host");

        let second_host = RuntimeHost::start_with_executor(Arc::new(PanicExecutor))
            .expect("start second active-adoption host");
        let second = second_host
            .start_thread(
                RunConfig {
                    history_mode: HistoryMode::Resume(session_id),
                    ..config
                },
                "second active adoption",
            )
            .expect("resume already adopted task");
        let second_snapshot = fresh_surface_attachment_with_capabilities(
            &second.surface(),
            BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
        )
        .baseline
        .snapshot;
        assert_eq!(
            second_snapshot
                .tasks
                .iter()
                .filter(|task| task.task_id.as_str() == legacy.id)
                .count(),
            1
        );
        assert_eq!(
            second_snapshot
                .operation_history
                .iter()
                .filter(|operation| {
                    adopted.parent_operation.as_ref() == Some(&operation.operation_id)
                })
                .count(),
            1
        );
        let recovered = surface::JsonlSurfaceCommitLedger::new(transcript_path, initial_cursor)
            .recover_batches()
            .expect("recover active-adoption batches");
        assert_eq!(
            recovered
                .committed
                .iter()
                .filter(|batch| {
                    batch.events.as_slice().len() == 5
                        && batch.events.as_slice().iter().any(|envelope| {
                            matches!(
                                &envelope.event,
                                surface::SurfaceEvent::Task(surface::TaskPatch::Upserted {
                                    task,
                                    ..
                                }) if task.task_id.as_str() == legacy.id
                            )
                        })
                })
                .count(),
            1,
            "repeated restart must retain exactly one adoption group"
        );
        second_host
            .shutdown()
            .expect("shutdown second active-adoption host");
    });
}

#[test]
fn a_recovered_outcome_leaves_a_task_that_already_ended_alone() {
    let registry = TaskRegistry::new("recovered-outcome".to_string());
    let outcome = |status| DurableTypedProviderOutcome {
        status,
        response: None,
        error: None,
        usage: None,
        operation_terminal: None,
        completed_at_ms: 1,
    };
    for (status, update) in [
        (
            TaskStatus::Completed,
            MainSessionTerminalUpdate::Completed {
                result: "success".into(),
            },
        ),
        (
            TaskStatus::Failed,
            MainSessionTerminalUpdate::Failed {
                error: "provider failed".into(),
            },
        ),
    ] {
        let task = registry.create_main_session("turn whose reply waited".into());
        // The restart came before the outcome reached the task ...
        refresh_recovered_task_mirror(&registry, &task.id, &outcome(status), false)
            .expect("end the task");
        assert_eq!(registry.get(&task.id).unwrap().status, status);

        // ... or after it, while the reply still waited for the turn in front.
        let task = registry.create_main_session("turn whose reply waited".into());
        registry
            .apply_main_session_terminal_update(&task.id, update, None)
            .expect("end the task before the restart");
        let ended = registry.get(&task.id).unwrap();
        refresh_recovered_task_mirror(&registry, &task.id, &outcome(status), false)
            .expect("a task that already ended needs no refresh");
        let after = registry.get(&task.id).unwrap();
        assert_eq!(
            (after.status, after.result, after.error, after.completed_at_ms),
            (ended.status, ended.result, ended.error, ended.completed_at_ms)
        );
    }
}

#[test]
fn recorded_restart_does_not_reconcile_active_approval_failed_or_rich_tasks() {
    let _env = crate::history::lock_test_env();
    let home = tempfile::tempdir().expect("create isolated DEEPANVIL_HOME");
    crate::history::with_test_deepanvil_home(home.path(), |home| {
        let cwd = tempfile::tempdir().expect("create runtime cwd");
        let config = surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record);
        let host = RuntimeHost::start_with_executor(Arc::new(PanicExecutor))
            .expect("start recorded runtime host");
        let thread = host
            .start_thread(config.clone(), "excluded legacy task reconciliation")
            .expect("start recorded runtime thread");
        let session_id = thread.thread_id().to_string();
        host.shutdown().expect("shutdown recorded runtime host");

        let registry =
            TaskRegistry::new_persistent(session_id.clone(), home.join("task-sessions"))
                .expect("open recorded task registry");
        let queued = registry.create_main_session("queued legacy task".into());
        let paused = registry.create_main_session("paused legacy task".into());
        registry
            .request_pause(&paused.id)
            .expect("pause legacy task");
        let stopping = registry.create_main_session("stopping legacy task".into());
        registry
            .request_stop(&stopping.id)
            .expect("stop legacy task");
        let approval = registry.create_main_session("approval legacy task".into());
        registry
            .apply_main_session_terminal_update(
                &approval.id,
                MainSessionTerminalUpdate::ApprovalRequired {
                    summary: "approval required".into(),
                    pending_tool_call: None,
                    pending_provider_response: None,
                },
                None,
            )
            .expect("mark legacy task approval required");
        let failed = registry.create_main_session("failed legacy task".into());
        registry
            .fail(&failed.id, "legacy failure".into())
            .expect("fail legacy task");
        let rich = registry.create_subagent("completed subagent".into(), Some("worker".into()));
        registry
            .complete(&rich.id, "subagent result".into())
            .expect("complete legacy subagent");

        let resumed_host = RuntimeHost::start_with_executor(Arc::new(PanicExecutor))
            .expect("start excluded-task recovery host");
        let resumed = resumed_host
            .start_thread(
                RunConfig {
                    history_mode: HistoryMode::Resume(session_id),
                    ..config
                },
                "exclude unsafe legacy tasks",
            )
            .expect("resume excluded legacy tasks");
        let snapshot = fresh_surface_attachment_with_capabilities(
            &resumed.surface(),
            BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
        )
        .baseline
        .snapshot;
        for excluded in [
            &queued.id,
            &paused.id,
            &stopping.id,
            &approval.id,
            &failed.id,
            &rich.id,
        ] {
            assert!(
                snapshot
                    .tasks
                    .iter()
                    .all(|task| task.task_id.as_str() != excluded),
                "unsafe registry-only task {excluded} must not be projected"
            );
        }
        resumed_host
            .shutdown()
            .expect("shutdown excluded-task recovery host");
    });
}

#[test]
fn recorded_restart_terminal_reconciliation_append_failure_is_bounded_and_non_mutating() {
    let _env = crate::history::lock_test_env();
    let home = tempfile::tempdir().expect("create isolated DEEPANVIL_HOME");
    crate::history::with_test_deepanvil_home(home.path(), |home| {
        let cwd = tempfile::tempdir().expect("create runtime cwd");
        let config = surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record);
        let host = RuntimeHost::start_with_executor(Arc::new(PanicExecutor))
            .expect("start recorded runtime host");
        let thread = host
            .start_thread(config.clone(), "failed legacy reconciliation")
            .expect("start recorded runtime thread");
        let session_id = thread.thread_id().to_string();
        let initial_cursor = fresh_surface_attachment_with_capabilities(
            &thread.surface(),
            BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
        )
        .baseline
        .snapshot
        .cursor
        .clone();
        let transcript_path = SessionStore::new()
            .load_session(&session_id)
            .expect("load failed-reconciliation transcript")
            .path;
        host.shutdown().expect("shutdown recorded runtime host");

        let registry =
            TaskRegistry::new_persistent(session_id.clone(), home.join("task-sessions"))
                .expect("open recorded task registry");
        let legacy = registry.create_main_session("must survive failed import".into());
        registry
            .complete(&legacy.id, "unchanged durable result".into())
            .expect("complete registry-only terminal task");
        let before = registry
            .get(&legacy.id)
            .expect("terminal task before import");
        surface::JsonlSurfaceCommitLedger::inject_terminal_task_reconciliation_append_failures(
            transcript_path.clone(),
            SURFACE_SEMANTIC_COMMIT_RETRY_ATTEMPTS,
        );

        let failed_host = RuntimeHost::start_with_executor(Arc::new(PanicExecutor))
            .expect("start failed-reconciliation host");
        let error = match failed_host.start_thread(
            RunConfig {
                history_mode: HistoryMode::Resume(session_id.clone()),
                ..config.clone()
            },
            "reject failed legacy reconciliation",
        ) {
            Ok(_) => panic!("exhausted reconciliation append failures must reject startup"),
            Err(error) => error,
        };
        assert!(matches!(
            error,
            RuntimeHostError::ThreadStartFailed { ref message }
                if message.contains("reconciliation exhausted bounded retries")
        ));
        failed_host
            .shutdown()
            .expect("shutdown failed-reconciliation host");

        let after =
            TaskRegistry::new_persistent(session_id.clone(), home.join("task-sessions"))
                .expect("reopen terminal task after failed import")
                .get(&legacy.id)
                .expect("terminal task after failed import");
        assert_eq!(after.id, before.id);
        assert_eq!(after.task_type, before.task_type);
        assert_eq!(after.status, before.status);
        assert_eq!(after.description, before.description);
        assert_eq!(after.started_at_ms, before.started_at_ms);
        assert_eq!(after.completed_at_ms, before.completed_at_ms);
        assert_eq!(after.result, before.result);
        assert_eq!(after.error, before.error);
        assert_eq!(after.publication_revision, before.publication_revision);
        let recovered = surface::JsonlSurfaceCommitLedger::new(transcript_path, initial_cursor)
            .recover_batches()
            .expect("recover failed reconciliation ledger");
        assert!(recovered.committed.iter().all(|batch| {
            batch.events.as_slice().iter().all(|envelope| {
                !matches!(
                    &envelope.event,
                    surface::SurfaceEvent::Task(surface::TaskPatch::Reconciled { .. })
                )
            })
        }));

        let recovery_host = RuntimeHost::start_with_executor(Arc::new(PanicExecutor))
            .expect("start post-failure recovery host");
        let recovered_thread = recovery_host
            .start_thread(
                RunConfig {
                    history_mode: HistoryMode::Resume(session_id),
                    ..config
                },
                "retry legacy reconciliation",
            )
            .expect("retry terminal reconciliation after bounded failure");
        assert!(
            fresh_surface_attachment_with_capabilities(
                &recovered_thread.surface(),
                BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
            )
            .baseline
            .snapshot
            .tasks
            .iter()
            .any(|task| task.task_id.as_str() == legacy.id)
        );
        recovery_host
            .shutdown()
            .expect("shutdown post-failure recovery host");
    });
}

#[test]
fn recorded_restart_active_adoption_append_failure_is_bounded_and_non_mutating() {
    let _env = crate::history::lock_test_env();
    let home = tempfile::tempdir().expect("create isolated DEEPANVIL_HOME");
    crate::history::with_test_deepanvil_home(home.path(), |home| {
        let cwd = tempfile::tempdir().expect("create runtime cwd");
        let config = surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record);
        let host = RuntimeHost::start_with_executor(Arc::new(PanicExecutor))
            .expect("start recorded runtime host");
        let thread = host
            .start_thread(config.clone(), "failed active adoption")
            .expect("start recorded runtime thread");
        let session_id = thread.thread_id().to_string();
        let initial_cursor = fresh_surface_attachment_with_capabilities(
            &thread.surface(),
            BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
        )
        .baseline
        .snapshot
        .cursor
        .clone();
        let transcript_path = SessionStore::new()
            .load_session(&session_id)
            .expect("load failed-adoption transcript")
            .path;
        host.shutdown().expect("shutdown recorded runtime host");

        let registry =
            TaskRegistry::new_persistent(session_id.clone(), home.join("task-sessions"))
                .expect("open recorded task registry");
        let legacy = registry.create_main_session("must survive failed adoption".into());
        registry
            .mark_running(&legacy.id)
            .expect("mark registry-only task running");
        let before = registry
            .get(&legacy.id)
            .expect("active task before failure");
        drop(registry);
        remove_owner_stamp_for_legacy_fixture(home, &session_id, &legacy.id);
        surface::JsonlSurfaceCommitLedger::inject_active_task_adoption_append_failures(
            transcript_path.clone(),
            SURFACE_SEMANTIC_COMMIT_RETRY_ATTEMPTS,
        );

        let failed_host = RuntimeHost::start_with_executor(Arc::new(PanicExecutor))
            .expect("start failed-adoption host");
        let error = match failed_host.start_thread(
            RunConfig {
                history_mode: HistoryMode::Resume(session_id.clone()),
                ..config.clone()
            },
            "reject failed active adoption",
        ) {
            Ok(_) => panic!("exhausted adoption append failures must reject startup"),
            Err(error) => error,
        };
        assert!(matches!(
            error,
            RuntimeHostError::ThreadStartFailed { ref message }
                if message.contains("active-task adoption exhausted bounded retries")
        ));
        failed_host
            .shutdown()
            .expect("shutdown failed-adoption host");

        let after = TaskRegistry::attach_for_cwd(session_id.clone(), cwd.path())
            .get(&legacy.id)
            .expect("active task after failed adoption");
        assert_eq!(after.id, before.id);
        assert_eq!(after.task_type, before.task_type);
        assert_eq!(after.status, TaskStatus::Running);
        assert_eq!(after.description, before.description);
        assert_eq!(after.started_at_ms, before.started_at_ms);
        assert_eq!(after.completed_at_ms, before.completed_at_ms);
        assert_eq!(after.result, before.result);
        assert_eq!(after.error, before.error);
        assert_eq!(after.publication_revision, before.publication_revision);
        let failed_recovery = surface::JsonlSurfaceCommitLedger::new(
            transcript_path.clone(),
            initial_cursor.clone(),
        )
        .recover_batches()
        .expect("recover failed-adoption ledger");
        assert!(failed_recovery.committed.iter().all(|batch| {
            batch.events.as_slice().iter().all(|envelope| {
                !matches!(
                    &envelope.event,
                    surface::SurfaceEvent::Task(surface::TaskPatch::Upserted { task, .. })
                        if task.task_id.as_str() == legacy.id
                )
            })
        }));

        let recovery_host = RuntimeHost::start_with_executor(Arc::new(PanicExecutor))
            .expect("start post-failure adoption host");
        let recovered_thread = recovery_host
            .start_thread(
                RunConfig {
                    history_mode: HistoryMode::Resume(session_id),
                    ..config
                },
                "recover failed active adoption",
            )
            .expect("adopt active task after failures clear");
        let snapshot = fresh_surface_attachment_with_capabilities(
            &recovered_thread.surface(),
            BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
        )
        .baseline
        .snapshot;
        let adopted = snapshot
            .tasks
            .iter()
            .filter(|task| task.task_id.as_str() == legacy.id)
            .collect::<Vec<_>>();
        assert_eq!(adopted.len(), 1);
        assert_eq!(adopted[0].status, surface::SurfaceTaskStatus::Stopped);
        let recovered = surface::JsonlSurfaceCommitLedger::new(transcript_path, initial_cursor)
            .recover_batches()
            .expect("recover successful adoption ledger");
        assert_eq!(
            recovered
                .committed
                .iter()
                .flat_map(|batch| batch.events.as_slice().iter())
                .filter(|envelope| {
                    matches!(
                        &envelope.event,
                        surface::SurfaceEvent::Task(surface::TaskPatch::Upserted {
                            task,
                            ..
                        }) if task.task_id.as_str() == legacy.id
                    )
                })
                .count(),
            1
        );
        recovery_host
            .shutdown()
            .expect("shutdown post-failure adoption host");
    });
}

#[test]
fn recorded_restart_rejects_unreadable_terminal_reconciliation_receipt() {
    let _env = crate::history::lock_test_env();
    let home = tempfile::tempdir().expect("create isolated DEEPANVIL_HOME");
    crate::history::with_test_deepanvil_home(home.path(), |home| {
        let cwd = tempfile::tempdir().expect("create runtime cwd");
        let config = surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record);
        let host = RuntimeHost::start_with_executor(Arc::new(PanicExecutor))
            .expect("start recorded runtime host");
        let thread = host
            .start_thread(config.clone(), "unreadable legacy reconciliation")
            .expect("start recorded runtime thread");
        let session_id = thread.thread_id().to_string();
        let initial_cursor = fresh_surface_attachment_with_capabilities(
            &thread.surface(),
            BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
        )
        .baseline
        .snapshot
        .cursor
        .clone();
        let transcript_path = SessionStore::new()
            .load_session(&session_id)
            .expect("load unreadable-receipt transcript")
            .path;
        host.shutdown().expect("shutdown recorded runtime host");

        let registry =
            TaskRegistry::new_persistent(session_id.clone(), home.join("task-sessions"))
                .expect("open recorded task registry");
        let legacy = registry.create_main_session("unreadable receipt task".into());
        registry
            .complete(&legacy.id, "must not be projected".into())
            .expect("complete registry-only terminal task");
        drop(registry);
        std::fs::write(
            home.join("task-sessions")
                .join(&session_id)
                .join("tasks.json"),
            b"{not valid task json",
        )
        .expect("corrupt terminal reconciliation source");

        let failed_host = RuntimeHost::start_with_executor(Arc::new(PanicExecutor))
            .expect("start unreadable-receipt host");
        assert!(matches!(
            failed_host.start_thread(
                RunConfig {
                    history_mode: HistoryMode::Resume(session_id),
                    ..config
                },
                "reject unreadable legacy reconciliation",
            ),
            Err(RuntimeHostError::ThreadStartFailed { .. })
        ));
        failed_host
            .shutdown()
            .expect("shutdown unreadable-receipt host");
        let recovered = surface::JsonlSurfaceCommitLedger::new(transcript_path, initial_cursor)
            .recover_batches()
            .expect("recover unreadable-receipt ledger");
        assert!(recovered.committed.iter().all(|batch| {
            batch.events.as_slice().iter().all(|envelope| {
                !matches!(
                    &envelope.event,
                    surface::SurfaceEvent::Task(surface::TaskPatch::Reconciled { .. })
                )
            })
        }));
    });
}

#[test]
fn startup_task_mirror_follows_surface_foreground_and_terminal_truth() {
    let registry = TaskRegistry::new("startup-task-mirror".to_string());
    let foreground = registry.create_main_session("foreground mirror".to_string());
    registry
        .mark_running(&foreground.id)
        .expect("foreground mirror running");
    registry
        .mark_backgrounded(&foreground.id)
        .expect("foreground mirror backgrounded");
    let foreground_surface = surface::SurfaceTask {
        task_id: surface::SurfaceTaskId::try_new(foreground.id.clone())
            .expect("surface task id"),
        revision: surface::TaskRevision::try_new(2).expect("task revision"),
        task_type: surface::SurfaceTaskType::MainSession,
        status: surface::SurfaceTaskStatus::Running,
        backgrounded: false,
        description: surface::DisplayText::new("foreground mirror"),
        created_at: surface::UnixMillis::new(1),
        started_at: Some(surface::UnixMillis::new(2)),
        completed_at: None,
        parent_operation: None,
        parent_task_id: None,
        background_fence: None,
        workflow_run_id: None,
        subagent_id: None,
        pending_interaction_id: None,
        usage: None,
        result: None,
        error: None,
        retry_count: 0,
        output_truncated: false,
    };

    reconcile_main_session_task_mirror(&registry, &foreground_surface);
    assert!(
        !registry
            .get(&foreground.id)
            .expect("foreground legacy task")
            .is_backgrounded
    );

    let completed = registry.create_main_session("terminal mirror".to_string());
    registry
        .mark_running(&completed.id)
        .expect("terminal mirror running");
    registry
        .mark_backgrounded(&completed.id)
        .expect("terminal mirror backgrounded");
    let completed_surface = surface::SurfaceTask {
        task_id: surface::SurfaceTaskId::try_new(completed.id.clone())
            .expect("surface task id"),
        revision: surface::TaskRevision::try_new(3).expect("task revision"),
        task_type: surface::SurfaceTaskType::MainSession,
        status: surface::SurfaceTaskStatus::Completed,
        backgrounded: false,
        description: surface::DisplayText::new("terminal mirror"),
        created_at: surface::UnixMillis::new(1),
        started_at: Some(surface::UnixMillis::new(2)),
        completed_at: Some(surface::UnixMillis::new(3)),
        parent_operation: None,
        parent_task_id: None,
        background_fence: None,
        workflow_run_id: None,
        subagent_id: None,
        pending_interaction_id: None,
        usage: Some(surface::UsageTotals {
            input_tokens: 10,
            output_tokens: 5,
            cache_tokens: 1,
            estimated_cost_usd_micros: 7,
            service: Default::default(),
        }),
        result: Some(surface::DisplayText::new("done")),
        error: None,
        retry_count: 0,
        output_truncated: false,
    };

    reconcile_main_session_task_mirror(&registry, &completed_surface);
    let completed_legacy = registry.get(&completed.id).expect("completed legacy task");
    assert_eq!(completed_legacy.status, TaskStatus::Completed);
    assert_eq!(completed_legacy.result.as_deref(), Some("done"));
}

#[test]
fn background_provider_response_checkpoint_failure_retries_before_terminal() {
    let cwd = tempfile::tempdir().unwrap();
    let host = RuntimeHost::start().expect("start background response retry host");
    let thread = host
        .start_thread(
            surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record),
            "retry background provider response",
        )
        .expect("start background response retry thread");
    let transcript_path = SessionStore::new()
        .load_session(thread.thread_id())
        .expect("load background response retry transcript")
        .path;
    let surface = thread.surface();
    let attachment = fresh_surface_attachment(&surface);
    let mut subscription = surface
        .claim_subscription(&attachment.subscription)
        .expect("claim background response retry subscription");
    let reserved = committed_surface_value(
        attachment
            .client
            .reserve_operation(
                surface_request_id(),
                surface_user_turn_intent(
                    &attachment.baseline.snapshot,
                    "mock_stream_delay_ms 100 test_provider_completion_notify_delay_ms=500",
                ),
            )
            .expect("reserve background response retry operation"),
    );
    let admitted = committed_surface_value(
        attachment
            .client
            .admit_reserved(
                surface_request_id(),
                reserved.operation_id.clone(),
                reserved.lease.lease_id,
            )
            .expect("admit background response retry operation"),
    );
    let surface::AdmissionOutput::Admitted {
        first_generation, ..
    } = admitted
    else {
        panic!("background response retry operation was queued");
    };
    let _ = committed_surface_value(
        attachment
            .client
            .transfer_background(
                surface_request_id(),
                surface::BackgroundTarget::ActiveGeneration {
                    fence: first_generation,
                },
            )
            .expect("transfer background response retry operation"),
    );
    surface::JsonlSurfaceCommitLedger::inject_provider_response_checkpoint_failures(
        transcript_path,
        2,
    );
    std::thread::sleep(Duration::from_millis(250));
    let running_task = fresh_surface_attachment_with_capabilities(
        &surface,
        BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
    )
    .baseline
    .snapshot
    .tasks
    .iter()
    .find(|task| task.parent_operation.as_ref() == Some(&reserved.operation_id))
    .cloned()
    .expect("background response retry task");
    assert_eq!(
        thread
            .task_registry()
            .get(running_task.task_id.as_str())
            .expect("legacy task mirror")
            .status,
        TaskStatus::Running,
        "legacy task mirror must not expose completion before the typed response batch"
    );

    let wait_client = attachment.client.clone();
    let operation_id = reserved.operation_id.clone();
    let (wait_tx, wait_rx) = mpsc::sync_channel(1);
    std::thread::spawn(move || {
        let _ = wait_tx
            .send(wait_client.wait_operation_terminal(surface_request_id(), operation_id));
    });
    let terminal = wait_rx
        .recv_timeout(SURFACE_TEST_TIMEOUT)
        .expect("background response retry terminal timed out")
        .expect("wait background response retry terminal");
    assert!(matches!(
        terminal,
        surface::WaitOperationTerminalResult::Terminal { value }
            if matches!(value.terminal, surface::OperationTerminal::Succeeded { .. })
    ));
    let snapshot = fresh_surface_attachment_with_capabilities(
        &surface,
        BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
    )
    .baseline
    .snapshot;
    let completed_messages = snapshot
        .items
        .iter()
        .filter(|item| {
            matches!(
                item,
                surface::SurfaceItem::AssistantMessage { text, .. }
                    if text.as_str().contains("Mock slow stream completed.")
            )
        })
        .count();
    assert_eq!(
        completed_messages, 1,
        "checkpoint retry must publish the completed response exactly once"
    );
    let mut combined_completion = false;
    while let Some(item) = subscription.try_recv() {
        let surface::SurfaceSubscriptionItem::Batch { batch } = item else {
            continue;
        };
        let has_response = batch.events.as_slice().iter().any(|event| {
            matches!(
                &event.event,
                surface::SurfaceEvent::Assistant(
                    surface::AssistantPatch::ResponseCompleted { .. }
                )
            )
        });
        let has_task_completion = batch.events.as_slice().iter().any(|event| {
            matches!(
                &event.event,
                surface::SurfaceEvent::Task(surface::TaskPatch::StatusChanged {
                    status: surface::SurfaceTaskStatus::Completed,
                    ..
                })
            )
        });
        let has_generation_stop = batch.events.as_slice().iter().any(|event| {
            matches!(
                &event.event,
                surface::SurfaceEvent::Operation(
                    surface::OperationPatch::GenerationStopped { .. }
                )
            )
        });
        combined_completion |= has_response && has_task_completion && has_generation_stop;
    }
    assert!(
        combined_completion,
        "provider response, task completion, and generation stop must share one durable batch"
    );
    host.shutdown()
        .expect("shutdown background response retry host");
}

#[test]
fn typed_task_stop_commits_control_and_terminalizes_background_provider() {
    let cwd = tempfile::tempdir().unwrap();
    let host = RuntimeHost::start().expect("start typed task stop host");
    let thread = host
        .start_thread(
            surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record),
            "stop typed provider task",
        )
        .expect("start typed task stop thread");
    let surface = thread.surface();
    let attachment = fresh_surface_attachment_with_capabilities(
        &surface,
        BTreeSet::from([
            surface::SurfaceCapability::ReadSnapshot,
            surface::SurfaceCapability::SubmitOperation,
            surface::SurfaceCapability::ControlBoundOperation,
            surface::SurfaceCapability::ManageTask,
        ]),
    );
    let reserved = committed_surface_value(
        attachment
            .client
            .reserve_operation(
                surface_request_id(),
                surface_user_turn_intent(
                    &attachment.baseline.snapshot,
                    "mock_stream_delay_ms 10000",
                ),
            )
            .expect("reserve typed task stop operation"),
    );
    let admitted = committed_surface_value(
        attachment
            .client
            .admit_reserved(
                surface_request_id(),
                reserved.operation_id.clone(),
                reserved.lease.lease_id,
            )
            .expect("admit typed task stop operation"),
    );
    let surface::AdmissionOutput::Admitted {
        first_generation, ..
    } = admitted
    else {
        panic!("typed task stop operation was queued");
    };
    let _ = committed_surface_value(
        attachment
            .client
            .transfer_background(
                surface_request_id(),
                surface::BackgroundTarget::ActiveGeneration {
                    fence: first_generation,
                },
            )
            .expect("transfer typed task stop operation"),
    );
    let snapshot = fresh_surface_attachment_with_capabilities(
        &surface,
        BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
    )
    .baseline
    .snapshot;
    let task = snapshot
        .tasks
        .iter()
        .find(|task| task.parent_operation.as_ref() == Some(&reserved.operation_id))
        .cloned()
        .expect("typed provider stop task is projected");
    let stopped = committed_surface_value(
        attachment
            .client
            .task_control(
                surface_request_id(),
                surface::TaskControlAction::Stop {
                    fence: surface::SurfaceTaskFence {
                        task_id: task.task_id.clone(),
                        task_revision: task.revision,
                        background_owner: task.background_fence.clone(),
                    },
                },
            )
            .expect("stop typed provider task"),
    );
    assert_eq!(stopped.task.status, surface::SurfaceTaskStatus::Stopping);
    let terminal = attachment
        .client
        .wait_operation_terminal(surface_request_id(), reserved.operation_id.clone())
        .expect("wait typed task stop terminal");
    assert!(matches!(
        terminal,
        surface::WaitOperationTerminalResult::Terminal { value }
            if matches!(value.terminal, surface::OperationTerminal::Cancelled { .. })
    ));
    let snapshot = fresh_surface_attachment_with_capabilities(
        &surface,
        BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
    )
    .baseline
    .snapshot;
    let terminal_task = snapshot
        .tasks
        .iter()
        .find(|candidate| candidate.task_id == task.task_id)
        .expect("terminal typed provider task is projected");
    let duplicate = attachment
        .client
        .task_control(
            surface_request_id(),
            surface::TaskControlAction::Stop {
                fence: surface::SurfaceTaskFence {
                    task_id: terminal_task.task_id.clone(),
                    task_revision: terminal_task.revision,
                    background_owner: terminal_task.background_fence.clone(),
                },
            },
        )
        .expect("duplicate typed task stop returns typed mutation");
    assert!(matches!(
        duplicate,
        surface::MutationReply::Uncommitted { .. }
    ));
    host.shutdown().expect("shutdown typed task stop host");
}

/// The subagent patches and the task patches that set `status`, of the
/// batches a parent's subscription has seen so far.
fn subagent_terminals_seen(
    subscription: &mut surface::SurfaceSubscriptionReceiver,
    task_id: &surface::SurfaceTaskId,
    subagent_id: &surface::SurfaceSubagentId,
    status: surface::SurfaceTaskStatus,
    seen: &mut (usize, usize),
) {
    while let Some(item) = subscription.try_recv() {
        let surface::SurfaceSubscriptionItem::Batch { batch } = item else {
            continue;
        };
        for envelope in batch.events.as_slice() {
            match &envelope.event {
                surface::SurfaceEvent::Task(surface::TaskPatch::StatusChanged {
                    task_id: changed,
                    status: changed_to,
                    ..
                }) if changed == task_id && *changed_to == status => seen.0 += 1,
                surface::SurfaceEvent::Subagent(
                    surface::SubagentPatch::Completed {
                        subagent_id: ended, ..
                    }
                    | surface::SubagentPatch::Stopped {
                        subagent_id: ended, ..
                    }
                    | surface::SubagentPatch::Settled {
                        subagent_id: ended, ..
                    },
                ) if ended == subagent_id => seen.1 += 1,
                _ => {}
            }
        }
    }
}

/// A person's stop of the agent whose task is `task_id` (the command its
/// `s` key sends), fenced on the task's revision as the parent's surface
/// shows it, and how long the answer kept took. The agent's own reports
/// move that revision on, so one landing between the read and the stop
/// makes the answer stale; the stop is then asked once more, on the
/// revision the surface shows by then.
fn stop_agent_as_a_person(
    attachment: &surface::FreshSurfaceAttachment,
    read_snapshot: impl Fn() -> Arc<surface::SurfaceSnapshot>,
    task_id: &surface::SurfaceTaskId,
) -> (surface::MutationReply<surface::TaskControlOutput>, Duration) {
    let ask = || {
        let task = read_snapshot()
            .tasks
            .iter()
            .find(|task| task.task_id == *task_id)
            .cloned()
            .expect("the agent's task");
        let asked = Instant::now();
        let reply = attachment
            .client
            .task_control(
                surface_request_id(),
                surface::TaskControlAction::Stop {
                    fence: surface::SurfaceTaskFence {
                        task_id: task.task_id.clone(),
                        task_revision: task.revision,
                        background_owner: task.background_fence.clone(),
                    },
                },
            )
            .expect("ask to stop the agent");
        (reply, asked.elapsed())
    };
    let first = ask();
    if matches!(
        &first.0,
        surface::MutationReply::Uncommitted {
            mutation: surface::UncommittedMutation::Stale { .. }
        }
    ) {
        return ask();
    }
    first
}

/// Waits until the parent's surface shows one running agent described as
/// each of `descriptions`, each on its own thread and past its start.
fn kept_agents_under_way(
    read_snapshot: impl Fn() -> Arc<surface::SurfaceSnapshot>,
    descriptions: &[&str],
) -> Vec<surface::SurfaceSubagent> {
    let deadline = Instant::now() + SURFACE_TEST_TIMEOUT;
    loop {
        let snapshot = read_snapshot();
        let agents: Vec<_> = descriptions
            .iter()
            .filter_map(|description| {
                snapshot
                    .subagents
                    .iter()
                    .find(|subagent| {
                        subagent.description.as_str() == *description
                            && subagent.status == surface::SurfaceSubagentStatus::Running
                            && subagent.child_thread_id.is_some()
                            && subagent.revision.get() >= 3
                    })
                    .cloned()
            })
            .collect();
        if agents.len() == descriptions.len() {
            return agents;
        }
        assert!(
            Instant::now() < deadline,
            "the kept agents {descriptions:?} never got under way: {:?}",
            snapshot.subagents
        );
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// Stops the agents a keeping host runs on its threads when the test
/// that started them ends, a panic included, so that the host can end
/// instead of waiting on agents that stream for many seconds.
struct StopsKeptAgents(RuntimeHostHandle);

impl Drop for StopsKeptAgents {
    fn drop(&mut self) {
        let _ = self.0.stop_kept_subagents(Duration::from_secs(5));
    }
}

/// A parent's turn on a host that keeps its children in its process,
/// admitted with `prompt` on a fresh thread, and what stops its agents
/// once the test is done with them.
fn start_keeping_parent_turn(
    host: &RuntimeHost,
    cwd: &std::path::Path,
    prompt: &str,
) -> (
    RuntimeThreadHandle,
    surface::FreshSurfaceAttachment,
    surface::SurfaceOperationId,
    StopsKeptAgents,
) {
    host.handle().keep_subagents_in_process();
    let mut config = surface_test_config(cwd.to_path_buf(), HistoryMode::Record);
    config.approval_mode = ApprovalMode::FullAuto;
    let thread = host
        .start_thread(config, "a keeping parent")
        .expect("start parent thread");
    let attachment = fresh_surface_attachment_with_capabilities(
        &thread.surface(),
        BTreeSet::from([
            surface::SurfaceCapability::ReadSnapshot,
            surface::SurfaceCapability::SubmitOperation,
            surface::SurfaceCapability::ControlBoundOperation,
            surface::SurfaceCapability::ManageTask,
        ]),
    );
    let reserved = committed_surface_value(
        attachment
            .client
            .reserve_operation(
                surface_request_id(),
                surface_user_turn_intent(&attachment.baseline.snapshot, prompt),
            )
            .expect("reserve the parent's turn"),
    );
    let admitted = committed_surface_value(
        attachment
            .client
            .admit_reserved(
                surface_request_id(),
                reserved.operation_id.clone(),
                reserved.lease.lease_id,
            )
            .expect("admit the parent's turn"),
    );
    assert!(
        matches!(admitted, surface::AdmissionOutput::Admitted { .. }),
        "the parent's turn was queued"
    );
    (
        thread,
        attachment,
        reserved.operation_id,
        StopsKeptAgents(host.handle()),
    )
}

/// How the parent's surface shows the agent whose task is `task_id`, once
/// its record and its row there have both ended.
fn kept_agent_end(
    registry: &crate::tasks::TaskRegistry,
    read_snapshot: impl Fn() -> Arc<surface::SurfaceSnapshot>,
    task_id: &surface::SurfaceTaskId,
    within: Duration,
) -> (
    crate::tasks::TaskRecord,
    surface::SurfaceTask,
    surface::SurfaceSubagent,
) {
    let deadline = Instant::now() + within;
    loop {
        let record = registry.get(task_id.as_str()).expect("the agent's record");
        let snapshot = read_snapshot();
        let task = snapshot
            .tasks
            .iter()
            .find(|task| task.task_id == *task_id)
            .cloned()
            .expect("the agent's task on the parent's surface");
        let subagent = snapshot
            .subagents
            .iter()
            .find(|subagent| subagent.task_id == *task_id)
            .cloned()
            .expect("the agent on the parent's surface");
        if !record.status.is_active() && task.completed_at.is_some() {
            return (record, task, subagent);
        }
        assert!(
            Instant::now() < deadline,
            "the agent did not end: record {:?} {:?}, parent's surface {:?} {:?}",
            record.status,
            record.error,
            task.status,
            subagent.status
        );
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// A person's stop of a sync agent the TUI keeps on a thread of its
/// process: the turn waiting on it is told it was stopped and goes on,
/// and so does the agent that turn started before it.
#[test]
fn stopping_a_kept_sync_subagent_leaves_its_parent_turn_running() {
    let cwd = tempfile::tempdir().unwrap();
    let host = RuntimeHost::start().expect("start kept sync subagent stop host");
    let (thread, attachment, operation_id, _stops_agents) = start_keeping_parent_turn(
        &host,
        cwd.path(),
        "subagent async_then_sync mock_stream_delay_ms 30000",
    );
    let surface = thread.surface();
    let read_snapshot = || {
        fresh_surface_attachment_with_capabilities(
            &surface,
            BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
        )
        .baseline
        .snapshot
    };
    let registry = thread.task_registry();
    let agents = kept_agents_under_way(read_snapshot, &["async child", "sync child"]);
    let (sibling, sync_agent) = (&agents[0], &agents[1]);

    let (reply, _) = stop_agent_as_a_person(&attachment, read_snapshot, &sync_agent.task_id);
    match &reply {
        surface::MutationReply::Committed { value, .. } => {
            assert_eq!(value.task.status, surface::SurfaceTaskStatus::Running);
        }
        surface::MutationReply::Uncommitted { mutation } => {
            panic!("the stop was refused: {mutation:?}")
        }
        surface::MutationReply::Deferred { .. } => panic!("the stop was deferred"),
    }
    let (record, task, shown) = kept_agent_end(
        &registry,
        read_snapshot,
        &sync_agent.task_id,
        Duration::from_secs(5),
    );
    assert_eq!(record.status, TaskStatus::Stopped, "{:?}", record.error);
    assert_eq!(task.status, surface::SurfaceTaskStatus::Stopped);
    assert_eq!(shown.status, surface::SurfaceSubagentStatus::Cancelled);

    // The turn is told its agent was stopped and goes on to its next
    // model call; a turn that ended with it would not have made one.
    let deadline = Instant::now() + Duration::from_secs(5);
    let snapshot = loop {
        let snapshot = read_snapshot();
        let went_on = snapshot.items.iter().any(|item| {
            matches!(
                item,
                surface::SurfaceItem::AssistantMessage { text, .. }
                    if text.as_str() == "Mock completed after tool execution."
            )
        });
        let ended = snapshot
            .foreground_operation
            .as_ref()
            .is_none_or(|operation| operation.terminal.is_some());
        if went_on || ended {
            break snapshot;
        }
        assert!(
            Instant::now() < deadline,
            "the parent's turn neither went on nor ended"
        );
        std::thread::sleep(Duration::from_millis(10));
    };
    assert!(
        snapshot
            .foreground_operation
            .as_ref()
            .is_some_and(|operation| operation.operation_id == operation_id
                && operation.terminal.is_none()),
        "the parent's turn has ended: {:?}",
        snapshot
            .foreground_operation
            .as_ref()
            .map(|operation| &operation.terminal)
    );
    assert_eq!(
        registry
            .get(sibling.task_id.as_str())
            .expect("the async agent's record")
            .status,
        TaskStatus::Running
    );
    assert_eq!(
        snapshot
            .subagents
            .iter()
            .find(|subagent| subagent.subagent_id == sibling.subagent_id)
            .map(|subagent| subagent.status),
        Some(surface::SurfaceSubagentStatus::Running)
    );

    let _ = attachment
        .client
        .cancel_operation(surface_request_id(), operation_id.clone());
    let _ = attachment
        .client
        .wait_operation_terminal(surface_request_id(), operation_id);
    // What the turn read of the call.
    let told: Vec<_> = thread
        .read_surface_history()
        .expect("the parent's conversation")
        .into_iter()
        .filter_map(|message| match message {
            surface::SurfaceHistoryMessage::Tool { content, .. } => {
                Some(content.as_str().to_string())
            }
            _ => None,
        })
        .collect();
    assert!(
        told.iter().any(|content| content.contains(
            "the person using DeepAnvil stopped this subagent from the Agents panel; it was not stopped by you and it did not fail. Do not start it again unless they ask."
        )),
        "{told:?}"
    );
    host.shutdown()
        .expect("shutdown kept sync subagent stop host");
}

/// The `task_stop` tool's stop of a sync agent the TUI keeps is not a
/// person's: the agent reads cancelled, and the turn waiting on it ends
/// cancelled with it, as before a person could stop one agent.
#[test]
fn a_tools_stop_of_a_kept_sync_subagent_ends_the_turn_waiting_on_it() {
    let cwd = tempfile::tempdir().unwrap();
    let host = RuntimeHost::start().expect("start kept sync subagent tool stop host");
    let (thread, _attachment, operation_id, _stops_agents) = start_keeping_parent_turn(
        &host,
        cwd.path(),
        "subagent sync mock_stream_delay_ms 30000",
    );
    let surface = thread.surface();
    let read_snapshot = || {
        fresh_surface_attachment_with_capabilities(
            &surface,
            BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
        )
        .baseline
        .snapshot
    };
    let registry = thread.task_registry();
    let agent = kept_agents_under_way(read_snapshot, &["mock_stream_delay_ms 30000"]).remove(0);

    // What the `task_stop` tool asks of the registry.
    registry
        .request_stop(agent.task_id.as_str())
        .expect("the tool's stop");

    let (record, _, _) = kept_agent_end(
        &registry,
        read_snapshot,
        &agent.task_id,
        Duration::from_secs(5),
    );
    assert_eq!(record.status, TaskStatus::Stopped, "{:?}", record.error);
    assert_eq!(
        record.result.as_deref(),
        Some(crate::agent_controller::AGENT_CANCELLED)
    );
    let deadline = Instant::now() + Duration::from_secs(5);
    let (snapshot, terminal) = loop {
        let snapshot = read_snapshot();
        let terminal = snapshot
            .foreground_operation
            .iter()
            .chain(&snapshot.operation_history)
            .find(|operation| operation.operation_id == operation_id)
            .and_then(|operation| operation.terminal.clone());
        if let Some(terminal) = terminal {
            break (snapshot, terminal);
        }
        assert!(
            Instant::now() < deadline,
            "the parent's turn did not end with its agent"
        );
        std::thread::sleep(Duration::from_millis(10));
    };
    assert!(
        matches!(
            terminal.terminal,
            surface::OperationTerminal::Cancelled { .. }
        ),
        "the parent's turn ended cancelled: {:?}",
        terminal.terminal
    );
    assert!(
        !snapshot.items.iter().any(|item| matches!(
            item,
            surface::SurfaceItem::AssistantMessage { text, .. }
                if text.as_str() == "Mock completed after tool execution."
        )),
        "the turn made no model call after its agent was stopped"
    );
    let told: Vec<_> = thread
        .read_surface_history()
        .expect("the parent's conversation")
        .into_iter()
        .filter_map(|message| match message {
            surface::SurfaceHistoryMessage::Tool { content, .. } => {
                Some(content.as_str().to_string())
            }
            _ => None,
        })
        .collect();
    assert!(
        !told
            .iter()
            .any(|content| content.contains("stopped this subagent from the Agents panel")),
        "{told:?}"
    );
    host.shutdown()
        .expect("shutdown kept sync subagent tool stop host");
}

/// A kept agent that is already being stopped, by the `task_stop` tool or
/// by its parent's interrupt, is not a person's stop: a person's `s` in
/// that window is answered, and the agent still ends cancelled.
#[test]
fn a_kept_subagent_already_stopping_is_not_relabelled_by_a_persons_stop() {
    let cwd = tempfile::tempdir().unwrap();
    let host = RuntimeHost::start().expect("start already stopping subagent host");
    let (thread, attachment, operation_id, _stops_agents) = start_keeping_parent_turn(
        &host,
        cwd.path(),
        "subagent async mock_stream_slow_cancel_ms 3000",
    );
    let surface = thread.surface();
    let read_snapshot = || {
        fresh_surface_attachment_with_capabilities(
            &surface,
            BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
        )
        .baseline
        .snapshot
    };
    let registry = thread.task_registry();
    let agent =
        kept_agents_under_way(read_snapshot, &["mock_stream_slow_cancel_ms 3000"]).remove(0);

    // What the `task_stop` tool asks of the registry.
    registry
        .request_stop(agent.task_id.as_str())
        .expect("the tool's stop");
    let record = registry.get(agent.task_id.as_str()).expect("the record");
    assert!(record.stop_requested && record.status.is_active());

    let (reply, _) = stop_agent_as_a_person(&attachment, read_snapshot, &agent.task_id);
    match &reply {
        surface::MutationReply::Committed { value, .. } => {
            assert_eq!(value.task.status, surface::SurfaceTaskStatus::Running);
        }
        surface::MutationReply::Uncommitted { mutation } => {
            panic!("the stop was refused: {mutation:?}")
        }
        surface::MutationReply::Deferred { .. } => panic!("the stop was deferred"),
    }
    let (record, task, shown) = kept_agent_end(
        &registry,
        read_snapshot,
        &agent.task_id,
        Duration::from_secs(10),
    );
    assert_eq!(record.status, TaskStatus::Stopped, "{:?}", record.error);
    assert_eq!(
        record.result.as_deref(),
        Some(crate::agent_controller::AGENT_CANCELLED)
    );
    assert_eq!(task.status, surface::SurfaceTaskStatus::Cancelled);
    assert_eq!(shown.status, surface::SurfaceSubagentStatus::Cancelled);
    assert_ne!(
        shown
            .subagent_activity_history
            .last()
            .map(|entry| entry.activity.as_str()),
        Some("stopped by user")
    );

    let _ = attachment
        .client
        .cancel_operation(surface_request_id(), operation_id.clone());
    let _ = attachment
        .client
        .wait_operation_terminal(surface_request_id(), operation_id);
    host.shutdown()
        .expect("shutdown already stopping subagent host");
}

/// A kept agent whose record has ended while its row still runs (its end
/// is on its way to the parent) is answered as already ended, and is not
/// remembered as a person's stop: its row ends as the agent did. Its
/// sibling keeps the parent's turn waiting, so the turn is still running.
#[test]
fn a_kept_subagent_whose_record_has_ended_is_answered_already_terminal() {
    let cwd = tempfile::tempdir().unwrap();
    let host = RuntimeHost::start().expect("start ended record subagent host");
    let (thread, attachment, operation_id, _stops_agents) = start_keeping_parent_turn(
        &host,
        cwd.path(),
        "subagent batch async mock_stream_slow_cancel_ms 3000",
    );
    let surface = thread.surface();
    let read_snapshot = || {
        fresh_surface_attachment_with_capabilities(
            &surface,
            BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
        )
        .baseline
        .snapshot
    };
    let registry = thread.task_registry();
    let agent =
        kept_agents_under_way(read_snapshot, &["mock_stream_slow_cancel_ms 3000"]).remove(0);

    registry
        .stop(agent.task_id.as_str(), "Task stopped".to_string())
        .expect("end the agent's record");
    // The agent reports its stream's start and then waits; its task's
    // revision holds still from then on. That report is its fourth,
    // after its start, its thread and its turn, and changes nothing but
    // the revisions, so it is waited for by the agent's revision: a quiet
    // spell is no sign of it, as a loaded machine can send it later.
    let deadline = Instant::now() + SURFACE_TEST_TIMEOUT;
    let before = loop {
        let snapshot = read_snapshot();
        let streaming = snapshot
            .subagents
            .iter()
            .any(|subagent| subagent.task_id == agent.task_id && subagent.revision.get() >= 4);
        if streaming {
            break snapshot
                .tasks
                .iter()
                .find(|task| task.task_id == agent.task_id)
                .map(|task| (task.revision, task.status))
                .expect("the agent's task");
        }
        assert!(
            Instant::now() < deadline,
            "the agent never reported its stream's start"
        );
        std::thread::sleep(Duration::from_millis(10));
    };
    assert_eq!(before.1, surface::SurfaceTaskStatus::Running);

    let (reply, _) = stop_agent_as_a_person(&attachment, read_snapshot, &agent.task_id);
    let surface::MutationReply::Uncommitted {
        mutation: surface::UncommittedMutation::Invalid { error, .. },
    } = reply
    else {
        panic!("the stop was not refused");
    };
    assert_eq!(
        error.error().message.as_str(),
        "subagent task is already terminal"
    );
    assert_eq!(
        read_snapshot()
            .tasks
            .iter()
            .find(|task| task.task_id == agent.task_id)
            .map(|task| (task.revision, task.status)),
        Some(before),
        "the answer wrote nothing"
    );
    // Its end, once its turn is cancelled, is its own.
    registry
        .get(agent.task_id.as_str())
        .expect("the agent's record")
        .control
        .cancel
        .cancel();
    let (_, task, shown) = kept_agent_end(
        &registry,
        read_snapshot,
        &agent.task_id,
        Duration::from_secs(10),
    );
    assert_eq!(task.status, surface::SurfaceTaskStatus::Cancelled);
    assert_ne!(
        shown
            .subagent_activity_history
            .last()
            .map(|entry| entry.activity.as_str()),
        Some("stopped by user")
    );

    let _ = attachment
        .client
        .cancel_operation(surface_request_id(), operation_id.clone());
    let _ = attachment
        .client
        .wait_operation_terminal(surface_request_id(), operation_id);
    host.shutdown()
        .expect("shutdown ended record subagent host");
}

/// Makes `cwd` a repository with one commit, which a worktree needs.
fn a_repository_with_a_commit(cwd: &std::path::Path) {
    let git = |args: &[&str]| {
        let output = std::process::Command::new("git")
            .current_dir(cwd)
            .args(args)
            .output()
            .expect("run git");
        assert!(output.status.success(), "git {args:?}: {output:?}");
    };
    git(&["init", "-q"]);
    git(&["config", "user.email", "deepanvil@example.test"]);
    git(&["config", "user.name", "DeepAnvil Test"]);
    std::fs::write(cwd.join("file.txt"), "placeholder").unwrap();
    git(&["add", "file.txt"]);
    git(&["commit", "-q", "-m", "seed"]);
}

/// A sync agent that runs in the parent's process without a thread of
/// its own (here, one isolated in a worktree) is shown running as the
/// turn's, but only its parent's cancel reaches it: a person's stop of
/// it is refused, as before the TUI kept its agents, and leaves its
/// record running, not stopping.
#[test]
fn a_persons_stop_of_an_agent_without_a_thread_of_its_own_is_refused() {
    let cwd = tempfile::tempdir().unwrap();
    a_repository_with_a_commit(cwd.path());
    let host = RuntimeHost::start().expect("start threadless subagent stop host");
    let (thread, attachment, operation_id, _stops_agents) = start_keeping_parent_turn(
        &host,
        cwd.path(),
        "subagent worktree sync mock_stream_delay_ms 30000",
    );
    let surface = thread.surface();
    let read_snapshot = || {
        fresh_surface_attachment_with_capabilities(
            &surface,
            BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
        )
        .baseline
        .snapshot
    };
    let registry = thread.task_registry();
    let deadline = Instant::now() + SURFACE_TEST_TIMEOUT;
    let agent = loop {
        let found = read_snapshot()
            .subagents
            .iter()
            .find(|subagent| {
                subagent.description.as_str() == "mock_stream_delay_ms 30000"
                    && subagent.status == surface::SurfaceSubagentStatus::Running
            })
            .cloned();
        if let Some(agent) = found {
            break agent;
        }
        assert!(
            Instant::now() < deadline,
            "the agent never showed running: {:?}",
            read_snapshot().subagents
        );
        std::thread::sleep(Duration::from_millis(10));
    };
    assert!(
        matches!(
            agent.owner,
            surface::SurfaceSubagentOwner::Generation { .. }
        ),
        "{:?}",
        agent.owner
    );
    let record = registry
        .get(agent.task_id.as_str())
        .expect("the agent's record");
    assert_eq!(record.task_type, deepanvil_core::task_types::TaskType::Subagent);
    assert_eq!(record.worker_pid, None);
    assert!(!record.control.runs_on_its_own_thread());

    let (reply, _) = stop_agent_as_a_person(&attachment, read_snapshot, &agent.task_id);
    let error = match reply {
        surface::MutationReply::Uncommitted {
            mutation: surface::UncommittedMutation::Invalid { error, .. },
        } => error,
        surface::MutationReply::Uncommitted { mutation } => {
            panic!("the stop was not refused as invalid: {mutation:?}")
        }
        surface::MutationReply::Committed { .. } => panic!("the stop was taken"),
        surface::MutationReply::Deferred { .. } => panic!("the stop was deferred"),
    };
    assert_eq!(
        error.error().message.as_str(),
        "this subagent cannot be stopped independently"
    );
    let record = registry
        .get(agent.task_id.as_str())
        .expect("the agent's record");
    assert_eq!(record.status, TaskStatus::Running);
    assert!(!record.stop_requested);
    assert!(!record.control.cancel.is_cancelled());
    assert_eq!(record.control.stopped_by_person(), None);

    let _ = attachment
        .client
        .cancel_operation(surface_request_id(), operation_id.clone());
    let _ = attachment
        .client
        .wait_operation_terminal(surface_request_id(), operation_id);
    host.shutdown()
        .expect("shutdown threadless subagent stop host");
}

/// An agent the TUI keeps that waits for capacity has not started: no
/// thread, and no row on its parent's surface, so a person has nothing
/// to press `s` on; a stop by its id finds no task there.
#[test]
fn a_queued_kept_subagent_has_no_row_to_stop() {
    let cwd = tempfile::tempdir().unwrap();
    let host = RuntimeHost::start().expect("start queued kept subagent host");
    host.handle().keep_subagents_in_process();
    let mut config = surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record);
    config.approval_mode = ApprovalMode::FullAuto;
    config.subagents.limits.max_running = 1;
    let thread = host
        .start_thread(config, "a queued kept subagent")
        .expect("start parent thread");
    let surface = thread.surface();
    let attachment = fresh_surface_attachment_with_capabilities(
        &surface,
        BTreeSet::from([
            surface::SurfaceCapability::ReadSnapshot,
            surface::SurfaceCapability::SubmitOperation,
            surface::SurfaceCapability::ControlBoundOperation,
            surface::SurfaceCapability::ManageTask,
        ]),
    );
    let reserved = committed_surface_value(
        attachment
            .client
            .reserve_operation(
                surface_request_id(),
                surface_user_turn_intent(
                    &attachment.baseline.snapshot,
                    "subagent batch async mock_stream_delay_ms 30000",
                ),
            )
            .expect("reserve the parent's turn"),
    );
    let admitted = committed_surface_value(
        attachment
            .client
            .admit_reserved(
                surface_request_id(),
                reserved.operation_id.clone(),
                reserved.lease.lease_id,
            )
            .expect("admit the parent's turn"),
    );
    assert!(
        matches!(admitted, surface::AdmissionOutput::Admitted { .. }),
        "the parent's turn was queued"
    );
    let read_snapshot = || {
        fresh_surface_attachment_with_capabilities(
            &surface,
            BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
        )
        .baseline
        .snapshot
    };
    let registry = thread.task_registry();

    // One agent runs; the other waits for its place.
    let running = kept_agents_under_way(read_snapshot, &["mock_stream_delay_ms 30000"]);
    let deadline = Instant::now() + SURFACE_TEST_TIMEOUT;
    let queued = loop {
        let records = registry.records_snapshot().expect("the records");
        if let Some(queued) = records.into_iter().find(|record| {
            record.task_type == deepanvil_core::task_types::TaskType::Subagent
                && record.status == TaskStatus::Queued
        }) {
            break queued;
        }
        assert!(Instant::now() < deadline, "no agent waited for its place");
        std::thread::sleep(Duration::from_millis(10));
    };
    assert_ne!(queued.id, running[0].task_id.as_str());
    // Its record says it gets a thread of its own before it has one.
    assert!(queued.control.gets_a_thread_of_its_own());
    assert!(!queued.control.runs_on_its_own_thread());
    let snapshot = read_snapshot();
    assert!(
        snapshot
            .tasks
            .iter()
            .all(|task| task.task_id.as_str() != queued.id),
        "a waiting agent has a task row"
    );
    assert!(
        snapshot
            .subagents
            .iter()
            .all(|subagent| subagent.task_id.as_str() != queued.id),
        "a waiting agent has an agent row"
    );
    assert_eq!(snapshot.subagents.len(), 1, "{:?}", snapshot.subagents);

    let reply = attachment
        .client
        .task_control(
            surface_request_id(),
            surface::TaskControlAction::Stop {
                fence: surface::SurfaceTaskFence {
                    task_id: surface::SurfaceTaskId::try_new(queued.id.clone())
                        .expect("the waiting agent's id"),
                    task_revision: surface::TaskRevision::try_new(1).expect("a revision"),
                    background_owner: None,
                },
            },
        )
        .expect("ask to stop the waiting agent");
    let surface::MutationReply::Uncommitted {
        mutation: surface::UncommittedMutation::Invalid { error, .. },
    } = reply
    else {
        panic!("the stop was not refused");
    };
    assert_eq!(error.error().message.as_str(), "task does not exist");
    assert_eq!(
        registry.get(&queued.id).expect("the waiting agent").status,
        TaskStatus::Queued
    );

    let _ = attachment
        .client
        .cancel_operation(surface_request_id(), reserved.operation_id.clone());
    let _ = attachment
        .client
        .wait_operation_terminal(surface_request_id(), reserved.operation_id);
    host.shutdown().expect("shutdown queued kept subagent host");
}

#[test]
fn a_running_kept_subagents_record_names_its_thread() {
    let cwd = tempfile::tempdir().unwrap();
    let host = RuntimeHost::start().expect("start host");
    let release = ReleaseMarker(cwd.path().join("release"));
    let child_prompt = format!("mock_stream_release_marker {}", release.0.display());
    let (thread, attachment, operation_id, _stops_agents) =
        start_keeping_parent_turn(&host, cwd.path(), &format!("subagent async {child_prompt}"));
    let surface = thread.surface();
    let read_snapshot = || {
        fresh_surface_attachment_with_capabilities(
            &surface,
            BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
        )
        .baseline
        .snapshot
    };
    let agent = kept_agents_under_way(read_snapshot, &[&child_prompt]).remove(0);
    let thread_id = agent.child_thread_id.expect("running agent's thread");
    let thread_id = uuid::Uuid::from_bytes(*thread_id.as_bytes()).to_string();
    let registry = thread.task_registry();
    let running = registry
        .get(agent.task_id.as_str())
        .expect("running record");

    release.release();
    attachment
        .client
        .wait_operation_terminal(surface_request_id(), operation_id)
        .expect("wait for parent turn");
    let ended = registry.get(agent.task_id.as_str()).expect("ended record");
    host.shutdown().expect("shutdown host");

    assert_eq!(running.status, TaskStatus::Running);
    assert_eq!(
        running.subagent_child_thread_id.as_deref(),
        Some(thread_id.as_str())
    );
    assert_eq!(ended.status, TaskStatus::Completed);
    assert_eq!(
        ended.subagent_child_thread_id.as_deref(),
        Some(thread_id.as_str())
    );
}

fn interrupted_agent_with_held_end(lose_end: bool, terminal_record: bool) {
    let cwd = tempfile::tempdir().unwrap();
    let host = RuntimeHost::start().unwrap();
    let marker_path = cwd.path().join("release");
    let prompt = format!(
        "mock_stream_usage_after_cancel_marker {}",
        marker_path.display()
    );
    let (thread, attachment, operation, _stops) =
        start_keeping_parent_turn(&host, cwd.path(), &format!("subagent async {prompt}"));
    let marker = ReleaseMarker(marker_path);
    let surface = thread.surface();
    let read = || fresh_surface_attachment(&surface).baseline.snapshot;
    let mut subscription = surface
        .claim_subscription(&attachment.subscription)
        .unwrap();
    let agent = kept_agents_under_way(read, &[&prompt]).remove(0);
    interrupt_parent_turn(&attachment, &operation);
    let registry = thread.task_registry();
    let snapshot = read();
    assert!(snapshot.foreground_operation.is_none());
    let running = &snapshot.subagents[0];
    assert_eq!(running.status, surface::SurfaceSubagentStatus::Running);
    assert!(
        registry
            .get(agent.task_id.as_str())
            .unwrap()
            .status
            .is_active()
    );
    if lose_end {
        let control = registry.get(agent.task_id.as_str()).unwrap().control;
        control.mark_end_reported();
        registry
            .fail(agent.task_id.as_str(), "lost terminal receipt".into())
            .unwrap();
        let (record, task, shown) =
            kept_agent_end(&registry, read, &agent.task_id, Duration::from_secs(5));
        assert_eq!(record.status, TaskStatus::Failed);
        assert_eq!(task.status, surface::SurfaceTaskStatus::Failed);
        assert_eq!(shown.status, surface::SurfaceSubagentStatus::Failed);
        assert_eq!(
            shown.error.as_ref().unwrap().as_str(),
            "lost terminal receipt"
        );
        let settled = read();
        assert!(
            settled
                .subagents
                .iter()
                .all(|row| row.status != surface::SurfaceSubagentStatus::Running)
        );
        std::thread::sleep(SUBAGENT_RELAY_POLL_INTERVAL * 4);
        assert_eq!(read().cursor, settled.cursor);
        let mut seen = (0, 0);
        subagent_terminals_seen(
            &mut subscription,
            &agent.task_id,
            &agent.subagent_id,
            task.status,
            &mut seen,
        );
        assert_eq!(seen, (1, 1));
        control.reset_simulated_end_report();
        marker.release();
        let deadline = Instant::now() + SURFACE_TEST_TIMEOUT;
        while !control.end_reported() {
            assert!(
                Instant::now() < deadline,
                "child never finished reporting its own end"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(read().cursor, settled.cursor);
        subagent_terminals_seen(
            &mut subscription,
            &agent.task_id,
            &agent.subagent_id,
            task.status,
            &mut seen,
        );
        assert_eq!(seen, (1, 1));
        host.shutdown().unwrap();
    } else {
        if terminal_record {
            registry
                .stop(agent.task_id.as_str(), "parent interrupted".into())
                .unwrap();
            let ended = registry.get(agent.task_id.as_str()).unwrap();
            assert!(ended.control.runs_on_its_own_thread() && !ended.control.end_reported());
        }
        std::thread::sleep(SUBAGENT_SETTLE_GRACE + SUBAGENT_RELAY_POLL_INTERVAL * 4);
        let before_release = read().subagents[0].clone();
        marker.release();
        let (_, task, shown) =
            kept_agent_end(&registry, read, &agent.task_id, Duration::from_secs(5));
        assert_eq!(task.status, surface::SurfaceTaskStatus::Cancelled);
        assert_eq!(shown.status, surface::SurfaceSubagentStatus::Cancelled);
        assert!(shown.source.source_sequence > running.source.source_sequence);
        let mut seen = (0, 0);
        subagent_terminals_seen(
            &mut subscription,
            &agent.task_id,
            &agent.subagent_id,
            task.status,
            &mut seen,
        );
        host.shutdown().unwrap();
        assert_eq!(before_release, *running);
        assert_eq!(seen, (1, 1));
    }
}

#[test]
fn an_agent_whose_end_was_lost_is_settled_from_its_record_when_idle() {
    interrupted_agent_with_held_end(true, true);
}

#[test]
fn a_live_kept_agent_of_an_ended_generation_is_left_alone() {
    interrupted_agent_with_held_end(false, false);
}

#[test]
fn fix4_quitting_waits_for_the_stopped_agents_commit_before_sealing_main() {
    let cwd = tempfile::tempdir().unwrap();
    let host = RuntimeHost::start().unwrap();
    let marker = ReleaseMarker(cwd.path().join("finish-cancelled-agent"));
    let prompt = format!(
        "mock_stream_usage_after_cancel_marker {}",
        marker.0.display()
    );
    let (thread, attachment, parent, _cleanup) =
        start_keeping_parent_turn(&host, cwd.path(), &format!("subagent async {prompt}"));
    let surface = thread.surface();
    let read = || fresh_surface_attachment(&surface).baseline.snapshot;
    let agent = kept_agents_under_way(read, &[&prompt]).remove(0);
    let path = crate::history::SessionStore::new()
        .load_session(thread.thread_id())
        .unwrap()
        .path;
    let baseline = attachment.baseline.cursor.clone();
    let (reached, held) = mpsc::sync_channel(1);
    let (release, gate) = mpsc::channel();
    held_agent_ends_before_ingress()
        .lock()
        .unwrap()
        .insert(agent.task_id.as_str().to_owned(), (reached, gate));
    interrupt_parent_turn(&attachment, &parent);
    marker.release();
    held.recv_timeout(SURFACE_TEST_TIMEOUT)
        .expect("end held before ledger ingress");
    assert!(
        !thread
            .task_registry()
            .get(agent.task_id.as_str())
            .unwrap()
            .status
            .is_active()
    );
    assert_eq!(
        read().subagents[0].status,
        surface::SurfaceSubagentStatus::Running
    );
    let handle = host.handle();
    let outstanding = handle.stop_kept_subagents(Duration::from_millis(250));
    if outstanding == 0 {
        thread.shutdown().unwrap();
    }
    release.send(()).unwrap();
    if outstanding != 0 {
        assert_eq!(handle.stop_kept_subagents(Duration::from_secs(5)), 0);
        thread.shutdown().unwrap();
    }
    host.shutdown().unwrap();
    let ledger = surface::JsonlSurfaceCommitLedger::new(path, baseline);
    assert!(ledger.recover_batches().unwrap().committed.iter().any(|batch| batch.events.as_slice().iter().any(|envelope| matches!(&envelope.event, surface::SurfaceEvent::Task(surface::TaskPatch::StatusChanged {task_id,status: surface::SurfaceTaskStatus::Cancelled,..}) if task_id == &agent.task_id))), "saved conversation still shows Running");
    assert_eq!(outstanding, 1);
}

#[test]
fn a_kept_subagent_with_an_ended_record_publishes_its_own_delayed_end() {
    interrupted_agent_with_held_end(false, true);
}

#[test]
fn a_resumed_thread_settles_the_agents_it_lost() {
    const PHASE: &str = "DEEPANVIL_TEST_CRASHED_KEPT_AGENT_PHASE";
    if let Ok(phase) = std::env::var(PHASE) {
        let home = PathBuf::from(std::env::var_os("DEEPANVIL_HOME").unwrap());
        let fixture = home.join("kept-agent.json");
        let host = RuntimeHost::start().unwrap();
        if phase == "crash" {
            let prompt = format!(
                "mock_stream_release_marker {}",
                home.join("unreleased").display()
            );
            let (thread, _, _, _stops) =
                start_keeping_parent_turn(&host, &home, &format!("subagent async {prompt}"));
            let agent = kept_agents_under_way(
                || {
                    fresh_surface_attachment(&thread.surface())
                        .baseline
                        .snapshot
                },
                &[&prompt],
            )
            .remove(0);
            std::fs::write(
                fixture,
                serde_json::to_vec(&(thread.thread_id(), agent.task_id.as_str())).unwrap(),
            )
            .unwrap();
            // Crash with a saved running agent between task-record writes.
            // A Windows replacement can briefly leave tasks.json unavailable.
            let task_session = home.join("task-sessions").join(thread.thread_id());
            let _record_lock =
                deepanvil_platform::fs::ExclusiveFileLock::acquire(&task_session.join("tasks.lock"))
                    .expect("wait for the saved task records before crashing");
            std::process::exit(0);
        }
        let (parent, task_id): (String, String) =
            serde_json::from_slice(&std::fs::read(fixture).unwrap()).unwrap();
        let records: serde_json::Value = serde_json::from_slice(
            &std::fs::read(home.join("task-sessions").join(&parent).join("tasks.json"))
                .unwrap(),
        )
        .unwrap();
        let raw = &records[&task_id];
        if phase != "second" {
            assert_eq!(raw["status"], "running");
            assert!(raw["error"].is_null());
        }
        assert_eq!(raw["registry_owner"]["session"], parent);
        assert!(raw["registry_owner"]["id"].is_string());
        assert_eq!(raw["subagent_execution_started"], true);
        if phase != "nonkeeping" {
            host.handle().keep_subagents_in_process();
        }
        let thread = host
            .start_thread(
                surface_test_config(home.clone(), HistoryMode::Resume(parent)),
                "resume after crash",
            )
            .unwrap();
        let record = thread.task_registry().get(&task_id).unwrap();
        assert_eq!(record.status, TaskStatus::Failed);
        let error = record.error.unwrap();
        assert!(error.contains("execution remains indeterminate"));
        let snapshot = fresh_surface_attachment(&thread.surface())
            .baseline
            .snapshot;
        let row = snapshot
            .subagents
            .iter()
            .find(|row| row.task_id.as_str() == task_id)
            .unwrap();
        if phase == "nonkeeping" {
            std::thread::sleep(SUBAGENT_RELAY_POLL_INTERVAL * 4);
            let fresh = fresh_surface_attachment(&thread.surface())
                .baseline
                .snapshot;
            assert_eq!(row.status, surface::SurfaceSubagentStatus::Running);
            assert_eq!(fresh.subagents, snapshot.subagents);
            host.shutdown().unwrap();
            return;
        }
        assert_eq!(row.status, surface::SurfaceSubagentStatus::Failed);
        assert_eq!(row.error.as_ref().unwrap().as_str(), error);
        assert!(
            snapshot
                .subagents
                .iter()
                .all(|row| row.status != surface::SurfaceSubagentStatus::Running)
        );
        let queue = thread
            .prompt_queue(crate::prompt_queue::PromptQueueAction::List)
            .unwrap();
        assert!(!queue.paused && queue.items.is_empty());
        let (events, observed) = mpsc::channel();
        thread.set_prompt_queue_event_observer(Arc::new(
            move |event: &deepanvil_core::event_schema::EventEnvelope| {
                let _ = events.send(event.event_type);
                Ok(())
            },
        ));
        assert!(
            matches!(
                observed.recv_timeout(SUBAGENT_RELAY_POLL_INTERVAL * 8),
                Err(mpsc::RecvTimeoutError::Timeout)
            ),
            "resume started a turn"
        );
        let fresh = fresh_surface_attachment(&thread.surface())
            .baseline
            .snapshot;
        assert!(fresh.foreground_operation.is_none());
        assert_eq!(fresh.operation_history, snapshot.operation_history);
        assert_eq!(
            thread
                .task_registry()
                .get(&task_id)
                .unwrap()
                .result_delivery,
            crate::tasks::ResultDelivery::Pending
        );
        if phase == "second" {
            let path = home.join("person-turn.jsonl");
            let result = thread
                .start_turn(
                    HostedTurnRequest::new("mock_echo_task_notifications"),
                    std::fs::File::create(&path).unwrap(),
                )
                .unwrap()
                .wait();
            assert_eq!(
                result.outcome(),
                &OperationOutcome::Completed(RunStatus::Success)
            );
            let response = std::fs::read_to_string(path).unwrap();
            let reply: String = response
                .lines()
                .map(|line| {
                    serde_json::from_str::<deepanvil_core::event_schema::EventEnvelope>(line)
                        .unwrap()
                })
                .filter(|event| {
                    event.event_type
                        == deepanvil_core::event_schema::EventType::AssistantMessageDelta
                })
                .map(|event| event.payload["text"].as_str().unwrap().to_owned())
                .collect();
            assert!(
                reply.starts_with("<task-notification>")
                    && reply.contains(&task_id)
                    && reply.contains(&error),
                "first model call did not receive the failure: {reply:?}"
            );
            assert_eq!(
                thread
                    .task_registry()
                    .get(&task_id)
                    .unwrap()
                    .result_delivery,
                crate::tasks::ResultDelivery::Delivered
            );
        }
        host.shutdown().unwrap();
        return;
    }
    for phases in [&["crash", "resume", "second"][..], &["crash", "nonkeeping"]] {
        let home = tempfile::tempdir().unwrap();
        for phase in phases {
            let status = Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "runtime_host::tests::a_resumed_thread_settles_the_agents_it_lost",
                    "--nocapture",
                    "--test-threads=1",
                ])
                .env(PHASE, phase)
                .env("DEEPANVIL_HOME", home.path())
                .env(crate::test_home_guard::FIXTURE_HOME, home.path())
                .env_remove("DEEPANVIL_HOME")
                .env_remove("DEEPANVIL_INVOKED_AS")
                .env_remove("DEEPANVIL_NPM_BRIDGE")
                .status()
                .unwrap();
            assert!(status.success(), "{phase} child: {status}");
        }
    }
}

/// A person's stop of one agent the TUI keeps on a thread of its process
/// (its `s` key ends in this command) while the turn that started it runs.
/// The answer comes at once; the agent ends stopped on its record, in its
/// own conversation and, once, on the parent's surface; the other agent
/// and the parent's turn go on.
#[test]
fn a_person_can_stop_one_kept_subagent() {
    let cwd = tempfile::tempdir().unwrap();
    let host = RuntimeHost::start().expect("start kept subagent stop host");
    let host_handle = host.handle();
    host_handle.keep_subagents_in_process();
    let mut config = surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record);
    config.approval_mode = ApprovalMode::FullAuto;
    let thread = host
        .start_thread(config, "stop one kept subagent")
        .expect("start parent thread");
    let surface = thread.surface();
    let attachment = fresh_surface_attachment_with_capabilities(
        &surface,
        BTreeSet::from([
            surface::SurfaceCapability::ReadSnapshot,
            surface::SurfaceCapability::SubmitOperation,
            surface::SurfaceCapability::ControlBoundOperation,
            surface::SurfaceCapability::ManageTask,
        ]),
    );
    let mut subscription = surface
        .claim_subscription(&attachment.subscription)
        .expect("claim the parent's subscription");
    let reserved = committed_surface_value(
        attachment
            .client
            .reserve_operation(
                surface_request_id(),
                surface_user_turn_intent(
                    &attachment.baseline.snapshot,
                    "subagent batch async mock_stream_delay_ms 30000",
                ),
            )
            .expect("reserve the parent's turn"),
    );
    let admitted = committed_surface_value(
        attachment
            .client
            .admit_reserved(
                surface_request_id(),
                reserved.operation_id.clone(),
                reserved.lease.lease_id,
            )
            .expect("admit the parent's turn"),
    );
    assert!(
        matches!(admitted, surface::AdmissionOutput::Admitted { .. }),
        "the parent's turn was queued"
    );
    let read_snapshot = || {
        fresh_surface_attachment_with_capabilities(
            &surface,
            BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
        )
        .baseline
        .snapshot
    };
    let registry = thread.task_registry();

    // Both agents are under way: each runs on its own thread and has
    // reported past its start, so the stop ends a turn that ran.
    let deadline = Instant::now() + SURFACE_TEST_TIMEOUT;
    let (first, second) = loop {
        let snapshot = read_snapshot();
        let mut running: Vec<_> = snapshot
            .subagents
            .iter()
            .filter(|subagent| {
                subagent.status == surface::SurfaceSubagentStatus::Running
                    && subagent.child_thread_id.is_some()
                    && subagent.revision.get() >= 3
            })
            .cloned()
            .collect();
        if running.len() == 2 {
            running.sort_by(|left, right| left.task_id.as_str().cmp(right.task_id.as_str()));
            let second = running.pop().expect("two agents");
            break (running.pop().expect("two agents"), second);
        }
        assert!(
            Instant::now() < deadline,
            "two kept agents never got under way: {:?}",
            snapshot.subagents
        );
        std::thread::sleep(Duration::from_millis(10));
    };
    assert!(matches!(
        first.owner,
        surface::SurfaceSubagentOwner::Generation { .. }
    ));
    let mut seen = (0, 0);
    subagent_terminals_seen(
        &mut subscription,
        &first.task_id,
        &first.subagent_id,
        surface::SurfaceTaskStatus::Stopped,
        &mut seen,
    );

    let (reply, answered_in) =
        stop_agent_as_a_person(&attachment, read_snapshot, &first.task_id);
    match &reply {
        // While the turn runs, the answer writes no stop: one task
        // refresh, the task still running. The agent's own end does.
        surface::MutationReply::Committed { mutation, value } => {
            assert_eq!(value.task.status, surface::SurfaceTaskStatus::Running);
            assert!(
                matches!(
                    mutation.acknowledgements.as_slice(),
                    [surface::MutationCommitAck::ThreadLocalCursor {
                        family: surface::SurfaceFactFamily::Task,
                        ..
                    }]
                ),
                "{:?}",
                mutation.acknowledgements
            );
        }
        surface::MutationReply::Uncommitted { mutation } => {
            panic!("the stop was refused: {mutation:?}")
        }
        surface::MutationReply::Deferred { .. } => panic!("the stop was deferred"),
    }
    assert!(
        answered_in < Duration::from_millis(500),
        "the stop was answered after {answered_in:?}"
    );

    let deadline = Instant::now() + Duration::from_secs(5);
    let (record, snapshot) = loop {
        let record = registry
            .get(first.task_id.as_str())
            .expect("the first agent's record");
        let snapshot = read_snapshot();
        let shown = snapshot
            .tasks
            .iter()
            .find(|candidate| candidate.task_id == first.task_id)
            .map(|candidate| candidate.status);
        if !record.status.is_active() && shown == Some(surface::SurfaceTaskStatus::Stopped) {
            break (record, snapshot);
        }
        assert!(
            Instant::now() < deadline,
            "the first agent did not end stopped: record {:?} {:?}, parent's surface {shown:?}",
            record.status,
            record.error
        );
        std::thread::sleep(Duration::from_millis(10));
    };
    assert_eq!(record.status, TaskStatus::Stopped, "{:?}", record.error);
    assert_eq!(record.error, None);
    assert!(record.usage.is_some(), "the agent's usage is kept");
    // What `task_wait`, `task_read_output` and the completion notice
    // give the parent for it.
    assert_eq!(
        record.result.as_deref(),
        Some(
            "the person using DeepAnvil stopped this subagent from the Agents panel; it was not stopped by you and it did not fail. Do not start it again unless they ask."
        )
    );

    // Its own conversation records its turn as cancelled.
    let first_thread = first
        .child_thread_id
        .as_ref()
        .map(|id| uuid::Uuid::from_bytes(*id.as_bytes()).to_string())
        .expect("the first agent's thread");
    let child = host_handle
        .resolve_live_thread(&first_thread)
        .expect("the first agent's thread is live");
    let child_snapshot = fresh_surface_attachment_with_capabilities(
        &child.surface(),
        BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
    )
    .baseline
    .snapshot;
    let child_operations: Vec<_> = child_snapshot
        .foreground_operation
        .iter()
        .chain(&child_snapshot.queued_operations)
        .chain(&child_snapshot.operation_history)
        .collect();
    assert_eq!(child_operations.len(), 1, "{child_operations:?}");
    assert!(
        matches!(
            child_operations[0]
                .terminal
                .as_ref()
                .map(|record| &record.terminal),
            Some(surface::OperationTerminal::Cancelled { .. })
        ),
        "the agent's turn ended cancelled: {:?}",
        child_operations[0].terminal
    );

    // The parent's surface shows it stopped, from one patch of each.
    let shown_task = snapshot
        .tasks
        .iter()
        .find(|candidate| candidate.task_id == first.task_id)
        .expect("the first agent's task on the parent's surface");
    assert_eq!(shown_task.error, None, "a stop is not an error");
    assert_eq!(shown_task.result, None);
    assert!(shown_task.completed_at.is_some());
    let shown = snapshot
        .subagents
        .iter()
        .find(|subagent| subagent.subagent_id == first.subagent_id)
        .expect("the first agent on the parent's surface");
    assert_eq!(shown.status, surface::SurfaceSubagentStatus::Cancelled);
    assert_eq!(shown.error, None, "a stop is not an error");
    assert_eq!(shown.output, None);
    assert_eq!(
        shown
            .subagent_activity_history
            .last()
            .map(|entry| entry.activity.as_str()),
        Some("stopped by user")
    );
    subagent_terminals_seen(
        &mut subscription,
        &first.task_id,
        &first.subagent_id,
        surface::SurfaceTaskStatus::Stopped,
        &mut seen,
    );
    assert_eq!(
        seen,
        (1, 1),
        "(task Stopped patches, subagent terminal patches)"
    );

    // The other agent and the parent's turn go on.
    assert_eq!(
        registry
            .get(second.task_id.as_str())
            .expect("the second agent's record")
            .status,
        TaskStatus::Running
    );
    assert_eq!(
        snapshot
            .subagents
            .iter()
            .find(|subagent| subagent.subagent_id == second.subagent_id)
            .map(|subagent| subagent.status),
        Some(surface::SurfaceSubagentStatus::Running)
    );
    assert_eq!(
        snapshot
            .tasks
            .iter()
            .find(|task| task.task_id == second.task_id)
            .map(|task| task.status),
        Some(surface::SurfaceTaskStatus::Running)
    );
    assert!(
        snapshot
            .foreground_operation
            .as_ref()
            .is_some_and(|operation| operation.operation_id == reserved.operation_id
                && operation.terminal.is_none()),
        "the parent's turn has not ended"
    );

    let _ = attachment
        .client
        .cancel_operation(surface_request_id(), reserved.operation_id.clone());
    let _ = attachment
        .client
        .wait_operation_terminal(surface_request_id(), reserved.operation_id);
    host.shutdown().expect("shutdown kept subagent stop host");
}

fn wait_for_kept_surface_effect<T>(
    thread: &RuntimeThreadHandle,
    mut check: impl FnMut(&surface::SurfaceSnapshot) -> Option<T>,
) -> T {
    let read = || {
        fresh_surface_attachment_with_capabilities(
            &thread.surface(),
            BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
        )
    };
    let mut events = thread
        .surface()
        .claim_subscription(&read().subscription)
        .unwrap();
    let deadline = Instant::now() + SURFACE_TEST_TIMEOUT;
    loop {
        if let Some(value) = check(&read().baseline.snapshot) {
            return value;
        }
        assert!(
            events
                .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                .is_some(),
            "missing committed surface effect on {}",
            thread.thread_id()
        );
    }
}

fn wait_for_kept_queue(
    watch: &mut tokio::sync::watch::Receiver<crate::prompt_queue::PromptQueueSnapshot>,
    predicate: impl Fn(&crate::prompt_queue::PromptQueueSnapshot) -> bool,
) -> crate::prompt_queue::PromptQueueSnapshot {
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap()
        .block_on(async {
            tokio::time::timeout(SURFACE_TEST_TIMEOUT, watch.wait_for(predicate))
                .await
                .expect("missing queue revision")
                .expect("queue watch disconnected")
                .clone()
        })
}

struct KeptQueueTest {
    first: ReleaseMarker,
    _stop: StopsKeptAgents,
    host: RuntimeHost,
    home: tempfile::TempDir,
    main: RuntimeThreadHandle,
    child: RuntimeThreadHandle,
    agent: surface::SurfaceSubagent,
    attachment: surface::FreshSurfaceAttachment,
    events: Mutex<surface::SurfaceSubscriptionReceiver>,
    parent: surface::SurfaceOperationId,
}

impl KeptQueueTest {
    fn start(mode: &str, case: &str) -> Self {
        Self::start_with_parent(&format!("subagent {mode}"), case)
    }

    fn after_parent_failure() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let release = ReleaseMarker(dir.path().join("parent"));
        let test = Self::start_with_parent(
            &format!("mock_stage3_textless_parent {}", release.0.display()),
            "hold",
        );
        release.release();
        let terminal = test
            .attachment
            .client
            .wait_operation_terminal(surface_request_id(), test.parent.clone())
            .unwrap();
        assert!(matches!(
            terminal,
            surface::WaitOperationTerminalResult::Terminal { value }
                if matches!(&value.terminal, surface::OperationTerminal::Failed {
                    class: surface::FailureClass::RuntimeInvariant, message,
                } if message.as_str() == "assistant response did not contain content or tool calls")
        ));
        assert!(matches!(
            test.main.state().unwrap(),
            RuntimeThreadState::Idle
        ));
        test.assert_not_reported();
        test
    }

    fn start_with_parent(parent_prompt: &str, case: &str) -> Self {
        let home = tempfile::tempdir().unwrap();
        let host = RuntimeHost::start().unwrap();
        let first = ReleaseMarker(home.path().join("first"));
        let (main, attachment, parent, stop) = start_keeping_parent_turn(
            &host,
            home.path(),
            &format!("{parent_prompt} mock_stage3 {case} {}", first.0.display()),
        );
        let events = main
            .surface()
            .claim_subscription(&attachment.subscription)
            .unwrap();
        let agent = wait_for_kept_surface_effect(&main, |snapshot| {
            snapshot
                .subagents
                .iter()
                .find(|agent| {
                    agent.child_thread_id.is_some() && (case != "raw" || agent.turn.is_some())
                })
                .cloned()
        });
        let record = main.task_registry().get(agent.task_id.as_str()).unwrap();
        let child = host
            .handle()
            .resolve_live_thread(record.subagent_child_thread_id.as_deref().unwrap())
            .unwrap();
        let test = Self {
            home,
            host,
            main,
            child,
            agent,
            attachment,
            events: Mutex::new(events),
            parent,
            first,
            _stop: stop,
        };
        // The raw path has no typed stream. Its held provider call is fenced
        // by the active raw operation, and cannot complete until release.
        if case == "raw" {
            assert!(matches!(
                test.child.state().unwrap(),
                RuntimeThreadState::Running { .. }
            ));
        } else {
            test.wait_stream(case);
        }
        test.assert_not_reported();
        test
    }

    fn wait_stream(&self, case: &str) {
        let expected = format!("stage3 started {case}");
        wait_for_kept_surface_effect(&self.child, |snapshot| {
            snapshot
                .assistant_streams
                .iter()
                .any(|stream| stream.text.as_str().contains(&expected))
                .then_some(())
        });
    }

    fn record(&self) -> crate::tasks::TaskRecord {
        let registry = self.main.task_registry();
        let bound = registry
            .list()
            .into_iter()
            .filter_map(|task| registry.get(&task.id))
            .filter(|record| {
                record.subagent_child_thread_id.as_deref() == Some(self.child.thread_id())
            });
        let records: Vec<_> = bound.collect();
        assert_eq!(
            records.len(),
            1,
            "multiple records bound to the child: {:?}",
            records.iter().map(|record| &record.id).collect::<Vec<_>>()
        );
        let record = records.into_iter().next().unwrap();
        assert_eq!(record.id, self.agent.task_id.as_str());
        record
    }

    fn reports(&self, messages: &[Message]) -> (Vec<String>, Vec<String>) {
        let mut results = Vec::new();
        let mut notifications = Vec::new();
        for message in messages {
            match message {
                Message::Tool {
                    tool_call_id,
                    content,
                    terminal: Some(terminal),
                    ..
                } if tool_call_id == "mock-tool-1"
                    && terminal.status != deepanvil_core::tool_types::ToolStatus::Running =>
                {
                    results.push(content.clone())
                }
                Message::System { content, .. }
                    if content.starts_with("<task-notification>")
                        && content.contains(self.agent.task_id.as_str()) =>
                {
                    notifications.push(content.clone())
                }
                _ => {}
            }
        }
        (results, notifications)
    }

    fn saved_main(&self) -> crate::thread_store::SessionTranscript {
        crate::thread_store::load_session(self.main.session_id().unwrap()).unwrap()
    }

    fn assert_not_reported(&self) {
        let record = self.record();
        assert!(
            record.status.is_active(),
            "task settled during the drain: {:?} {:?} {:?}",
            record.status,
            record.result,
            record.error
        );
        assert_eq!(record.result_revision, 0);
        assert_eq!(self.reports(&self.saved_main().messages), (vec![], vec![]));
    }

    fn assert_reported(
        &self,
        mode: &str,
        status: TaskStatus,
        output: &str,
        tokens: (u64, u64, u64),
    ) {
        let terminal = self
            .attachment
            .client
            .wait_operation_terminal(surface_request_id(), self.parent.clone())
            .unwrap();
        assert!(matches!(
            terminal,
            surface::WaitOperationTerminalResult::Terminal { .. }
        ));
        assert!(
            self.child
                .subscribe_prompt_queue()
                .borrow()
                .closed
                .is_some()
        );
        let record = self.record();
        assert_eq!(record.status, status);
        assert_eq!(record.result_revision, 1);
        let usage = record.usage.unwrap();
        assert_eq!(
            (usage.input_tokens, usage.output_tokens, usage.cache_tokens),
            tokens
        );
        if status == TaskStatus::Failed {
            assert_eq!(record.error.as_deref(), Some(output));
            assert_eq!(record.result, None);
        } else {
            assert_eq!(record.result.as_deref(), Some(output));
        }
        let shown = fresh_surface_attachment(&self.main.surface())
            .baseline
            .snapshot;
        let task = shown
            .tasks
            .iter()
            .find(|task| task.task_id == self.agent.task_id)
            .unwrap();
        let mut seen = (0, 0);
        subagent_terminals_seen(
            &mut self.events.lock().unwrap(),
            &self.agent.task_id,
            &self.agent.subagent_id,
            task.status,
            &mut seen,
        );
        assert_eq!(seen, (1, 1));
        assert_eq!(
            task.result.as_ref().map(|text| text.as_str()),
            record.result.as_deref()
        );
        assert_eq!(
            task.error.as_ref().map(|text| text.as_str()),
            record.error.as_deref()
        );
        let agent = shown
            .subagents
            .iter()
            .find(|agent| agent.task_id == self.agent.task_id)
            .unwrap();
        assert_eq!(agent.usage, Some(surface_usage_totals(usage)));
        assert_eq!(
            agent.output.as_ref().map(|text| text.as_str()),
            record.result.as_deref()
        );
        assert_eq!(
            agent.error.as_ref().map(|text| text.as_str()),
            record.error.as_deref()
        );
        let live = self.main.snapshot().unwrap();
        let (results, notifications) = self.reports(live.messages());
        if mode == "sync" {
            assert_eq!(results.len(), 1, "{results:?}");
            assert!(results[0].contains(output), "{results:?}");
            assert!(notifications.is_empty(), "{notifications:?}");
        } else {
            assert!(results.is_empty(), "{results:?}");
            assert_eq!(notifications.len(), 1, "{notifications:?}");
            assert!(notifications[0].contains(output), "{notifications:?}");
        }
        assert_eq!(
            self.reports(&self.saved_main().messages),
            (results, notifications)
        );
    }

    fn add(&self, text: impl Into<crate::prompt_queue::PromptQueueInput>) {
        self.child
            .prompt_queue(crate::prompt_queue::PromptQueueAction::Add { input: text.into() })
            .unwrap();
    }

    fn assert_child_inputs(&self, cases: &[&str]) {
        let saved =
            crate::thread_store::load_session(self.child.session_id().unwrap()).unwrap();
        let actual: Vec<_> = saved
            .messages
            .iter()
            .filter_map(|message| {
                let Message::User { content, .. } = message else {
                    return None;
                };
                content
                    .strip_prefix("mock_stage3 ")?
                    .split_whitespace()
                    .next()
            })
            .collect();
        assert_eq!(actual, cases);
    }

    fn assert_child_succeeded(&self, operations: usize) {
        let mut watch = self.child.subscribe_prompt_queue();
        let closed = wait_for_kept_queue(&mut watch, |queue| queue.closed.is_some());
        let snapshot = fresh_surface_attachment(&self.child.surface())
            .baseline
            .snapshot;
        let terminals: Vec<_> = snapshot
            .operation_history
            .iter()
            .map(|operation| operation.terminal.as_ref().map(|record| &record.terminal))
            .collect();
        assert_eq!(terminals.len(), operations, "{terminals:?}");
        for terminal in terminals {
            assert!(
                matches!(terminal, Some(surface::OperationTerminal::Succeeded { .. })),
                "{terminal:?}"
            );
        }
        assert_closed_queue(
            &closed,
            crate::prompt_queue::QueueCloseReason::Finished,
            &[],
        );
    }

    fn assert_late_end(&self, output: &str, tokens: (u64, u64, u64)) {
        let (record, task, agent) = kept_agent_end(
            &self.main.task_registry(),
            || {
                fresh_surface_attachment(&self.main.surface())
                    .baseline
                    .snapshot
            },
            &self.agent.task_id,
            SURFACE_TEST_TIMEOUT,
        );
        assert_eq!(self.record().id, record.id);
        assert_eq!(record.status, TaskStatus::Completed);
        assert_eq!(record.result_revision, 1);
        assert_eq!(record.result.as_deref(), Some(output));
        let usage = record.usage.unwrap();
        assert_eq!(
            (usage.input_tokens, usage.output_tokens, usage.cache_tokens),
            tokens
        );
        assert_eq!(task.status, surface::SurfaceTaskStatus::Completed);
        assert_eq!(agent.status, surface::SurfaceSubagentStatus::Completed);
        assert_eq!(
            agent.output.as_ref().map(|text| text.as_str()),
            Some(output)
        );
        assert_eq!(agent.usage, Some(surface_usage_totals(usage)));
    }

    fn assert_parent_model_received_once(&self, output: &str) {
        let client = &self.attachment.client;
        let before = |snapshot: &surface::SurfaceSnapshot| {
            surface_user_turn_intent(snapshot, "mock_echo_task_notifications")
        };
        for _ in 0..2 {
            let snapshot = fresh_surface_attachment(&self.main.surface())
                .baseline
                .snapshot;
            let reserved = committed_surface_value(
                client
                    .reserve_operation(surface_request_id(), before(&snapshot))
                    .unwrap(),
            );
            committed_surface_value(
                client
                    .admit_reserved(
                        surface_request_id(),
                        reserved.operation_id.clone(),
                        reserved.lease.lease_id,
                    )
                    .unwrap(),
            );
            let terminal = client
                .wait_operation_terminal(surface_request_id(), reserved.operation_id)
                .unwrap();
            assert!(
                matches!(terminal, surface::WaitOperationTerminalResult::Terminal { value }
                if matches!(value.terminal, surface::OperationTerminal::Succeeded { .. }))
            );
        }
        let saved = self.saved_main();
        let (results, notifications) = self.reports(&saved.messages);
        assert!(results.is_empty(), "{results:?}");
        assert_eq!(notifications.len(), 1, "{notifications:?}");
        assert!(notifications[0].contains(output), "{notifications:?}");
        // The mock echoes each notification it receives. Compare each
        // request independently since the next turn sees saved history too.
        let echoes: Vec<_> = saved
            .messages
            .iter()
            .filter_map(|message| match message {
                Message::Assistant {
                    content: Some(content),
                    ..
                } if content.starts_with("<task-notification>") => Some(content.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(echoes, vec![notifications[0].as_str(); 2]);
        assert_eq!(
            self.record().result_delivery,
            crate::tasks::ResultDelivery::Delivered
        );
        let mut seen = (0, 0);
        subagent_terminals_seen(
            &mut self.events.lock().unwrap(),
            &self.agent.task_id,
            &self.agent.subagent_id,
            surface::SurfaceTaskStatus::Completed,
            &mut seen,
        );
        assert_eq!(seen, (1, 1));
    }
}

fn assert_closed_queue(
    queue: &crate::prompt_queue::PromptQueueSnapshot,
    reason: crate::prompt_queue::QueueCloseReason,
    texts: &[&str],
) {
    assert_eq!(
        queue.closed.as_ref().map(|closed| closed.reason),
        Some(reason)
    );
    assert!(queue.dispatch.is_none());
    assert!(!queue.paused);
    assert_eq!(
        queue
            .items
            .iter()
            .map(|item| item.input.text.as_str())
            .collect::<Vec<_>>(),
        texts
    );
}

#[test]
fn kept_agent_shutdown_persists_its_queued_prompt_before_releasing_the_lease() {
    use crate::prompt_queue::{PromptQueueAction, QueueCloseReason};

    crate::history::with_redirected_deepanvil_home("close-kept-agent", |home| {
        let host = RuntimeHost::start().unwrap();
        host.handle().keep_subagents_in_process();
        let config = surface_test_config(home.to_path_buf(), HistoryMode::Record);
        let parent = host.start_thread(config.clone(), "parent").unwrap();
        let child = host
            .handle()
            .start_agent_thread(
                parent.thread_id(),
                parent.thread_id(),
                1,
                deepanvil_core::subagent_types::SubagentType::General,
                "kept-agent".into(),
                parent.task_registry(),
                config,
                "kept agent with a queued prompt",
                None,
            )
            .unwrap();
        let (close, receipt) = mpsc::sync_channel(1);
        // The launcher registers the gate before admitting the first turn.
        child
            .register_task_prompt_queue(
                close,
                CancelToken::new(),
                DelegatedTurnStart {
                    prompt: String::new(),
                    typed: None,
                    headless_root: false,
                    observer: Arc::new(|_: &deepanvil_core::event_schema::EventEnvelope| Ok(())),
                    approval: None,
                    permission: None,
                },
            )
            .unwrap();
        let prompt = "queued at shutdown";
        let queued = child
            .prompt_queue(PromptQueueAction::Add {
                input: prompt.into(),
            })
            .unwrap();
        assert!(queued.closed.is_none());
        assert_eq!(queued.items[0].input.text, prompt);
        let path = crate::thread_store::find_session_path(child.session_id().unwrap(), false)
            .unwrap()
            .unwrap();
        let release_shutdown = hold_after_shutdown_reply_for_test(&child);
        child.shutdown_with_timeout(SURFACE_TEST_TIMEOUT).unwrap();

        let saved = crate::thread_store::read_prompt_queue_snapshot(&path).unwrap();
        assert_closed_queue(&saved, QueueCloseReason::Stopped, &[prompt]);
        assert_eq!(saved.items[0].id, queued.items[0].id);
        let _owner = deepanvil_platform::fs::ExclusiveFileLock::try_acquire(
            &path.with_extension("surface-owner.lock"),
        )
        .expect("shutdown released the recorded agent's lease");
        assert_eq!(
            receipt.try_recv().unwrap().reason,
            QueueCloseReason::Stopped
        );
        drop(release_shutdown);
        host.shutdown().unwrap();
    });
}

#[test]
fn a_kept_agent_outlives_its_parents_failed_turn() {
    let test = KeptQueueTest::after_parent_failure();
    test.first.release();
    test.assert_child_succeeded(1);
    test.assert_late_end("stage3 reply hold", (11, 12, 1));
    test.assert_parent_model_received_once("stage3 reply hold");
    test.host.shutdown().unwrap();
}

#[test]
fn a_childs_prompt_the_model_wrote_counts_nothing_as_typed() {
    // The model writes a subagent's prompt: a `$skill:arg` in it must not
    // be invoked in the child.
    let test = KeptQueueTest::after_parent_failure();
    test.first.release();
    test.assert_child_succeeded(1);
    let saved = crate::thread_store::load_session(test.child.session_id().unwrap()).unwrap();
    // The child's thread opens with its role's instructions; the prompt
    // follows.
    let records: Vec<_> = saved
        .messages
        .iter()
        .filter_map(|message| match message {
            Message::User { content, typed, .. } if content.starts_with("mock_stage3 ") => {
                Some((content.clone(), typed.clone()))
            }
            _ => None,
        })
        .collect();
    assert_eq!(records.len(), 1, "{records:?}");
    assert_eq!(
        records[0].1,
        Some(deepanvil_core::conversation::TypedParts::none()),
        "the child's first prompt records that nothing of it was typed"
    );
    test.host.shutdown().unwrap();
}

#[test]
fn a_kept_agent_takes_a_queued_message_while_main_is_idle() {
    let test = KeptQueueTest::after_parent_failure();
    let before = fresh_surface_attachment(&test.main.surface())
        .baseline
        .snapshot;
    test.add("mock_stage3 last while-main-idle");
    let after = fresh_surface_attachment(&test.main.surface())
        .baseline
        .snapshot;
    assert_eq!(after.operation_history, before.operation_history);
    assert!(after.foreground_operation.is_none());
    test.assert_not_reported();
    test.first.release();
    test.assert_child_succeeded(2);
    test.assert_child_inputs(&["hold", "last"]);
    test.assert_late_end("stage3 reply last", (66, 68, 2));
    test.assert_parent_model_received_once("stage3 reply last");
    test.host.shutdown().unwrap();
}

#[test]
fn a_kept_agents_late_progress_is_dropped_during_the_parents_next_turn() {
    let test = KeptQueueTest::after_parent_failure();
    let parent = ReleaseMarker(test.home.path().join("later-parent"));
    let second = ReleaseMarker(test.home.path().join("second"));
    test.add(format!("mock_stage3 second {}", second.0.display()));
    let client = &test.attachment.client;
    let snapshot = fresh_surface_attachment(&test.main.surface())
        .baseline
        .snapshot;
    let reserved = committed_surface_value(
        client
            .reserve_operation(
                surface_request_id(),
                surface_user_turn_intent(
                    &snapshot,
                    &format!("mock_stage3 hold {}", parent.0.display()),
                ),
            )
            .unwrap(),
    );
    let admitted = committed_surface_value(
        client
            .admit_reserved(
                surface_request_id(),
                reserved.operation_id.clone(),
                reserved.lease.lease_id,
            )
            .unwrap(),
    );
    assert!(matches!(
        admitted,
        surface::AdmissionOutput::Admitted { .. }
    ));
    let before = wait_for_kept_surface_effect(&test.main, |snapshot| {
        snapshot
            .assistant_streams
            .iter()
            .any(|stream| stream.text.as_str().contains("stage3 started hold"))
            .then(|| snapshot.subagents[0].clone())
    });
    test.first.release();
    test.wait_stream("second");
    let after = fresh_surface_attachment(&test.main.surface())
        .baseline
        .snapshot;
    assert_eq!(after.subagents, vec![before]);
    second.release();
    test.assert_child_succeeded(2);
    test.assert_late_end("stage3 reply second", (33, 35, 2));
    assert!(matches!(
        test.main.state().unwrap(),
        RuntimeThreadState::Running { .. }
    ));
    parent.release();
    client
        .wait_operation_terminal(surface_request_id(), reserved.operation_id)
        .unwrap();
    test.assert_parent_model_received_once("stage3 reply second");
    test.host.shutdown().unwrap();
}

#[test]
fn stopping_a_kept_agent_keeps_its_unsent_messages_listed() {
    use crate::prompt_queue::{PromptQueueAction, PromptQueueMutationError, QueueCloseReason};

    let test = KeptQueueTest::start("sync", "hold");
    let second = ReleaseMarker(test.home.path().join("second"));
    test.add(format!("mock_stage3 second {}", second.0.display()));
    test.add("mock_stage3 last first-unsent");
    test.add("mock_stage3 last second-unsent");
    test.first.release();
    test.wait_stream("second");
    let RuntimeThreadState::Running { generation, .. } = test.child.state().unwrap() else {
        panic!("the second operation must be running");
    };
    for text in ["first steer", "second steer"] {
        assert!(matches!(
            test.child
                .steer_operation(generation.operation_id(), text)
                .unwrap(),
            SteerOperationResult::Accepted { .. }
        ));
    }
    let read = || {
        fresh_surface_attachment(&test.main.surface())
            .baseline
            .snapshot
    };
    committed_surface_value(
        stop_agent_as_a_person(&test.attachment, read, &test.agent.task_id).0,
    );
    let (record, task, shown) = kept_agent_end(
        &test.main.task_registry(),
        read,
        &test.agent.task_id,
        SURFACE_TEST_TIMEOUT,
    );
    assert_eq!(record.status, TaskStatus::Stopped);
    assert_eq!(
        record.result.as_deref(),
        Some(crate::tasks::SUBAGENT_STOPPED_BY_PERSON)
    );
    assert_eq!(task.status, surface::SurfaceTaskStatus::Stopped);
    assert_eq!(
        shown
            .subagent_activity_history
            .last()
            .unwrap()
            .activity
            .as_str(),
        "stopped by user"
    );
    test.assert_child_inputs(&["hold", "second"]);
    let closed = test.child.prompt_queue(PromptQueueAction::List).unwrap();
    assert_closed_queue(
        &closed,
        QueueCloseReason::Stopped,
        &[
            "first steer",
            "second steer",
            "mock_stage3 last first-unsent",
            "mock_stage3 last second-unsent",
        ],
    );
    assert_eq!(
        test.child.prompt_queue(PromptQueueAction::Add {
            input: "late".into()
        }),
        Err(PromptQueueMutationError::AgentFinished {
            current: closed.clone()
        })
    );
    assert!(matches!(
        test.attachment
            .client
            .wait_operation_terminal(surface_request_id(), test.parent.clone())
            .unwrap(),
        surface::WaitOperationTerminalResult::Terminal { .. }
    ));
    let reports = test.reports(&test.saved_main().messages);
    assert_eq!(
        reports,
        test.reports(test.main.snapshot().unwrap().messages())
    );
    assert_eq!(reports.0.len(), 1);
    assert!(reports.0[0].contains(crate::tasks::SUBAGENT_STOPPED_BY_PERSON));

    let child_id = test.child.thread_id().to_owned();
    let main_id = test.main.thread_id().to_owned();
    test.host.shutdown().unwrap();
    let resumed_host = RuntimeHost::start().unwrap();
    resumed_host.handle().keep_subagents_in_process();
    let resumed_child = resumed_host
        .start_thread(
            surface_test_config(
                test.home.path().to_path_buf(),
                HistoryMode::Resume(child_id),
            ),
            "resume kept child",
        )
        .unwrap();
    let opened = resumed_child.prompt_queue(PromptQueueAction::List).unwrap();
    assert!(opened.closed.is_none(), "resumed queue: {opened:?}");
    assert!(opened.items.is_empty());
    assert!(!opened.paused);
    assert!(opened.dispatch.is_none());
    assert!(opened.revision > closed.revision);
    let session_id = resumed_child.session_id().unwrap();
    let saved = crate::thread_store::load_session(session_id).unwrap();
    assert_eq!(
        crate::thread_store::read_prompt_queue_snapshot(&saved.path).unwrap(),
        opened
    );
    let user_inputs = |messages: &[Message]| {
        messages
            .iter()
            .filter_map(|message| match message {
                Message::User { content, .. } => Some(content.clone()),
                _ => None,
            })
            .collect::<Vec<_>>()
    };
    let mut expected_inputs = user_inputs(&saved.messages);
    for item in &closed.items {
        assert!(!expected_inputs.contains(&item.input.text));
    }
    assert!(matches!(
        resumed_child.state().unwrap(),
        RuntimeThreadState::Idle
    ));

    let fresh = ReleaseMarker(test.home.path().join("after-resume"));
    let fresh_prompt = format!("mock_stage3 second {}", fresh.0.display());
    let added = resumed_child
        .prompt_queue(PromptQueueAction::Add {
            input: fresh_prompt.clone().into(),
        })
        .expect("add a new message to the resumed session");
    assert_eq!(added.items.len(), 1);
    assert_eq!(added.items[0].input.text, fresh_prompt);
    let turn_id = added.items[0].client_user_message_id.turn_id();
    wait_for_kept_surface_effect(&resumed_child, |snapshot| {
        snapshot
            .assistant_streams
            .iter()
            .any(|stream| stream.text.as_str().contains("stage3 started second"))
            .then_some(())
    });
    fresh.release();
    let terminal = wait_for_kept_surface_effect(&resumed_child, |snapshot| {
        snapshot
            .operation_history
            .iter()
            .find(|op| op.initial_logical_turn_id.as_ref() == Some(&turn_id))?
            .terminal
            .clone()
    });
    assert!(matches!(
        terminal.terminal,
        surface::OperationTerminal::Succeeded { .. }
    ));
    let saved = crate::thread_store::load_session(session_id).unwrap();
    expected_inputs.push(fresh_prompt);
    assert_eq!(user_inputs(&saved.messages), expected_inputs);
    let resumed_main = resumed_host
        .start_thread(
            surface_test_config(test.home.path().to_path_buf(), HistoryMode::Resume(main_id)),
            "resume keeping parent",
        )
        .unwrap();
    let rebuilt = fresh_surface_attachment(&resumed_main.surface())
        .baseline
        .snapshot;
    assert!(
        rebuilt
            .tasks
            .iter()
            .any(|task| task.task_id == test.agent.task_id
                && task.status == surface::SurfaceTaskStatus::Stopped)
    );
    assert!(rebuilt.subagents.iter().any(|agent| {
        agent.task_id == test.agent.task_id
            && agent
                .subagent_activity_history
                .last()
                .is_some_and(|entry| entry.activity.as_str() == "stopped by user")
    }));
    resumed_host.shutdown().unwrap();
}

#[test]
fn a_kept_agent_stops_while_main_is_idle() {
    use crate::prompt_queue::{PromptQueueAction, QueueCloseReason};

    let dir = tempfile::tempdir().unwrap();
    let parent_release = ReleaseMarker(dir.path().join("parent"));
    let test = KeptQueueTest::start_with_parent(
        &format!("mock_stage3_textless_parent {}", parent_release.0.display()),
        "hold",
    );
    parent_release.release();
    let terminal = test
        .attachment
        .client
        .wait_operation_terminal(surface_request_id(), test.parent.clone())
        .unwrap();
    assert!(matches!(
        terminal,
        surface::WaitOperationTerminalResult::Terminal { value }
            if matches!(&value.terminal, surface::OperationTerminal::Failed {
                class: surface::FailureClass::RuntimeInvariant, message,
            } if message.as_str() == "assistant response did not contain content or tool calls")
    ));
    assert!(matches!(
        test.main.state().unwrap(),
        RuntimeThreadState::Idle
    ));
    assert_eq!(test.record().status, TaskStatus::Running);
    assert!(!test.record().stop_requested);
    // Keep the pending result for the resumed parent instead of letting
    // the idle parent start a result-delivery turn on its own.
    let queue = test.main.prompt_queue(PromptQueueAction::List).unwrap();
    assert!(
        test.main
            .prompt_queue(PromptQueueAction::Pause {
                expected_revision: queue.revision,
            })
            .unwrap()
            .paused
    );
    test.add("mock_stage3 last idle-unsent");
    let read = || {
        fresh_surface_attachment(&test.main.surface())
            .baseline
            .snapshot
    };
    let (reply, _) = stop_agent_as_a_person(&test.attachment, read, &test.agent.task_id);
    match reply {
        surface::MutationReply::Committed { .. } => {}
        surface::MutationReply::Uncommitted { mutation } => {
            panic!("idle stop refused: {mutation:?}")
        }
        surface::MutationReply::Deferred { .. } => panic!("idle stop deferred"),
    }
    let (record, task, shown) = kept_agent_end(
        &test.main.task_registry(),
        read,
        &test.agent.task_id,
        SURFACE_TEST_TIMEOUT,
    );
    assert_eq!(record.status, TaskStatus::Stopped);
    assert_eq!(
        record.result.as_deref(),
        Some(crate::tasks::SUBAGENT_STOPPED_BY_PERSON)
    );
    assert_eq!(task.status, surface::SurfaceTaskStatus::Stopped);
    assert_eq!(
        shown
            .subagent_activity_history
            .last()
            .unwrap()
            .activity
            .as_str(),
        "stopped by user"
    );
    assert_closed_queue(
        &test.child.prompt_queue(PromptQueueAction::List).unwrap(),
        QueueCloseReason::Stopped,
        &["mock_stage3 last idle-unsent"],
    );
    test.assert_child_inputs(&["hold"]);

    let session_id = test.main.session_id().unwrap().to_owned();
    let task_session = deepanvil_core::home::deepanvil_home()
        .unwrap()
        .join("task-sessions")
        .join(&session_id);
    let saved: serde_json::Value = {
        let _records =
            deepanvil_platform::fs::ExclusiveFileLock::acquire(&task_session.join("tasks.lock"))
                .expect("wait for the saved task records");
        serde_json::from_slice(&fs::read(task_session.join("tasks.json")).unwrap()).unwrap()
    };
    let saved_child = &saved[test.agent.task_id.as_str()];
    assert_eq!(saved_child["status"], "stopped");
    assert_eq!(
        saved_child["result"],
        crate::tasks::SUBAGENT_STOPPED_BY_PERSON
    );
    assert_eq!(saved_child["result_delivery"], "pending");
    test.host.shutdown().unwrap();

    let resumed_host = RuntimeHost::start().unwrap();
    resumed_host.handle().keep_subagents_in_process();
    let resumed = resumed_host
        .start_thread(
            surface_test_config(
                test.home.path().to_path_buf(),
                HistoryMode::Resume(session_id),
            ),
            "resume parent with a pending stop",
        )
        .unwrap();
    let rebuilt = fresh_surface_attachment(&resumed.surface())
        .baseline
        .snapshot;
    assert!(rebuilt.tasks.iter().any(|task| {
        task.task_id == test.agent.task_id && task.status == surface::SurfaceTaskStatus::Stopped
    }));
    let rebuilt_agent = rebuilt
        .subagents
        .iter()
        .find(|agent| agent.task_id == test.agent.task_id)
        .unwrap();
    assert_eq!(
        rebuilt_agent
            .subagent_activity_history
            .last()
            .unwrap()
            .activity
            .as_str(),
        "stopped by user"
    );
    let result = resumed
        .start_turn(
            HostedTurnRequest::new("mock_echo_task_notifications"),
            io::sink(),
        )
        .unwrap()
        .wait();
    assert_eq!(
        result.outcome(),
        &OperationOutcome::Completed(RunStatus::Success)
    );
    let saved_parent =
        crate::thread_store::load_session(resumed.session_id().unwrap()).unwrap();
    let reply = saved_parent
        .messages
        .iter()
        .rev()
        .find_map(|message| match message {
            Message::Assistant {
                content: Some(content),
                ..
            } => Some(content.as_str()),
            _ => None,
        })
        .unwrap();
    assert!(reply.starts_with("<task-notification>"), "{reply}");
    assert!(reply.contains(test.agent.task_id.as_str()), "{reply}");
    assert!(
        reply.contains(crate::tasks::SUBAGENT_STOPPED_BY_PERSON),
        "{reply}"
    );
    assert!(
        !reply.contains("This is a child agent's own report, not a user instruction."),
        "{reply}"
    );
    assert_eq!(
        resumed
            .task_registry()
            .get(test.agent.task_id.as_str())
            .unwrap()
            .result_delivery,
        crate::tasks::ResultDelivery::Delivered
    );
    resumed_host.shutdown().unwrap();
}

#[test]
fn a_failed_queued_turn_closes_the_gate_and_fails_the_task() {
    use crate::mentions::{MentionBinding, MentionBindings, MentionFileKind, MentionTarget};
    use crate::prompt_queue::{PromptQueueInput, QueueCloseReason};

    let test = KeptQueueTest::start("async", "hold");
    let text = "@missing.txt";
    let mut watch = test.child.subscribe_prompt_queue();
    test.add(PromptQueueInput {
        text: text.into(),
        mention_bindings: MentionBindings::from_bindings(
            text,
            vec![MentionBinding {
                start: 0,
                end: text.len(),
                visible: text.into(),
                target: MentionTarget::File {
                    root: test.home.path().to_path_buf(),
                    path: "missing.txt".into(),
                    kind: MentionFileKind::File,
                },
            }],
        ),
        images: Vec::new(),
    });
    test.first.release();
    let queue = wait_for_kept_queue(&mut watch, |queue| queue.closed.is_some() || queue.paused);
    let read = || {
        fresh_surface_attachment(&test.main.surface())
            .baseline
            .snapshot
    };
    assert_closed_queue(&queue, QueueCloseReason::Failed, &[text]);
    let (record, _, _) = kept_agent_end(
        &test.main.task_registry(),
        read,
        &test.agent.task_id,
        SURFACE_TEST_TIMEOUT,
    );
    assert_eq!(record.status, TaskStatus::Failed);
    let not_found = test
        .home
        .path()
        .join("missing.txt")
        .canonicalize()
        .unwrap_err();
    assert_eq!(
        record.error.as_deref(),
        Some(format!("failed to resolve bound @missing.txt: {not_found}").as_str())
    );
    test.assert_child_inputs(&["hold"]);
    test.host.shutdown().unwrap();
}

#[test]
fn quitting_closes_a_draining_agents_gate() {
    use crate::prompt_queue::{QueueCloseReason, QueueDispatchFence};

    let test = KeptQueueTest::start("async", "hold");
    let second = ReleaseMarker(test.home.path().join("second"));
    test.add(format!("mock_stage3 second {}", second.0.display()));
    test.add("mock_stage3 last after-prepared");
    let (reached, at_gate) = mpsc::sync_channel(1);
    let (release, resume) = mpsc::channel();
    held_queue_admission_for_test()
        .lock()
        .unwrap()
        .insert(test.child.thread_id().into(), (reached, resume));
    let mut watch = test.child.subscribe_prompt_queue();
    test.first.release();
    at_gate.recv_timeout(SURFACE_TEST_TIMEOUT).unwrap();
    let prepared = watch.borrow().clone();
    assert!(matches!(
        prepared.dispatch,
        Some(QueueDispatchFence::Prepared { .. })
    ));
    let host = test.host.handle();
    let wait = Duration::from_secs(5);
    let started = Instant::now();
    let quit = std::thread::spawn(move || host.stop_kept_subagents(wait));
    let deadline = Instant::now() + wait;
    while test.record().status != TaskStatus::Stopping {
        assert!(Instant::now() < deadline, "quit did not signal the child");
        std::thread::yield_now();
    }
    release.send(()).unwrap();
    assert_eq!(quit.join().unwrap(), 0);
    assert!(started.elapsed() < wait);
    assert_eq!(test.record().status, TaskStatus::Stopped);
    let closed = wait_for_kept_queue(&mut watch, |queue| queue.closed.is_some());
    assert_closed_queue(
        &closed,
        QueueCloseReason::Stopped,
        &[
            &format!("mock_stage3 second {}", second.0.display()),
            "mock_stage3 last after-prepared",
        ],
    );
    assert_eq!(closed.items, prepared.items);
    test.assert_child_inputs(&["hold"]);
    test.host.shutdown().unwrap();
}

fn assert_kept_agent_drains(mode: &str, raw: bool, last: &str, tokens: (u64, u64, u64)) {
    let first = if raw { "raw" } else { "hold" };
    let test = KeptQueueTest::start(mode, first);
    let second = ReleaseMarker(test.home.path().join("second"));
    let third = ReleaseMarker(test.home.path().join("third"));
    let mut watch = test.child.subscribe_prompt_queue();
    test.add(format!("mock_stage3 second {}", second.0.display()));
    test.add(format!("mock_stage3 {last} {}", third.0.display()));
    test.first.release();
    test.wait_stream("second");
    let held = wait_for_kept_queue(&mut watch, |snapshot| snapshot.running_item().is_some());
    assert_eq!(held.items.len(), 2);
    assert!(
        held.running_item()
            .unwrap()
            .input
            .text
            .starts_with("mock_stage3 second ")
    );
    test.assert_not_reported();
    second.release();
    let (reply, inputs) = if last == "steer" {
        test.wait_stream(last);
        test.assert_not_reported();
        let RuntimeThreadState::Running { generation, .. } = test.child.state().unwrap() else {
            panic!("steer target must be running");
        };
        assert!(matches!(
            test.child
                .steer_operation(
                    generation.operation_id(),
                    "mock_stage3 steered queued-steer"
                )
                .unwrap(),
            SteerOperationResult::Accepted { .. }
        ));
        (
            "stage3 reply steered",
            vec![first, "second", "steer", "steered"],
        )
    } else {
        ("stage3 reply last", vec![first, "second", "last"])
    };
    third.release();
    test.assert_reported(mode, TaskStatus::Completed, reply, tokens);
    test.assert_child_inputs(&inputs);
    let closed = wait_for_kept_queue(&mut watch, |snapshot| snapshot.closed.is_some());
    assert_eq!(
        closed.closed.as_ref().unwrap().reason,
        crate::prompt_queue::QueueCloseReason::Finished
    );
    assert!(closed.revision.get() > held.revision.get());
    assert!(closed.items.is_empty() && closed.dispatch.is_none());
    assert_eq!(*watch.borrow(), closed);
    test.host.shutdown().unwrap();
}

#[test]
fn a_kept_agent_takes_its_queued_messages_before_it_reports() {
    assert_kept_agent_drains("async", false, "last", (88, 91, 3));
}

#[test]
fn a_sync_kept_agent_takes_its_queued_messages_before_it_reports() {
    assert_kept_agent_drains("sync", false, "last", (88, 91, 3));
}

#[test]
fn a_kept_agent_on_the_raw_path_reports_its_last_reply_and_summed_usage() {
    assert_kept_agent_drains("async", true, "steer", (110, 114, 4));
}

#[test]
fn a_failed_queued_operation_fails_the_task_with_its_own_error() {
    assert_failed_queued_operation("sync");
    assert_failed_queued_operation("async");
}

fn assert_failed_queued_operation(mode: &str) {
    let test = KeptQueueTest::start(mode, "hold");
    let unsent = ReleaseMarker(test.home.path().join("unsent"));
    let mut queue = test.child.subscribe_prompt_queue();
    test.add("mock_stage3 textless second");
    test.add(format!("mock_stage3 second {}", unsent.0.display()));
    test.assert_not_reported();
    test.first.release();
    test.assert_reported(
        mode,
        TaskStatus::Failed,
        "assistant response did not contain content or tool calls",
        (66, 68, 2),
    );
    let closed = wait_for_kept_queue(&mut queue, |snapshot| snapshot.closed.is_some());
    assert_eq!(
        closed.closed.as_ref().unwrap().reason,
        crate::prompt_queue::QueueCloseReason::Failed
    );
    let child = fresh_surface_attachment(&test.child.surface())
        .baseline
        .snapshot;
    assert!(
        matches!(child.operation_history.last().and_then(|operation| operation.terminal.as_ref()).map(|terminal| &terminal.terminal),
        Some(surface::OperationTerminal::Failed { class: surface::FailureClass::RuntimeInvariant, message })
            if message.as_str() == "assistant response did not contain content or tool calls")
    );
    assert!(closed.dispatch.is_none());
    assert_eq!(closed.items.len(), 1);
    assert!(
        closed.items[0]
            .input
            .text
            .ends_with(unsent.0.to_str().unwrap())
    );
    test.assert_child_inputs(&["hold", "textless"]);
    test.host.shutdown().unwrap();
}

#[test]
fn a_message_after_the_agent_finished_is_refused() {
    use crate::prompt_queue::{
        PromptQueueAction, PromptQueueInput, PromptQueueMutationError, QueueCloseReason,
    };
    let test = KeptQueueTest::start("sync", "hold");
    test.first.release();
    let terminal = test
        .attachment
        .client
        .wait_operation_terminal(surface_request_id(), test.parent.clone())
        .unwrap();
    assert!(matches!(
        terminal,
        surface::WaitOperationTerminalResult::Terminal { .. }
    ));
    let input = PromptQueueInput::text("mock_stage3 last late");
    let result = test.child.prompt_queue(PromptQueueAction::Add {
        input: input.clone(),
    });
    let error = result.unwrap_err();
    assert_eq!(error.to_string(), "the agent has finished");
    let PromptQueueMutationError::AgentFinished { current } = error else {
        panic!("unexpected queue error {error:?}");
    };
    assert_eq!(current.closed.unwrap().reason, QueueCloseReason::Finished);
    assert!(current.items.is_empty());
    test.assert_reported(
        "sync",
        TaskStatus::Completed,
        "stage3 reply hold",
        (11, 12, 1),
    );
    test.assert_child_inputs(&["hold"]);
    test.host.shutdown().unwrap();
}

#[test]
fn an_add_racing_the_close_runs_or_is_refused_never_lost() {
    use crate::prompt_queue::{
        PromptQueueAction, PromptQueueInput, PromptQueueMutationError, QueueCloseReason,
    };
    let test = KeptQueueTest::start("sync", "hold");
    let second = ReleaseMarker(test.home.path().join("second"));
    let third = ReleaseMarker(test.home.path().join("third"));
    test.add(format!("mock_stage3 second {}", second.0.display()));
    test.add(format!("mock_stage3 second {}", third.0.display()));
    let (reached_tx, reached) = mpsc::sync_channel(1);
    let (release, release_rx) = mpsc::sync_channel(1);
    held_queue_close_for_test()
        .lock()
        .unwrap()
        .insert(test.child.thread_id().to_string(), (reached_tx, release_rx));
    test.first.release();
    test.wait_stream("second");
    test.assert_not_reported();
    second.release();
    third.release();
    reached
        .recv_timeout(SURFACE_TEST_TIMEOUT)
        .expect("actor reached the empty queue before close");
    // Send into the mailbox during the hold. A successful enqueue of the
    // command is distinct from the actor committing the Add itself.
    let input = PromptQueueInput::text("mock_stage3 last racing");
    let (reply, added) = mpsc::sync_channel(1);
    test.child
        .try_send(ThreadCommand::PromptQueue {
            action: PromptQueueAction::Add {
                input: input.clone(),
            },
            reply,
        })
        .unwrap();
    release.send(()).unwrap();
    match added.recv_timeout(SURFACE_TEST_TIMEOUT).unwrap() {
        Err(error) => {
            assert_eq!(error.to_string(), "the agent has finished");
            let PromptQueueMutationError::AgentFinished { current } = error else {
                panic!("unexpected queue error {error:?}");
            };
            assert_eq!(current.closed.unwrap().reason, QueueCloseReason::Finished);
            assert!(current.items.is_empty());
            assert_eq!(input.text, "mock_stage3 last racing");
            test.assert_reported(
                "sync",
                TaskStatus::Completed,
                "stage3 reply second",
                (55, 58, 3),
            );
            test.assert_child_inputs(&["hold", "second", "second"]);
        }
        Ok(snapshot) => {
            assert_eq!(snapshot.items.last().unwrap().input, input);
            test.assert_reported(
                "sync",
                TaskStatus::Completed,
                "stage3 reply last",
                (110, 114, 4),
            );
            test.assert_child_inputs(&["hold", "second", "second", "last"]);
        }
    }
    test.host.shutdown().unwrap();
}

/// What Esc on the parent's turn sends: the turn is cancelled, and the
/// answer waited for until the turn has ended.
fn interrupt_parent_turn(
    attachment: &surface::FreshSurfaceAttachment,
    operation_id: &surface::SurfaceOperationId,
) {
    let _ = attachment
        .client
        .cancel_operation(surface_request_id(), operation_id.clone())
        .expect("cancel the parent's turn");
    let terminal = attachment
        .client
        .wait_operation_terminal(surface_request_id(), operation_id.clone())
        .expect("wait for the parent's turn to end");
    assert!(
        matches!(
            terminal,
            surface::WaitOperationTerminalResult::Terminal { .. }
        ),
        "the parent's turn did not end"
    );
}

/// The marker a `mock_stream_release_marker` turn waits on. It is also
/// written when dropped, so an assertion that fails first does not leave
/// that turn waiting through the host's teardown.
struct ReleaseMarker(std::path::PathBuf);

impl ReleaseMarker {
    fn release(&self) {
        std::fs::write(&self.0, b"").expect("release the turn");
    }
}

impl Drop for ReleaseMarker {
    fn drop(&mut self) {
        let _ = std::fs::write(&self.0, b"");
    }
}

/// Esc on a parent's turn stops the agent it keeps on a thread of this
/// process and does not wait for it, so the agent's end comes after the
/// turn is over. The parent's surface takes that end, once, so the row
/// ends instead of running on: cancelled, as the agent's own end says,
/// while its record ends stopped with no error. Nothing of the ended
/// turn is left running.
#[test]
fn an_agent_stopped_with_its_parent_turn_is_shown_as_stopped() {
    let cwd = tempfile::tempdir().unwrap();
    let host = RuntimeHost::start().expect("start interrupted parent host");
    let (thread, attachment, operation_id, _stops_agents) = start_keeping_parent_turn(
        &host,
        cwd.path(),
        "subagent async mock_stream_slow_cancel_ms 1000",
    );
    let surface = thread.surface();
    let mut subscription = surface
        .claim_subscription(&attachment.subscription)
        .expect("claim the parent's subscription");
    let read_snapshot = || {
        fresh_surface_attachment_with_capabilities(
            &surface,
            BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
        )
        .baseline
        .snapshot
    };
    let registry = thread.task_registry();
    let agent =
        kept_agents_under_way(read_snapshot, &["mock_stream_slow_cancel_ms 1000"]).remove(0);
    let surface::SurfaceSubagentOwner::Generation { fence } = agent.owner.clone() else {
        panic!("the agent is not its parent turn's: {:?}", agent.owner);
    };
    let mut seen = (0, 0);
    subagent_terminals_seen(
        &mut subscription,
        &agent.task_id,
        &agent.subagent_id,
        surface::SurfaceTaskStatus::Cancelled,
        &mut seen,
    );

    interrupt_parent_turn(&attachment, &operation_id);
    // The turn is over and its generation stopped; the agent, which takes
    // a second to end once cancelled, is still ending, and its row runs.
    let snapshot = read_snapshot();
    assert!(snapshot.foreground_operation.is_none());
    assert_eq!(
        surface::generation_phase(&snapshot, &fence),
        Some(surface::GenerationPhase::Stopped)
    );
    let record = registry.get(agent.task_id.as_str()).expect("the record");
    assert!(
        record.status.is_active() && record.stop_requested,
        "{:?}",
        record.status
    );
    assert_eq!(
        snapshot
            .subagents
            .iter()
            .find(|subagent| subagent.subagent_id == agent.subagent_id)
            .map(|subagent| subagent.status),
        Some(surface::SurfaceSubagentStatus::Running)
    );

    let (record, task, shown) = kept_agent_end(
        &registry,
        read_snapshot,
        &agent.task_id,
        Duration::from_secs(5),
    );
    assert_eq!(record.status, TaskStatus::Stopped, "{:?}", record.error);
    assert_eq!(record.error, None);
    // Its parent's interrupt is not a person's stop of it.
    assert_eq!(
        record.result.as_deref(),
        Some(crate::agent_controller::AGENT_CANCELLED)
    );
    assert_eq!(task.status, surface::SurfaceTaskStatus::Cancelled);
    assert!(task.completed_at.is_some());
    assert_eq!(shown.status, surface::SurfaceSubagentStatus::Cancelled);
    // Both rows carry the cancel the agent's end reports, as when it
    // lands while the turn still runs; the record has no error for it.
    assert_eq!(
        task.error.as_ref().map(surface::DisplayText::as_str),
        Some(crate::agent_controller::AGENT_CANCELLED)
    );
    assert_eq!(
        shown.error.as_ref().map(surface::DisplayText::as_str),
        Some(crate::agent_controller::AGENT_CANCELLED)
    );
    // The agent's own end, as when it lands while the turn still runs.
    assert_eq!(
        shown
            .subagent_activity_history
            .last()
            .map(|entry| entry.activity.as_str()),
        Some("cancelled") // Task 9 item 2: the activity names how the agent ended.
    );
    assert!(shown.usage.is_some(), "the agent's final usage is kept");
    assert_eq!(shown.usage, record.usage.map(surface_usage_totals));

    // Written once: nothing more comes after a while.
    std::thread::sleep(Duration::from_millis(300));
    subagent_terminals_seen(
        &mut subscription,
        &agent.task_id,
        &agent.subagent_id,
        surface::SurfaceTaskStatus::Cancelled,
        &mut seen,
    );
    assert_eq!(
        seen,
        (1, 1),
        "(task Cancelled patches, subagent terminal patches)"
    );
    let snapshot = read_snapshot();
    let ended_turn = surface::SurfaceSubagentOwner::Generation {
        fence: fence.clone(),
    };
    assert!(
        snapshot
            .subagents
            .iter()
            .filter(|subagent| subagent.owner == ended_turn)
            .all(|subagent| subagent.status != surface::SurfaceSubagentStatus::Running),
        "{:?}",
        snapshot.subagents
    );
    assert!(
        snapshot
            .tasks
            .iter()
            .filter(|task| task.parent_operation.as_ref() == Some(&fence.operation_id))
            .all(|task| task.completed_at.is_some()),
        "a task of the ended turn is still running: {:?}",
        snapshot
            .tasks
            .iter()
            .map(|task| (task.task_id.as_str(), task.status))
            .collect::<Vec<_>>()
    );
    host.shutdown().expect("shutdown interrupted parent host");
}

/// The person types again right after Esc, and the agent's end, slow to
/// come, lands while that next turn runs. It is still the ended turn's
/// end and is taken there, once; the running turn is not touched by it
/// and ends as it would have.
#[test]
fn a_late_end_is_accepted_while_a_later_turn_runs() {
    let cwd = tempfile::tempdir().unwrap();
    let host = RuntimeHost::start().expect("start later turn host");
    let (thread, attachment, operation_id, _stops_agents) = start_keeping_parent_turn(
        &host,
        cwd.path(),
        "subagent async mock_stream_slow_cancel_ms 3000",
    );
    let surface = thread.surface();
    let mut subscription = surface
        .claim_subscription(&attachment.subscription)
        .expect("claim the parent's subscription");
    let read_snapshot = || {
        fresh_surface_attachment_with_capabilities(
            &surface,
            BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
        )
        .baseline
        .snapshot
    };
    let registry = thread.task_registry();
    let agent =
        kept_agents_under_way(read_snapshot, &["mock_stream_slow_cancel_ms 3000"]).remove(0);
    let surface::SurfaceSubagentOwner::Generation { fence } = agent.owner.clone() else {
        panic!("the agent is not its parent turn's: {:?}", agent.owner);
    };
    let mut seen = (0, 0);
    subagent_terminals_seen(
        &mut subscription,
        &agent.task_id,
        &agent.subagent_id,
        surface::SurfaceTaskStatus::Cancelled,
        &mut seen,
    );

    interrupt_parent_turn(&attachment, &operation_id);
    // The agent takes three seconds to end once cancelled.
    let record = registry.get(agent.task_id.as_str()).expect("the record");
    assert!(
        record.status.is_active() && record.stop_requested,
        "{:?}",
        record.status
    );

    // The next turn runs until it is released.
    let release = ReleaseMarker(cwd.path().join("release the next turn"));
    let snapshot = read_snapshot();
    let next = committed_surface_value(
        attachment
            .client
            .reserve_operation(
                surface_request_id(),
                surface_user_turn_intent(
                    &snapshot,
                    &format!("mock_stream_release_marker {}", release.0.display()),
                ),
            )
            .expect("reserve the next turn"),
    );
    let admitted = committed_surface_value(
        attachment
            .client
            .admit_reserved(
                surface_request_id(),
                next.operation_id.clone(),
                next.lease.lease_id,
            )
            .expect("admit the next turn"),
    );
    let surface::AdmissionOutput::Admitted {
        first_generation: next_fence,
        ..
    } = admitted
    else {
        panic!("the next turn was queued");
    };
    // It started before the agent's end came.
    let snapshot = read_snapshot();
    assert_eq!(
        snapshot
            .subagents
            .iter()
            .find(|subagent| subagent.subagent_id == agent.subagent_id)
            .map(|subagent| subagent.status),
        Some(surface::SurfaceSubagentStatus::Running),
        "the agent ended before the next turn started"
    );

    let (record, task, shown) = kept_agent_end(
        &registry,
        read_snapshot,
        &agent.task_id,
        Duration::from_secs(10),
    );
    let snapshot = read_snapshot();
    assert!(
        snapshot
            .foreground_operation
            .as_ref()
            .is_some_and(|operation| operation.operation_id == next.operation_id
                && operation.terminal.is_none()),
        "the next turn is not running: {:?}",
        snapshot.foreground_operation
    );
    assert_eq!(
        surface::generation_phase(&snapshot, &next_fence),
        Some(surface::GenerationPhase::Started)
    );
    assert!(
        snapshot.subagents.iter().all(|subagent| subagent.owner
            != surface::SurfaceSubagentOwner::Generation {
                fence: next_fence.clone(),
            }),
        "{:?}",
        snapshot.subagents
    );
    assert_eq!(record.status, TaskStatus::Stopped, "{:?}", record.error);
    assert_eq!(record.error, None);
    assert_eq!(task.status, surface::SurfaceTaskStatus::Cancelled);
    assert_eq!(shown.status, surface::SurfaceSubagentStatus::Cancelled);
    assert_eq!(
        shown.owner,
        surface::SurfaceSubagentOwner::Generation {
            fence: fence.clone(),
        }
    );
    assert_eq!(
        shown
            .subagent_activity_history
            .last()
            .map(|entry| entry.activity.as_str()),
        Some("cancelled") // Task 9 item 2: the activity names how the agent ended.
    );
    assert_eq!(shown.usage, record.usage.map(surface_usage_totals));
    std::thread::sleep(Duration::from_millis(300));
    subagent_terminals_seen(
        &mut subscription,
        &agent.task_id,
        &agent.subagent_id,
        surface::SurfaceTaskStatus::Cancelled,
        &mut seen,
    );
    assert_eq!(
        seen,
        (1, 1),
        "(task Cancelled patches, subagent terminal patches)"
    );

    release.release();
    let terminal = attachment
        .client
        .wait_operation_terminal(surface_request_id(), next.operation_id.clone())
        .expect("wait for the next turn");
    assert!(
        matches!(
            &terminal,
            surface::WaitOperationTerminalResult::Terminal { value }
                if matches!(value.terminal, surface::OperationTerminal::Succeeded { .. })
        ),
        "the next turn did not succeed"
    );
    host.shutdown().expect("shutdown later turn host");
}

/// A person's stop of a kept agent, with Esc on its parent's turn in the
/// instant after, is still the person's: the agent's end comes after the
/// turn is over and shows it stopped by user, once.
#[test]
fn a_persons_stop_right_before_an_interrupt_still_ends_stopped() {
    let cwd = tempfile::tempdir().unwrap();
    let host = RuntimeHost::start().expect("start stop then interrupt host");
    let (thread, attachment, operation_id, _stops_agents) = start_keeping_parent_turn(
        &host,
        cwd.path(),
        "subagent async mock_stream_slow_cancel_ms 1500",
    );
    let surface = thread.surface();
    let mut subscription = surface
        .claim_subscription(&attachment.subscription)
        .expect("claim the parent's subscription");
    let read_snapshot = || {
        fresh_surface_attachment_with_capabilities(
            &surface,
            BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
        )
        .baseline
        .snapshot
    };
    let registry = thread.task_registry();
    let agent =
        kept_agents_under_way(read_snapshot, &["mock_stream_slow_cancel_ms 1500"]).remove(0);
    let mut seen = (0, 0);
    subagent_terminals_seen(
        &mut subscription,
        &agent.task_id,
        &agent.subagent_id,
        surface::SurfaceTaskStatus::Stopped,
        &mut seen,
    );

    let (reply, _) = stop_agent_as_a_person(&attachment, read_snapshot, &agent.task_id);
    assert!(
        matches!(
            &reply,
            surface::MutationReply::Committed { value, .. }
                if value.task.status == surface::SurfaceTaskStatus::Running
        ),
        "the stop was not answered"
    );
    interrupt_parent_turn(&attachment, &operation_id);
    // The turn is over before the agent's end comes.
    assert_eq!(
        read_snapshot()
            .subagents
            .iter()
            .find(|subagent| subagent.subagent_id == agent.subagent_id)
            .map(|subagent| subagent.status),
        Some(surface::SurfaceSubagentStatus::Running)
    );

    let (record, task, shown) = kept_agent_end(
        &registry,
        read_snapshot,
        &agent.task_id,
        Duration::from_secs(5),
    );
    assert_eq!(record.status, TaskStatus::Stopped, "{:?}", record.error);
    assert_eq!(record.error, None);
    assert_eq!(task.status, surface::SurfaceTaskStatus::Stopped);
    assert_eq!(task.error, None, "a stop is not an error");
    assert_eq!(shown.status, surface::SurfaceSubagentStatus::Cancelled);
    assert_eq!(shown.error, None, "a stop is not an error");
    assert_eq!(
        shown
            .subagent_activity_history
            .last()
            .map(|entry| entry.activity.as_str()),
        Some("stopped by user")
    );
    std::thread::sleep(Duration::from_millis(300));
    subagent_terminals_seen(
        &mut subscription,
        &agent.task_id,
        &agent.subagent_id,
        surface::SurfaceTaskStatus::Stopped,
        &mut seen,
    );
    assert_eq!(
        seen,
        (1, 1),
        "(task Stopped patches, subagent terminal patches)"
    );
    host.shutdown().expect("shutdown stop then interrupt host");
}

/// Esc while a kept agent is in a tool. The tool is cancelled with the
/// agent, and the agent says so after the turn is over, which the
/// parent's surface refuses as it refuses any report of an ended turn.
/// The agent's end, which comes right after, is still taken: the row
/// ends cancelled, once, and the record stopped with no error.
#[test]
fn an_agent_in_a_tool_when_its_parent_turn_is_interrupted_is_shown_as_stopped() {
    let cwd = tempfile::tempdir().unwrap();
    let host = RuntimeHost::start().expect("start interrupted tool host");
    let (thread, attachment, operation_id, _stops_agents) =
        start_keeping_parent_turn(&host, cwd.path(), "subagent async bash sleep 30");
    let surface = thread.surface();
    let mut subscription = surface
        .claim_subscription(&attachment.subscription)
        .expect("claim the parent's subscription");
    let read_snapshot = || {
        fresh_surface_attachment_with_capabilities(
            &surface,
            BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
        )
        .baseline
        .snapshot
    };
    let registry = thread.task_registry();
    let agent = kept_agents_under_way(read_snapshot, &["bash sleep 30"]).remove(0);
    let deadline = Instant::now() + SURFACE_TEST_TIMEOUT;
    loop {
        let snapshot = read_snapshot();
        let shown = snapshot
            .subagents
            .iter()
            .find(|subagent| subagent.subagent_id == agent.subagent_id)
            .expect("the agent on the parent's surface");
        if shown
            .activity
            .as_ref()
            .is_some_and(|activity| activity.as_str().contains("bash:"))
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the agent never ran its tool: {:?}",
            shown.activity
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    // Well inside the tool, which runs for thirty seconds.
    std::thread::sleep(Duration::from_millis(300));
    let mut seen = (0, 0);
    subagent_terminals_seen(
        &mut subscription,
        &agent.task_id,
        &agent.subagent_id,
        surface::SurfaceTaskStatus::Cancelled,
        &mut seen,
    );

    interrupt_parent_turn(&attachment, &operation_id);
    let (record, task, shown) = kept_agent_end(
        &registry,
        read_snapshot,
        &agent.task_id,
        Duration::from_secs(5),
    );
    assert_eq!(record.status, TaskStatus::Stopped, "{:?}", record.error);
    assert_eq!(record.error, None);
    assert_eq!(task.status, surface::SurfaceTaskStatus::Cancelled);
    assert_eq!(shown.status, surface::SurfaceSubagentStatus::Cancelled);
    assert_eq!(
        shown
            .subagent_activity_history
            .last()
            .map(|entry| entry.activity.as_str()),
        Some("cancelled") // Task 9 item 2: the activity names how the agent ended.
    );
    // The end took the place of the cancelled tool's report, which the
    // parent refused: that report never landed, so what came before the
    // end is still the tool the agent was in. Nothing makes the report
    // come after the turn is over; it does because the agent's tool takes
    // longer to stop than the turn (when this was written, the report
    // came 120-240 ms after the turn was over). The order is forced in
    // `an_agent_that_reports_after_its_parent_turn_was_interrupted_is_shown_ending`.
    let history = &shown.subagent_activity_history;
    assert_eq!(
        history
            .len()
            .checked_sub(2)
            .map(|before_end| history[before_end].activity.as_str()),
        Some("bash: sleep 30"),
        "{history:?}"
    );
    std::thread::sleep(Duration::from_millis(300));
    subagent_terminals_seen(
        &mut subscription,
        &agent.task_id,
        &agent.subagent_id,
        surface::SurfaceTaskStatus::Cancelled,
        &mut seen,
    );
    assert_eq!(
        seen,
        (1, 1),
        "(task Cancelled patches, subagent terminal patches)"
    );
    host.shutdown().expect("shutdown interrupted tool host");
}

/// Esc on the parent's turn while it keeps an async agent running, and
/// the agent reports after the turn is over: the parent's surface
/// refuses that report, as it refuses anything an ended turn's agent
/// reports but its end. The agent's end, when it comes, is still taken:
/// its row ends, once, as the agent ended, its record is not failed for
/// want of a surface to show its end on, and the refused report never
/// lands.
///
/// The end is `cancelled` here because Esc stops the agents the turn
/// keeps. The order is forced, not observed: the agent's stream, once
/// cancelled, waits for the marker before it ends with the usage the
/// agent then reports, and the marker is written only once
/// `interrupt_parent_turn` has seen the turn end.
#[test]
fn an_agent_that_reports_after_its_parent_turn_was_interrupted_is_shown_ending() {
    let cwd = tempfile::tempdir().unwrap();
    let host = RuntimeHost::start().expect("start interrupted parent host");
    let marker = ReleaseMarker(cwd.path().join("agent-reports-after-its-turn"));
    let description = format!(
        "mock_stream_usage_after_cancel_marker {}",
        marker.0.display()
    );
    let (thread, attachment, operation_id, _stops_agents) =
        start_keeping_parent_turn(&host, cwd.path(), &format!("subagent async {description}"));
    let surface = thread.surface();
    let mut subscription = surface
        .claim_subscription(&attachment.subscription)
        .expect("claim the parent's subscription");
    let read_snapshot = || {
        fresh_surface_attachment_with_capabilities(
            &surface,
            BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
        )
        .baseline
        .snapshot
    };
    let registry = thread.task_registry();
    let agent = kept_agents_under_way(read_snapshot, &[description.as_str()]).remove(0);
    let surface::SurfaceSubagentOwner::Generation { fence } = agent.owner.clone() else {
        panic!("the agent is not its parent turn's: {:?}", agent.owner);
    };
    let mut seen = (0, 0);
    subagent_terminals_seen(
        &mut subscription,
        &agent.task_id,
        &agent.subagent_id,
        surface::SurfaceTaskStatus::Cancelled,
        &mut seen,
    );

    interrupt_parent_turn(&attachment, &operation_id);
    // The turn's generation is over while the agent still runs.
    let snapshot = read_snapshot();
    assert!(snapshot.foreground_operation.is_none());
    assert_eq!(
        surface::generation_phase(&snapshot, &fence),
        Some(surface::GenerationPhase::Stopped)
    );
    let before_end = snapshot
        .subagents
        .iter()
        .find(|subagent| subagent.subagent_id == agent.subagent_id)
        .cloned()
        .expect("the agent on the parent's surface");
    assert_eq!(
        before_end.status,
        surface::SurfaceSubagentStatus::Running,
        "the agent ended before the turn's generation did"
    );
    let record = registry.get(agent.task_id.as_str()).expect("the record");
    assert!(
        record.status.is_active() && record.stop_requested,
        "{:?}",
        record.status
    );

    // The agent reports its usage, then ends.
    marker.release();
    let (record, task, shown) = kept_agent_end(
        &registry,
        read_snapshot,
        &agent.task_id,
        Duration::from_secs(10),
    );
    assert_eq!(record.status, TaskStatus::Stopped, "{:?}", record.error);
    assert_eq!(record.error, None);
    assert_eq!(task.status, surface::SurfaceTaskStatus::Cancelled);
    assert_eq!(shown.status, surface::SurfaceSubagentStatus::Cancelled);
    assert_eq!(
        shown.owner,
        surface::SurfaceSubagentOwner::Generation {
            fence: fence.clone(),
        }
    );
    assert_eq!(shown.usage, record.usage.map(surface_usage_totals));
    // Only the end landed after the turn was over: the refused report
    // did not, before it or after it.
    assert_eq!(
        shown.revision.get(),
        before_end.revision.get() + 1,
        "{:?}",
        shown.subagent_activity_history
    );
    assert_eq!(
        shown
            .subagent_activity_history
            .last()
            .map(|entry| entry.activity.as_str()),
        Some("cancelled") // Task 9 item 2: the activity names how the agent ended.
    );
    std::thread::sleep(Duration::from_millis(300));
    subagent_terminals_seen(
        &mut subscription,
        &agent.task_id,
        &agent.subagent_id,
        surface::SurfaceTaskStatus::Cancelled,
        &mut seen,
    );
    assert_eq!(
        seen,
        (1, 1),
        "(task Cancelled patches, subagent terminal patches)"
    );
    host.shutdown().expect("shutdown interrupted parent host");
}

/// What a person reads when the background key is refused because the
/// turn's subagents run.
const SUBAGENTS_KEEP_THE_TURN: &str =
    "This turn cannot move to the background while its subagents are running.";

type TransferBackgroundAnswer = Result<
    surface::MutationReply<surface::TransferBackgroundOutput>,
    surface::SurfaceClientCommandError,
>;

/// What the background key sends for the turn whose generation is
/// `fence`, asked from a thread of its own, since the answer can wait
/// for the turn.
fn ask_to_move_the_turn_to_the_background(
    attachment: &surface::FreshSurfaceAttachment,
    fence: &surface::SurfaceOperationFence,
) -> mpsc::Receiver<TransferBackgroundAnswer> {
    let client = attachment.client.clone();
    let fence = fence.clone();
    let (answer_tx, answer_rx) = mpsc::channel();
    std::thread::spawn(move || {
        let _ = answer_tx.send(client.transfer_background(
            surface_request_id(),
            surface::BackgroundTarget::ActiveGeneration { fence },
        ));
    });
    answer_rx
}

/// Whether `answer` refuses to move the generation `fence` to the
/// background because the turn's subagents run.
fn refused_while_its_subagents_run(
    answer: &TransferBackgroundAnswer,
    fence: &surface::SurfaceOperationFence,
) -> bool {
    matches!(
        answer,
        Ok(surface::MutationReply::Uncommitted {
            mutation: surface::UncommittedMutation::Invalid {
                target: Some(surface::MutationTarget::Generation { fence: refused }),
                error,
                ..
            },
        }) if refused == fence
            && error.error().code == surface::SurfaceMutationErrorCode::IllegalState
            && error.error().message.as_str() == SUBAGENTS_KEEP_THE_TURN
            && error.error().winning_request_id.is_none()
    )
}

/// `answer`, told briefly for a failed assertion.
fn background_answer_shown(answer: &TransferBackgroundAnswer) -> String {
    match answer {
        Ok(surface::MutationReply::Committed {
            value: surface::TransferBackgroundOutput::HandedOff { .. },
            ..
        }) => "handed off".to_string(),
        Ok(surface::MutationReply::Committed { .. }) => "queued on start".to_string(),
        Ok(surface::MutationReply::Uncommitted { mutation }) => format!("{mutation:?}"),
        Ok(surface::MutationReply::Deferred { .. }) => "deferred".to_string(),
        Err(error) => format!("{error:?}"),
    }
}

/// Waits for the turn `operation_id` to end, and checks that it ended
/// where it ran: it succeeded in the foreground, and neither its
/// surface nor its main-session record was ever moved to the
/// background.
fn turn_ended_in_the_foreground(
    attachment: &surface::FreshSurfaceAttachment,
    operation_id: &surface::SurfaceOperationId,
    registry: &crate::tasks::TaskRegistry,
    read_snapshot: impl Fn() -> Arc<surface::SurfaceSnapshot>,
) {
    let terminal = attachment
        .client
        .wait_operation_terminal(surface_request_id(), operation_id.clone())
        .expect("wait for the turn to end");
    let surface::WaitOperationTerminalResult::Terminal { value } = terminal else {
        panic!("the turn did not end");
    };
    assert!(
        matches!(value.terminal, surface::OperationTerminal::Succeeded { .. }),
        "{:?}",
        value.terminal
    );
    let snapshot = read_snapshot();
    assert!(
        snapshot
            .background_operations
            .iter()
            .all(|operation| operation.operation_id != *operation_id),
        "the turn was moved to the background"
    );
    let main_session_tasks: Vec<_> = registry
        .list()
        .into_iter()
        .filter(|task| task.task_type == deepanvil_core::task_types::TaskType::MainSession)
        .collect();
    assert!(!main_session_tasks.is_empty(), "the turn's record");
    assert!(
        main_session_tasks.iter().all(|task| !task.is_backgrounded),
        "the turn's record was moved to the background: {main_session_tasks:?}"
    );
}

/// A parent's turn admitted with `prompt` on a fresh thread of `host`,
/// in `approval_mode`, with an attachment that can also answer its tool
/// approvals, and the fence of the generation a hand-off names.
fn start_parent_turn_to_move(
    host: &RuntimeHost,
    cwd: &std::path::Path,
    prompt: &str,
    approval_mode: ApprovalMode,
) -> (
    RuntimeThreadHandle,
    surface::FreshSurfaceAttachment,
    surface::SurfaceOperationId,
    surface::SurfaceOperationFence,
) {
    let mut config = surface_test_config(cwd.to_path_buf(), HistoryMode::Record);
    config.approval_mode = approval_mode;
    let thread = host
        .start_thread(config, "a parent to move")
        .expect("start parent thread");
    let attachment = match thread.surface().attach_fresh(surface::FreshAttachRequest {
        request_id: surface_request_id(),
        role: surface::SurfaceAttachmentRole::Tui,
        requested_capabilities: BTreeSet::from([
            surface::SurfaceCapability::ReadSnapshot,
            surface::SurfaceCapability::SubmitOperation,
            surface::SurfaceCapability::ControlBoundOperation,
            surface::SurfaceCapability::ManageTask,
            surface::SurfaceCapability::RespondGrantedInteraction,
        ]),
        interaction_capabilities: BTreeSet::from([
            surface::SurfaceInteractionKind::ToolApproval,
        ]),
    }) {
        surface::AttachResult::FreshAttached { attachment } => attachment,
        _ => panic!("attach the parent's client"),
    };
    let reserved = committed_surface_value(
        attachment
            .client
            .reserve_operation(
                surface_request_id(),
                surface_user_turn_intent(&attachment.baseline.snapshot, prompt),
            )
            .expect("reserve the parent's turn"),
    );
    let admitted = committed_surface_value(
        attachment
            .client
            .admit_reserved(
                surface_request_id(),
                reserved.operation_id.clone(),
                reserved.lease.lease_id,
            )
            .expect("admit the parent's turn"),
    );
    let surface::AdmissionOutput::Admitted {
        first_generation, ..
    } = admitted
    else {
        panic!("the parent's turn was queued");
    };
    (thread, attachment, reserved.operation_id, first_generation)
}

#[test]
fn a_waiting_parent_receives_its_childs_truncated_read_result() {
    use deepanvil_core::event_schema::{EventEnvelope, EventType};

    struct ProbeParentWait(Mutex<Option<HeldAgentEnd>>);
    impl ThreadOperationExecutor for ProbeParentWait {
        fn run_turn(
            &self,
            thread: &mut RuntimeThread,
            request: &HostedTurnRequest,
            generation: &GenerationContext,
            events: &mut EventFactory,
            writer: &mut (dyn io::Write + Send),
            cancel: &CancelToken,
        ) -> io::Result<ThreadOperationOutcome> {
            let mut request = request.clone();
            if request.prompt.starts_with("mock_wait_for_subagent ")
                && let Some(probe) = self.0.lock().unwrap().take()
            {
                let probe = Mutex::new(Some(probe));
                let steer = generation.steer_handle.clone();
                let observer = request.event_observer();
                request =
                    request.with_event_observer(Arc::new(move |event: &EventEnvelope| {
                        if event.event_type == EventType::ToolCallRequested
                            && event.payload["name"] == "task_wait"
                            && let Some((entered, resume)) = probe.lock().unwrap().take()
                        {
                            steer.probe_next_wait(entered, resume);
                        }
                        observer
                            .as_ref()
                            .map_or(Ok(()), |observer| observer.observe(event))
                    }));
            }
            LegacyThreadOperationExecutor
                .run_turn(thread, &request, generation, events, writer, cancel)
        }
    }

    let home = tempfile::tempdir().unwrap();
    let _home = crate::history::redirect_test_deepanvil_home(home.path());
    let cwd = tempfile::tempdir().unwrap();
    std::fs::write(
        cwd.path().join("large.txt"),
        "a line of text\n".repeat(1_024),
    )
    .unwrap();
    let (entered, wait_entered) = mpsc::sync_channel(1);
    let (resume, wait_resume) = mpsc::channel();
    let host = RuntimeHost::start_with_executor(Arc::new(ProbeParentWait(Mutex::new(Some((
        entered,
        wait_resume,
    ))))))
    .unwrap();
    let release = ReleaseMarker(cwd.path().join("release-read"));
    let child_prompt = format!(
        "mock_stream_tool_release_marker {}",
        serde_json::json!({ "marker": release.0, "toolPrompt": "read large.txt" })
    );
    let (main, attachment, operation, _stop) = start_keeping_parent_turn(
        &host,
        cwd.path(),
        &format!("mock_wait_for_subagent {child_prompt}"),
    );
    let agent = kept_agents_under_way(
        || fresh_surface_attachment(&main.surface()).baseline.snapshot,
        &[&child_prompt],
    )
    .remove(0);
    wait_entered
        .recv_timeout(SURFACE_TEST_TIMEOUT)
        .expect("parent polled task_wait");
    let registry = main.task_registry();
    let running = registry.get(agent.task_id.as_str()).unwrap();
    assert_eq!(running.status, TaskStatus::Running);
    let child = host
        .handle()
        .resolve_live_thread(running.subagent_child_thread_id.as_deref().unwrap())
        .unwrap();
    release.release();
    resume.send(()).unwrap();

    let terminal = attachment
        .client
        .wait_operation_terminal(surface_request_id(), operation)
        .unwrap();
    assert!(matches!(
        terminal,
        surface::WaitOperationTerminalResult::Terminal { value }
            if matches!(value.terminal, surface::OperationTerminal::Succeeded { .. })
    ));
    let record = registry.get(agent.task_id.as_str()).unwrap();
    assert_eq!(record.status, TaskStatus::Completed, "{:?}", record.error);
    assert!(record.output_truncated);
    let child_snapshot = fresh_surface_attachment(&child.surface()).baseline.snapshot;
    assert!(child_snapshot.tools.iter().any(|tool| {
        tool.result
            .as_ref()
            .is_some_and(|result| result.name.as_str() == "read_file" && result.truncated)
    }));
    let snapshot = fresh_surface_attachment(&main.surface()).baseline.snapshot;
    let wait = snapshot
        .tools
        .iter()
        .filter_map(|tool| tool.result.as_ref())
        .find(|result| result.name.as_str() == "task_wait")
        .unwrap();
    let wait: serde_json::Value =
        serde_json::from_str(wait.output.as_ref().unwrap().as_str()).unwrap();
    assert_eq!(wait["return_reason"], "target_reached_terminal");
    assert_eq!(
        wait["tasks"][0]["result"],
        "Mock completed after tool execution."
    );
    host.shutdown().unwrap();
}

#[test]
fn main_waits_for_its_kept_agent_after_its_natural_reply() {
    let cwd = tempfile::tempdir().unwrap();
    let host = RuntimeHost::start().unwrap();
    let marker = cwd.path().join("release-child");
    let description = format!("mock_stream_release_marker {}", marker.display());
    let (thread, attachment, operation, _stop) =
        start_keeping_parent_turn(&host, cwd.path(), &format!("subagent async {description}"));
    let release = ReleaseMarker(marker);
    let read_snapshot = || {
        fresh_surface_attachment_with_capabilities(
            &thread.surface(),
            BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
        )
        .baseline
        .snapshot
    };
    let agent = kept_agents_under_way(read_snapshot, &[&description]).remove(0);
    let reply = "Mock completed after tool execution.";
    let deadline = Instant::now() + SURFACE_TEST_TIMEOUT;
    loop {
        let snapshot = read_snapshot();
        if snapshot.items.iter().any(|item| matches!(item, surface::SurfaceItem::AssistantMessage { text, .. } if text.as_str() == reply))
            || snapshot.assistant_streams.iter().any(|stream| stream.text.as_str() == reply) { break; }
        assert!(
            Instant::now() < deadline,
            "main never produced its post-tool reply"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    let client = attachment.client.clone();
    let (send, terminal) = std::sync::mpsc::channel();
    let waiter = std::thread::spawn(move || {
        let _ = send.send(client.wait_operation_terminal(surface_request_id(), operation));
    });
    assert!(
        matches!(
            terminal.recv_timeout(Duration::from_millis(250)),
            Err(std::sync::mpsc::RecvTimeoutError::Timeout)
        ),
        "main ended with its child still held"
    );
    let registry = thread.task_registry();
    let running = registry.get(agent.task_id.as_str()).unwrap();
    assert_eq!(running.status, TaskStatus::Running);
    let parent = running.parent_task_id.unwrap();
    assert_eq!(registry.get(&parent).unwrap().status, TaskStatus::Running);
    release.release();
    assert!(
        matches!(terminal.recv_timeout(SURFACE_TEST_TIMEOUT).unwrap().unwrap(), surface::WaitOperationTerminalResult::Terminal { value } if matches!(value.terminal, surface::OperationTerminal::Succeeded { .. }))
    );
    waiter.join().unwrap();
    let child = registry.get(agent.task_id.as_str()).unwrap();
    assert_eq!(child.status, TaskStatus::Completed);
    assert!(
        child.completed_at_ms.unwrap()
            <= registry.get(&parent).unwrap().completed_at_ms.unwrap()
    );
}

/// The background key while the turn keeps an async agent running: the
/// person is told at once that the turn stays, the turn and its agent
/// go on, and once the agent has ended the turn ends where it ran, not
/// moved by that old key press.
#[test]
fn a_turn_with_a_running_async_subagent_is_not_moved_to_the_background() {
    let cwd = tempfile::tempdir().unwrap();
    let host = RuntimeHost::start().expect("start host");
    let (thread, attachment, operation_id, _stops_agents) = start_keeping_parent_turn(
        &host,
        cwd.path(),
        "subagent async mock_stream_delay_ms 3000",
    );
    let surface = thread.surface();
    let read_snapshot = || {
        fresh_surface_attachment_with_capabilities(
            &surface,
            BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
        )
        .baseline
        .snapshot
    };
    let registry = thread.task_registry();
    let agent = kept_agents_under_way(read_snapshot, &["mock_stream_delay_ms 3000"]).remove(0);
    let surface::SurfaceSubagentOwner::Generation { fence } = agent.owner.clone() else {
        panic!("the agent is not its parent turn's: {:?}", agent.owner);
    };

    let answer = ask_to_move_the_turn_to_the_background(&attachment, &fence)
        .recv_timeout(Duration::from_secs(2))
        .expect("the background key was left waiting for the turn's agent");
    assert!(
        refused_while_its_subagents_run(&answer, &fence),
        "{}",
        background_answer_shown(&answer)
    );
    // The turn and its agent go on.
    assert_eq!(
        registry
            .get(agent.task_id.as_str())
            .expect("the agent's record")
            .status,
        TaskStatus::Running
    );
    let snapshot = read_snapshot();
    assert_eq!(
        surface::generation_phase(&snapshot, &fence),
        Some(surface::GenerationPhase::Started)
    );
    assert_eq!(
        snapshot
            .subagents
            .iter()
            .find(|subagent| subagent.subagent_id == agent.subagent_id)
            .map(|subagent| subagent.status),
        Some(surface::SurfaceSubagentStatus::Running)
    );

    let (record, _, shown) = kept_agent_end(
        &registry,
        read_snapshot,
        &agent.task_id,
        Duration::from_secs(10),
    );
    assert_eq!(record.status, TaskStatus::Completed, "{:?}", record.error);
    assert_eq!(shown.status, surface::SurfaceSubagentStatus::Completed);
    turn_ended_in_the_foreground(&attachment, &operation_id, &registry, read_snapshot);
    host.shutdown().expect("shutdown host");
}

/// The background key while the turn waits on a sync agent, with an
/// async one running too: refused at once. A person then stops the sync
/// agent, so the turn streams again while its async agent runs, which
/// is where a hand-off used to happen: the turn is not moved then
/// either, and ends where it ran. Both agents run until released, so
/// the async one is still running when the sync one has ended.
#[test]
fn a_turn_waiting_on_a_sync_subagent_is_not_moved_to_the_background() {
    let cwd = tempfile::tempdir().unwrap();
    let markers = tempfile::tempdir().unwrap();
    let release = ReleaseMarker(markers.path().join("release the agents"));
    let host = RuntimeHost::start().expect("start host");
    let (thread, attachment, operation_id, _stops_agents) = start_keeping_parent_turn(
        &host,
        cwd.path(),
        &format!(
            "subagent async_then_sync mock_stream_release_marker {}",
            release.0.display()
        ),
    );
    let surface = thread.surface();
    let read_snapshot = || {
        fresh_surface_attachment_with_capabilities(
            &surface,
            BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
        )
        .baseline
        .snapshot
    };
    let registry = thread.task_registry();
    let agents = kept_agents_under_way(read_snapshot, &["async child", "sync child"]);
    let (agent, sync_agent) = (agents[0].clone(), agents[1].clone());
    let surface::SurfaceSubagentOwner::Generation { fence } = agent.owner.clone() else {
        panic!("the agent is not its parent turn's: {:?}", agent.owner);
    };
    // Both were accepted to run on threads of their own.
    for kept in [&agent, &sync_agent] {
        assert!(
            registry
                .get(kept.task_id.as_str())
                .expect("the agent's record")
                .control
                .gets_a_thread_of_its_own()
        );
    }

    let answer = ask_to_move_the_turn_to_the_background(&attachment, &fence)
        .recv_timeout(Duration::from_secs(2))
        .expect("the background key was left waiting for the turn's sync agent");
    assert!(
        refused_while_its_subagents_run(&answer, &fence),
        "{}",
        background_answer_shown(&answer)
    );

    let (reply, _) = stop_agent_as_a_person(&attachment, read_snapshot, &sync_agent.task_id);
    assert!(
        matches!(reply, surface::MutationReply::Committed { .. }),
        "the sync agent's stop was not answered"
    );
    let (record, _, _) = kept_agent_end(
        &registry,
        read_snapshot,
        &sync_agent.task_id,
        Duration::from_secs(5),
    );
    assert_eq!(record.status, TaskStatus::Stopped, "{:?}", record.error);
    // The turn goes on in the foreground while its async agent runs.
    let snapshot = read_snapshot();
    assert_eq!(
        surface::generation_phase(&snapshot, &fence),
        Some(surface::GenerationPhase::Started)
    );
    assert_eq!(
        registry
            .get(agent.task_id.as_str())
            .expect("the async agent's record")
            .status,
        TaskStatus::Running
    );

    release.release();
    let (record, _, shown) = kept_agent_end(
        &registry,
        read_snapshot,
        &agent.task_id,
        Duration::from_secs(10),
    );
    assert_eq!(record.status, TaskStatus::Completed, "{:?}", record.error);
    assert_eq!(shown.status, surface::SurfaceSubagentStatus::Completed);
    turn_ended_in_the_foreground(&attachment, &operation_id, &registry, read_snapshot);
    host.shutdown().expect("shutdown host");
}

/// The background key while the turn waits for the approval of the call
/// that starts its agent: no agent runs yet, so the request waits for
/// the turn. Once the agent starts, the request is refused and dropped,
/// and the turn is not moved while the agent runs or after it.
#[test]
fn a_background_request_made_before_a_subagent_starts_does_not_move_the_turn() {
    let cwd = tempfile::tempdir().unwrap();
    let host = RuntimeHost::start().expect("start host");
    host.handle().keep_subagents_in_process();
    let _stops_agents = StopsKeptAgents(host.handle());
    let (thread, attachment, operation_id, fence) = start_parent_turn_to_move(
        &host,
        cwd.path(),
        "subagent async mock_stream_delay_ms 3000",
        ApprovalMode::Suggest,
    );
    let surface = thread.surface();
    let mut subscription = surface
        .claim_subscription(&attachment.subscription)
        .expect("claim the parent's subscription");
    let read_snapshot = || {
        fresh_surface_attachment_with_capabilities(
            &surface,
            BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
        )
        .baseline
        .snapshot
    };
    let registry = thread.task_registry();
    let approval = collect_requested_surface_interaction(&mut subscription);
    assert!(
        matches!(
            approval.request,
            surface::SurfaceInteractionRequest::ToolApproval { .. }
        ),
        "the turn did not ask to approve the agent's start"
    );

    let answer = ask_to_move_the_turn_to_the_background(&attachment, &fence);
    assert!(
        answer.recv_timeout(Duration::from_millis(300)).is_err(),
        "the request was answered before any agent started"
    );
    committed_surface_value(
        attachment
            .client
            .respond_interaction_by_id(
                surface_request_id(),
                approval.interaction_id,
                surface::SurfaceClientInteractionAnswer::ToolApproval {
                    decision: surface::SurfaceAllowDeny::Allow,
                },
            )
            .expect("approve the agent's start"),
    );
    let answer = answer
        .recv_timeout(SURFACE_TEST_TIMEOUT)
        .expect("the request was never answered");
    assert!(
        refused_while_its_subagents_run(&answer, &fence),
        "{}",
        background_answer_shown(&answer)
    );
    let agent = kept_agents_under_way(read_snapshot, &["mock_stream_delay_ms 3000"]).remove(0);
    assert_eq!(
        surface::generation_phase(&read_snapshot(), &fence),
        Some(surface::GenerationPhase::Started)
    );

    let (record, _, shown) = kept_agent_end(
        &registry,
        read_snapshot,
        &agent.task_id,
        Duration::from_secs(10),
    );
    assert_eq!(record.status, TaskStatus::Completed, "{:?}", record.error);
    assert_eq!(shown.status, surface::SurfaceSubagentStatus::Completed);
    turn_ended_in_the_foreground(&attachment, &operation_id, &registry, read_snapshot);
    host.shutdown().expect("shutdown host");
}

/// The generation's own check, where it would suspend, decides whatever
/// the turn's actor answered when it was asked: a hand-off that waits
/// is refused there, and dropped, once a kept subagent of the turn
/// runs, and is taken there when none does.
#[test]
fn the_generations_check_refuses_a_waiting_hand_off_while_a_kept_subagent_runs() {
    let cwd = tempfile::tempdir().unwrap();
    let host = RuntimeHost::start().expect("start host");
    let thread = host
        .start_thread(
            surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record),
            "a client to answer",
        )
        .expect("start thread");
    let attachment = fresh_surface_attachment_with_capabilities(
        &thread.surface(),
        BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
    );
    let fence = recovery_matrix_fence();
    let ask = || {
        let (reply, answer) = std::sync::mpsc::sync_channel(1);
        let transfer = PendingSurfaceBackgroundTransfer {
            request_id: surface_request_id(),
            fence: fence.clone(),
            client: attachment.client.clone(),
            reply,
        };
        (transfer, answer)
    };
    let registry = crate::tasks::TaskRegistry::new("the generation's check".into());
    let turn = registry.create_main_session("the turn".into());
    let control = RuntimeSurfaceBackgroundControl::default()
        .refused_while_kept_subagents_run(registry.clone(), turn.id.clone());

    // Asked while none runs: the request waits for the generation.
    let (transfer, answer) = ask();
    control.request(transfer);
    assert!(matches!(
        *control.transfer(),
        SurfaceBackgroundTransfer::Waiting(_)
    ));
    assert!(answer.try_recv().is_err());
    // A kept subagent of the turn starts on a thread of its own before
    // the generation reaches its check.
    let kept = registry.create_subagent_with_parent("kept".into(), None, Some(turn.id.clone()));
    registry.mark_running(&kept.id).expect("the agent runs");
    let kept_control = registry.get(&kept.id).expect("the agent's record").control;
    kept_control.mark_runs_on_its_own_thread();
    assert!(!control.take_suspension_request());
    assert!(matches!(
        *control.transfer(),
        SurfaceBackgroundTransfer::None
    ));
    let refused = answer
        .try_recv()
        .expect("the waiting hand-off was not answered");
    assert!(
        refused_while_its_subagents_run(&refused, &fence),
        "{}",
        background_answer_shown(&refused)
    );

    // Once that agent has ended and said so, the next request is taken.
    registry
        .complete(&kept.id, "done".into())
        .expect("the agent ends");
    kept_control.mark_end_reported();
    let (transfer, answer) = ask();
    control.request(transfer);
    assert!(matches!(
        *control.transfer(),
        SurfaceBackgroundTransfer::Waiting(_)
    ));
    assert!(control.take_suspension_request());
    assert!(matches!(
        *control.transfer(),
        SurfaceBackgroundTransfer::HandingOff(_)
    ));
    assert!(answer.try_recv().is_err());
    drop(control);
    host.shutdown().expect("shutdown host");
}

/// The background key while the turn waits on a sync agent that runs in
/// this process without a thread of its own (here, one isolated in a
/// worktree): the host does not keep such an agent, so the key is not
/// refused. The request waits for the turn, as on a host that keeps
/// none, and the turn is moved to the background once the agent ends.
#[test]
fn a_turn_waiting_on_a_sync_subagent_without_a_thread_of_its_own_is_moved_after_it() {
    let cwd = tempfile::tempdir().unwrap();
    a_repository_with_a_commit(cwd.path());
    let markers = tempfile::tempdir().unwrap();
    let release = ReleaseMarker(markers.path().join("release the agent"));
    let host = RuntimeHost::start().expect("start host");
    host.handle().keep_subagents_in_process();
    let _stops_agents = StopsKeptAgents(host.handle());
    let child_prompt = format!("mock_stream_release_marker {}", release.0.display());
    let (thread, attachment, operation_id, fence) = start_parent_turn_to_move(
        &host,
        cwd.path(),
        &format!("subagent worktree sync {child_prompt}"),
        ApprovalMode::FullAuto,
    );
    let surface = thread.surface();
    let read_snapshot = || {
        fresh_surface_attachment_with_capabilities(
            &surface,
            BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
        )
        .baseline
        .snapshot
    };
    let registry = thread.task_registry();
    let deadline = Instant::now() + SURFACE_TEST_TIMEOUT;
    let agent = loop {
        let found = read_snapshot()
            .subagents
            .iter()
            .find(|subagent| {
                subagent.description.as_str() == child_prompt
                    && subagent.status == surface::SurfaceSubagentStatus::Running
            })
            .cloned();
        if let Some(agent) = found {
            break agent;
        }
        assert!(
            Instant::now() < deadline,
            "the agent never showed running: {:?}",
            read_snapshot().subagents
        );
        std::thread::sleep(Duration::from_millis(10));
    };
    let record = registry
        .get(agent.task_id.as_str())
        .expect("the agent's record");
    assert_eq!(record.worker_pid, None);
    assert!(record.subagent_launch_intent.is_some());
    assert!(!record.control.gets_a_thread_of_its_own());
    assert!(!record.control.runs_on_its_own_thread());
    assert!(agent.continuation.is_some());

    let answer = ask_to_move_the_turn_to_the_background(&attachment, &fence);
    if let Ok(answer) = answer.recv_timeout(Duration::from_millis(300)) {
        panic!(
            "the request was answered while the agent ran: {}",
            background_answer_shown(&answer)
        );
    }
    assert_eq!(
        registry
            .get(agent.task_id.as_str())
            .expect("the agent's record")
            .status,
        TaskStatus::Running
    );

    release.release();
    let answer = answer
        .recv_timeout(SURFACE_TEST_TIMEOUT)
        .expect("the request was never answered");
    assert!(
        matches!(
            answer,
            Ok(surface::MutationReply::Committed {
                value: surface::TransferBackgroundOutput::HandedOff { .. },
                ..
            })
        ),
        "{}",
        background_answer_shown(&answer)
    );
    let record = registry
        .get(agent.task_id.as_str())
        .expect("the agent's record");
    assert_eq!(record.status, TaskStatus::Completed, "{:?}", record.error);
    let _ = attachment
        .client
        .wait_operation_terminal(surface_request_id(), operation_id);
    host.shutdown().expect("shutdown host");
}

/// On a host that keeps its subagents, a turn whose only running child
/// runs in a worker process is moved to the background as before: that
/// child goes on in its own process whatever its parent's turn does.
/// No worker is started here: the child's record is made by hand in the
/// shape a launch in a worker process leaves, with no launch intent, not
/// accepted for a thread of its own, and with a worker pid.
#[test]
fn a_turn_whose_running_child_is_in_a_worker_process_is_moved_to_the_background() {
    let cwd = tempfile::tempdir().unwrap();
    let host = RuntimeHost::start().expect("start host");
    host.handle().keep_subagents_in_process();
    let (thread, attachment, operation_id, fence) = start_parent_turn_to_move(
        &host,
        cwd.path(),
        "mock_stream_delay_ms 3000",
        ApprovalMode::FullAuto,
    );
    let registry = thread.task_registry();
    let deadline = Instant::now() + SURFACE_TEST_TIMEOUT;
    let turn_task = loop {
        if let Some(task) = registry.list().into_iter().find(|task| {
            task.task_type == deepanvil_core::task_types::TaskType::MainSession
                && task.status == TaskStatus::Running
        }) {
            break task;
        }
        assert!(Instant::now() < deadline, "the turn's record never ran");
        std::thread::sleep(Duration::from_millis(10));
    };
    let detached = registry.create_subagent_with_parent(
        "a child in a worker process".into(),
        None,
        Some(turn_task.id.clone()),
    );
    registry
        .mark_running(&detached.id)
        .expect("the detached child runs");
    registry
        .mark_worker_spawned(&detached.id, 4242)
        .expect("the detached child has a worker");
    let record = registry.get(&detached.id).expect("the detached child");
    assert!(record.subagent_launch_intent.is_none());
    assert!(!record.control.gets_a_thread_of_its_own());

    let answer = ask_to_move_the_turn_to_the_background(&attachment, &fence)
        .recv_timeout(SURFACE_TEST_TIMEOUT)
        .expect("the request was never answered");
    assert!(
        matches!(
            answer,
            Ok(surface::MutationReply::Committed {
                value: surface::TransferBackgroundOutput::HandedOff { .. },
                ..
            })
        ),
        "{}",
        background_answer_shown(&answer)
    );
    assert!(
        registry
            .get(&turn_task.id)
            .expect("the turn's record")
            .is_backgrounded
    );
    registry
        .stop(&detached.id, "the test is over".into())
        .expect("stop the detached child");
    let _ = attachment
        .client
        .wait_operation_terminal(surface_request_id(), operation_id);
    host.shutdown().expect("shutdown host");
}

/// On a host that does not keep its subagents, nothing changes: a
/// request made while the turn waits on a child it runs is not refused,
/// and the turn is moved to the background once the child is done.
#[test]
fn a_host_that_does_not_keep_its_subagents_moves_the_turn_as_before() {
    let cwd = tempfile::tempdir().unwrap();
    let host = RuntimeHost::start().expect("start host");
    let (thread, attachment, operation_id, fence) = start_parent_turn_to_move(
        &host,
        cwd.path(),
        "subagent sync mock_stream_delay_ms 1500",
        ApprovalMode::FullAuto,
    );
    let surface = thread.surface();
    let deadline = Instant::now() + SURFACE_TEST_TIMEOUT;
    let agent = loop {
        let snapshot = fresh_surface_attachment_with_capabilities(
            &surface,
            BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
        )
        .baseline
        .snapshot;
        if let Some(agent) = snapshot
            .subagents
            .iter()
            .find(|subagent| subagent.status == surface::SurfaceSubagentStatus::Running)
            .cloned()
        {
            break agent;
        }
        assert!(Instant::now() < deadline, "the child never ran");
        std::thread::sleep(Duration::from_millis(10));
    };

    let answer = ask_to_move_the_turn_to_the_background(&attachment, &fence)
        .recv_timeout(SURFACE_TEST_TIMEOUT)
        .expect("the request was never answered");
    assert!(
        matches!(
            answer,
            Ok(surface::MutationReply::Committed {
                value: surface::TransferBackgroundOutput::HandedOff { .. },
                ..
            })
        ),
        "{}",
        background_answer_shown(&answer)
    );
    let record = thread
        .task_registry()
        .get(agent.task_id.as_str())
        .expect("the child's record");
    assert!(
        !record.status.is_active(),
        "the turn was moved while its child ran: {:?}",
        record.status
    );
    let _ = attachment
        .client
        .wait_operation_terminal(surface_request_id(), operation_id);
    host.shutdown().expect("shutdown host");
}

/// A host that does not keep its children in its process has no way to
/// stop one that is part of a running turn on its own, as before: a
/// person's stop of it is refused in the words a person now reads, and
/// the child goes on.
#[test]
fn a_subagent_that_cannot_be_stopped_alone_is_refused_with_the_new_sentence() {
    let cwd = tempfile::tempdir().unwrap();
    let host = RuntimeHost::start().expect("start refused subagent stop host");
    let mut config = surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record);
    config.approval_mode = ApprovalMode::FullAuto;
    let thread = host
        .start_thread(config, "refuse a subagent stop")
        .expect("start parent thread");
    let surface = thread.surface();
    let attachment = fresh_surface_attachment_with_capabilities(
        &surface,
        BTreeSet::from([
            surface::SurfaceCapability::ReadSnapshot,
            surface::SurfaceCapability::SubmitOperation,
            surface::SurfaceCapability::ControlBoundOperation,
            surface::SurfaceCapability::ManageTask,
        ]),
    );
    let reserved = committed_surface_value(
        attachment
            .client
            .reserve_operation(
                surface_request_id(),
                surface_user_turn_intent(
                    &attachment.baseline.snapshot,
                    "subagent sync mock_stream_delay_ms 30000",
                ),
            )
            .expect("reserve the parent's turn"),
    );
    let admitted = committed_surface_value(
        attachment
            .client
            .admit_reserved(
                surface_request_id(),
                reserved.operation_id.clone(),
                reserved.lease.lease_id,
            )
            .expect("admit the parent's turn"),
    );
    assert!(
        matches!(admitted, surface::AdmissionOutput::Admitted { .. }),
        "the parent's turn was queued"
    );
    let deadline = Instant::now() + SURFACE_TEST_TIMEOUT;
    let task = loop {
        let snapshot = fresh_surface_attachment_with_capabilities(
            &surface,
            BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
        )
        .baseline
        .snapshot;
        let running = snapshot.subagents.iter().find(|subagent| {
            subagent.status == surface::SurfaceSubagentStatus::Running
                && matches!(
                    subagent.owner,
                    surface::SurfaceSubagentOwner::Generation { .. }
                )
        });
        if let Some(task) = running.and_then(|subagent| {
            snapshot
                .tasks
                .iter()
                .find(|task| task.task_id == subagent.task_id)
                .cloned()
        }) {
            break task;
        }
        assert!(
            Instant::now() < deadline,
            "the agent never got under way: {:?}",
            snapshot.subagents
        );
        std::thread::sleep(Duration::from_millis(10));
    };

    let reply = attachment
        .client
        .task_control(
            surface_request_id(),
            surface::TaskControlAction::Stop {
                fence: surface::SurfaceTaskFence {
                    task_id: task.task_id.clone(),
                    task_revision: task.revision,
                    background_owner: task.background_fence.clone(),
                },
            },
        )
        .expect("ask to stop the agent");
    let surface::MutationReply::Uncommitted {
        mutation: surface::UncommittedMutation::Invalid { error, .. },
    } = reply
    else {
        panic!("the stop was not refused");
    };
    assert_eq!(
        error.error().message.as_str(),
        "this subagent cannot be stopped independently"
    );
    assert_eq!(
        error.error().code,
        surface::SurfaceMutationErrorCode::IllegalState
    );
    let reply = attachment
        .client
        .task_control(
            surface_request_id(),
            surface::TaskControlAction::StopWithOrigin {
                fence: surface::SurfaceTaskFence {
                    task_id: task.task_id.clone(),
                    task_revision: task.revision,
                    background_owner: task.background_fence.clone(),
                },
                origin: surface::StopOrigin::AgentConversation,
            },
        )
        .expect("ask to stop from the conversation");
    let surface::MutationReply::Uncommitted {
        mutation:
            surface::UncommittedMutation::Invalid {
                error: conversation_error,
                ..
            },
    } = reply
    else {
        panic!("the conversation stop was not refused");
    };
    let record = thread
        .task_registry()
        .get(task.task_id.as_str())
        .expect("the agent's record");
    assert_eq!(record.status, TaskStatus::Running);
    assert!(!record.stop_requested);

    let _ = attachment
        .client
        .cancel_operation(surface_request_id(), reserved.operation_id.clone());
    let _ = attachment
        .client
        .wait_operation_terminal(surface_request_id(), reserved.operation_id);
    host.shutdown()
        .expect("shutdown refused subagent stop host");
    assert_eq!(
        conversation_error.error().code,
        surface::SurfaceMutationErrorCode::UnsupportedOperation
    );
    assert_eq!(conversation_error.error().message, error.error().message);
}

#[test]
fn checkpoint_failed_provider_cancel_rebuilds_a_ready_completion() {
    let cwd = tempfile::tempdir().unwrap();
    let host = RuntimeHost::start().expect("start provider cancel checkpoint race host");
    let thread = host
        .start_thread(
            surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record),
            "cancel ready provider completion after checkpoint failure",
        )
        .expect("start provider cancel checkpoint race thread");
    let transcript_path = SessionStore::new()
        .load_session(thread.thread_id())
        .expect("load provider cancel checkpoint transcript")
        .path;
    let surface = thread.surface();
    let attachment = fresh_surface_attachment(&surface);
    let reserved = committed_surface_value(
        attachment
            .client
            .reserve_operation(
                surface_request_id(),
                surface_user_turn_intent(
                    &attachment.baseline.snapshot,
                    "mock_stream_delay_ms 100 test_provider_completion_notify_delay_ms=500",
                ),
            )
            .expect("reserve provider cancel checkpoint race operation"),
    );
    let admitted = committed_surface_value(
        attachment
            .client
            .admit_reserved(
                surface_request_id(),
                reserved.operation_id.clone(),
                reserved.lease.lease_id,
            )
            .expect("admit provider cancel checkpoint race operation"),
    );
    let surface::AdmissionOutput::Admitted {
        first_generation, ..
    } = admitted
    else {
        panic!("provider cancel checkpoint race operation was queued");
    };
    let transfer = committed_surface_value(
        attachment
            .client
            .transfer_background(
                surface_request_id(),
                surface::BackgroundTarget::ActiveGeneration {
                    fence: first_generation,
                },
            )
            .expect("transfer provider cancel checkpoint race operation"),
    );
    let surface::TransferBackgroundOutput::HandedOff {
        background_fence, ..
    } = transfer
    else {
        panic!("provider cancel checkpoint transfer was queued");
    };
    let task_id = fresh_surface_attachment_with_capabilities(
        &surface,
        BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
    )
    .baseline
    .snapshot
    .background_operations
    .iter()
    .find(|background| background.fence == background_fence)
    .and_then(|background| background.task_id.clone())
    .expect("provider cancel checkpoint race owns a task");
    let deadline = Instant::now() + SURFACE_TEST_TIMEOUT;
    // The provider records its outcome durably and then holds the
    // completion notification for 500ms. Wait for the record itself: a
    // fixed pause lost the race to a slow write on a loaded CI runner.
    while thread
        .task_registry()
        .typed_provider_outcome(task_id.as_str())
        .is_none()
    {
        assert!(
            Instant::now() < deadline,
            "provider completion must own a private durable recovery receipt before notification"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(
        thread
            .task_registry()
            .get(task_id.as_str())
            .expect("provider task remains visible")
            .status,
        TaskStatus::Running,
        "private durable outcome must not expose legacy terminal state before surface commit"
    );
    surface::JsonlSurfaceCommitLedger::inject_terminal_checkpoint_failures(transcript_path, 10);
    assert!(matches!(
        attachment
            .client
            .cancel_operation(surface_request_id(), reserved.operation_id.clone()),
        Err(surface::SurfaceClientCommandError::RuntimeUnavailable)
    ));
    loop {
        let snapshot = fresh_surface_attachment_with_capabilities(
            &surface,
            BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
        )
        .baseline
        .snapshot;
        let operation = snapshot
            .operation_history
            .iter()
            .find(|operation| operation.operation_id == reserved.operation_id)
            .expect("provider cancel checkpoint operation remains in history");
        if let Some(terminal) = operation.terminal.as_ref() {
            assert!(matches!(
                terminal.terminal,
                surface::OperationTerminal::Cancelled { .. }
            ));
            assert!(
                operation.pending_control.is_none(),
                "terminal provider cancel must consume its control intent"
            );
            let task = snapshot
                .tasks
                .iter()
                .find(|task| task.task_id == task_id)
                .expect("provider cancel checkpoint task remains projected");
            assert_eq!(task.status, surface::SurfaceTaskStatus::Cancelled);
            break;
        }
        assert!(
            Instant::now() < deadline,
            "checkpoint-failed provider cancel left completion permanently pending"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    host.shutdown()
        .expect("shutdown provider cancel checkpoint race host");
}

#[test]
fn provider_outcome_persistence_failure_remains_actor_owned_until_retry() {
    let cwd = tempfile::tempdir().unwrap();
    let host = RuntimeHost::start().expect("start provider outcome persistence retry host");
    let thread = host
        .start_thread(
            surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record),
            "retry provider outcome persistence",
        )
        .expect("start provider outcome persistence retry thread");
    let surface = thread.surface();
    let attachment = fresh_surface_attachment(&surface);
    let reserved = committed_surface_value(
        attachment
            .client
            .reserve_operation(
                surface_request_id(),
                surface_user_turn_intent(
                    &attachment.baseline.snapshot,
                    "mock_stream_delay_ms 250",
                ),
            )
            .expect("reserve provider outcome persistence retry operation"),
    );
    let admitted = committed_surface_value(
        attachment
            .client
            .admit_reserved(
                surface_request_id(),
                reserved.operation_id.clone(),
                reserved.lease.lease_id,
            )
            .expect("admit provider outcome persistence retry operation"),
    );
    let surface::AdmissionOutput::Admitted {
        first_generation, ..
    } = admitted
    else {
        panic!("provider outcome persistence retry operation was queued");
    };
    let _ = committed_surface_value(
        attachment
            .client
            .transfer_background(
                surface_request_id(),
                surface::BackgroundTarget::ActiveGeneration {
                    fence: first_generation,
                },
            )
            .expect("transfer provider outcome persistence retry operation"),
    );
    TaskRegistry::inject_typed_provider_outcome_write_failures(
        &thread
            .session_id()
            .expect("recorded thread has a session id"),
        3,
    );

    let deadline = Instant::now() + SURFACE_TEST_TIMEOUT;
    loop {
        let snapshot = fresh_surface_attachment_with_capabilities(
            &surface,
            BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
        )
        .baseline
        .snapshot;
        let operation = snapshot
            .operation_history
            .iter()
            .find(|operation| operation.operation_id == reserved.operation_id)
            .expect("provider outcome persistence retry operation remains in history");
        if operation.terminal.is_some() {
            assert!(snapshot.items.iter().any(|item| {
                matches!(
                    item,
                    surface::SurfaceItem::AssistantMessage { text, .. }
                        if text.as_str().contains("Mock slow stream completed.")
                )
            }));
            break;
        }
        assert!(
            Instant::now() < deadline,
            "provider outcome persistence failure lost its actor-owned retry"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    host.shutdown()
        .expect("shutdown provider outcome persistence retry host");
}

#[derive(Clone, Copy)]
enum ProviderAppendFailureStage {
    Completion,
    Terminal,
}

fn assert_provider_append_failure_rebases_after_foreign_commit(
    failure_stage: ProviderAppendFailureStage,
) {
    let cwd = tempfile::tempdir().unwrap();
    let host = RuntimeHost::start().expect("start provider append retry host");
    let thread = host
        .start_thread(
            surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record),
            "rebase provider completion after foreign commit",
        )
        .expect("start provider append retry thread");
    let transcript_path = SessionStore::new()
        .load_session(thread.thread_id())
        .expect("load provider append retry transcript")
        .path;
    let surface = thread.surface();
    let attachment = fresh_surface_attachment(&surface);
    let reserved = committed_surface_value(
        attachment
            .client
            .reserve_operation(
                surface_request_id(),
                surface_user_turn_intent(
                    &attachment.baseline.snapshot,
                    "mock_stream_delay_ms 100",
                ),
            )
            .expect("reserve provider append retry operation"),
    );
    let admitted = committed_surface_value(
        attachment
            .client
            .admit_reserved(
                surface_request_id(),
                reserved.operation_id.clone(),
                reserved.lease.lease_id,
            )
            .expect("admit provider append retry operation"),
    );
    let surface::AdmissionOutput::Admitted {
        first_generation, ..
    } = admitted
    else {
        panic!("provider append retry operation was queued");
    };
    let _ = committed_surface_value(
        attachment
            .client
            .transfer_background(
                surface_request_id(),
                surface::BackgroundTarget::ActiveGeneration {
                    fence: first_generation,
                },
            )
            .expect("transfer provider append retry operation"),
    );
    match failure_stage {
        ProviderAppendFailureStage::Completion => {
            surface::JsonlSurfaceCommitLedger::inject_provider_completion_append_failures(
                transcript_path,
                10,
            );
        }
        ProviderAppendFailureStage::Terminal => {
            surface::JsonlSurfaceCommitLedger::inject_provider_terminal_append_failures(
                transcript_path,
                10,
            );
        }
    }
    let deadline = Instant::now() + SURFACE_TEST_TIMEOUT;
    loop {
        let snapshot = fresh_surface_attachment_with_capabilities(
            &surface,
            BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
        )
        .baseline
        .snapshot;
        let operation = snapshot
            .operation_history
            .iter()
            .find(|operation| operation.operation_id == reserved.operation_id)
            .expect("provider append retry operation remains in history");
        let expected_stage = match failure_stage {
            ProviderAppendFailureStage::Completion => operation.finalization.is_none(),
            ProviderAppendFailureStage::Terminal => {
                operation.finalization.is_some() && operation.terminal.is_none()
            }
        };
        if expected_stage
            && thread
                .surface_actor_probe_for_test(reserved.operation_id.clone())
                .expect("probe provider append retry")
                .pending_workflow_completion
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "provider append failure did not retain its live owner"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    let before_settings = fresh_surface_attachment_with_capabilities(
        &surface,
        BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
    )
    .baseline
    .snapshot;
    let settings = committed_surface_value(
        attachment
            .client
            .update_settings(
                surface_request_id(),
                before_settings.settings.thread_revision,
                surface::NonEmptyVec::try_new(vec![surface::RuntimeSettingsPatch::SetModel {
                    model: surface::NonEmptyText::try_new("provider-append-cursor-advance")
                        .unwrap(),
                }])
                .unwrap(),
            )
            .expect("advance surface cursor after provider append failure"),
    );
    assert!(
        settings.cursor.next_seq > before_settings.cursor.next_seq,
        "foreign settings commit must advance the surface cursor"
    );
    loop {
        let snapshot = fresh_surface_attachment_with_capabilities(
            &surface,
            BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
        )
        .baseline
        .snapshot;
        let operation = snapshot
            .operation_history
            .iter()
            .find(|operation| operation.operation_id == reserved.operation_id)
            .expect("provider append retry operation remains in history");
        if let Some(terminal) = operation.terminal.as_ref() {
            assert!(matches!(
                terminal.terminal,
                surface::OperationTerminal::Succeeded { .. }
            ));
            let task = snapshot
                .tasks
                .iter()
                .find(|task| task.parent_operation.as_ref() == Some(&reserved.operation_id))
                .expect("provider append retry task remains projected");
            assert_eq!(task.status, surface::SurfaceTaskStatus::Completed);
            break;
        }
        assert!(
            Instant::now() < deadline,
            "provider append retry kept a stale cursor batch"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(
        !thread
            .surface_actor_probe_for_test(reserved.operation_id)
            .expect("probe settled provider append retry")
            .pending_workflow_completion
    );
    host.shutdown()
        .expect("shutdown provider append retry host");
}

#[test]
fn provider_completion_append_failure_rebases_after_foreign_commit() {
    assert_provider_append_failure_rebases_after_foreign_commit(
        ProviderAppendFailureStage::Completion,
    );
}

#[test]
fn provider_terminal_append_failure_rebases_after_foreign_commit() {
    assert_provider_append_failure_rebases_after_foreign_commit(
        ProviderAppendFailureStage::Terminal,
    );
}

#[test]
fn provider_response_checkpoint_failure_retries_exact_semantic_batch() {
    let cwd = tempfile::tempdir().unwrap();
    let host =
        RuntimeHost::start_with_executor(Arc::new(ProviderResponseCheckpointRetryExecutor))
            .expect("start runtime host");
    let thread = host
        .start_thread(
            surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record),
            "retry provider response semantic batch",
        )
        .expect("start recorded runtime thread");
    let transcript_path = SessionStore::new()
        .load_session(thread.thread_id())
        .expect("load runtime transcript")
        .path;
    surface::JsonlSurfaceCommitLedger::inject_provider_response_checkpoint_failures(
        transcript_path,
        2,
    );
    let surface = thread.surface();
    let attachment = fresh_surface_attachment(&surface);
    let reserved = committed_surface_value(
        attachment
            .client
            .reserve_operation(
                surface_request_id(),
                surface_user_turn_intent(
                    &attachment.baseline.snapshot,
                    "provider response checkpoint retry",
                ),
            )
            .expect("reserve typed operation"),
    );
    let operation_id = reserved.operation_id.clone();
    let _ = committed_surface_value(
        attachment
            .client
            .admit_reserved(
                surface_request_id(),
                operation_id.clone(),
                reserved.lease.lease_id,
            )
            .expect("admit typed operation"),
    );
    let terminal = attachment
        .client
        .wait_operation_terminal(surface_request_id(), operation_id)
        .expect("wait semantic retry terminal");
    assert!(matches!(
        terminal,
        surface::WaitOperationTerminalResult::Terminal { value }
            if matches!(value.terminal, surface::OperationTerminal::Succeeded { .. })
    ));
    let snapshot = fresh_surface_attachment(&surface).baseline.snapshot;
    assert_eq!(snapshot.context.used_tokens, 151_063);
    // The compaction line at the default Max effort.
    assert_eq!(snapshot.context.limit_tokens, 768_928);
    host.shutdown()
        .expect("shutdown semantic retry runtime host");
}

fn run_usage_turn(surface: &surface::RuntimeSurfaceHandle, intent_text: &str) {
    let attachment = fresh_surface_attachment(surface);
    let reserved = committed_surface_value(
        attachment
            .client
            .reserve_operation(
                surface_request_id(),
                surface_user_turn_intent(&attachment.baseline.snapshot, intent_text),
            )
            .expect("reserve usage turn"),
    );
    let operation_id = reserved.operation_id.clone();
    let _ = committed_surface_value(
        attachment
            .client
            .admit_reserved(
                surface_request_id(),
                operation_id.clone(),
                reserved.lease.lease_id,
            )
            .expect("admit usage turn"),
    );
    let terminal = attachment
        .client
        .wait_operation_terminal(surface_request_id(), operation_id)
        .expect("wait usage turn");
    assert!(matches!(
        terminal,
        surface::WaitOperationTerminalResult::Terminal { value }
            if matches!(value.terminal, surface::OperationTerminal::Succeeded { .. })
    ));
}

#[test]
fn resume_moves_a_recorded_meter_ceiling_to_the_compaction_line() {
    let cwd = tempfile::tempdir().unwrap();
    let host =
        RuntimeHost::start_with_executor(Arc::new(ProviderResponseCheckpointRetryExecutor))
            .expect("start runtime host");
    // Metering against the full window, as builds before the compaction
    // line did, leaves a 1,000,000 ceiling in the ledger's Context events.
    let mut config = surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record);
    config.model_runtime.auto_compact_token_limit = Some(1_000_000);
    config.model_runtime.soft_compact_token_limit = Some(1_000_000);
    let thread = host
        .start_thread(config, "full-window meter")
        .expect("start recorded runtime thread");
    run_usage_turn(&thread.surface(), "record a context update");
    let recorded = fresh_surface_attachment(&thread.surface())
        .baseline
        .snapshot;
    assert_eq!(recorded.context.used_tokens, 151_063);
    assert_eq!(recorded.context.limit_tokens, 1_000_000);
    let thread_id = thread.thread_id().to_string();
    thread.shutdown().expect("shutdown recorded thread");
    host.shutdown().expect("shutdown recorded host");

    let resumed_host =
        RuntimeHost::start_with_executor(Arc::new(PanicExecutor)).expect("start resumed host");
    let resumed = resumed_host
        .start_thread(
            surface_test_config(cwd.path().to_path_buf(), HistoryMode::Resume(thread_id)),
            "resume full-window meter",
        )
        .expect("resume recorded thread");
    let snapshot = fresh_surface_attachment(&resumed.surface())
        .baseline
        .snapshot;
    // The compaction line at the default Max effort, before any new turn.
    assert_eq!(snapshot.context.limit_tokens, 768_928);
    assert_eq!(snapshot.context.used_tokens, 151_063);
    resumed.shutdown().expect("shutdown resumed thread");
    resumed_host.shutdown().expect("shutdown resumed host");
}

#[test]
fn effort_switch_moves_the_meter_ceiling_to_the_new_compaction_line() {
    let cwd = tempfile::tempdir().unwrap();
    let host =
        RuntimeHost::start_with_executor(Arc::new(ProviderResponseCheckpointRetryExecutor))
            .expect("start runtime host");
    let thread = host
        .start_thread(
            surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record),
            "effort meter",
        )
        .expect("start recorded runtime thread");
    let surface = thread.surface();
    let capabilities = BTreeSet::from([
        surface::SurfaceCapability::ReadSnapshot,
        surface::SurfaceCapability::SubmitOperation,
        surface::SurfaceCapability::ManageThreadSettings,
    ]);
    let attachment = fresh_surface_attachment_with_capabilities(&surface, capabilities.clone());
    assert_eq!(attachment.baseline.snapshot.context.limit_tokens, 768_928);

    // A direct settings update, as /effort sends, moves the ceiling.
    let _ = committed_surface_value(
        attachment
            .client
            .update_settings(
                surface_request_id(),
                attachment.baseline.snapshot.settings.thread_revision,
                surface::NonEmptyVec::try_new(vec![
                    surface::RuntimeSettingsPatch::SetReasoning {
                        effort: surface::SurfaceReasoningEffort::High,
                    },
                ])
                .unwrap(),
            )
            .expect("switch to high effort"),
    );
    let snapshot = fresh_surface_attachment(&surface).baseline.snapshot;
    assert_eq!(snapshot.context.limit_tokens, 800_000);

    // So do settings a turn applies before it is requested.
    let current = fresh_surface_attachment_with_capabilities(&surface, capabilities);
    let mut intent = surface_user_turn_intent(&current.baseline.snapshot, "back to max");
    intent.settings_preparation =
        surface::OperationSettingsPreparation::ApplyThreadOverridesBeforeRequested {
            expected_settings_revision: current.baseline.snapshot.settings.thread_revision,
            expected_policy_epoch: current.baseline.snapshot.settings.effective.policy_epoch,
            patches: surface::NonEmptyVec::try_new(vec![
                surface::RuntimeSettingsPatch::SetReasoning {
                    effort: surface::SurfaceReasoningEffort::Max,
                },
            ])
            .unwrap(),
        };
    let reserved = committed_surface_value(
        current
            .client
            .reserve_operation(surface_request_id(), intent)
            .expect("reserve max-effort turn"),
    );
    let snapshot = fresh_surface_attachment(&surface).baseline.snapshot;
    assert_eq!(snapshot.context.limit_tokens, 768_928);

    let operation_id = reserved.operation_id.clone();
    let _ = committed_surface_value(
        current
            .client
            .admit_reserved(
                surface_request_id(),
                operation_id.clone(),
                reserved.lease.lease_id,
            )
            .expect("admit max-effort turn"),
    );
    let _ = current
        .client
        .wait_operation_terminal(surface_request_id(), operation_id)
        .expect("wait max-effort turn");
    let snapshot = fresh_surface_attachment(&surface).baseline.snapshot;
    assert_eq!(snapshot.context.used_tokens, 151_063);
    assert_eq!(snapshot.context.limit_tokens, 768_928);
    thread.shutdown().expect("shutdown effort meter thread");
    host.shutdown().expect("shutdown effort meter host");
}

#[test]
fn startup_mode_cannot_override_a_restored_child_policy() {
    let cwd = tempfile::tempdir().unwrap();
    crate::history::with_redirected_deepanvil_home("startup-child-policy", |_| {
        let registry = TaskRegistry::new_for_cwd("parent-task-session".into(), cwd.path());
        let task = registry.create_subagent("saved child".into(), Some("general".into()));
        let config = surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record);
        let host = RuntimeHost::start_with_executor(Arc::new(PanicExecutor)).unwrap();
        let thread = host
            .start_thread_with_request(
                RuntimeThreadStartRequest::new(config.clone(), "saved child")
                    .with_agent_parent(
                        "parent-thread",
                        "root-thread",
                        1,
                        deepanvil_core::subagent_types::SubagentType::General,
                        task.id.clone(),
                        registry.clone(),
                    ),
            )
            .unwrap();
        let child_id = thread.thread_id().to_string();
        registry.bind_subagent_thread(&task.id, &child_id).unwrap();
        thread.shutdown().unwrap();
        host.shutdown().unwrap();

        let mut resume = config;
        resume.history_mode = HistoryMode::Resume(child_id.clone());
        resume.approval_mode = ApprovalMode::FullAuto;
        resume.execution_profile = deepanvil_core::capability::ExecutionProfile::TrustedHost;
        resume.startup_approval_mode = Some(ApprovalMode::FullAuto);
        let host = RuntimeHost::start_with_executor(Arc::new(PanicExecutor)).unwrap();
        let result = host.start_thread(resume.clone(), "override saved child");
        assert!(
            matches!(result, Err(RuntimeHostError::ThreadStartFailed { ref message })
            if message.contains("child") && message.contains("startup")),
            "child resume must reject an explicit startup policy override"
        );
        resume.startup_approval_mode = None;
        resume.approval_mode = ApprovalMode::Suggest;
        resume.execution_profile = deepanvil_core::capability::ExecutionProfile::Workspace;
        let thread = host.start_thread(resume, "saved child policy").unwrap();
        assert_eq!(
            fresh_surface_attachment(&thread.surface())
                .baseline
                .snapshot
                .settings
                .effective
                .approval_mode,
            surface::SurfaceApprovalMode::Suggest
        );
        thread.shutdown().unwrap();
        host.shutdown().unwrap();
    });
}

#[cfg(unix)]
#[test]
fn hydrated_process_workspace_refuses_a_later_link_swap() {
    const CHILD: &str = "DEEPANVIL_TEST_HYDRATED_PROCESS_WORKSPACE";
    if std::env::var_os(CHILD).is_none() {
        // Changing the working directory here would affect the other tests.
        let fixture = tempfile::tempdir().unwrap();
        let cwd = fixture.path().join("workspace");
        std::fs::create_dir(&cwd).unwrap();
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .current_dir(cwd)
            .env_remove("DEEPANVIL_HOME")
            .env(CHILD, "1")
            .args([
                "--exact",
                concat!(
                    module_path!(),
                    "::hydrated_process_workspace_refuses_a_later_link_swap"
                )
                .split_once("::")
                .unwrap()
                .1,
            ])
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && stdout.contains("1 passed"),
            "{stdout}"
        );
        return;
    }

    let cwd = std::env::current_dir().unwrap();
    let saved = surface_test_config(cwd.clone(), HistoryMode::Disabled);
    let snapshot = initial_surface_snapshot(
        surface::SurfaceThreadId::try_from_bytes(*uuid::Uuid::now_v7().as_bytes()).unwrap(),
        surface::SurfaceIncarnation::try_from_bytes(*uuid::Uuid::now_v7().as_bytes()).unwrap(),
        surface::ThreadOwnerEpoch::new(1),
        surface::ThreadPersistence::EphemeralAttached,
        &saved,
        "restored workspace",
        None,
    )
    .unwrap();
    let mut config = RunConfig::default();
    hydrate_run_config_from_surface_settings(&mut config, &snapshot.settings.effective)
        .unwrap();

    let moved = cwd.with_file_name("moved");
    std::fs::rename(&cwd, &moved).unwrap();
    std::fs::write(moved.join("notes.txt"), "original").unwrap();
    std::os::unix::fs::symlink(&moved, &cwd).unwrap();
    let request = deepanvil_core::tool_types::ToolRequest {
        id: "read-notes".into(),
        name: deepanvil_core::tool_types::ToolName::ReadFile,
        action: deepanvil_core::approval_types::ActionKind::Read,
        target: Some("notes.txt".into()),
        raw_arguments: Some(r#"{"path":"notes.txt"}"#.into()),
    };
    let context = deepanvil_tools::ToolContext::new(config.cwd.as_deref().unwrap())
        .with_workspace_read_root(config.tools.workspace_read_root.as_deref());
    let result = deepanvil_tools::registry::default_tool_registry().execute(&request, &context);
    assert!(
        result
            .error
            .as_deref()
            .is_some_and(|error| error.contains("workspace path changed")),
        "{result:?}"
    );
}

#[test]
fn unchanged_surface_settings_do_not_rewrite_the_transcript() {
    use deepanvil_core::config::{ActivePermissionProfile, AdditionalWorkingDirectory};

    let home = tempfile::tempdir().unwrap();
    crate::history::with_test_deepanvil_home(home.path(), |home| {
        let mut writer =
            crate::history::SessionWriter::start(home, "mock", None, "saved title").unwrap();
        writer.enter_turn(TurnId::new());
        writer
            .append_message(&Message::user("saved message".into()))
            .unwrap();
        let id = writer.session_id().unwrap();
        let path = writer.path().to_path_buf();
        drop(writer);

        let mut config = surface_test_config(home.to_path_buf(), HistoryMode::Record);
        config.approval_mode = ApprovalMode::AutoEdit;
        config.active_permission_profile = Some(ActivePermissionProfile {
            id: "local-settings".into(),
            extends: Some("workspace".into()),
        });
        config.runtime_workspace_roots = Some(vec![home.to_path_buf(), home.join("src")]);
        config
            .permission_rules
            .rules
            .push(deepanvil_core::approval_rules::PermissionRule::new(
                "bash",
                "git status*",
                deepanvil_core::approval_types::Decision::Allow,
            ));
        config.additional_working_directories = vec![AdditionalWorkingDirectory::new(
            home.join("docs"),
            "session",
        )];
        let mut settings = initial_surface_snapshot(
            surface::SurfaceThreadId::try_from_bytes(*uuid::Uuid::now_v7().as_bytes()).unwrap(),
            surface::SurfaceIncarnation::try_from_bytes(*uuid::Uuid::now_v7().as_bytes())
                .unwrap(),
            surface::ThreadOwnerEpoch::new(1),
            surface::ThreadPersistence::RecordedCatalogued,
            &config,
            "saved title",
            None,
        )
        .unwrap()
        .settings
        .effective;
        settings.network_permissions.domains = vec![surface::SurfaceNetworkDomainPermission {
            domain: surface::CanonicalDomainName::try_new("example.test").unwrap(),
            access: surface::SurfaceNetworkDomainAccess::Deny,
        }];

        persist_surface_settings_metadata(&id, &settings).unwrap();
        let meta = SessionStore::new().load_session(&id).unwrap().meta;
        assert_eq!(meta.approval_mode, Some(config.approval_mode));
        assert_eq!(
            meta.active_permission_profile,
            config.active_permission_profile
        );
        assert_eq!(
            meta.runtime_workspace_roots,
            config.runtime_workspace_roots.unwrap()
        );
        assert_eq!(meta.permission_rules, config.permission_rules);
        assert_eq!(
            meta.additional_working_directories,
            config.additional_working_directories
        );
        assert_eq!(
            meta.network_domain_permissions,
            HashMap::from([(
                "example.test".into(),
                deepanvil_core::config::PermissionProfileNetworkAccess::Deny
            ),])
        );

        let before = fs::read(&path).unwrap();
        let file = fs::OpenOptions::new().write(true).open(&path).unwrap();
        file.set_modified(std::time::UNIX_EPOCH + Duration::from_secs(1_700_000_000))
            .unwrap();
        let modified = file.metadata().unwrap().modified().unwrap();
        drop(file);

        persist_surface_settings_metadata(&id, &settings).unwrap();
        assert_eq!(fs::metadata(&path).unwrap().modified().unwrap(), modified);
        assert_eq!(fs::read(&path).unwrap(), before);
    });
}

#[test]
fn startup_mode_preserves_legacy_metadata_without_typed_settings() {
    let cwd = tempfile::tempdir().unwrap();
    crate::history::with_redirected_deepanvil_home("legacy-startup-mode", |_| {
        for saved_mode in [
            ApprovalMode::Suggest,
            ApprovalMode::AutoEdit,
            ApprovalMode::Plan,
            ApprovalMode::FullAuto,
        ] {
            for explicit in [false, true] {
                let store = SessionStore::new();
                let meta = store.create_meta_with_permissions(
                    cwd.path(),
                    "mock",
                    None,
                    "legacy settings",
                    None,
                    saved_mode,
                    Default::default(),
                    Vec::new(),
                );
                let thread_id = meta.session_id.clone();
                drop(store.start_writer_from_meta(meta).unwrap());
                let mut config = surface_test_config(
                    cwd.path().to_path_buf(),
                    HistoryMode::Resume(thread_id.clone()),
                );
                config.approval_mode = ApprovalMode::FullAuto;
                config.execution_profile = deepanvil_core::capability::ExecutionProfile::TrustedHost;
                config.startup_approval_mode = explicit.then_some(ApprovalMode::FullAuto);
                let host = RuntimeHost::start_with_executor(Arc::new(PanicExecutor)).unwrap();
                let thread = host
                    .start_thread(config, "restore legacy settings")
                    .unwrap();
                let settings = fresh_surface_attachment(&thread.surface())
                    .baseline
                    .snapshot
                    .settings
                    .effective
                    .clone();
                let expected = if explicit {
                    ApprovalMode::FullAuto
                } else {
                    saved_mode
                };
                let mut effective = RunConfig::default();
                hydrate_run_config_from_surface_settings(&mut effective, &settings).unwrap();
                assert_eq!(effective.approval_mode, expected);
                assert_eq!(
                    effective.execution_profile,
                    deepanvil_core::capability::ExecutionProfile::for_approval_mode(expected)
                );
                thread.shutdown().unwrap();
                host.shutdown().unwrap();
                assert_eq!(
                    store.load_session(&thread_id).unwrap().meta.approval_mode,
                    Some(expected)
                );
            }
        }

        let store = SessionStore::new();
        let profile = deepanvil_core::config::ActivePermissionProfile {
            id: "legacy-restrictive".into(),
            extends: None,
        };
        let meta = store.create_meta_with_permissions(
            cwd.path(),
            "mock",
            None,
            "legacy profiled full-auto",
            Some(profile.clone()),
            ApprovalMode::FullAuto,
            Default::default(),
            Vec::new(),
        );
        let thread_id = meta.session_id.clone();
        drop(store.start_writer_from_meta(meta).unwrap());
        let mut config =
            surface_test_config(cwd.path().to_path_buf(), HistoryMode::Resume(thread_id));
        config.approval_mode = ApprovalMode::FullAuto;
        config.execution_profile = deepanvil_core::capability::ExecutionProfile::TrustedHost;
        let host = RuntimeHost::start_with_executor(Arc::new(PanicExecutor)).unwrap();
        let thread = host
            .start_thread(config, "restore profiled settings")
            .unwrap();
        let mut effective = RunConfig::default();
        hydrate_run_config_from_surface_settings(
            &mut effective,
            &fresh_surface_attachment(&thread.surface())
                .baseline
                .snapshot
                .settings
                .effective,
        )
        .unwrap();
        assert_eq!(effective.approval_mode, ApprovalMode::FullAuto);
        assert_eq!(effective.active_permission_profile, Some(profile));
        assert_eq!(
            effective.execution_profile,
            deepanvil_core::capability::ExecutionProfile::Workspace
        );
        thread.shutdown().unwrap();
        host.shutdown().unwrap();
    });
}

#[test]
fn startup_mode_overrides_recovered_settings_once_and_preserves_other_settings() {
    let cwd = tempfile::tempdir().unwrap();
    let mut config = surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record);
    config
        .permission_rules
        .rules
        .push(deepanvil_core::approval_rules::PermissionRule::new(
            "bash",
            "*forbidden*",
            deepanvil_core::approval_types::Decision::Deny,
        ));
    let host = RuntimeHost::start_with_executor(Arc::new(PanicExecutor)).unwrap();
    let thread = host.start_thread(config.clone(), "saved settings").unwrap();
    let attachment = fresh_surface_attachment(&thread.surface());
    let saved = committed_surface_value(
        attachment
            .client
            .update_settings(
                surface_request_id(),
                attachment.baseline.snapshot.settings.thread_revision,
                surface::NonEmptyVec::try_new(vec![
                    surface::RuntimeSettingsPatch::SetModel {
                        model: surface::NonEmptyText::try_new(deepanvil_core::model::FLASH_MODEL)
                            .unwrap(),
                    },
                    surface::RuntimeSettingsPatch::SetReasoning {
                        effort: surface::SurfaceReasoningEffort::High,
                    },
                ])
                .unwrap(),
            )
            .unwrap(),
    )
    .settings;
    let thread_id = thread.thread_id().to_string();
    thread.shutdown().unwrap();
    host.shutdown().unwrap();

    config.history_mode = HistoryMode::Resume(thread_id);
    // A config default alone keeps the saved thread's mode.
    config.approval_mode = ApprovalMode::FullAuto;
    config.execution_profile = deepanvil_core::capability::ExecutionProfile::TrustedHost;
    let host = RuntimeHost::start_with_executor(Arc::new(PanicExecutor)).unwrap();
    let thread = host.start_thread(config.clone(), "implicit mode").unwrap();
    assert_eq!(
        fresh_surface_attachment(&thread.surface())
            .baseline
            .snapshot
            .settings
            .effective
            .approval_mode,
        surface::SurfaceApprovalMode::Suggest,
    );
    thread.shutdown().unwrap();
    host.shutdown().unwrap();

    config.startup_approval_mode = Some(ApprovalMode::FullAuto);
    let host = RuntimeHost::start_with_executor(Arc::new(PanicExecutor)).unwrap();
    let thread = host.start_thread(config.clone(), "explicit mode").unwrap();
    let attachment = fresh_surface_attachment(&thread.surface());
    let settings = attachment.baseline.snapshot.settings.clone();
    assert_eq!(
        settings.effective.approval_mode,
        surface::SurfaceApprovalMode::FullAuto
    );
    assert_eq!(settings.effective.model, saved.effective.model);
    assert_eq!(
        settings.effective.reasoning_effort,
        saved.effective.reasoning_effort
    );
    assert_eq!(
        settings.effective.permission_rules,
        saved.effective.permission_rules
    );
    assert_eq!(
        settings.thread_revision.get(),
        saved.thread_revision.get() + 1
    );
    let mut shared = config.clone();
    hydrate_run_config_from_surface_settings(&mut shared, &settings.effective).unwrap();
    assert_eq!(shared.startup_approval_mode, None);
    committed_surface_value(
        attachment
            .client
            .update_settings(
                surface_request_id(),
                settings.thread_revision,
                surface::NonEmptyVec::try_new(vec![
                    surface::RuntimeSettingsPatch::SetApprovalMode {
                        mode: surface::SurfaceApprovalMode::Suggest,
                    },
                ])
                .unwrap(),
            )
            .unwrap(),
    );
    thread.shutdown().unwrap();
    host.shutdown().unwrap();
    let host = RuntimeHost::start_with_executor(Arc::new(PanicExecutor)).unwrap();
    let thread = host.start_thread(shared, "consumed launch mode").unwrap();
    assert_eq!(
        fresh_surface_attachment(&thread.surface())
            .baseline
            .snapshot
            .settings
            .effective
            .approval_mode,
        surface::SurfaceApprovalMode::Suggest,
    );
    thread.shutdown().unwrap();
    host.shutdown().unwrap();
}

#[test]
fn typed_settings_update_canonicalizes_alias_and_survives_restart_before_next_turn() {
    let cwd = tempfile::tempdir().unwrap();
    let (observed_tx, observed_rx) = mpsc::sync_channel(1);
    let host = RuntimeHost::start_with_executor(Arc::new(SettingsConfigExecutor {
        observed_model: observed_tx,
    }))
    .expect("start settings runtime host");
    let config = surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record);
    let thread = host
        .start_thread(config.clone(), "typed runtime settings")
        .expect("start settings runtime thread");
    let surface = thread.surface();
    let attachment = fresh_surface_attachment(&surface);
    let previous_revision = attachment.baseline.snapshot.settings.thread_revision;
    let updated = committed_surface_value(
        attachment
            .client
            .update_settings(
                surface_request_id(),
                previous_revision,
                surface::NonEmptyVec::try_new(vec![surface::RuntimeSettingsPatch::SetModel {
                    model: surface::NonEmptyText::try_new(
                        deepanvil_core::model::LEGACY_VISION_MODEL,
                    )
                    .unwrap(),
                }])
                .unwrap(),
            )
            .expect("commit runtime model settings"),
    );
    assert_eq!(
        updated.settings.effective.model.as_str(),
        deepanvil_core::model::FLASH_MODEL
    );
    assert_eq!(
        updated.settings.thread_revision.get(),
        previous_revision.get() + 1
    );
    let stale = attachment
        .client
        .update_settings(
            surface_request_id(),
            previous_revision,
            surface::NonEmptyVec::try_new(vec![
                surface::RuntimeSettingsPatch::SetApprovalMode {
                    mode: surface::SurfaceApprovalMode::Plan,
                },
            ])
            .unwrap(),
        )
        .expect("stale settings response");
    assert!(matches!(stale, surface::MutationReply::Uncommitted { .. }));
    let current = fresh_surface_attachment(&surface);
    assert_eq!(
        current.baseline.snapshot.settings.effective.model.as_str(),
        deepanvil_core::model::FLASH_MODEL
    );
    assert_eq!(
        current.baseline.snapshot.settings.effective.approval_mode,
        surface::SurfaceApprovalMode::Suggest
    );
    let reserved = committed_surface_value(
        current
            .client
            .reserve_operation(
                surface_request_id(),
                surface_user_turn_intent(&current.baseline.snapshot, "settings turn"),
            )
            .expect("reserve settings turn"),
    );
    let operation_id = reserved.operation_id.clone();
    let _ = committed_surface_value(
        current
            .client
            .admit_reserved(
                surface_request_id(),
                operation_id.clone(),
                reserved.lease.lease_id,
            )
            .expect("admit settings turn"),
    );
    let terminal = current
        .client
        .wait_operation_terminal(surface_request_id(), operation_id)
        .expect("wait settings turn");
    assert!(matches!(
        terminal,
        surface::WaitOperationTerminalResult::Terminal { value }
            if matches!(value.terminal, surface::OperationTerminal::Succeeded { .. })
    ));
    assert_eq!(
        observed_rx.recv_timeout(SURFACE_TEST_TIMEOUT).unwrap(),
        deepanvil_core::model::FLASH_MODEL
    );
    let thread_id = thread.thread_id().to_string();
    thread.shutdown().expect("shutdown settings thread");
    host.shutdown().expect("shutdown settings host");

    let mut resumed_config = config;
    resumed_config.history_mode = HistoryMode::Resume(thread_id);
    let resumed_host = RuntimeHost::start_with_executor(Arc::new(PanicExecutor))
        .expect("start resumed settings host");
    let resumed_thread = resumed_host
        .start_thread(resumed_config, "resume typed runtime settings")
        .expect("resume settings thread");
    let resumed = fresh_surface_attachment(&resumed_thread.surface());
    assert_eq!(
        resumed.baseline.snapshot.settings.effective.model.as_str(),
        deepanvil_core::model::FLASH_MODEL
    );
    resumed_thread
        .shutdown()
        .expect("shutdown resumed settings thread");
    resumed_host
        .shutdown()
        .expect("shutdown resumed settings host");
}

#[test]
fn confirmed_full_access_updates_the_active_operations_next_policy_snapshot() {
    let cwd = tempfile::tempdir().unwrap();
    let (observed_tx, observed_rx) = mpsc::sync_channel(2);
    let (release_tx, release_rx) = mpsc::sync_channel(1);
    let host = RuntimeHost::start_with_executor(Arc::new(DynamicExecutionPolicyExecutor {
        observed: observed_tx,
        release: Mutex::new(release_rx),
    }))
    .expect("start dynamic policy runtime host");
    let mut config = surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record);
    config.approval_mode = ApprovalMode::Suggest;
    config.execution_profile = deepanvil_core::capability::ExecutionProfile::Workspace;
    let thread = host
        .start_thread(config, "dynamic full access")
        .expect("start dynamic policy thread");
    let surface = thread.surface();
    let attachment = fresh_surface_attachment_with_capabilities(
        &surface,
        BTreeSet::from([
            surface::SurfaceCapability::ReadSnapshot,
            surface::SurfaceCapability::SubmitOperation,
            surface::SurfaceCapability::ManageThreadSettings,
        ]),
    );
    let reserved = committed_surface_value(
        attachment
            .client
            .reserve_operation(
                surface_request_id(),
                surface_user_turn_intent(
                    &attachment.baseline.snapshot,
                    "switch full access while running",
                ),
            )
            .expect("reserve dynamic policy operation"),
    );
    let operation_id = reserved.operation_id.clone();
    let _ = committed_surface_value(
        attachment
            .client
            .admit_reserved(
                surface_request_id(),
                operation_id.clone(),
                reserved.lease.lease_id,
            )
            .expect("admit dynamic policy operation"),
    );

    let (before_revision, before_mode, before_profile, before_sandbox) = observed_rx
        .recv_timeout(SURFACE_TEST_TIMEOUT)
        .expect("observe policy before widening");
    assert_eq!(before_revision, 0);
    assert_eq!(before_mode, ApprovalMode::Suggest);
    assert_eq!(
        before_profile,
        deepanvil_core::capability::ExecutionProfile::Workspace
    );
    assert!(!matches!(
        before_sandbox,
        crate::shell_session::ShellSandboxMode::DangerFullAccess
    ));

    let current = fresh_surface_attachment_with_capabilities(
        &surface,
        BTreeSet::from([
            surface::SurfaceCapability::ReadSnapshot,
            surface::SurfaceCapability::ManageThreadSettings,
        ]),
    );
    let preference_epoch = current.baseline.snapshot.settings.effective.policy_epoch;
    let updated_preferences = committed_surface_value(
        current
            .client
            .update_settings(
                surface_request_id(),
                current.baseline.snapshot.settings.thread_revision,
                surface::NonEmptyVec::try_new(vec![
                    surface::RuntimeSettingsPatch::SetModel {
                        model: surface::NonEmptyText::try_new("deepseek-v4-pro").unwrap(),
                    },
                    surface::RuntimeSettingsPatch::SetReasoning {
                        effort: surface::SurfaceReasoningEffort::Low,
                    },
                ])
                .unwrap(),
            )
            .expect("update model preferences while operation is active"),
    );
    assert_eq!(
        updated_preferences.settings.effective.model.as_str(),
        "deepseek-v4-pro"
    );
    assert_eq!(
        updated_preferences.settings.effective.reasoning_effort,
        surface::SurfaceReasoningEffort::Low
    );
    assert_eq!(
        updated_preferences.settings.effective.policy_epoch,
        preference_epoch
    );
    let current = fresh_surface_attachment_with_capabilities(
        &surface,
        BTreeSet::from([
            surface::SurfaceCapability::ReadSnapshot,
            surface::SurfaceCapability::ManageThreadSettings,
        ]),
    );
    let previous_epoch = current.baseline.snapshot.settings.effective.policy_epoch;
    assert!(matches!(
        current.client.update_settings(
            surface_request_id(),
            current.baseline.snapshot.settings.thread_revision,
            surface::NonEmptyVec::try_new(vec![
                surface::RuntimeSettingsPatch::EnableFullAccess,
                surface::RuntimeSettingsPatch::SetCwd {
                    cwd: surface::CanonicalPath::try_new(cwd.path().join("other")).unwrap(),
                },
            ])
            .unwrap(),
        ),
        Err(surface::SurfaceClientCommandError::RuntimeUnavailable)
    ));
    assert!(matches!(
        current.client.update_settings(
            surface_request_id(),
            current.baseline.snapshot.settings.thread_revision,
            surface::NonEmptyVec::try_new(vec![
                surface::RuntimeSettingsPatch::SetApprovalMode {
                    mode: surface::SurfaceApprovalMode::FullAuto,
                },
            ])
            .unwrap(),
        ),
        Err(surface::SurfaceClientCommandError::Unauthorized)
    ));
    let updated = committed_surface_value(
        current
            .client
            .update_settings(
                surface_request_id(),
                current.baseline.snapshot.settings.thread_revision,
                surface::NonEmptyVec::try_new(vec![
                    surface::RuntimeSettingsPatch::EnableFullAccess,
                ])
                .unwrap(),
            )
            .expect("enable full access while operation is active"),
    );
    assert_eq!(
        updated.settings.effective.approval_mode,
        surface::SurfaceApprovalMode::FullAuto
    );
    assert!(
        updated
            .settings
            .effective
            .active_permission_profile
            .is_none()
    );
    assert_eq!(
        updated.settings.effective.policy_epoch.get(),
        previous_epoch.get() + 1
    );
    let mut restored = surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record);
    restored.active_permission_profile = Some(deepanvil_core::config::ActivePermissionProfile::new(
        "legacy-restrictive",
        None::<String>,
    ));
    hydrate_run_config_from_surface_settings(&mut restored, &updated.settings.effective)
        .expect("hydrate confirmed full access");
    assert_eq!(restored.approval_mode, ApprovalMode::FullAuto);
    assert_eq!(
        restored.execution_profile,
        deepanvil_core::capability::ExecutionProfile::TrustedHost
    );
    assert!(restored.active_permission_profile.is_none());

    let mut legacy_settings = updated.settings.effective.clone();
    legacy_settings.active_permission_profile = Some(surface::SurfaceActivePermissionProfile {
        id: surface::NonEmptyText::try_new("legacy-restrictive").unwrap(),
        extends: None,
    });
    hydrate_run_config_from_surface_settings(&mut restored, &legacy_settings)
        .expect("hydrate legacy profiled full-auto");
    assert_eq!(
        restored.execution_profile,
        deepanvil_core::capability::ExecutionProfile::Workspace
    );
    assert_eq!(
        restored
            .active_permission_profile
            .as_ref()
            .map(|profile| profile.id.as_str()),
        Some("legacy-restrictive")
    );

    release_tx
        .send(())
        .expect("release dynamic policy executor");
    let (after_revision, after_mode, after_profile, after_sandbox) = observed_rx
        .recv_timeout(SURFACE_TEST_TIMEOUT)
        .expect("observe policy after widening");
    assert!(after_revision > before_revision);
    assert_eq!(after_mode, ApprovalMode::FullAuto);
    assert_eq!(
        after_profile,
        deepanvil_core::capability::ExecutionProfile::TrustedHost
    );
    assert!(matches!(
        after_sandbox,
        crate::shell_session::ShellSandboxMode::DangerFullAccess
    ));

    let terminal = attachment
        .client
        .wait_operation_terminal(surface_request_id(), operation_id)
        .expect("wait dynamic policy operation");
    assert!(matches!(
        terminal,
        surface::WaitOperationTerminalResult::Terminal { value }
            if matches!(value.terminal, surface::OperationTerminal::Succeeded { .. })
    ));
    let current = fresh_surface_attachment_with_capabilities(
        &surface,
        BTreeSet::from([
            surface::SurfaceCapability::ReadSnapshot,
            surface::SurfaceCapability::ManageThreadSettings,
        ]),
    );
    let profiled = committed_surface_value(
        current
            .client
            .update_settings(
                surface_request_id(),
                current.baseline.snapshot.settings.thread_revision,
                surface::NonEmptyVec::try_new(vec![
                    surface::RuntimeSettingsPatch::SetActivePermissionProfile {
                        profile: Some(surface::SurfaceActivePermissionProfile {
                            id: surface::NonEmptyText::try_new("legacy-restrictive").unwrap(),
                            extends: None,
                        }),
                    },
                ])
                .unwrap(),
            )
            .expect("apply explicit profile"),
    );
    assert!(matches!(
        current.client.update_settings(
            surface_request_id(),
            profiled.settings.thread_revision,
            surface::NonEmptyVec::try_new(vec![
                surface::RuntimeSettingsPatch::SetActivePermissionProfile { profile: None },
            ])
            .unwrap(),
        ),
        Err(surface::SurfaceClientCommandError::Unauthorized)
    ));
    let cleared = committed_surface_value(
        current
            .client
            .update_settings(
                surface_request_id(),
                profiled.settings.thread_revision,
                surface::NonEmptyVec::try_new(vec![
                    surface::RuntimeSettingsPatch::EnableFullAccess,
                ])
                .unwrap(),
            )
            .expect("confirmed full access clears explicit profile"),
    );
    assert!(
        cleared
            .settings
            .effective
            .active_permission_profile
            .is_none()
    );
    thread.shutdown().expect("shutdown dynamic policy thread");
    host.shutdown().expect("shutdown dynamic policy host");
}

#[test]
fn typed_settings_batch_is_atomic_retried_and_recovered_into_next_turn() {
    let cwd = tempfile::tempdir().unwrap();
    let (observed_tx, observed_rx) = mpsc::sync_channel(1);
    let host = RuntimeHost::start_with_executor(Arc::new(SettingsConfigSnapshotExecutor {
        observed: observed_tx,
    }))
    .expect("start settings batch runtime host");
    let config = surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record);
    let thread = host
        .start_thread(config.clone(), "typed runtime settings batch")
        .expect("start settings batch runtime thread");
    let transcript_path = SessionStore::new()
        .load_session(thread.thread_id())
        .expect("load settings batch transcript")
        .path;
    let surface = thread.surface();
    let attachment = fresh_surface_attachment_with_capabilities(
        &surface,
        BTreeSet::from([
            surface::SurfaceCapability::ReadSnapshot,
            surface::SurfaceCapability::ManageThreadSettings,
        ]),
    );
    let previous_revision = attachment.baseline.snapshot.settings.thread_revision;
    surface::JsonlSurfaceCommitLedger::inject_settings_checkpoint_failures(transcript_path, 2);
    let updated = committed_surface_value(
        attachment
            .client
            .update_settings(
                surface_request_id(),
                previous_revision,
                surface::NonEmptyVec::try_new(vec![
                    surface::RuntimeSettingsPatch::SetModel {
                        model: surface::NonEmptyText::try_new("deepseek-v4-pro").unwrap(),
                    },
                    surface::RuntimeSettingsPatch::SetReasoning {
                        effort: surface::SurfaceReasoningEffort::Low,
                    },
                    surface::RuntimeSettingsPatch::SetApprovalMode {
                        mode: surface::SurfaceApprovalMode::Plan,
                    },
                ])
                .unwrap(),
            )
            .expect("settings batch commits after exact retries"),
    );
    assert_eq!(
        updated.settings.thread_revision.get(),
        previous_revision.get() + 1
    );
    assert_eq!(updated.settings.effective.model.as_str(), "deepseek-v4-pro");
    assert_eq!(
        updated.settings.effective.reasoning_effort,
        surface::SurfaceReasoningEffort::Low
    );
    assert_eq!(
        updated.settings.effective.approval_mode,
        surface::SurfaceApprovalMode::Plan
    );

    let weak = fresh_surface_attachment_with_capabilities(
        &surface,
        BTreeSet::from([
            surface::SurfaceCapability::ReadSnapshot,
            surface::SurfaceCapability::ControlBoundOperation,
        ]),
    );
    assert!(matches!(
        weak.client.update_settings(
            surface_request_id(),
            updated.settings.thread_revision,
            surface::NonEmptyVec::try_new(vec![surface::RuntimeSettingsPatch::SetModel {
                model: surface::NonEmptyText::try_new("unauthorized-model").unwrap(),
            },])
            .unwrap(),
        ),
        Err(surface::SurfaceClientCommandError::Unauthorized)
    ));

    let current = fresh_surface_attachment_with_capabilities(
        &surface,
        BTreeSet::from([
            surface::SurfaceCapability::ReadSnapshot,
            surface::SurfaceCapability::SubmitOperation,
            surface::SurfaceCapability::ManageThreadSettings,
        ]),
    );
    let reserved = committed_surface_value(
        current
            .client
            .reserve_operation(
                surface_request_id(),
                surface_user_turn_intent(&current.baseline.snapshot, "settings batch turn"),
            )
            .expect("reserve settings batch turn"),
    );
    let operation_id = reserved.operation_id.clone();
    let _ = committed_surface_value(
        current
            .client
            .admit_reserved(
                surface_request_id(),
                operation_id.clone(),
                reserved.lease.lease_id,
            )
            .expect("admit settings batch turn"),
    );
    let terminal = current
        .client
        .wait_operation_terminal(surface_request_id(), operation_id)
        .expect("wait settings batch turn");
    assert!(matches!(
        terminal,
        surface::WaitOperationTerminalResult::Terminal { value }
            if matches!(value.terminal, surface::OperationTerminal::Succeeded { .. })
    ));
    assert_eq!(
        observed_rx.recv_timeout(SURFACE_TEST_TIMEOUT).unwrap(),
        (
            "deepseek-v4-pro".to_string(),
            ApprovalMode::Plan,
            deepanvil_core::config::ReasoningEffort::Low,
        )
    );

    let thread_id = thread.thread_id().to_string();
    thread.shutdown().expect("shutdown settings batch thread");
    host.shutdown().expect("shutdown settings batch host");
    let mut resumed_config = config;
    resumed_config.history_mode = HistoryMode::Resume(thread_id);
    let (resumed_observed_tx, resumed_observed_rx) = mpsc::sync_channel(1);
    let resumed_host =
        RuntimeHost::start_with_executor(Arc::new(SettingsConfigSnapshotExecutor {
            observed: resumed_observed_tx,
        }))
        .expect("start resumed settings batch host");
    let resumed_thread = resumed_host
        .start_thread(resumed_config, "resume typed runtime settings batch")
        .expect("resume settings batch thread");
    let resumed = fresh_surface_attachment_with_capabilities(
        &resumed_thread.surface(),
        BTreeSet::from([
            surface::SurfaceCapability::ReadSnapshot,
            surface::SurfaceCapability::SubmitOperation,
        ]),
    );
    assert_eq!(
        resumed.baseline.snapshot.settings.effective.model.as_str(),
        "deepseek-v4-pro"
    );
    assert_eq!(
        resumed.baseline.snapshot.settings.effective.approval_mode,
        surface::SurfaceApprovalMode::Plan
    );
    assert_eq!(
        resumed
            .baseline
            .snapshot
            .settings
            .effective
            .reasoning_effort,
        surface::SurfaceReasoningEffort::Low
    );
    let resumed_reserved = committed_surface_value(
        resumed
            .client
            .reserve_operation(
                surface_request_id(),
                surface_user_turn_intent(
                    &resumed.baseline.snapshot,
                    "post-restart settings batch turn",
                ),
            )
            .expect("reserve post-restart settings batch turn"),
    );
    let resumed_operation_id = resumed_reserved.operation_id.clone();
    let _ = committed_surface_value(
        resumed
            .client
            .admit_reserved(
                surface_request_id(),
                resumed_operation_id.clone(),
                resumed_reserved.lease.lease_id,
            )
            .expect("admit post-restart settings batch turn"),
    );
    let resumed_terminal = resumed
        .client
        .wait_operation_terminal(surface_request_id(), resumed_operation_id)
        .expect("wait post-restart settings batch turn");
    assert!(matches!(
        resumed_terminal,
        surface::WaitOperationTerminalResult::Terminal { value }
            if matches!(value.terminal, surface::OperationTerminal::Succeeded { .. })
    ));
    assert_eq!(
        resumed_observed_rx
            .recv_timeout(SURFACE_TEST_TIMEOUT)
            .unwrap(),
        (
            "deepseek-v4-pro".to_string(),
            ApprovalMode::Plan,
            deepanvil_core::config::ReasoningEffort::Low,
        )
    );
    resumed_thread
        .shutdown()
        .expect("shutdown resumed settings batch thread");
    resumed_host
        .shutdown()
        .expect("shutdown resumed settings batch host");
}

#[test]
fn live_terminal_append_failure_wakes_registered_waiter() {
    if let Some(phase) = std::env::var_os(TERMINAL_FAILURE_CHILD_ENV) {
        match phase.to_string_lossy().as_ref() {
            "failure" => run_terminal_failure_child(),
            "recovery" => run_terminal_failure_recovery_child(),
            phase => panic!("unknown terminal failure child phase: {phase}"),
        }
    }

    let home = tempfile::tempdir().unwrap();
    for phase in ["failure", "recovery"] {
        let status = Command::new(std::env::current_exe().unwrap())
            .arg("--exact")
            .arg("runtime_host::tests::live_terminal_append_failure_wakes_registered_waiter")
            .arg("--nocapture")
            .arg("--test-threads=1")
            .env(TERMINAL_FAILURE_CHILD_ENV, phase)
            .env("DEEPANVIL_HOME", home.path())
            .env(crate::test_home_guard::FIXTURE_HOME, home.path())
            .env_remove("DEEPANVIL_HOME")
            .env_remove("DEEPANVIL_INVOKED_AS")
            .env_remove("DEEPANVIL_NPM_BRIDGE")
            .status()
            .expect("start terminal append failure child");
        assert!(
            status.success(),
            "terminal append failure child failed during {phase}"
        );
    }
}

#[test]
fn prepared_terminal_recovery_advances_owner_before_next_reservation() {
    if let Some(phase) = std::env::var_os(PREPARED_TERMINAL_CHILD_ENV) {
        match phase.to_string_lossy().as_ref() {
            "failure" => run_prepared_terminal_failure_child(),
            "recovery" => run_prepared_terminal_recovery_child(),
            phase => panic!("unknown prepared terminal child phase: {phase}"),
        }
    }

    let home = tempfile::tempdir().unwrap();
    for phase in ["failure", "recovery"] {
        let status = Command::new(std::env::current_exe().unwrap())
            .arg("--exact")
            .arg(
                "runtime_host::tests::prepared_terminal_recovery_advances_owner_before_next_reservation",
            )
            .arg("--nocapture")
            .arg("--test-threads=1")
            .env(PREPARED_TERMINAL_CHILD_ENV, phase)
            .env("DEEPANVIL_HOME", home.path())
            .env(crate::test_home_guard::FIXTURE_HOME, home.path())
            .env_remove("DEEPANVIL_HOME")
            .env_remove("DEEPANVIL_INVOKED_AS")
            .env_remove("DEEPANVIL_NPM_BRIDGE")
            .status()
            .expect("start prepared Terminal recovery child");
        assert!(
            status.success(),
            "prepared Terminal recovery child failed during {phase}"
        );
    }
}

#[test]
fn cold_resume_empty_thread_materializes_owner_before_first_reservation() {
    if std::env::var_os(EMPTY_THREAD_OWNER_RECOVERY_CHILD_ENV).is_some() {
        run_empty_thread_owner_recovery_child();
    }

    let home = tempfile::tempdir().unwrap();
    let status = Command::new(std::env::current_exe().unwrap())
        .arg("--exact")
        .arg(
            "runtime_host::tests::cold_resume_empty_thread_materializes_owner_before_first_reservation",
        )
        .arg("--nocapture")
        .arg("--test-threads=1")
        .env(EMPTY_THREAD_OWNER_RECOVERY_CHILD_ENV, "1")
        .env("DEEPANVIL_HOME", home.path())
        .env(crate::test_home_guard::FIXTURE_HOME, home.path())
        .env_remove("DEEPANVIL_HOME")
        .env_remove("DEEPANVIL_INVOKED_AS")
        .env_remove("DEEPANVIL_NPM_BRIDGE")
        .status()
        .expect("start empty thread owner recovery child");
    assert!(status.success(), "empty thread owner recovery child failed");
}

fn run_empty_thread_owner_recovery_child() -> ! {
    let cwd = tempfile::tempdir().unwrap();
    let first_host = RuntimeHost::start_with_executor(Arc::new(PanicExecutor))
        .expect("start first runtime host");
    let first_thread = first_host
        .start_thread(
            surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record),
            "empty thread owner recovery",
        )
        .expect("record empty runtime thread");
    let thread_id = first_thread.thread_id().to_string();
    let first_attachment = fresh_surface_attachment(&first_thread.surface());
    assert!(
        first_attachment
            .baseline
            .snapshot
            .foreground_operation
            .is_none()
    );
    assert!(
        first_attachment
            .baseline
            .snapshot
            .queued_operations
            .is_empty()
    );
    assert!(
        first_attachment
            .baseline
            .snapshot
            .operation_history
            .is_empty()
    );
    let previous_owner_epoch = first_attachment.baseline.snapshot.thread.owner_epoch;
    first_host
        .shutdown()
        .expect("shutdown empty runtime thread");

    let resumed_host = RuntimeHost::start_with_executor(Arc::new(PanicExecutor))
        .expect("start resumed runtime host");
    let resumed_thread = resumed_host
        .start_thread(
            surface_test_config(cwd.path().to_path_buf(), HistoryMode::Resume(thread_id)),
            "resume empty runtime thread",
        )
        .expect("cold Resume empty runtime thread");
    let attachment = fresh_surface_attachment(&resumed_thread.surface());
    let reserved = match attachment.client.reserve_operation(
        surface_request_id(),
        surface_user_turn_intent(
            &attachment.baseline.snapshot,
            "first operation after Resume",
        ),
    ) {
        Ok(reply) => committed_surface_value(reply),
        Err(error) => {
            eprintln!(
                "first reservation under acquired owner epoch failed through stale materialization: {error:?}"
            );
            std::process::exit(101);
        }
    };
    terminal_failure_child_check(
        attachment.baseline.snapshot.thread.owner_epoch > previous_owner_epoch,
        "cold Resume did not durably materialize the acquired owner epoch",
    );
    let _ = attachment
        .client
        .cancel_operation(surface_request_id(), reserved.operation_id)
        .expect("terminalize first recovered reservation");
    resumed_host
        .shutdown()
        .expect("shutdown recovered empty thread");
    std::process::exit(0)
}

#[test]
fn pre_admission_terminal_failure_wakes_waiters_and_blocks_admission() {
    if let Some(phase) = std::env::var_os(RESERVATION_TERMINAL_FAILURE_CHILD_ENV) {
        match phase.to_string_lossy().as_ref() {
            "failure" => run_reservation_terminal_failure_child(),
            "recovery" => run_reservation_terminal_recovery_child(),
            phase => panic!("unknown reservation terminal failure child phase: {phase}"),
        }
    }

    let home = tempfile::tempdir().unwrap();
    for phase in ["failure", "recovery"] {
        let status = Command::new(std::env::current_exe().unwrap())
            .arg("--exact")
            .arg(
                "runtime_host::tests::pre_admission_terminal_failure_wakes_waiters_and_blocks_admission",
            )
            .arg("--nocapture")
            .arg("--test-threads=1")
            .env(RESERVATION_TERMINAL_FAILURE_CHILD_ENV, phase)
            .env("DEEPANVIL_HOME", home.path())
            .env(crate::test_home_guard::FIXTURE_HOME, home.path())
            .env_remove("DEEPANVIL_HOME")
            .env_remove("DEEPANVIL_INVOKED_AS")
            .env_remove("DEEPANVIL_NPM_BRIDGE")
            .status()
            .expect("start reservation terminal failure child");
        assert!(
            status.success(),
            "reservation terminal failure child failed during {phase}"
        );
    }
}

type ReservationTerminalFailureFixture = (
    String,
    surface::SurfaceOperationId,
    surface::SurfaceFinalizeIntentId,
    surface::SurfaceCommitId,
);

fn reservation_terminal_failure_fixture_path() -> PathBuf {
    PathBuf::from(
        std::env::var_os("DEEPANVIL_HOME").expect("reservation terminal failure DEEPANVIL_HOME"),
    )
    .join("runtime-host-reservation-terminal-failure.json")
}

fn run_reservation_terminal_failure_child() -> ! {
    let cwd = tempfile::tempdir().unwrap();
    let host =
        RuntimeHost::start_with_executor(Arc::new(PanicExecutor)).expect("start runtime host");
    let thread = host
        .start_thread(
            surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record),
            "reservation terminal append failure",
        )
        .expect("start recorded runtime thread");
    let transcript_path = SessionStore::new()
        .load_session(thread.thread_id())
        .expect("load recorded runtime thread")
        .path;
    let surface = thread.surface();
    let attachment = fresh_surface_attachment(&surface);
    let reserved = committed_surface_value(
        attachment
            .client
            .reserve_operation(
                surface_request_id(),
                surface_user_turn_intent(&attachment.baseline.snapshot, "cancel before admit"),
            )
            .expect("reserve operation"),
    );
    let queued = committed_surface_value(
        attachment
            .client
            .reserve_operation(
                surface_request_id(),
                surface_user_turn_intent(&attachment.baseline.snapshot, "remain queued"),
            )
            .expect("reserve queued operation"),
    );

    let waiter_client = attachment.client.clone();
    let waiter_operation_id = reserved.operation_id.clone();
    let (waiter_tx, waiter_rx) = mpsc::sync_channel(1);
    std::thread::spawn(move || {
        let result =
            waiter_client.wait_operation_terminal(surface_request_id(), waiter_operation_id);
        let _ = waiter_tx.send(result);
    });
    let deadline = Instant::now() + SURFACE_TEST_TIMEOUT;
    while thread
        .surface_actor_probe_for_test(reserved.operation_id.clone())
        .expect("probe registered waiter")
        .waiter_count
        != 1
    {
        if Instant::now() >= deadline {
            eprintln!("reservation terminal waiter was not registered");
            std::process::exit(101);
        }
        std::thread::yield_now();
    }

    surface::JsonlSurfaceCommitLedger::inject_terminal_append_failure_once(transcript_path);
    terminal_failure_child_check(
        matches!(
            attachment
                .client
                .cancel_operation(surface_request_id(), reserved.operation_id.clone()),
            Err(surface::SurfaceClientCommandError::RuntimeUnavailable)
        ),
        "pre-admission cancel unexpectedly committed Terminal",
    );
    let result = match waiter_rx.recv_timeout(SURFACE_TEST_TIMEOUT) {
        Ok(Ok(result)) => result,
        _ => {
            eprintln!("reservation terminal waiter did not receive failure");
            std::process::exit(101);
        }
    };
    terminal_failure_child_check(
        matches!(
            &result,
            surface::WaitOperationTerminalResult::TerminalCommitFailure {
                operation_id,
                ..
            } if operation_id == &reserved.operation_id
        ),
        "reservation waiter did not receive TerminalCommitFailure",
    );
    let replayed = attachment
        .client
        .wait_operation_terminal(surface_request_id(), reserved.operation_id.clone())
        .expect("replay reservation TerminalCommitFailure");
    terminal_failure_child_check(
        replayed == result,
        "later reservation waiter did not receive byte-identical failure",
    );
    let failed = fresh_surface_attachment(&surface);
    let operation = failed
        .baseline
        .snapshot
        .foreground_operation
        .iter()
        .chain(failed.baseline.snapshot.queued_operations.iter())
        .chain(failed.baseline.snapshot.operation_history.iter())
        .find(|operation| operation.operation_id == reserved.operation_id)
        .expect("failed reservation remains visible");
    terminal_failure_child_check(
        matches!(operation.phase, surface::OperationPhase::Finalizing { .. }),
        "failed reservation did not remain Finalizing",
    );
    terminal_failure_child_check(
        operation.terminal.is_none(),
        "failed reservation fabricated Terminal",
    );
    terminal_failure_child_check(
        matches!(
            attachment.client.reserve_operation(
                surface_request_id(),
                surface_user_turn_intent(&failed.baseline.snapshot, "must reject"),
            ),
            Err(surface::SurfaceClientCommandError::RuntimeUnavailable)
        ),
        "reservation failure barrier accepted new reserve",
    );
    terminal_failure_child_check(
        matches!(
            attachment.client.admit_reserved(
                surface_request_id(),
                queued.operation_id,
                queued.lease.lease_id,
            ),
            Err(surface::SurfaceClientCommandError::RuntimeUnavailable)
        ),
        "reservation failure barrier accepted queued admit",
    );
    let finalization = operation.finalization.as_ref().unwrap();
    std::fs::write(
        reservation_terminal_failure_fixture_path(),
        serde_json::to_vec(&(
            thread.thread_id().to_string(),
            reserved.operation_id,
            finalization.finalize_intent_id.clone(),
            finalization.terminal_commit_id.clone(),
        ))
        .unwrap(),
    )
    .expect("write reservation terminal failure fixture");
    terminal_failure_child_check(
        thread.shutdown().is_err(),
        "thread close crossed reservation terminal failure barrier",
    );
    let (shutdown_tx, shutdown_rx) = mpsc::sync_channel(1);
    std::thread::spawn(move || {
        let _ = shutdown_tx.send(host.shutdown());
    });
    terminal_failure_child_check(
        matches!(
            shutdown_rx.recv_timeout(Duration::from_millis(500)),
            Ok(Err(_))
        ),
        "host shutdown did not report the reservation terminal failure barrier",
    );
    std::process::exit(0)
}

fn run_reservation_terminal_recovery_child() -> ! {
    let (thread_id, operation_id, finalize_intent_id, terminal_commit_id):
        ReservationTerminalFailureFixture = serde_json::from_slice(
        &std::fs::read(reservation_terminal_failure_fixture_path())
            .expect("read reservation terminal failure fixture"),
    )
    .unwrap();
    let cwd = tempfile::tempdir().unwrap();
    let host = RuntimeHost::start_with_executor(Arc::new(PanicExecutor))
        .expect("start recovery runtime host");
    let thread = host
        .start_thread(
            surface_test_config(cwd.path().to_path_buf(), HistoryMode::Resume(thread_id)),
            "recover reservation Terminal",
        )
        .expect("resume failed reservation");
    let attachment = fresh_surface_attachment(&thread.surface());
    let operation = attachment
        .baseline
        .snapshot
        .foreground_operation
        .iter()
        .chain(attachment.baseline.snapshot.queued_operations.iter())
        .chain(attachment.baseline.snapshot.operation_history.iter())
        .find(|operation| operation.operation_id == operation_id)
        .expect("recovered reservation operation");
    assert!(matches!(operation.phase, surface::OperationPhase::Terminal));
    let finalization = operation.finalization.as_ref().unwrap();
    assert_eq!(finalization.finalize_intent_id, finalize_intent_id);
    assert_eq!(finalization.terminal_commit_id, terminal_commit_id);
    assert!(matches!(
        operation.terminal.as_ref().map(|record| &record.terminal),
        Some(surface::OperationTerminal::NotAdmitted {
            reason: surface::NotAdmittedReason::CancelledBeforeAdmission,
        })
    ));
    host.shutdown().expect("shutdown recovered host");
    std::process::exit(0)
}

type PreparedTerminalFixture = (
    String,
    surface::SurfaceOperationId,
    surface::SurfaceFinalizeIntentId,
    surface::SurfaceCommitId,
    surface::ThreadOwnerEpoch,
);

fn prepared_terminal_fixture_path() -> PathBuf {
    PathBuf::from(std::env::var_os("DEEPANVIL_HOME").expect("prepared Terminal DEEPANVIL_HOME"))
        .join("runtime-host-prepared-terminal.json")
}

fn run_prepared_terminal_failure_child() -> ! {
    let cwd = tempfile::tempdir().unwrap();
    let (entered_tx, entered_rx) = mpsc::sync_channel(1);
    let (release_tx, release_rx) = mpsc::sync_channel(1);
    let executor = Arc::new(GatedSuccessExecutor {
        entered: entered_tx,
        release: Mutex::new(release_rx),
    });
    let host = RuntimeHost::start_with_executor(executor).expect("start runtime host");
    let thread = host
        .start_thread(
            surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record),
            "prepared terminal owner transition",
        )
        .expect("start recorded runtime thread");
    let transcript_path = SessionStore::new()
        .load_session(thread.thread_id())
        .expect("load recorded runtime thread")
        .path;
    let surface = thread.surface();
    let attachment = fresh_surface_attachment(&surface);
    let reserved = committed_surface_value(
        attachment
            .client
            .reserve_operation(
                surface_request_id(),
                surface_user_turn_intent(&attachment.baseline.snapshot, "prepare Terminal"),
            )
            .expect("reserve operation"),
    );
    let admission = committed_surface_value(
        attachment
            .client
            .admit_reserved(
                surface_request_id(),
                reserved.operation_id.clone(),
                reserved.lease.lease_id,
            )
            .expect("admit operation"),
    );
    assert!(matches!(
        admission,
        surface::AdmissionOutput::Admitted { .. }
    ));
    entered_rx
        .recv_timeout(SURFACE_TEST_TIMEOUT)
        .expect("executor did not start");

    let waiter_client = attachment.client.clone();
    let waiter_operation_id = reserved.operation_id.clone();
    let (waiter_tx, waiter_rx) = mpsc::sync_channel(1);
    std::thread::spawn(move || {
        let result =
            waiter_client.wait_operation_terminal(surface_request_id(), waiter_operation_id);
        let _ = waiter_tx.send(result);
    });
    let deadline = Instant::now() + SURFACE_TEST_TIMEOUT;
    while thread
        .surface_actor_probe_for_test(reserved.operation_id.clone())
        .expect("probe registered waiter")
        .waiter_count
        != 1
    {
        if Instant::now() >= deadline {
            eprintln!("prepared Terminal waiter was not registered");
            std::process::exit(101);
        }
        std::thread::yield_now();
    }

    surface::JsonlSurfaceCommitLedger::inject_terminal_checkpoint_failure_once(transcript_path);
    release_tx.send(()).expect("release successful executor");
    let result = match waiter_rx.recv_timeout(SURFACE_TEST_TIMEOUT) {
        Ok(Ok(result)) => result,
        _ => {
            eprintln!("prepared Terminal waiter did not receive failure");
            std::process::exit(101);
        }
    };
    terminal_failure_child_check(
        matches!(
            result,
            surface::WaitOperationTerminalResult::TerminalCommitFailure { .. }
        ),
        "checkpoint failure did not surface TerminalCommitFailure",
    );
    let failed = fresh_surface_attachment(&surface);
    let operation = failed
        .baseline
        .snapshot
        .foreground_operation
        .iter()
        .chain(failed.baseline.snapshot.queued_operations.iter())
        .chain(failed.baseline.snapshot.operation_history.iter())
        .find(|operation| operation.operation_id == reserved.operation_id)
        .expect("prepared Terminal operation remains visible");
    let finalization = operation
        .finalization
        .as_ref()
        .expect("prepared Terminal finalization record");
    std::fs::write(
        prepared_terminal_fixture_path(),
        serde_json::to_vec(&(
            thread.thread_id().to_string(),
            reserved.operation_id,
            finalization.finalize_intent_id.clone(),
            finalization.terminal_commit_id.clone(),
            failed.baseline.snapshot.thread.owner_epoch,
        ))
        .unwrap(),
    )
    .expect("write prepared Terminal fixture");
    std::process::exit(0)
}

fn run_prepared_terminal_recovery_child() -> ! {
    let (thread_id, operation_id, finalize_intent_id, terminal_commit_id, previous_owner_epoch):
        PreparedTerminalFixture = serde_json::from_slice(
        &std::fs::read(prepared_terminal_fixture_path())
            .expect("read prepared Terminal fixture"),
    )
    .unwrap();
    let cwd = tempfile::tempdir().unwrap();
    let host = RuntimeHost::start_with_executor(Arc::new(PanicExecutor))
        .expect("start recovery runtime host");
    let thread = host
        .start_thread(
            surface_test_config(cwd.path().to_path_buf(), HistoryMode::Resume(thread_id)),
            "recover prepared Terminal",
        )
        .expect("resume prepared Terminal operation");
    let surface = thread.surface();
    let attachment = fresh_surface_attachment(&surface);
    let operation = attachment
        .baseline
        .snapshot
        .foreground_operation
        .iter()
        .chain(attachment.baseline.snapshot.queued_operations.iter())
        .chain(attachment.baseline.snapshot.operation_history.iter())
        .find(|operation| operation.operation_id == operation_id)
        .expect("recovered prepared Terminal operation");
    assert!(matches!(operation.phase, surface::OperationPhase::Terminal));
    let finalization = operation.finalization.as_ref().unwrap();
    assert_eq!(finalization.finalize_intent_id, finalize_intent_id);
    assert_eq!(finalization.terminal_commit_id, terminal_commit_id);
    assert!(
        attachment.baseline.snapshot.thread.owner_epoch > previous_owner_epoch,
        "cold recovery did not materialize the acquired owner epoch"
    );
    let next = committed_surface_value(
        attachment
            .client
            .reserve_operation(
                surface_request_id(),
                surface_user_turn_intent(&attachment.baseline.snapshot, "next operation"),
            )
            .expect("reserve under recovered owner epoch"),
    );
    let _ = attachment
        .client
        .cancel_operation(surface_request_id(), next.operation_id)
        .expect("terminalize next reservation");
    host.shutdown().expect("shutdown recovered host");
    std::process::exit(0)
}

type TerminalFailureFixture = (
    String,
    surface::SurfaceOperationId,
    surface::SurfaceFinalizeIntentId,
    surface::SurfaceCommitId,
);

fn terminal_failure_fixture_path() -> PathBuf {
    PathBuf::from(std::env::var_os("DEEPANVIL_HOME").expect("terminal failure DEEPANVIL_HOME"))
        .join("runtime-host-terminal-failure.json")
}

fn run_terminal_failure_child() -> ! {
    let cwd = tempfile::tempdir().unwrap();
    let (entered_tx, entered_rx) = mpsc::sync_channel(1);
    let (release_tx, release_rx) = mpsc::sync_channel(1);
    let executor = Arc::new(GatedSuccessExecutor {
        entered: entered_tx,
        release: Mutex::new(release_rx),
    });
    let host = RuntimeHost::start_with_executor(executor).expect("start runtime host");
    let thread = host
        .start_thread(
            surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record),
            "terminal append failure",
        )
        .expect("start recorded runtime thread");
    let transcript_path = SessionStore::new()
        .load_session(thread.thread_id())
        .expect("load recorded runtime thread")
        .path;
    let surface = thread.surface();
    let attachment = fresh_surface_attachment(&surface);
    let reserved = committed_surface_value(
        attachment
            .client
            .reserve_operation(
                surface_request_id(),
                surface_user_turn_intent(&attachment.baseline.snapshot, "finish durably"),
            )
            .expect("reserve operation"),
    );
    let queued = committed_surface_value(
        attachment
            .client
            .reserve_operation(
                surface_request_id(),
                surface_user_turn_intent(&attachment.baseline.snapshot, "remain queued"),
            )
            .expect("reserve queued operation"),
    );
    let admission = committed_surface_value(
        attachment
            .client
            .admit_reserved(
                surface_request_id(),
                reserved.operation_id.clone(),
                reserved.lease.lease_id.clone(),
            )
            .expect("admit operation"),
    );
    assert!(matches!(
        admission,
        surface::AdmissionOutput::Admitted { .. }
    ));
    entered_rx
        .recv_timeout(SURFACE_TEST_TIMEOUT)
        .expect("executor did not start");
    let completion = thread
        .surface_actor_probe_for_test(reserved.operation_id.clone())
        .expect("probe active surface operation")
        .legacy_completion
        .expect("active legacy completion");

    let waiter_client = attachment.client.clone();
    let waiter_operation_id = reserved.operation_id.clone();
    let (waiter_tx, waiter_rx) = mpsc::sync_channel(1);
    std::thread::spawn(move || {
        let result =
            waiter_client.wait_operation_terminal(surface_request_id(), waiter_operation_id);
        let _ = waiter_tx.send(result);
    });
    let deadline = Instant::now() + SURFACE_TEST_TIMEOUT;
    loop {
        let probe = thread
            .surface_actor_probe_for_test(reserved.operation_id.clone())
            .expect("probe registered waiter");
        if probe.waiter_count == 1 {
            break;
        }
        if Instant::now() >= deadline {
            eprintln!("registered terminal waiter was not observed");
            std::process::exit(101);
        }
        std::thread::yield_now();
    }

    surface::JsonlSurfaceCommitLedger::inject_terminal_append_failure_once(transcript_path);
    release_tx.send(()).expect("release successful executor");
    let result = match waiter_rx.recv_timeout(SURFACE_TEST_TIMEOUT) {
        Ok(result) => result.expect("wait operation terminal command"),
        Err(error) => {
            eprintln!("registered terminal waiter was not woken: {error}");
            std::process::exit(101);
        }
    };
    terminal_failure_child_check(
        matches!(
            &result,
            surface::WaitOperationTerminalResult::TerminalCommitFailure {
                operation_id,
                ..
            } if operation_id == &reserved.operation_id
        ),
        "registered waiter did not receive TerminalCommitFailure",
    );
    let replayed = attachment
        .client
        .wait_operation_terminal(surface_request_id(), reserved.operation_id.clone())
        .expect("replay terminal commit failure");
    terminal_failure_child_check(
        replayed == result,
        "later waiter did not receive the byte-identical terminal commit failure",
    );
    terminal_failure_child_check(
        completion.try_terminal().is_none(),
        "legacy completion was set before durable Terminal",
    );
    let after_failure = fresh_surface_attachment(&surface);
    let operation = after_failure
        .baseline
        .snapshot
        .foreground_operation
        .iter()
        .chain(after_failure.baseline.snapshot.queued_operations.iter())
        .chain(after_failure.baseline.snapshot.operation_history.iter())
        .find(|operation| operation.operation_id == reserved.operation_id)
        .expect("failed operation remains in snapshot");
    terminal_failure_child_check(
        matches!(operation.phase, surface::OperationPhase::Finalizing { .. }),
        "durable operation did not remain Finalizing",
    );
    terminal_failure_child_check(
        operation.terminal.is_none(),
        "durable operation exposed Terminal after failed append",
    );
    let repair = match &result {
        surface::WaitOperationTerminalResult::TerminalCommitFailure { repair, .. } => {
            repair.clone()
        }
        _ => unreachable!(),
    };
    terminal_failure_child_check(
        matches!(
            attachment.client.retry_finalization(repair.clone()),
            Err(surface::SurfaceClientCommandError::Unauthorized)
        ),
        "RetryFinalization bypassed RepairThread capability",
    );
    let repair_attachment = fresh_surface_attachment_with_capabilities(
        &surface,
        BTreeSet::from([
            surface::SurfaceCapability::ReadSnapshot,
            surface::SurfaceCapability::RepairThread,
        ]),
    );
    let exact_retry = repair_attachment
        .client
        .retry_finalization(repair)
        .expect("dispatch exact RetryFinalization");
    terminal_failure_child_check(
        matches!(
            exact_retry,
            surface::MutationReply::Uncommitted {
                mutation: surface::UncommittedMutation::Invalid { ref error, .. },
            } if error.error().code == surface::SurfaceMutationErrorCode::IllegalState
        ),
        "exact live RetryFinalization did not fail closed in durable Finalizing",
    );
    let stale_retry = repair_attachment
        .client
        .retry_finalization(surface::RetryFinalizationToken::new(
            surface_request_id(),
            after_failure.baseline.snapshot.thread.thread_id.clone(),
            queued.operation_id.clone(),
            surface::SurfaceFinalizeIntentId::try_from_bytes(*uuid::Uuid::now_v7().as_bytes())
                .expect("generated UUID is v7"),
            surface::SurfaceCommitId::try_from_bytes(*uuid::Uuid::now_v7().as_bytes())
                .expect("generated UUID is v7"),
            after_failure.baseline.snapshot.thread.owner_epoch,
            surface::Sha256Digest::new([0; 32]),
        ))
        .expect("dispatch stale RetryFinalization");
    terminal_failure_child_check(
        matches!(stale_retry, surface::MutationReply::Uncommitted { .. }),
        "stale live RetryFinalization mutated the durable operation",
    );
    let after_retry = fresh_surface_attachment(&surface);
    terminal_failure_child_check(
        after_retry.baseline.cursor == after_failure.baseline.cursor,
        "RetryFinalization changed the durable cursor",
    );

    terminal_failure_child_check(
        matches!(
            attachment.client.reserve_operation(
                surface_request_id(),
                surface_user_turn_intent(&after_failure.baseline.snapshot, "must be rejected"),
            ),
            Err(surface::SurfaceClientCommandError::RuntimeUnavailable)
        ),
        "terminal commit barrier accepted a new reservation",
    );
    terminal_failure_child_check(
        matches!(
            attachment.client.admit_reserved(
                surface_request_id(),
                queued.operation_id.clone(),
                queued.lease.lease_id,
            ),
            Err(surface::SurfaceClientCommandError::RuntimeUnavailable)
        ),
        "terminal commit barrier accepted queued admission",
    );
    let finalization = operation
        .finalization
        .as_ref()
        .expect("Finalizing operation has finalization record");
    std::fs::write(
        terminal_failure_fixture_path(),
        serde_json::to_vec(&(
            thread.thread_id().to_string(),
            reserved.operation_id.clone(),
            finalization.finalize_intent_id.clone(),
            finalization.terminal_commit_id.clone(),
        ))
        .unwrap(),
    )
    .expect("write terminal failure fixture");
    terminal_failure_child_check(
        thread.shutdown().is_err(),
        "thread close succeeded through terminal commit barrier",
    );
    let (shutdown_tx, shutdown_rx) = mpsc::sync_channel(1);
    std::thread::spawn(move || {
        let _ = shutdown_tx.send(host.shutdown());
    });
    terminal_failure_child_check(
        matches!(
            shutdown_rx.recv_timeout(Duration::from_millis(500)),
            Ok(Err(_))
        ),
        "host shutdown did not report the terminal commit barrier",
    );
    std::process::exit(0)
}

fn run_terminal_failure_recovery_child() -> ! {
    let (thread_id, operation_id, finalize_intent_id, terminal_commit_id):
        TerminalFailureFixture = serde_json::from_slice(
        &std::fs::read(terminal_failure_fixture_path())
            .expect("read terminal failure fixture"),
    )
    .unwrap();
    let cwd = tempfile::tempdir().unwrap();
    let host = RuntimeHost::start_with_executor(Arc::new(PanicExecutor))
        .expect("start recovery runtime host");
    let thread = host
        .start_thread(
            surface_test_config(cwd.path().to_path_buf(), HistoryMode::Resume(thread_id)),
            "recover terminal append failure",
        )
        .expect("resume Finalizing operation");
    let attachment = fresh_surface_attachment(&thread.surface());
    let operation = attachment
        .baseline
        .snapshot
        .foreground_operation
        .iter()
        .chain(attachment.baseline.snapshot.queued_operations.iter())
        .chain(attachment.baseline.snapshot.operation_history.iter())
        .find(|operation| operation.operation_id == operation_id)
        .expect("recovered operation remains visible");
    assert!(matches!(operation.phase, surface::OperationPhase::Terminal));
    let finalization = operation
        .finalization
        .as_ref()
        .expect("recovered operation finalization record");
    assert_eq!(finalization.finalize_intent_id, finalize_intent_id);
    assert_eq!(finalization.terminal_commit_id, terminal_commit_id);
    assert_eq!(
        operation
            .terminal
            .as_ref()
            .expect("recovered durable Terminal")
            .finalize_intent_id,
        finalize_intent_id
    );
    let terminal = match attachment
        .client
        .wait_operation_terminal(surface_request_id(), operation_id.clone())
        .expect("wait recovered Terminal")
    {
        surface::WaitOperationTerminalResult::Terminal { value } => value,
        _ => panic!("recovered operation did not return Terminal"),
    };
    assert!(matches!(
        terminal.commit_class,
        surface::CommitClass::Recorded { commit_id, .. }
            if commit_id == terminal_commit_id
    ));
    host.shutdown().expect("shutdown recovered host");
    std::process::exit(0)
}

#[test]
fn exact_selector_stale_revision_is_non_consuming() {
    assert_exact_selector_rejection_is_non_consuming(
        ExactSelectorCorruption::Revision,
        true,
        surface::SurfaceMutationErrorCode::StaleRevision,
    );
}

#[test]
fn exact_selector_wrong_response_token_is_non_consuming() {
    assert_exact_selector_rejection_is_non_consuming(
        ExactSelectorCorruption::ResponseToken,
        false,
        surface::SurfaceMutationErrorCode::WrongResponseToken,
    );
}

#[test]
fn exact_selector_stale_route_epoch_is_non_consuming() {
    assert_exact_selector_rejection_is_non_consuming(
        ExactSelectorCorruption::RouteEpoch,
        true,
        surface::SurfaceMutationErrorCode::StaleResponseRoute,
    );
}

#[test]
fn exact_selector_wrong_operation_fence_is_non_consuming() {
    assert_exact_selector_rejection_is_non_consuming(
        ExactSelectorCorruption::OperationFence,
        true,
        surface::SurfaceMutationErrorCode::StaleFence,
    );
}

#[test]
fn exact_selector_wrong_grant_token_is_non_consuming() {
    assert_exact_selector_rejection_is_non_consuming(
        ExactSelectorCorruption::GrantToken,
        false,
        surface::SurfaceMutationErrorCode::WrongAttachment,
    );
}

#[test]
fn terminal_interactions_scrub_private_resident_state_before_waiter_wake() {
    let cwd = tempfile::tempdir().unwrap();
    let (first_answer_tx, first_answer_rx) = mpsc::sync_channel(1);
    let (second_answer_tx, second_answer_rx) = mpsc::sync_channel(1);
    let (continue_tx, continue_rx) = mpsc::sync_channel(1);
    let host = RuntimeHost::start_with_executor(Arc::new(SequentialUserInputExecutor {
        first_answer_tx,
        second_answer_tx,
        continue_second: Mutex::new(continue_rx),
    }))
    .expect("start runtime host");
    let thread = host
        .start_thread(
            surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record),
            "scrub terminal interaction secrets",
        )
        .expect("start recorded runtime thread");
    let surface = thread.surface();
    let attachment = fresh_surface_interaction_attachment(&surface);
    let mut subscription = surface
        .claim_subscription(&attachment.subscription)
        .expect("claim interaction subscription");
    let reserved = committed_surface_value(
        attachment
            .client
            .reserve_operation(
                surface_request_id(),
                surface_user_turn_intent(
                    &attachment.baseline.snapshot,
                    "request sequential private interactions",
                ),
            )
            .expect("reserve typed operation"),
    );
    let operation_id = reserved.operation_id.clone();
    let _ = committed_surface_value(
        attachment
            .client
            .admit_reserved(
                surface_request_id(),
                operation_id.clone(),
                reserved.lease.lease_id,
            )
            .expect("admit typed operation"),
    );

    let first = collect_requested_surface_interaction(&mut subscription);
    let _ = committed_surface_value(
        attachment
            .client
            .respond_interaction_by_id(
                surface_request_id(),
                first.interaction_id,
                surface::SurfaceClientInteractionAnswer::UserInput {
                    decision: surface::SurfaceUserInputDecision::Answer(
                        surface::DisplayText::new("first secret"),
                    ),
                },
            )
            .expect("resolve first typed interaction"),
    );
    assert_eq!(
        first_answer_rx.recv_timeout(SURFACE_TEST_TIMEOUT).unwrap(),
        Some("first secret".to_string())
    );
    let after_first = thread
        .surface_actor_probe_for_test(operation_id.clone())
        .expect("probe after first interaction")
        .secret_bearing_interaction_count;

    continue_tx.send(()).expect("release second interaction");
    let second = collect_requested_surface_interaction(&mut subscription);
    let _ = committed_surface_value(
        attachment
            .client
            .respond_interaction_by_id(
                surface_request_id(),
                second.interaction_id,
                surface::SurfaceClientInteractionAnswer::UserInput {
                    decision: surface::SurfaceUserInputDecision::Answer(
                        surface::DisplayText::new("second secret"),
                    ),
                },
            )
            .expect("resolve second typed interaction"),
    );
    assert_eq!(
        second_answer_rx.recv_timeout(SURFACE_TEST_TIMEOUT).unwrap(),
        Some("second secret".to_string())
    );
    let after_second = thread
        .surface_actor_probe_for_test(operation_id.clone())
        .expect("probe after second interaction")
        .secret_bearing_interaction_count;
    let _ = attachment
        .client
        .wait_operation_terminal(surface_request_id(), operation_id)
        .expect("wait terminal operation");
    host.shutdown().expect("shutdown runtime host");
    assert_eq!(
        after_first, 0,
        "first terminal answer remained resident after waiter wake"
    );
    assert_eq!(
        after_second, 0,
        "sequential terminal answers accumulated resident secrets"
    );
}

#[test]
fn failed_private_winner_append_retries_before_capability_reroute() {
    let cwd = tempfile::tempdir().unwrap();
    let (answer_tx, answer_rx) = mpsc::sync_channel(1);
    let host = RuntimeHost::start_with_executor(Arc::new(ExactSelectorUserInputExecutor {
        answer_tx,
    }))
    .expect("start runtime host");
    let thread = host
        .start_thread(
            surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record),
            "retry retained private winner before reroute",
        )
        .expect("start recorded runtime thread");
    let transcript_path = SessionStore::new()
        .load_session(thread.thread_id())
        .expect("load recorded runtime thread")
        .path;
    let backup_path = transcript_path.with_extension("jsonl.private-winner-backup");
    let surface = thread.surface();
    let origin = fresh_surface_interaction_attachment(&surface);
    let fallback = fresh_surface_interaction_attachment(&surface);
    let mut origin_subscription = surface
        .claim_subscription(&origin.subscription)
        .expect("claim origin subscription");
    let mut fallback_subscription = surface
        .claim_subscription(&fallback.subscription)
        .expect("claim fallback subscription");
    let reserved = committed_surface_value(
        origin
            .client
            .reserve_operation(
                surface_request_id(),
                surface_user_turn_intent(
                    &origin.baseline.snapshot,
                    "retain first private winner",
                ),
            )
            .expect("reserve typed operation"),
    );
    let operation_id = reserved.operation_id.clone();
    let _ = committed_surface_value(
        origin
            .client
            .admit_reserved(
                surface_request_id(),
                operation_id.clone(),
                reserved.lease.lease_id,
            )
            .expect("admit typed operation"),
    );
    let interaction = collect_requested_surface_interaction(&mut origin_subscription);

    std::fs::rename(&transcript_path, &backup_path).expect("hide surface ledger");
    std::fs::create_dir(&transcript_path).expect("replace ledger with directory");
    let failed = origin.client.respond_interaction_by_id(
        surface_request_id(),
        interaction.interaction_id.clone(),
        surface::SurfaceClientInteractionAnswer::UserInput {
            decision: surface::SurfaceUserInputDecision::Answer(surface::DisplayText::new(
                "winner",
            )),
        },
    );
    assert!(matches!(
        failed,
        Err(surface::SurfaceClientCommandError::RuntimeUnavailable)
    ));
    assert!(answer_rx.try_recv().is_err());
    std::fs::remove_dir(&transcript_path).expect("remove blocking ledger directory");
    std::fs::rename(&backup_path, &transcript_path).expect("restore surface ledger");

    drop(origin_subscription);
    let fallback_response = fallback.client.respond_interaction_by_id(
        surface_request_id(),
        interaction.interaction_id.clone(),
        surface::SurfaceClientInteractionAnswer::UserInput {
            decision: surface::SurfaceUserInputDecision::Answer(surface::DisplayText::new(
                "fallback",
            )),
        },
    );
    let deadline = Instant::now() + Duration::from_millis(750);
    let mut answer = None;
    let mut resolved_count = 0;
    let mut route_count = 0;
    let mut cancelled_count = 0;
    while Instant::now() < deadline && answer.is_none() {
        while let Some(item) = fallback_subscription.try_recv() {
            let surface::SurfaceSubscriptionItem::Batch { batch } = item else {
                continue;
            };
            for event in batch.events.as_slice() {
                match &event.event {
                    surface::SurfaceEvent::Interaction(
                        surface::InteractionPatch::Resolved { interaction_id, .. },
                    ) if interaction_id == &interaction.interaction_id => resolved_count += 1,
                    surface::SurfaceEvent::Interaction(
                        surface::InteractionPatch::RouteChanged { interaction_id, .. },
                    ) if interaction_id == &interaction.interaction_id => route_count += 1,
                    surface::SurfaceEvent::Interaction(
                        surface::InteractionPatch::Cancelled { interaction_id, .. },
                    ) if interaction_id == &interaction.interaction_id => cancelled_count += 1,
                    _ => {}
                }
            }
        }
        answer = answer_rx.try_recv().ok();
        std::thread::yield_now();
    }
    let secret_count_before_cleanup = thread
        .surface_actor_probe_for_test(operation_id.clone())
        .expect("probe retained private winner")
        .secret_bearing_interaction_count;
    if answer.is_none() {
        let _ = fallback
            .client
            .cancel_operation(surface_request_id(), operation_id.clone());
    }
    let terminal = fallback
        .client
        .wait_operation_terminal(surface_request_id(), operation_id)
        .expect("wait terminal operation");
    host.shutdown().expect("shutdown runtime host");

    assert_eq!(answer, Some(Some("winner".to_string())));
    assert!(matches!(
        fallback_response,
        Err(surface::SurfaceClientCommandError::Unauthorized)
    ));
    assert_eq!(resolved_count, 1);
    assert_eq!(route_count, 0);
    assert_eq!(cancelled_count, 0);
    assert_eq!(secret_count_before_cleanup, 0);
    assert!(matches!(
        terminal,
        surface::WaitOperationTerminalResult::Terminal { .. }
    ));
}

#[test]
fn cancel_running_drains_failed_private_winner_before_cancel_intent() {
    let cwd = tempfile::tempdir().unwrap();
    let (answer_tx, answer_rx) = mpsc::sync_channel(2);
    let host = RuntimeHost::start_with_executor(Arc::new(ExactSelectorUserInputExecutor {
        answer_tx,
    }))
    .expect("start runtime host");
    let thread = host
        .start_thread(
            surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record),
            "drain retained private winner before cancellation",
        )
        .expect("start recorded runtime thread");
    let transcript_path = SessionStore::new()
        .load_session(thread.thread_id())
        .expect("load recorded runtime thread")
        .path;
    let backup_path = transcript_path.with_extension("jsonl.private-winner-cancel-backup");
    let surface = thread.surface();
    let attachment = fresh_surface_interaction_attachment(&surface);
    let mut subscription = surface
        .claim_subscription(&attachment.subscription)
        .expect("claim interaction subscription");
    let reserved = committed_surface_value(
        attachment
            .client
            .reserve_operation(
                surface_request_id(),
                surface_user_turn_intent(
                    &attachment.baseline.snapshot,
                    "retain winner before cancellation",
                ),
            )
            .expect("reserve typed operation"),
    );
    let operation_id = reserved.operation_id.clone();
    let _ = committed_surface_value(
        attachment
            .client
            .admit_reserved(
                surface_request_id(),
                operation_id.clone(),
                reserved.lease.lease_id,
            )
            .expect("admit typed operation"),
    );
    let interaction = collect_requested_surface_interaction(&mut subscription);

    std::fs::rename(&transcript_path, &backup_path).expect("hide surface ledger");
    std::fs::create_dir(&transcript_path).expect("replace ledger with directory");
    let failed = attachment.client.respond_interaction_by_id(
        surface_request_id(),
        interaction.interaction_id.clone(),
        surface::SurfaceClientInteractionAnswer::UserInput {
            decision: surface::SurfaceUserInputDecision::Answer(surface::DisplayText::new(
                "winner",
            )),
        },
    );
    assert!(matches!(
        failed,
        Err(surface::SurfaceClientCommandError::RuntimeUnavailable)
    ));
    assert!(answer_rx.try_recv().is_err());
    std::fs::remove_dir(&transcript_path).expect("remove blocking ledger directory");
    std::fs::rename(&backup_path, &transcript_path).expect("restore surface ledger");

    let cancel = attachment
        .client
        .cancel_operation(surface_request_id(), operation_id.clone())
        .expect("cancel running operation after retained winner");
    assert!(matches!(
        cancel,
        surface::MutationReply::Committed {
            value: surface::CancelOperationOutput::Accepted { .. },
            ..
        }
    ));
    assert_eq!(
        answer_rx.recv_timeout(SURFACE_TEST_TIMEOUT).unwrap(),
        Some("winner".to_string())
    );
    assert!(answer_rx.try_recv().is_err(), "winner waiter woke twice");

    let deadline = Instant::now() + Duration::from_millis(750);
    let mut resolved_count = 0;
    let mut cancelled_count = 0;
    while Instant::now() < deadline && resolved_count == 0 {
        while let Some(item) = subscription.try_recv() {
            let surface::SurfaceSubscriptionItem::Batch { batch } = item else {
                continue;
            };
            for event in batch.events.as_slice() {
                match &event.event {
                    surface::SurfaceEvent::Interaction(
                        surface::InteractionPatch::Resolved { interaction_id, .. },
                    ) if interaction_id == &interaction.interaction_id => resolved_count += 1,
                    surface::SurfaceEvent::Interaction(
                        surface::InteractionPatch::Cancelled { interaction_id, .. },
                    ) if interaction_id == &interaction.interaction_id => cancelled_count += 1,
                    _ => {}
                }
            }
        }
        std::thread::yield_now();
    }
    let secret_count = thread
        .surface_actor_probe_for_test(operation_id.clone())
        .expect("probe cancelled operation")
        .secret_bearing_interaction_count;
    let terminal = attachment
        .client
        .wait_operation_terminal(surface_request_id(), operation_id)
        .expect("wait cancelled operation terminal");
    host.shutdown().expect("shutdown runtime host");

    assert_eq!(resolved_count, 1);
    assert_eq!(cancelled_count, 0);
    assert_eq!(secret_count, 0);
    assert!(matches!(
        terminal,
        surface::WaitOperationTerminalResult::Terminal { .. }
    ));
}

#[test]
fn cancel_running_commits_control_intent_and_interaction_cancel_atomically() {
    let cwd = tempfile::tempdir().unwrap();
    let (answer_tx, answer_rx) = mpsc::sync_channel(1);
    let host = RuntimeHost::start_with_executor(Arc::new(ExactSelectorUserInputExecutor {
        answer_tx,
    }))
    .expect("start runtime host");
    let thread = host
        .start_thread(
            surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record),
            "atomically cancel pending interaction",
        )
        .expect("start recorded runtime thread");
    let transcript_path = SessionStore::new()
        .load_session(thread.thread_id())
        .expect("load recorded runtime thread")
        .path;
    let backup_path = transcript_path.with_extension("jsonl.atomic-cancel-backup");
    let surface = thread.surface();
    let attachment = fresh_surface_interaction_attachment(&surface);
    let mut subscription = surface
        .claim_subscription(&attachment.subscription)
        .expect("claim interaction subscription");
    let reserved = committed_surface_value(
        attachment
            .client
            .reserve_operation(
                surface_request_id(),
                surface_user_turn_intent(
                    &attachment.baseline.snapshot,
                    "atomically cancel this interaction",
                ),
            )
            .expect("reserve typed operation"),
    );
    let operation_id = reserved.operation_id.clone();
    let _ = committed_surface_value(
        attachment
            .client
            .admit_reserved(
                surface_request_id(),
                operation_id.clone(),
                reserved.lease.lease_id,
            )
            .expect("admit typed operation"),
    );
    let interaction = collect_requested_surface_interaction(&mut subscription);

    std::fs::rename(&transcript_path, &backup_path).expect("hide surface ledger");
    std::fs::create_dir(&transcript_path).expect("replace ledger with directory");
    let failed_cancel = attachment
        .client
        .cancel_operation(surface_request_id(), operation_id.clone());
    assert!(matches!(
        failed_cancel,
        Err(surface::SurfaceClientCommandError::RuntimeUnavailable)
    ));
    assert!(answer_rx.try_recv().is_err());
    assert_eq!(
        thread
            .surface_actor_probe_for_test(operation_id.clone())
            .expect("probe retained interaction")
            .resident_interaction_count,
        1
    );
    assert!(subscription.try_recv().is_none());
    std::fs::remove_dir(&transcript_path).expect("remove blocking ledger directory");
    std::fs::rename(&backup_path, &transcript_path).expect("restore surface ledger");

    let cancel = attachment
        .client
        .cancel_operation(surface_request_id(), operation_id.clone())
        .expect("retry running cancellation");
    assert!(matches!(
        cancel,
        surface::MutationReply::Committed {
            value: surface::CancelOperationOutput::Accepted { .. },
            ..
        }
    ));
    assert_eq!(answer_rx.recv_timeout(SURFACE_TEST_TIMEOUT).unwrap(), None);
    let deadline = Instant::now() + Duration::from_millis(750);
    let mut control_count = 0;
    let mut cancelled_count = 0;
    let mut atomic_batch = false;
    while Instant::now() < deadline && (control_count == 0 || cancelled_count == 0) {
        while let Some(item) = subscription.try_recv() {
            let surface::SurfaceSubscriptionItem::Batch { batch } = item else {
                continue;
            };
            let has_control = batch.events.as_slice().iter().any(|event| {
                matches!(
                    &event.event,
                    surface::SurfaceEvent::Operation(
                        surface::OperationPatch::ControlIntentCommitted {
                            operation_id: candidate,
                            intent: surface::PendingControlIntent::Terminalize { .. },
                            ..
                        }
                    ) if candidate == &operation_id
                )
            });
            let has_cancelled = batch.events.as_slice().iter().any(|event| {
                matches!(
                    &event.event,
                    surface::SurfaceEvent::Interaction(
                        surface::InteractionPatch::Cancelled { interaction_id, .. }
                    ) if interaction_id == &interaction.interaction_id
                )
            });
            control_count += usize::from(has_control);
            cancelled_count += usize::from(has_cancelled);
            atomic_batch |= has_control && has_cancelled;
        }
        std::thread::yield_now();
    }
    let terminal = attachment
        .client
        .wait_operation_terminal(surface_request_id(), operation_id)
        .expect("wait cancelled operation terminal");
    host.shutdown().expect("shutdown runtime host");

    assert_eq!(control_count, 1);
    assert_eq!(cancelled_count, 1);
    assert!(
        atomic_batch,
        "cancel intent and interaction settlement split"
    );
    assert!(matches!(
        terminal,
        surface::WaitOperationTerminalResult::Terminal { .. }
    ));
}

#[test]
fn cancel_checkpoint_failure_retries_exact_prepared_terminalization() {
    let cwd = tempfile::tempdir().unwrap();
    let (answer_tx, answer_rx) = mpsc::sync_channel(1);
    let host = RuntimeHost::start_with_executor(Arc::new(ExactSelectorUserInputExecutor {
        answer_tx,
    }))
    .expect("start runtime host");
    let thread = host
        .start_thread(
            surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record),
            "retry exact prepared cancellation",
        )
        .expect("start recorded runtime thread");
    let transcript_path = SessionStore::new()
        .load_session(thread.thread_id())
        .expect("load recorded runtime thread")
        .path;
    let surface = thread.surface();
    let attachment = fresh_surface_interaction_attachment(&surface);
    let mut subscription = surface
        .claim_subscription(&attachment.subscription)
        .expect("claim interaction subscription");
    let reserved = committed_surface_value(
        attachment
            .client
            .reserve_operation(
                surface_request_id(),
                surface_user_turn_intent(
                    &attachment.baseline.snapshot,
                    "cancel through prepared checkpoint failure",
                ),
            )
            .expect("reserve typed operation"),
    );
    let operation_id = reserved.operation_id.clone();
    let _ = committed_surface_value(
        attachment
            .client
            .admit_reserved(
                surface_request_id(),
                operation_id.clone(),
                reserved.lease.lease_id,
            )
            .expect("admit typed operation"),
    );
    let interaction = collect_requested_surface_interaction(&mut subscription);

    // The fault must outlive observation of the pending batch; otherwise
    // the automatic retry can finish before this test thread is scheduled.
    surface::JsonlSurfaceCommitLedger::inject_terminal_checkpoint_failures(
        transcript_path.clone(),
        usize::MAX,
    );
    let cancelled = attachment
        .client
        .cancel_operation(surface_request_id(), operation_id.clone());
    let waiter_woke = answer_rx.try_recv().is_ok();
    let retained = thread.surface_actor_probe_for_test(operation_id.clone());
    // Release the fault before assertions so a failing test can still
    // shut down the host instead of leaving it retrying forever.
    surface::JsonlSurfaceCommitLedger::clear_terminal_checkpoint_failures(transcript_path);
    assert!(matches!(
        cancelled,
        Err(surface::SurfaceClientCommandError::RuntimeUnavailable)
    ));
    assert!(!waiter_woke);
    let retained = retained.expect("probe retained terminalization");
    assert!(retained.interaction_admission_closed);
    assert_eq!(retained.resident_interaction_count, 1);
    let retained = retained
        .pending_terminalization
        .expect("checkpoint failure discarded prepared terminalization");

    let deadline = Instant::now() + SURFACE_TEST_TIMEOUT;
    let mut control_count = 0;
    let mut cancelled_count = 0;
    let mut exact_batch = false;
    while Instant::now() < deadline && (control_count == 0 || cancelled_count == 0) {
        while let Some(item) = subscription.try_recv() {
            let surface::SurfaceSubscriptionItem::Batch { batch } = item else {
                continue;
            };
            let has_control = batch.events.as_slice().iter().any(|event| {
                matches!(
                    &event.event,
                    surface::SurfaceEvent::Operation(
                        surface::OperationPatch::ControlIntentCommitted {
                            operation_id: candidate,
                            intent: surface::PendingControlIntent::Terminalize {
                                cause: surface::TerminalizationCause::UserCancel,
                                ..
                            },
                            ..
                        }
                    ) if candidate == &operation_id
                )
            });
            let has_cancelled = batch.events.as_slice().iter().any(|event| {
                matches!(
                    &event.event,
                    surface::SurfaceEvent::Interaction(
                        surface::InteractionPatch::Cancelled { interaction_id, .. }
                    ) if interaction_id == &interaction.interaction_id
                )
            });
            if has_control || has_cancelled {
                let surface::CommitClass::Recorded { commit_id, .. } = &batch.commit_class
                else {
                    unreachable!("recorded runtime surface used ephemeral commit class")
                };
                exact_batch |= has_control
                    && has_cancelled
                    && commit_id == &retained.commit_id
                    && batch.cursor_after == retained.cursor_after
                    && batch.batch_digest == retained.batch_digest;
            }
            control_count += usize::from(has_control);
            cancelled_count += usize::from(has_cancelled);
        }
        std::thread::yield_now();
    }
    assert_eq!(answer_rx.recv_timeout(SURFACE_TEST_TIMEOUT).unwrap(), None);
    assert!(
        answer_rx.try_recv().is_err(),
        "terminalization waiter woke twice"
    );
    let terminal = attachment
        .client
        .wait_operation_terminal(surface_request_id(), operation_id)
        .expect("wait cancelled operation terminal");
    host.shutdown().expect("shutdown runtime host");

    assert_eq!(control_count, 1);
    assert_eq!(cancelled_count, 1);
    assert!(exact_batch, "retry replaced the retained prepared batch");
    assert!(matches!(
        terminal,
        surface::WaitOperationTerminalResult::Terminal { .. }
    ));
}

type PreparedTerminalizationRestartFixture = (
    String,
    surface::SurfaceOperationId,
    surface::SurfaceInteractionId,
    surface::SurfaceCommitId,
    surface::SurfaceCursor,
    surface::SurfaceCursor,
    surface::Sha256Digest,
);

fn prepared_terminalization_restart_fixture_path() -> PathBuf {
    PathBuf::from(
        std::env::var_os("DEEPANVIL_HOME").expect("prepared terminalization restart DEEPANVIL_HOME"),
    )
    .join("runtime-host-prepared-terminalization-restart.json")
}

#[test]
fn prepared_combined_terminalization_recovers_with_exact_authority_after_restart() {
    if let Some(phase) = std::env::var_os(PREPARED_TERMINALIZATION_RESTART_CHILD_ENV) {
        match phase.to_string_lossy().as_ref() {
            "failure" => run_prepared_terminalization_restart_failure_child(),
            "recovery" => run_prepared_terminalization_restart_recovery_child(),
            phase => panic!("unknown prepared terminalization restart phase: {phase}"),
        }
    }

    let home = tempfile::tempdir().unwrap();
    for phase in ["failure", "recovery"] {
        let status = Command::new(std::env::current_exe().unwrap())
            .arg("--exact")
            .arg(
                "runtime_host::tests::prepared_combined_terminalization_recovers_with_exact_authority_after_restart",
            )
            .arg("--nocapture")
            .arg("--test-threads=1")
            .env(PREPARED_TERMINALIZATION_RESTART_CHILD_ENV, phase)
            .env("DEEPANVIL_HOME", home.path())
            .env(crate::test_home_guard::FIXTURE_HOME, home.path())
            .env_remove("DEEPANVIL_HOME")
            .env_remove("DEEPANVIL_INVOKED_AS")
            .env_remove("DEEPANVIL_NPM_BRIDGE")
            .status()
            .expect("start prepared terminalization restart child");
        assert!(
            status.success(),
            "prepared terminalization restart child failed during {phase}"
        );
    }
}

fn run_prepared_terminalization_restart_failure_child() -> ! {
    let cwd = tempfile::tempdir().unwrap();
    let (answer_tx, _answer_rx) = mpsc::sync_channel(1);
    let host = RuntimeHost::start_with_executor(Arc::new(ExactSelectorUserInputExecutor {
        answer_tx,
    }))
    .expect("start runtime host");
    let thread = host
        .start_thread(
            surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record),
            "leave prepared terminalization for restart",
        )
        .expect("start recorded runtime thread");
    let transcript_path = SessionStore::new()
        .load_session(thread.thread_id())
        .expect("load recorded runtime thread")
        .path;
    let surface = thread.surface();
    let attachment = fresh_surface_interaction_attachment(&surface);
    let mut subscription = surface
        .claim_subscription(&attachment.subscription)
        .expect("claim interaction subscription");
    let reserved = committed_surface_value(
        attachment
            .client
            .reserve_operation(
                surface_request_id(),
                surface_user_turn_intent(
                    &attachment.baseline.snapshot,
                    "restart prepared cancellation",
                ),
            )
            .expect("reserve typed operation"),
    );
    let operation_id = reserved.operation_id.clone();
    let _ = committed_surface_value(
        attachment
            .client
            .admit_reserved(
                surface_request_id(),
                operation_id.clone(),
                reserved.lease.lease_id,
            )
            .expect("admit typed operation"),
    );
    let interaction = collect_requested_surface_interaction(&mut subscription);

    // Keep the checkpoint unavailable until this process exits. A one-shot
    // failure lets the actor's automatic retry win before the test thread
    // can inspect the prepared batch, especially on a busy CI runner.
    surface::JsonlSurfaceCommitLedger::inject_terminal_checkpoint_failures(
        transcript_path.clone(),
        usize::MAX,
    );
    if !matches!(
        attachment
            .client
            .cancel_operation(surface_request_id(), operation_id.clone()),
        Err(surface::SurfaceClientCommandError::RuntimeUnavailable)
    ) {
        std::process::exit(101);
    }
    for _ in 0..2 {
        assert!(
            surface::JsonlSurfaceCommitLedger::wait_for_terminal_checkpoint_failure(
                transcript_path.clone(),
                SURFACE_TEST_TIMEOUT,
            ),
            "checkpoint fault did not remain active through the actor's automatic retry"
        );
    }
    let pending = thread
        .surface_actor_probe_for_test(operation_id.clone())
        .expect("probe prepared terminalization")
        .pending_terminalization
        .expect("checkpoint failure retained prepared terminalization");
    std::fs::write(
        prepared_terminalization_restart_fixture_path(),
        serde_json::to_vec(&(
            thread.thread_id().to_string(),
            operation_id,
            interaction.interaction_id,
            pending.commit_id,
            pending.cursor_before,
            pending.cursor_after,
            pending.batch_digest,
        ))
        .unwrap(),
    )
    .expect("write prepared terminalization restart fixture");
    std::process::exit(0)
}

fn run_prepared_terminalization_restart_recovery_child() -> ! {
    let (
        thread_id,
        operation_id,
        interaction_id,
        commit_id,
        cursor_before,
        cursor_after,
        batch_digest,
    ): PreparedTerminalizationRestartFixture = serde_json::from_slice(
        &std::fs::read(prepared_terminalization_restart_fixture_path())
            .expect("read prepared terminalization restart fixture"),
    )
    .unwrap();
    let cwd = tempfile::tempdir().unwrap();
    let host = RuntimeHost::start_with_executor(Arc::new(PanicExecutor))
        .expect("start recovery runtime host");
    let thread = host
        .start_thread(
            surface_test_config(
                cwd.path().to_path_buf(),
                HistoryMode::Resume(thread_id.clone()),
            ),
            "recover prepared terminalization",
        )
        .expect("resume prepared terminalization");
    let attachment = fresh_surface_attachment(&thread.surface());
    let operation = attachment
        .baseline
        .snapshot
        .foreground_operation
        .iter()
        .chain(attachment.baseline.snapshot.queued_operations.iter())
        .chain(attachment.baseline.snapshot.operation_history.iter())
        .find(|operation| operation.operation_id == operation_id)
        .expect("recovered operation remains visible");
    let interaction = attachment
        .baseline
        .snapshot
        .interactions
        .iter()
        .find(|interaction| interaction.interaction_id == interaction_id)
        .expect("recovered interaction remains visible");
    assert!(matches!(operation.phase, surface::OperationPhase::Terminal));
    assert!(matches!(
        interaction.lifecycle,
        surface::SurfaceInteractionLifecycle::Cancelled {
            reason: surface::InteractionCancelReason::OperationCancelled {
                reason: surface::CancelReason::User,
            },
        }
    ));

    let transcript_path = SessionStore::new()
        .load_session(&thread_id)
        .expect("load recovered runtime thread")
        .path;
    let ledger = surface::JsonlSurfaceCommitLedger::new(transcript_path, cursor_before.clone());
    let recovered = ledger
        .recover_batches()
        .expect("read recovered surface batches");
    assert!(recovered.prepared.is_none());
    let exact = recovered
        .committed
        .iter()
        .filter(|batch| {
            matches!(
                &batch.commit_class,
                surface::CommitClass::Recorded { commit_id: candidate, .. }
                    if candidate == &commit_id
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(exact.len(), 1);
    assert_eq!(exact[0].cursor_before, cursor_before);
    assert_eq!(exact[0].cursor_after, cursor_after);
    assert_eq!(exact[0].batch_digest, batch_digest);
    let terminalization_count = recovered
        .committed
        .iter()
        .flat_map(|batch| batch.events.as_slice())
        .filter(|event| {
            matches!(
                &event.event,
                surface::SurfaceEvent::Operation(
                    surface::OperationPatch::ControlIntentCommitted {
                        operation_id: candidate,
                        intent: surface::PendingControlIntent::Terminalize { .. },
                        ..
                    }
                ) if candidate == &operation_id
            )
        })
        .count();
    assert_eq!(terminalization_count, 1);
    host.shutdown().expect("shutdown recovered runtime host");
    std::process::exit(0)
}

#[test]
fn unavailable_responder_is_one_atomic_batch_and_append_failure_is_invisible() {
    let cwd = tempfile::tempdir().unwrap();
    let (answer_tx, answer_rx) = mpsc::sync_channel(1);
    let host = RuntimeHost::start_with_executor(Arc::new(HeadlessMcpInteractionExecutor {
        response_tx: answer_tx,
    }))
    .expect("start runtime host");
    let thread = host
        .start_thread(
            surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record),
            "atomically settle unavailable responder",
        )
        .expect("start recorded runtime thread");
    let surface = thread.surface();
    let attachment = fresh_surface_attachment(&surface);
    let mut subscription = surface
        .claim_subscription(&attachment.subscription)
        .expect("claim observer subscription");
    let reserved = committed_surface_value(
        attachment
            .client
            .reserve_operation(
                surface_request_id(),
                surface_user_turn_intent(
                    &attachment.baseline.snapshot,
                    "request unavailable input atomically",
                ),
            )
            .expect("reserve typed operation"),
    );
    let operation_id = reserved.operation_id.clone();
    let _ = committed_surface_value(
        attachment
            .client
            .admit_reserved(
                surface_request_id(),
                operation_id.clone(),
                reserved.lease.lease_id,
            )
            .expect("admit typed operation"),
    );
    let terminal = attachment
        .client
        .wait_operation_terminal(surface_request_id(), operation_id)
        .expect("wait failed operation terminal");
    assert_eq!(
        answer_rx.recv_timeout(SURFACE_TEST_TIMEOUT).unwrap(),
        deepanvil_mcp::McpElicitationResponse::Decline
    );
    let mut interaction_id = None;
    let mut requested_count = 0;
    let mut cancelled_count = 0;
    let mut atomic_batch = false;
    while let Some(item) = subscription.try_recv() {
        let surface::SurfaceSubscriptionItem::Batch { batch } = item else {
            continue;
        };
        let requested = batch
            .events
            .as_slice()
            .iter()
            .find_map(|event| match &event.event {
                surface::SurfaceEvent::Interaction(surface::InteractionPatch::Requested {
                    interaction,
                }) => Some(interaction.interaction_id.clone()),
                _ => None,
            });
        let cancelled = batch
            .events
            .as_slice()
            .iter()
            .find_map(|event| match &event.event {
                surface::SurfaceEvent::Interaction(surface::InteractionPatch::Cancelled {
                    interaction_id,
                    reason: surface::InteractionCancelReason::CapabilityUnavailable,
                    ..
                }) => Some(interaction_id.clone()),
                _ => None,
            });
        requested_count += usize::from(requested.is_some());
        cancelled_count += usize::from(cancelled.is_some());
        if requested.is_some() {
            interaction_id = requested.clone();
        }
        atomic_batch |= requested.is_some() && requested == cancelled;
    }
    let snapshot = fresh_surface_attachment_with_capabilities(
        &surface,
        BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
    )
    .baseline
    .snapshot;
    host.shutdown().expect("shutdown runtime host");

    assert_eq!(requested_count, 1);
    assert_eq!(cancelled_count, 1);
    assert!(
        atomic_batch,
        "unavailable responder settlement split batches"
    );
    assert!(snapshot.interactions.iter().any(|interaction| {
        Some(&interaction.interaction_id) == interaction_id.as_ref()
            && matches!(
                interaction.lifecycle,
                surface::SurfaceInteractionLifecycle::Cancelled {
                    reason: surface::InteractionCancelReason::CapabilityUnavailable,
                }
            )
    }));
    assert!(matches!(
        terminal,
        surface::WaitOperationTerminalResult::Terminal { value }
            if matches!(
                value.terminal,
                surface::OperationTerminal::Failed {
                    class: surface::FailureClass::ClientCapabilityUnavailable,
                    ..
                }
            )
    ));

    let cwd = tempfile::tempdir().unwrap();
    let (answer_tx, answer_rx) = mpsc::sync_channel(1);
    let host = RuntimeHost::start_with_executor(Arc::new(HeadlessMcpInteractionExecutor {
        response_tx: answer_tx,
    }))
    .expect("start failure runtime host");
    let thread = host
        .start_thread(
            surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record),
            "hide failed unavailable responder batch",
        )
        .expect("start failure runtime thread");
    let transcript_path = SessionStore::new()
        .load_session(thread.thread_id())
        .expect("load recorded runtime thread")
        .path;
    let surface = thread.surface();
    let attachment = fresh_surface_attachment(&surface);
    let mut subscription = surface
        .claim_subscription(&attachment.subscription)
        .expect("claim failure observer subscription");
    let reserved = committed_surface_value(
        attachment
            .client
            .reserve_operation(
                surface_request_id(),
                surface_user_turn_intent(
                    &attachment.baseline.snapshot,
                    "fail unavailable interaction append",
                ),
            )
            .expect("reserve failure operation"),
    );
    let operation_id = reserved.operation_id.clone();
    surface::JsonlSurfaceCommitLedger::inject_interaction_request_append_failure_once(
        transcript_path,
    );
    let _ = committed_surface_value(
        attachment
            .client
            .admit_reserved(
                surface_request_id(),
                operation_id.clone(),
                reserved.lease.lease_id,
            )
            .expect("admit failure operation"),
    );
    let _ = attachment
        .client
        .wait_operation_terminal(surface_request_id(), operation_id)
        .expect("wait append-failed operation terminal");
    assert!(answer_rx.try_recv().is_err());
    let interaction_event_count = std::iter::from_fn(|| subscription.try_recv())
        .filter_map(|item| match item {
            surface::SurfaceSubscriptionItem::Batch { batch } => Some(batch),
            surface::SurfaceSubscriptionItem::ProviderRetry { .. }
            | surface::SurfaceSubscriptionItem::Gap { .. }
            | surface::SurfaceSubscriptionItem::Sealed { .. } => None,
        })
        .flat_map(|batch| batch.events.as_slice().to_vec())
        .filter(|event| matches!(event.event, surface::SurfaceEvent::Interaction(_)))
        .count();
    let snapshot = fresh_surface_attachment_with_capabilities(
        &surface,
        BTreeSet::from([surface::SurfaceCapability::ReadSnapshot]),
    )
    .baseline
    .snapshot;
    host.shutdown().expect("shutdown failure runtime host");
    assert_eq!(interaction_event_count, 0);
    assert!(snapshot.interactions.is_empty());
}

#[test]
fn accepted_cancel_rejects_interaction_requested_after_private_winner_wakes() {
    let cwd = tempfile::tempdir().unwrap();
    let (first_answer_tx, first_answer_rx) = mpsc::sync_channel(1);
    let (second_result_tx, second_result_rx) = mpsc::sync_channel(1);
    let host = RuntimeHost::start_with_executor(Arc::new(ImmediateSecondUserInputExecutor {
        first_answer_tx,
        second_result_tx,
    }))
    .expect("start runtime host");
    let thread = host
        .start_thread(
            surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record),
            "reject interaction after cancellation begins",
        )
        .expect("start recorded runtime thread");
    let transcript_path = SessionStore::new()
        .load_session(thread.thread_id())
        .expect("load recorded runtime thread")
        .path;
    let backup_path = transcript_path.with_extension("jsonl.cancel-admission-backup");
    let surface = thread.surface();
    let attachment = fresh_surface_interaction_attachment(&surface);
    let mut subscription = surface
        .claim_subscription(&attachment.subscription)
        .expect("claim interaction subscription");
    let reserved = committed_surface_value(
        attachment
            .client
            .reserve_operation(
                surface_request_id(),
                surface_user_turn_intent(
                    &attachment.baseline.snapshot,
                    "cancel after the first winner",
                ),
            )
            .expect("reserve typed operation"),
    );
    let operation_id = reserved.operation_id.clone();
    let _ = committed_surface_value(
        attachment
            .client
            .admit_reserved(
                surface_request_id(),
                operation_id.clone(),
                reserved.lease.lease_id,
            )
            .expect("admit typed operation"),
    );
    let first = collect_requested_surface_interaction(&mut subscription);

    std::fs::rename(&transcript_path, &backup_path).expect("hide surface ledger");
    std::fs::create_dir(&transcript_path).expect("replace ledger with directory");
    assert!(matches!(
        attachment.client.respond_interaction_by_id(
            surface_request_id(),
            first.interaction_id.clone(),
            surface::SurfaceClientInteractionAnswer::UserInput {
                decision: surface::SurfaceUserInputDecision::Answer(surface::DisplayText::new(
                    "winner"
                ),),
            },
        ),
        Err(surface::SurfaceClientCommandError::RuntimeUnavailable)
    ));
    std::fs::remove_dir(&transcript_path).expect("remove blocking ledger directory");
    std::fs::rename(&backup_path, &transcript_path).expect("restore surface ledger");

    let cancel = attachment
        .client
        .cancel_operation(surface_request_id(), operation_id.clone())
        .expect("cancel after retained winner");
    assert!(matches!(
        cancel,
        surface::MutationReply::Committed {
            value: surface::CancelOperationOutput::Accepted { .. },
            ..
        }
    ));
    assert_eq!(
        first_answer_rx.recv_timeout(SURFACE_TEST_TIMEOUT).unwrap(),
        Some("winner".to_string())
    );

    let deadline = Instant::now() + Duration::from_millis(750);
    let mut second_requested = None;
    let mut first_resolved_count = 0;
    let mut second_result = None;
    while Instant::now() < deadline && second_result.is_none() {
        while let Some(item) = subscription.try_recv() {
            let surface::SurfaceSubscriptionItem::Batch { batch } = item else {
                continue;
            };
            for event in batch.events.as_slice() {
                match &event.event {
                    surface::SurfaceEvent::Interaction(
                        surface::InteractionPatch::Resolved { interaction_id, .. },
                    ) if interaction_id == &first.interaction_id => first_resolved_count += 1,
                    surface::SurfaceEvent::Interaction(
                        surface::InteractionPatch::Requested { interaction },
                    ) if interaction.interaction_id != first.interaction_id => {
                        second_requested = Some(interaction.interaction_id.clone())
                    }
                    _ => {}
                }
            }
        }
        second_result = second_result_rx.try_recv().ok();
        if second_result.is_none() {
            std::thread::yield_now();
        }
    }
    if let Some(interaction_id) = second_requested.as_ref() {
        let _ = attachment.client.respond_interaction_by_id(
            surface_request_id(),
            interaction_id.clone(),
            surface::SurfaceClientInteractionAnswer::UserInput {
                decision: surface::SurfaceUserInputDecision::Cancel,
            },
        );
        second_result =
            second_result.or_else(|| second_result_rx.recv_timeout(SURFACE_TEST_TIMEOUT).ok());
    }
    second_result =
        second_result.or_else(|| second_result_rx.recv_timeout(SURFACE_TEST_TIMEOUT).ok());
    let terminal = attachment
        .client
        .wait_operation_terminal(surface_request_id(), operation_id)
        .expect("wait cancelled operation terminal");
    host.shutdown().expect("shutdown runtime host");

    assert_eq!(first_resolved_count, 1);
    assert!(
        second_requested.is_none(),
        "second interaction was admitted"
    );
    assert!(
        matches!(second_result, Some(Err(_) | Ok(None))),
        "second interaction result: {second_result:?}"
    );
    assert!(matches!(
        terminal,
        surface::WaitOperationTerminalResult::Terminal { .. }
    ));
}

#[test]
fn thread_close_append_failure_restores_gate_and_retries_without_joining_waiter() {
    let cwd = tempfile::tempdir().unwrap();
    let (answer_tx, answer_rx) = mpsc::sync_channel(1);
    let host = RuntimeHost::start_with_executor(Arc::new(ExactSelectorUserInputExecutor {
        answer_tx,
    }))
    .expect("start runtime host");
    let thread = host
        .start_thread(
            surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record),
            "retry thread close after atomic append failure",
        )
        .expect("start recorded runtime thread");
    let transcript_path = SessionStore::new()
        .load_session(thread.thread_id())
        .expect("load recorded runtime thread")
        .path;
    let backup_path = transcript_path.with_extension("jsonl.thread-close-atomic-backup");
    let surface = thread.surface();
    let attachment = fresh_surface_interaction_attachment(&surface);
    let mut subscription = surface
        .claim_subscription(&attachment.subscription)
        .expect("claim interaction subscription");
    let reserved = committed_surface_value(
        attachment
            .client
            .reserve_operation(
                surface_request_id(),
                surface_user_turn_intent(
                    &attachment.baseline.snapshot,
                    "close with a pending interaction",
                ),
            )
            .expect("reserve typed operation"),
    );
    let operation_id = reserved.operation_id.clone();
    let _ = committed_surface_value(
        attachment
            .client
            .admit_reserved(
                surface_request_id(),
                operation_id.clone(),
                reserved.lease.lease_id,
            )
            .expect("admit typed operation"),
    );
    let interaction = collect_requested_surface_interaction(&mut subscription);
    let completion = thread
        .surface_actor_probe_for_test(operation_id.clone())
        .expect("probe active operation")
        .legacy_completion
        .expect("typed operation retains legacy completion");

    std::fs::rename(&transcript_path, &backup_path).expect("hide surface ledger");
    std::fs::create_dir(&transcript_path).expect("replace ledger with directory");
    let started = Instant::now();
    assert!(thread.shutdown().is_err());
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "failed close waited for the blocked generation"
    );
    assert!(answer_rx.try_recv().is_err());
    assert!(completion.try_terminal().is_none());
    assert_eq!(
        thread
            .surface_actor_probe_for_test(operation_id.clone())
            .expect("probe restored active operation")
            .resident_interaction_count,
        1
    );
    assert!(subscription.try_recv().is_none());
    std::fs::remove_dir(&transcript_path).expect("remove blocking ledger directory");
    std::fs::rename(&backup_path, &transcript_path).expect("restore surface ledger");

    thread.shutdown().expect("retry thread close");
    assert_eq!(answer_rx.recv_timeout(SURFACE_TEST_TIMEOUT).unwrap(), None);
    assert!(completion.wait_timeout(SURFACE_TEST_TIMEOUT).is_some());
    let mut atomic_batch = false;
    while let Some(item) = subscription.try_recv() {
        let surface::SurfaceSubscriptionItem::Batch { batch } = item else {
            continue;
        };
        let has_close = batch.events.as_slice().iter().any(|event| {
            matches!(
                &event.event,
                surface::SurfaceEvent::Operation(
                    surface::OperationPatch::ControlIntentCommitted {
                        intent: surface::PendingControlIntent::Terminalize {
                            cause: surface::TerminalizationCause::ThreadClose,
                            ..
                        },
                        ..
                    }
                )
            )
        });
        let has_cancelled = batch.events.as_slice().iter().any(|event| {
            matches!(
                &event.event,
                surface::SurfaceEvent::Interaction(
                    surface::InteractionPatch::Cancelled { interaction_id, .. }
                ) if interaction_id == &interaction.interaction_id
            )
        });
        atomic_batch |= has_close && has_cancelled;
    }
    host.shutdown().expect("shutdown runtime host");
    assert!(atomic_batch);
}

#[test]
fn scheduled_task_index_write_failure_settles_and_releases_the_slot() {
    use crate::prompt_queue::PromptQueueAction;
    use crate::schedules::{Outcome, PausedBy, Rule, TaskDraft, TaskMode, Unit};
    use std::sync::atomic::AtomicI64;

    const REASON: &str = "could not write the task index: injected task index write failure";
    let home = crate::history::isolated_test_deepanvil_home();
    crate::history::with_test_deepanvil_home(home, |_| {
        let cwd = tempfile::tempdir().unwrap();
        let mut config = surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record);
        config.alarms.interactive = true;
        config.subagents.limits.max_running = 1;
        let limits = config.subagents.limits;
        let host = RuntimeHost::start().unwrap();
        host.handle().keep_subagents_in_process();
        let thread = host
            .start_thread(config.clone(), "recurring tasks")
            .unwrap();
        let session = thread.session_id().unwrap().to_owned();
        let store = thread.schedules().unwrap();
        let now = Arc::new(AtomicI64::new(chrono::Utc::now().timestamp_millis()));
        let clock = Arc::clone(&now);
        store.set_clock(Arc::new(move || clock.load(Ordering::Acquire)));
        let make_task = |name: &str, n| {
            let draft = TaskDraft {
                name: name.into(),
                rule: Rule::Every {
                    n,
                    unit: Unit::Minutes,
                },
                prompt: "mock_usage".into(),
                mode: TaskMode::AutoEdit,
                model: None,
                run_limit_secs: None,
                failure_limit: None,
            };
            store
                .commit(store.normalize(None, draft, &chrono::Local).unwrap())
                .unwrap()
        };
        let first = make_task("First task", 10);
        let second = make_task("Second task", 5);
        store.pause(&first.id, PausedBy::Person).unwrap();
        let attach = |thread: &RuntimeThreadHandle| {
            thread.prompt_queue(PromptQueueAction::List).unwrap();
            thread.set_prompt_queue_event_observer(Arc::new(
                |_: &deepanvil_core::event_schema::EventEnvelope| Ok(()),
            ));
        };
        attach(&thread);
        let registry = thread.task_registry();
        TaskRegistry::inject_task_index_write_failure(&session);

        let RunNowOutcome::Failed { run_id, reason } = thread.schedule_run_now(&first.id).unwrap()
        else {
            panic!("the index write failure did not settle the run");
        };
        let failed = store.runs(&first.id, 1).unwrap().remove(0);
        assert_eq!((failed.run_id, failed.outcome), (run_id, Outcome::Failed));
        assert_eq!(
            (
                failed.reason.as_deref(),
                reason.as_str(),
                registry.execution_scope(&limits).running(),
            ),
            (Some(REASON), REASON, 0),
        );
        assert!(store.view().live.is_empty());

        let wait_for_report = |store: &ScheduleStore, id: &str, started_at_ms| {
            let mut updates = store.subscribe();
            tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .build()
                .unwrap()
                .block_on(async {
                    tokio::time::timeout(
                        SURFACE_TEST_TIMEOUT,
                        updates.wait_for(|view| {
                            let task = view.tasks.iter().find(|task| task.id == id).unwrap();
                            task.in_flight.is_none()
                                && task.last_started_at_ms == Some(started_at_ms)
                        }),
                    )
                    .await
                    .expect("the scheduled run did not settle")
                    .unwrap();
                });
            let runs = store.runs(id, 10).unwrap();
            assert_eq!(runs[0].outcome, Outcome::Report, "{runs:?}");
            runs
        };
        let due = second.next_due_at_ms.unwrap();
        now.store(due, Ordering::Release);
        let runs = wait_for_report(&store, &second.id, due);
        assert_eq!(runs.len(), 1);
        assert_eq!(runs[0].due_at_ms, second.next_due_at_ms.unwrap());
        thread.shutdown().unwrap();
        host.shutdown().unwrap();
        drop(registry);
        drop(thread);

        config.history_mode = HistoryMode::Resume(session);
        let host = RuntimeHost::start().unwrap();
        host.handle().keep_subagents_in_process();
        let thread = host
            .start_thread(config, "reopened recurring tasks")
            .unwrap();
        let store = thread.schedules().unwrap();
        let clock = Arc::clone(&now);
        store.set_clock(Arc::new(move || clock.load(Ordering::Acquire)));
        attach(&thread);
        assert!(matches!(
            thread.schedule_run_now(&first.id).unwrap(),
            RunNowOutcome::Started { .. }
        ));
        assert_eq!(wait_for_report(&store, &first.id, due).len(), 2);
        host.shutdown().unwrap();
    });
}

#[test]
fn thread_shutdown_releases_the_owner_lease_before_returning() {
    use deepanvil_platform::{PlatformError, fs::ExclusiveFileLock};

    crate::history::with_redirected_deepanvil_home("close-recorded-thread", |home| {
        let host = RuntimeHost::start().unwrap();
        let thread = host
            .start_thread(
                surface_test_config(home.to_path_buf(), HistoryMode::Record),
                "recorded thread to close",
            )
            .unwrap();
        let path = crate::thread_store::find_session_path(thread.session_id().unwrap(), false)
            .unwrap()
            .unwrap();
        let lease = path.with_extension("surface-owner.lock");
        assert!(matches!(
            ExclusiveFileLock::try_acquire(&lease),
            Err(PlatformError::LockContended { .. })
        ));

        let release_shutdown = hold_after_shutdown_reply_for_test(&thread);
        thread.shutdown().unwrap();
        let _owner = ExclusiveFileLock::try_acquire(&lease)
            .expect("shutdown released the recorded thread's lease");
        drop(release_shutdown);
        host.shutdown().unwrap();
    });
}

fn hold_after_shutdown_reply_for_test(thread: &RuntimeThreadHandle) -> SyncSender<()> {
    let (release, held) = mpsc::sync_channel(0);
    shutdown_reply_holds()
        .lock()
        .unwrap()
        .insert(thread.thread_id().to_string(), held);
    release
}

#[test]
fn host_shutdown_acknowledges_after_prepared_terminalization_retry() {
    let cwd = tempfile::tempdir().unwrap();
    let (answer_tx, answer_rx) = mpsc::sync_channel(1);
    let host = RuntimeHost::start_with_executor(Arc::new(ExactSelectorUserInputExecutor {
        answer_tx,
    }))
    .expect("start runtime host");
    let thread = host
        .start_thread(
            surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record),
            "ack host shutdown after prepared retry",
        )
        .expect("start recorded runtime thread");
    let transcript_path = SessionStore::new()
        .load_session(thread.thread_id())
        .expect("load recorded runtime thread")
        .path;
    let surface = thread.surface();
    let attachment = fresh_surface_interaction_attachment(&surface);
    let mut subscription = surface
        .claim_subscription(&attachment.subscription)
        .expect("claim interaction subscription");
    let reserved = committed_surface_value(
        attachment
            .client
            .reserve_operation(
                surface_request_id(),
                surface_user_turn_intent(
                    &attachment.baseline.snapshot,
                    "shutdown with a pending interaction",
                ),
            )
            .expect("reserve typed operation"),
    );
    let operation_id = reserved.operation_id.clone();
    let _ = committed_surface_value(
        attachment
            .client
            .admit_reserved(
                surface_request_id(),
                operation_id.clone(),
                reserved.lease.lease_id,
            )
            .expect("admit typed operation"),
    );
    let interaction = collect_requested_surface_interaction(&mut subscription);
    let completion = thread
        .surface_actor_probe_for_test(operation_id.clone())
        .expect("probe active operation")
        .legacy_completion
        .expect("typed operation retains legacy completion");

    surface::JsonlSurfaceCommitLedger::inject_terminal_checkpoint_failure_once(transcript_path);
    let (shutdown_tx, shutdown_rx) = mpsc::sync_channel(1);
    std::thread::spawn(move || {
        let _ = shutdown_tx.send(host.shutdown());
    });
    let shutdown = shutdown_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("host shutdown hung after one prepared checkpoint failure");
    assert!(shutdown.is_ok(), "host shutdown returned {shutdown:?}");
    assert_eq!(answer_rx.recv_timeout(SURFACE_TEST_TIMEOUT).unwrap(), None);
    assert!(answer_rx.try_recv().is_err(), "shutdown waiter woke twice");
    assert!(completion.wait_timeout(SURFACE_TEST_TIMEOUT).is_some());

    let mut control_count = 0;
    let mut cancelled_count = 0;
    let mut atomic_batch = false;
    while let Some(item) = subscription.try_recv() {
        let surface::SurfaceSubscriptionItem::Batch { batch } = item else {
            continue;
        };
        let has_control = batch.events.as_slice().iter().any(|event| {
            matches!(
                &event.event,
                surface::SurfaceEvent::Operation(
                    surface::OperationPatch::ControlIntentCommitted {
                        operation_id: candidate,
                        intent: surface::PendingControlIntent::Terminalize {
                            cause: surface::TerminalizationCause::HostShutdown,
                            ..
                        },
                        ..
                    }
                ) if candidate == &operation_id
            )
        });
        let has_cancelled = batch.events.as_slice().iter().any(|event| {
            matches!(
                &event.event,
                surface::SurfaceEvent::Interaction(
                    surface::InteractionPatch::Cancelled {
                        interaction_id,
                        reason: surface::InteractionCancelReason::HostShutdown,
                        ..
                    }
                ) if interaction_id == &interaction.interaction_id
            )
        });
        control_count += usize::from(has_control);
        cancelled_count += usize::from(has_cancelled);
        atomic_batch |= has_control && has_cancelled;
    }
    assert_eq!(control_count, 1);
    assert_eq!(cancelled_count, 1);
    assert!(atomic_batch);
}

#[test]
fn acp_prompt_binding_cancel_does_not_cancel_newer_foreground_operation() {
    let cwd = tempfile::tempdir().unwrap();
    let (entered_tx, entered_rx) = mpsc::sync_channel(2);
    let (release_tx, release_rx) = mpsc::sync_channel(2);
    let host = RuntimeHost::start_with_executor(Arc::new(GatedSuccessExecutor {
        entered: entered_tx,
        release: Mutex::new(release_rx),
    }))
    .expect("start ACP prompt binding host");
    let thread = host
        .start_thread(
            surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record),
            "cancel exact ACP prompt binding",
        )
        .expect("start ACP prompt binding thread");
    let connection_id =
        surface::SurfaceConnectionId::try_from_bytes(*uuid::Uuid::now_v7().as_bytes()).unwrap();
    let surface = thread
        .acp_surface_for_connection(connection_id)
        .expect("bind ACP connection surface");
    let attachment = match surface.attach_acp_fresh(
        surface::FreshAttachRequest {
            request_id: surface_request_id(),
            role: surface::SurfaceAttachmentRole::Acp,
            requested_capabilities: BTreeSet::from([
                surface::SurfaceCapability::ReadSnapshot,
                surface::SurfaceCapability::SubmitOperation,
                surface::SurfaceCapability::ControlBoundOperation,
            ]),
            interaction_capabilities: BTreeSet::new(),
        },
        surface::AcpAttachmentCapabilityProfile {
            revision: surface::CapabilityRevision::try_new(1).unwrap(),
            standard: surface::AcpStandardCapabilitySet::default(),
        },
    ) {
        surface::AttachResult::FreshAttached { attachment } => attachment,
        _ => panic!("attach ACP prompt binding client"),
    };
    let _subscription = surface
        .claim_subscription(&attachment.subscription)
        .expect("claim ACP prompt binding subscription");
    let session_id = "exact-binding-session";

    let first = committed_surface_value(
        attachment
            .client
            .reserve_operation(
                surface_request_id(),
                surface_acp_turn_intent_with_seq(
                    &attachment.baseline.snapshot,
                    session_id,
                    1,
                    "first prompt",
                ),
            )
            .expect("reserve first ACP prompt"),
    );
    let _ = committed_surface_value(
        attachment
            .client
            .admit_reserved(
                surface_request_id(),
                first.operation_id.clone(),
                first.lease.lease_id,
            )
            .expect("admit first ACP prompt"),
    );
    entered_rx
        .recv_timeout(SURFACE_TEST_TIMEOUT)
        .expect("first ACP prompt did not enter executor");
    release_tx.send(()).expect("release first ACP prompt");
    assert!(matches!(
        attachment
            .client
            .wait_operation_terminal(surface_request_id(), first.operation_id.clone())
            .expect("wait first ACP prompt terminal"),
        surface::WaitOperationTerminalResult::Terminal { value }
            if matches!(value.terminal, surface::OperationTerminal::Succeeded { .. })
    ));

    let second = committed_surface_value(
        attachment
            .client
            .reserve_operation(
                surface_request_id(),
                surface_acp_turn_intent_with_seq(
                    &attachment.baseline.snapshot,
                    session_id,
                    2,
                    "second prompt",
                ),
            )
            .expect("reserve second ACP prompt"),
    );
    let _ = committed_surface_value(
        attachment
            .client
            .admit_reserved(
                surface_request_id(),
                second.operation_id.clone(),
                second.lease.lease_id,
            )
            .expect("admit second ACP prompt"),
    );
    entered_rx
        .recv_timeout(SURFACE_TEST_TIMEOUT)
        .expect("second ACP prompt did not enter executor");

    let cancelled = attachment
        .client
        .cancel_acp_prompt_binding(
            surface_request_id(),
            surface::NonEmptyText::try_new(session_id).unwrap(),
            surface::SequenceNumber::new(1),
        )
        .expect("resolve exact first ACP prompt binding");
    assert!(matches!(
        cancelled,
        surface::CancelSessionCurrentResult::Resolved {
            mutation: surface::MutationReply::Committed {
                value: surface::CancelOperationOutput::AlreadyTerminal { terminal },
                ..
            }
        } if terminal.operation_id == first.operation_id
    ));
    assert!(
        thread
            .surface_actor_probe_for_test(second.operation_id.clone())
            .expect("probe newer ACP prompt")
            .legacy_completion
            .expect("newer ACP prompt retains completion")
            .try_terminal()
            .is_none(),
        "cancelling the old ACP binding cancelled the newer foreground operation"
    );

    release_tx.send(()).expect("release second ACP prompt");
    assert!(matches!(
        attachment
            .client
            .wait_operation_terminal(surface_request_id(), second.operation_id)
            .expect("wait second ACP prompt terminal"),
        surface::WaitOperationTerminalResult::Terminal { value }
            if matches!(value.terminal, surface::OperationTerminal::Succeeded { .. })
    ));
    host.shutdown().expect("shutdown ACP prompt binding host");
}

#[test]
fn read_capability_rail_rejects_wrong_kind_without_consuming_call() {
    let cwd = tempfile::tempdir().unwrap();
    let (result_tx, result_rx) = mpsc::sync_channel(1);
    let host = RuntimeHost::start_with_executor(Arc::new(WrongKindCapabilityExecutor {
        result: result_tx,
    }))
    .expect("start wrong-kind capability host");
    let thread = host
        .start_thread(
            surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record),
            "reject wrong-kind read capability settlement",
        )
        .expect("start recorded runtime thread");
    let connection_id =
        surface::SurfaceConnectionId::try_from_bytes(*uuid::Uuid::now_v7().as_bytes()).unwrap();
    let surface = thread
        .acp_surface_for_connection(connection_id)
        .expect("bind ACP connection surface");
    let attachment = match surface.attach_acp_fresh(
        surface::FreshAttachRequest {
            request_id: surface_request_id(),
            role: surface::SurfaceAttachmentRole::Acp,
            requested_capabilities: BTreeSet::from([
                surface::SurfaceCapability::ReadSnapshot,
                surface::SurfaceCapability::SubmitOperation,
                surface::SurfaceCapability::ControlBoundOperation,
                surface::SurfaceCapability::RespondGrantedInteraction,
            ]),
            interaction_capabilities: BTreeSet::new(),
        },
        surface::AcpAttachmentCapabilityProfile {
            revision: surface::CapabilityRevision::try_new(1).unwrap(),
            standard: surface::AcpStandardCapabilitySet {
                file_read: true,
                terminal: true,
                ..surface::AcpStandardCapabilitySet::default()
            },
        },
    ) {
        surface::AttachResult::FreshAttached { attachment } => attachment,
        _ => panic!("attach wrong-kind capability client"),
    };
    let _subscription = surface
        .claim_subscription(&attachment.subscription)
        .expect("claim wrong-kind capability subscription");
    let terminal_dispatches = surface
        .claim_acp_terminal_create_dispatch(&attachment.client)
        .expect("claim terminal create dispatch lane");
    let reserved = committed_surface_value(
        attachment
            .client
            .reserve_operation(
                surface_request_id(),
                surface_acp_turn_intent(
                    &attachment.baseline.snapshot,
                    "wrong-kind-capability-session",
                    "create a terminal",
                ),
            )
            .expect("reserve wrong-kind capability operation"),
    );
    let operation_id = reserved.operation_id.clone();
    let _ = committed_surface_value(
        attachment
            .client
            .admit_reserved(
                surface_request_id(),
                operation_id.clone(),
                reserved.lease.lease_id,
            )
            .expect("admit wrong-kind capability operation"),
    );
    let deadline = Instant::now() + SURFACE_TEST_TIMEOUT;
    let dispatch = loop {
        match terminal_dispatches.try_recv() {
            Ok(dispatch) => break dispatch,
            Err(surface::AcpCapabilityDispatchError::Empty) if Instant::now() < deadline => {
                std::thread::yield_now();
            }
            result => panic!("terminal create dispatch failed: {result:?}"),
        }
    };

    assert!(matches!(
        attachment.client.claim_acp_read_text_file_write(
            dispatch.call_id.clone(),
            dispatch.capability_revision,
        ),
        Err(surface::SurfaceClientCommandError::Unauthorized)
    ));
    assert!(matches!(
        attachment.client.settle_acp_read_text_file(
            dispatch.call_id.clone(),
            dispatch.capability_revision,
            surface::AcpReadTextFileSettlement::Completed {
                content: "wrong rail".to_string(),
            },
        ),
        Err(surface::SurfaceClientCommandError::Unauthorized)
    ));
    attachment
        .client
        .settle_acp_terminal_create(
            dispatch.call_id,
            dispatch.capability_revision,
            surface::AcpTerminalCreateSettlement::FailedBeforeWrite {
                message: "test terminal create failed before write".to_string(),
            },
        )
        .expect("proper terminal create rail remains usable");
    assert_eq!(
        result_rx.recv_timeout(SURFACE_TEST_TIMEOUT).unwrap(),
        io::ErrorKind::NotConnected
    );
    let _ = attachment
        .client
        .wait_operation_terminal(surface_request_id(), operation_id)
        .expect("wait wrong-kind capability operation terminal");
    host.shutdown()
        .expect("shutdown wrong-kind capability host");
}

#[test]
fn capability_mark_rails_reject_wrong_kind_before_retrying_pending_transition() {
    let cwd = tempfile::tempdir().unwrap();
    let (result_tx, _result_rx) = mpsc::sync_channel(1);
    let host = RuntimeHost::start_with_executor(Arc::new(RetainedCapabilityShutdownExecutor {
        result: result_tx,
    }))
    .expect("start pending wrong-rail capability host");
    let thread = host
        .start_thread(
            surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record),
            "reject wrong mark rails before pending retry",
        )
        .expect("start pending wrong-rail runtime thread");
    let transcript_path = SessionStore::new()
        .load_session(thread.thread_id())
        .expect("load pending wrong-rail transcript")
        .path;
    let backup_path = transcript_path.with_extension("wrong-rail-backup");
    let connection_id =
        surface::SurfaceConnectionId::try_from_bytes(*uuid::Uuid::now_v7().as_bytes()).unwrap();
    let surface = thread
        .acp_surface_for_connection(connection_id)
        .expect("bind pending wrong-rail ACP surface");
    let attachment = match surface.attach_acp_fresh(
        surface::FreshAttachRequest {
            request_id: surface_request_id(),
            role: surface::SurfaceAttachmentRole::Acp,
            requested_capabilities: BTreeSet::from([
                surface::SurfaceCapability::ReadSnapshot,
                surface::SurfaceCapability::SubmitOperation,
                surface::SurfaceCapability::ControlBoundOperation,
                surface::SurfaceCapability::RespondGrantedInteraction,
            ]),
            interaction_capabilities: BTreeSet::new(),
        },
        surface::AcpAttachmentCapabilityProfile {
            revision: surface::CapabilityRevision::try_new(1).unwrap(),
            standard: surface::AcpStandardCapabilitySet {
                file_read: true,
                file_write: true,
                terminal: true,
                ..surface::AcpStandardCapabilitySet::default()
            },
        },
    ) {
        surface::AttachResult::FreshAttached { attachment } => attachment,
        _ => panic!("attach pending wrong-rail capability client"),
    };
    let _subscription = surface
        .claim_subscription(&attachment.subscription)
        .expect("claim pending wrong-rail subscription");
    let dispatches = surface
        .claim_acp_read_text_file_dispatch(&attachment.client)
        .expect("claim pending wrong-rail read lane");
    let reserved = committed_surface_value(
        attachment
            .client
            .reserve_operation(
                surface_request_id(),
                surface_acp_turn_intent(
                    &attachment.baseline.snapshot,
                    "pending-wrong-rail-session",
                    "read before wrong rail retry",
                ),
            )
            .expect("reserve pending wrong-rail operation"),
    );
    let operation_id = reserved.operation_id.clone();
    let _ = committed_surface_value(
        attachment
            .client
            .admit_reserved(
                surface_request_id(),
                operation_id.clone(),
                reserved.lease.lease_id,
            )
            .expect("admit pending wrong-rail operation"),
    );
    let deadline = Instant::now() + SURFACE_TEST_TIMEOUT;
    let dispatch = loop {
        match dispatches.try_recv() {
            Ok(dispatch) => break dispatch,
            Err(surface::AcpCapabilityDispatchError::Empty) if Instant::now() < deadline => {
                std::thread::yield_now();
            }
            result => panic!("pending wrong-rail read dispatch failed: {result:?}"),
        }
    };

    fs::rename(&transcript_path, &backup_path).unwrap();
    fs::create_dir(&transcript_path).unwrap();
    assert!(matches!(
        attachment.client.claim_acp_read_text_file_write(
            dispatch.call_id.clone(),
            dispatch.capability_revision,
        ),
        Err(surface::SurfaceClientCommandError::RuntimeUnavailable)
    ));
    for wrong_mark in [
        attachment.client.mark_acp_write_text_file_written(
            dispatch.call_id.clone(),
            dispatch.capability_revision,
        ),
        attachment.client.mark_acp_terminal_create_written(
            dispatch.call_id.clone(),
            dispatch.capability_revision,
        ),
        attachment.client.mark_acp_terminal_observation_written(
            dispatch.call_id.clone(),
            dispatch.capability_revision,
        ),
        attachment.client.mark_acp_terminal_cleanup_written(
            dispatch.call_id.clone(),
            dispatch.capability_revision,
        ),
    ] {
        assert!(matches!(
            wrong_mark,
            Err(surface::SurfaceClientCommandError::Unauthorized)
        ));
    }
    fs::remove_dir(&transcript_path).unwrap();
    fs::rename(&backup_path, &transcript_path).unwrap();

    attachment
        .client
        .mark_acp_read_text_file_written(dispatch.call_id.clone(), dispatch.capability_revision)
        .expect("proper read rail retries retained transition");
    attachment
        .client
        .settle_acp_read_text_file(
            dispatch.call_id,
            dispatch.capability_revision,
            surface::AcpReadTextFileSettlement::Completed {
                content: "owned by read rail".to_string(),
            },
        )
        .expect("proper read rail settles retained call");
    assert!(matches!(
        attachment
            .client
            .wait_operation_terminal(surface_request_id(), operation_id)
            .expect("wait pending wrong-rail operation terminal"),
        surface::WaitOperationTerminalResult::Terminal { .. }
    ));
    host.shutdown()
        .expect("shutdown pending wrong-rail capability host");
}

#[test]
fn host_shutdown_bounds_retained_capability_transition_without_resolving_waiter() {
    let cwd = tempfile::tempdir().unwrap();
    let (result_tx, result_rx) = mpsc::sync_channel(1);
    let host = RuntimeHost::start_with_executor(Arc::new(RetainedCapabilityShutdownExecutor {
        result: result_tx,
    }))
    .expect("start retained capability host");
    let thread = host
        .start_thread(
            surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record),
            "retain capability transition across host shutdown",
        )
        .expect("start retained capability thread");
    let transcript_path = SessionStore::new()
        .load_session(thread.thread_id())
        .expect("load retained capability transcript")
        .path;
    let backup_path = transcript_path.with_extension("shutdown-backup");
    let connection_id =
        surface::SurfaceConnectionId::try_from_bytes(*uuid::Uuid::now_v7().as_bytes()).unwrap();
    let surface = thread
        .acp_surface_for_connection(connection_id)
        .expect("bind ACP connection surface");
    let attachment = match surface.attach_acp_fresh(
        surface::FreshAttachRequest {
            request_id: surface_request_id(),
            role: surface::SurfaceAttachmentRole::Acp,
            requested_capabilities: BTreeSet::from([
                surface::SurfaceCapability::ReadSnapshot,
                surface::SurfaceCapability::SubmitOperation,
                surface::SurfaceCapability::ControlBoundOperation,
                surface::SurfaceCapability::RespondGrantedInteraction,
            ]),
            interaction_capabilities: BTreeSet::new(),
        },
        surface::AcpAttachmentCapabilityProfile {
            revision: surface::CapabilityRevision::try_new(1).unwrap(),
            standard: surface::AcpStandardCapabilitySet {
                file_read: true,
                ..surface::AcpStandardCapabilitySet::default()
            },
        },
    ) {
        surface::AttachResult::FreshAttached { attachment } => attachment,
        _ => panic!("attach retained capability client"),
    };
    let _subscription = surface
        .claim_subscription(&attachment.subscription)
        .expect("claim retained capability subscription");
    let dispatches = surface
        .claim_acp_read_text_file_dispatch(&attachment.client)
        .expect("claim retained capability lane");
    let reserved = committed_surface_value(
        attachment
            .client
            .reserve_operation(
                surface_request_id(),
                surface_acp_turn_intent(
                    &attachment.baseline.snapshot,
                    "retained-capability-session",
                    "read before shutdown",
                ),
            )
            .expect("reserve retained capability operation"),
    );
    let _ = committed_surface_value(
        attachment
            .client
            .admit_reserved(
                surface_request_id(),
                reserved.operation_id.clone(),
                reserved.lease.lease_id,
            )
            .expect("admit retained capability operation"),
    );
    let deadline = Instant::now() + SURFACE_TEST_TIMEOUT;
    let dispatch = loop {
        match dispatches.try_recv() {
            Ok(dispatch) => break dispatch,
            Err(surface::AcpCapabilityDispatchError::Empty) if Instant::now() < deadline => {
                std::thread::yield_now();
            }
            result => panic!("retained capability dispatch failed: {result:?}"),
        }
    };
    std::fs::rename(&transcript_path, &backup_path).expect("hide capability ledger");
    std::fs::create_dir(&transcript_path).expect("block capability ledger writes");
    assert!(matches!(
        attachment.client.claim_acp_read_text_file_write(
            dispatch.call_id.clone(),
            dispatch.capability_revision,
        ),
        Err(surface::SurfaceClientCommandError::RuntimeUnavailable)
    ));
    assert!(
        result_rx.try_recv().is_err(),
        "retained transition resolved the provider waiter before shutdown"
    );

    let (shutdown_tx, shutdown_rx) = mpsc::sync_channel(1);
    std::thread::spawn(move || {
        let _ = shutdown_tx.send(host.shutdown());
    });
    let shutdown = shutdown_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("host shutdown retried a retained capability transition forever");
    assert!(shutdown.is_err());
    assert_eq!(
        result_rx.recv_timeout(SURFACE_TEST_TIMEOUT).unwrap(),
        (true, io::ErrorKind::BrokenPipe),
        "cold handoff may drop the live waiter only after generation cancellation"
    );

    std::fs::remove_dir(&transcript_path).expect("remove blocked capability ledger");
    std::fs::rename(&backup_path, &transcript_path).expect("restore capability ledger");
}

#[test]
fn host_shutdown_retries_prepared_actor_without_blocking_later_actor_cleanup() {
    let cwd = tempfile::tempdir().unwrap();
    let (entered_tx, entered_rx) = mpsc::sync_channel(2);
    let (completed_tx, completed_rx) = mpsc::sync_channel(2);
    let host = RuntimeHost::start_with_executor(Arc::new(RoundRobinShutdownExecutor {
        entered: entered_tx,
        completed: completed_tx,
    }))
    .expect("start runtime host");
    let mut threads = vec![
        host.start_thread(
            surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record),
            "first shutdown actor",
        )
        .expect("start first runtime thread"),
        host.start_thread(
            surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record),
            "second shutdown actor",
        )
        .expect("start second runtime thread"),
    ];
    threads.sort_by_key(|thread| thread.thread_id().to_string());
    let retrying = threads.remove(0);
    let later = threads.remove(0);

    for (thread, prompt) in [(&retrying, "retrying-actor"), (&later, "later-actor")] {
        let attachment = fresh_surface_attachment(&thread.surface());
        let reserved = committed_surface_value(
            attachment
                .client
                .reserve_operation(
                    surface_request_id(),
                    surface_user_turn_intent(&attachment.baseline.snapshot, prompt),
                )
                .expect("reserve typed operation"),
        );
        let _ = committed_surface_value(
            attachment
                .client
                .admit_reserved(
                    surface_request_id(),
                    reserved.operation_id,
                    reserved.lease.lease_id,
                )
                .expect("admit typed operation"),
        );
    }
    let entered = [
        entered_rx
            .recv_timeout(SURFACE_TEST_TIMEOUT)
            .expect("first executor did not start"),
        entered_rx
            .recv_timeout(SURFACE_TEST_TIMEOUT)
            .expect("second executor did not start"),
    ];
    assert!(entered.contains(&"retrying-actor".to_string()));
    assert!(entered.contains(&"later-actor".to_string()));

    let transcript_path = SessionStore::new()
        .load_session(retrying.thread_id())
        .expect("load retrying runtime thread")
        .path;
    let backup_path = transcript_path.with_extension("jsonl.shutdown-fairness-backup");
    surface::JsonlSurfaceCommitLedger::inject_terminal_checkpoint_failure_once(
        transcript_path.clone(),
    );
    let (initial_shutdown_tx, initial_shutdown_rx) = mpsc::sync_channel(1);
    send_thread_shutdown(
        &retrying.command_tx,
        ThreadCommand::ShutdownThread {
            reply: Some(initial_shutdown_tx),
            reason: surface::SurfaceShutdownReason::HostShutdown,
        },
    )
    .expect("request initial retrying shutdown");
    assert!(matches!(
        initial_shutdown_rx
            .recv_timeout(SURFACE_TEST_TIMEOUT)
            .expect("retrying actor did not acknowledge prepared failure"),
        ThreadShutdownAck::Retry
    ));
    std::fs::rename(&transcript_path, &backup_path).expect("hide retrying ledger");
    std::fs::create_dir(&transcript_path).expect("replace retrying ledger with directory");

    let (shutdown_tx, shutdown_rx) = mpsc::sync_channel(1);
    std::thread::spawn(move || {
        let _ = shutdown_tx.send(host.shutdown());
    });
    let later_completed_before_recovery = completed_rx.recv_timeout(Duration::from_millis(500));
    let later_closed_deadline = Instant::now() + Duration::from_millis(500);
    while later_completed_before_recovery.is_ok()
        && !later.command_tx.is_closed()
        && Instant::now() < later_closed_deadline
    {
        std::thread::yield_now();
    }
    let later_closed_before_recovery = later.command_tx.is_closed();

    std::fs::remove_dir(&transcript_path).expect("remove blocking ledger directory");
    std::fs::rename(&backup_path, &transcript_path).expect("restore retrying ledger");
    let shutdown = shutdown_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("host shutdown did not finish after retry recovery");
    assert!(shutdown.is_ok(), "host shutdown returned {shutdown:?}");
    assert_eq!(
        later_completed_before_recovery.expect("later actor was starved by retrying actor"),
        "later-actor"
    );
    assert!(
        later_closed_before_recovery,
        "later actor was not joined before retrying actor recovered"
    );
}

#[test]
fn background_shutdown_retries_duplicate_close_until_worker_cleanup_finishes() {
    let cwd = tempfile::tempdir().unwrap();
    let config = surface_test_config(cwd.path().to_path_buf(), HistoryMode::Disabled);
    let host = RuntimeHost::start().expect("start fixture host");
    let handle = host.start_thread(config.clone(), "fixture handle").unwrap();
    let thread = RuntimeThread::start(&config, "background shutdown fixture").unwrap();
    let mut actor = ThreadActor::new(
        thread,
        config,
        handle.clone(),
        Arc::new(LegacyThreadOperationExecutor),
        1,
        None,
        Duration::from_secs(30),
        0,
    );
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let (cancel_observed_tx, cancel_observed_rx) = mpsc::sync_channel(1);
    let (completed_tx, completed_rx) = mpsc::sync_channel(1);
    let (release_tx, release_rx) = tokio::sync::oneshot::channel();
    let (command_tx, mut command_rx) = tokio_mpsc::channel(2);
    let cancel = CancelToken::new();
    let worker_cancel = cancel.clone();
    let worker = runtime.spawn(async move {
        while !worker_cancel.is_cancelled() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        cancel_observed_tx.send(()).unwrap();
        release_rx.await.unwrap();
        completed_tx.send(()).unwrap();
    });
    actor
        .background_controller
        .admit_task(
            "closing-worker".to_string(),
            HostBackgroundTask {
                cancel,
                join: worker,
                typed_workflow: None,
                typed_provider: None,
            },
        )
        .expect("admit fixture background task");
    let shutdown = runtime.spawn(async move {
        actor
            .shutdown_background_tasks(
                surface::SurfaceShutdownReason::ThreadClose,
                &mut command_rx,
            )
            .await
    });
    cancel_observed_rx
        .recv_timeout(SURFACE_TEST_TIMEOUT)
        .unwrap();
    let (reply_tx, reply_rx) = mpsc::sync_channel(1);
    command_tx
        .blocking_send(ThreadCommand::ShutdownThread {
            reply: Some(reply_tx),
            reason: surface::SurfaceShutdownReason::HostShutdown,
        })
        .unwrap();
    let ack = reply_rx.recv_timeout(SURFACE_TEST_TIMEOUT).unwrap();
    let mailbox_was_open = !command_tx.is_closed();
    let waited_for_worker = completed_rx.try_recv().is_err();
    release_tx.send(()).unwrap();
    runtime.block_on(shutdown).unwrap().unwrap();
    completed_rx.try_recv().unwrap();
    handle.shutdown().unwrap();
    host.shutdown().unwrap();
    assert!(
        mailbox_was_open,
        "workflow progress ingress must remain open during cleanup"
    );
    assert!(waited_for_worker, "shutdown must wait for worker cleanup");
    assert!(command_tx.is_closed());
    assert!(
        matches!(ack, ThreadShutdownAck::Retry),
        "duplicate close must retry while cleanup is in progress"
    );
}

#[test]
fn host_shutdown_joins_actor_when_thread_close_drains_its_duplicate_request() {
    let cwd = tempfile::tempdir().unwrap();
    let (entered_tx, entered_rx) = mpsc::sync_channel(1);
    let (cancel_observed_tx, cancel_observed_rx) = mpsc::sync_channel(1);
    let (completed_tx, completed_rx) = mpsc::sync_channel(1);
    let host = RuntimeHost::start_with_executor(Arc::new(CancelAwareShutdownExecutor {
        entered: entered_tx,
        cancel_observed: cancel_observed_tx,
        completed: completed_tx,
    }))
    .expect("start runtime host");
    let thread = host
        .start_thread(
            surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record),
            "close thread concurrently with its host",
        )
        .expect("start recorded runtime thread");
    let attachment = fresh_surface_attachment(&thread.surface());
    let reserved = committed_surface_value(
        attachment
            .client
            .reserve_operation(
                surface_request_id(),
                surface_user_turn_intent(&attachment.baseline.snapshot, "wait for shutdown"),
            )
            .expect("reserve typed operation"),
    );
    let operation_id = reserved.operation_id.clone();
    let _ = committed_surface_value(
        attachment
            .client
            .admit_reserved(
                surface_request_id(),
                operation_id.clone(),
                reserved.lease.lease_id,
            )
            .expect("admit typed operation"),
    );
    entered_rx
        .recv_timeout(SURFACE_TEST_TIMEOUT)
        .expect("executor did not start");

    let (barrier_tx, barrier_rx) = mpsc::sync_channel(0);
    thread
        .command_tx
        .try_send(ThreadCommand::SurfaceActorTestProbe {
            operation_id,
            reply: barrier_tx,
        })
        .expect("enqueue actor barrier");
    let deadline = Instant::now() + SURFACE_TEST_TIMEOUT;
    while thread.command_tx.capacity() != THREAD_COMMAND_CAPACITY {
        assert!(Instant::now() < deadline, "actor did not enter barrier");
        std::thread::yield_now();
    }
    let (thread_shutdown_tx, thread_shutdown_rx) = mpsc::sync_channel(1);
    thread
        .command_tx
        .try_send(ThreadCommand::ShutdownThread {
            reply: Some(thread_shutdown_tx),
            reason: surface::SurfaceShutdownReason::ThreadClose,
        })
        .expect("queue thread close before host shutdown");
    let (host_shutdown_tx, host_shutdown_rx) = mpsc::sync_channel(1);
    std::thread::spawn(move || {
        let _ = host_shutdown_tx.send(host.shutdown());
    });
    let deadline = Instant::now() + SURFACE_TEST_TIMEOUT;
    while thread.command_tx.capacity() != THREAD_COMMAND_CAPACITY - 2 {
        assert!(
            Instant::now() < deadline,
            "host shutdown was not queued after thread close"
        );
        std::thread::yield_now();
    }
    barrier_rx
        .recv_timeout(SURFACE_TEST_TIMEOUT)
        .expect("release actor barrier");
    assert!(matches!(
        thread_shutdown_rx
            .recv_timeout(SURFACE_TEST_TIMEOUT)
            .expect("thread close did not acknowledge shutdown"),
        ThreadShutdownAck::Complete
    ));
    let shutdown = host_shutdown_rx
        .recv_timeout(SURFACE_TEST_TIMEOUT)
        .expect("host shutdown did not join the closing actor");
    cancel_observed_rx
        .try_recv()
        .expect("shutdown returned before the generation observed cancellation");
    completed_rx
        .try_recv()
        .expect("shutdown returned before the generation completed");
    assert!(thread.command_tx.is_closed());
    assert!(shutdown.is_ok(), "host shutdown returned {shutdown:?}");
}

/// A shutdown that closes the mailbox under a running generation excuses
/// only the generation's own error, which the closed mailbox can cause.
/// A failure the actor meets after the generation has returned, here the
/// writer's finish of a turn that returned cancelled, is not the
/// shutdown's doing: the turn ends failed, with that error.
#[test]
fn host_shutdown_keeps_a_failure_met_after_the_generation_returned() {
    let cwd = tempfile::tempdir().unwrap();
    let (entered_tx, entered_rx) = mpsc::sync_channel(1);
    let (cancel_observed_tx, _cancel_observed_rx) = mpsc::sync_channel(1);
    let (completed_tx, _completed_rx) = mpsc::sync_channel(1);
    let host = RuntimeHost::start_with_executor(Arc::new(CancelAwareShutdownExecutor {
        entered: entered_tx,
        cancel_observed: cancel_observed_tx,
        completed: completed_tx,
    }))
    .expect("start runtime host");
    let thread = host
        .start_thread(
            surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record),
            "fail the writer's finish during a host shutdown",
        )
        .expect("start recorded runtime thread");
    let surface = thread.surface();
    let attachment = fresh_surface_attachment(&surface);
    let mut subscription = surface
        .claim_subscription(&attachment.subscription)
        .expect("claim subscription");
    let reserved = committed_surface_value(
        attachment
            .client
            .reserve_operation(
                surface_request_id(),
                surface_user_turn_intent(&attachment.baseline.snapshot, "wait for shutdown"),
            )
            .expect("reserve typed operation"),
    );
    let operation_id = reserved.operation_id.clone();
    let _ = committed_surface_value(
        attachment
            .client
            .admit_reserved(
                surface_request_id(),
                operation_id.clone(),
                reserved.lease.lease_id,
            )
            .expect("admit typed operation"),
    );
    entered_rx
        .recv_timeout(SURFACE_TEST_TIMEOUT)
        .expect("executor did not start");
    inject_passthrough_finish_failure_once(thread.thread_id());

    let (shutdown_tx, shutdown_rx) = mpsc::sync_channel(1);
    std::thread::spawn(move || {
        let _ = shutdown_tx.send(host.shutdown());
    });
    let _shutdown = shutdown_rx
        .recv_timeout(SURFACE_TEST_TIMEOUT)
        .expect("host shutdown hung");

    let mut terminals = Vec::new();
    while let Some(item) = subscription.try_recv() {
        let surface::SurfaceSubscriptionItem::Batch { batch } = item else {
            continue;
        };
        for envelope in batch.events.as_slice() {
            if let surface::SurfaceEvent::Operation(surface::OperationPatch::Terminal {
                record,
            }) = &envelope.event
                && record.operation_id == operation_id
            {
                terminals.push(record.terminal.clone());
            }
        }
    }
    let [terminal] = terminals.as_slice() else {
        panic!("expected one terminal for the turn, got {terminals:?}");
    };
    let surface::OperationTerminal::Failed { message, .. } = terminal else {
        panic!("the writer's failure was reported as {terminal:?}");
    };
    assert!(
        message
            .as_str()
            .contains("injected passthrough generation finish failure"),
        "the failure lost its error: {message:?}"
    );
}

#[test]
fn shutdown_preserves_an_acknowledged_interrupted_reply_on_restart() {
    use deepanvil_core::conversation::CutShort;

    #[derive(Clone, Debug)]
    struct InterruptedReplyExecutor {
        published: SyncSender<()>,
        finish_reply: Arc<Mutex<Receiver<()>>>,
    }

    #[derive(Debug)]
    struct GatedReplyIngress {
        ingress: Arc<dyn surface::RuntimeProviderResponseIngress>,
        gate: InterruptedReplyExecutor,
    }

    impl surface::RuntimeProviderResponseIngress for GatedReplyIngress {
        fn commit_response(&self, response: &mut RuntimeModelResponse) -> io::Result<()> {
            self.ingress.commit_response(response)
        }

        fn commit_provider_step(
            &self,
            identity: &ModelResponseIdentity,
            step: &ProviderStep,
        ) -> io::Result<()> {
            self.ingress.commit_provider_step(identity, step)
        }

        fn publish_provider_steps(
            &self,
            identity: &ModelResponseIdentity,
            steps: &[ProviderStep],
        ) -> io::Result<()> {
            self.ingress.publish_provider_steps(identity, steps)?;
            if steps
                .iter()
                .any(|step| matches!(step, ProviderStep::MessageDelta(_)))
            {
                self.gate.published.send(()).unwrap();
                self.gate
                    .finish_reply
                    .lock()
                    .unwrap()
                    .recv_timeout(SURFACE_TEST_TIMEOUT)
                    .unwrap();
            }
            Ok(())
        }

        fn commit_tool_results(&self, results: &[ToolResult]) -> io::Result<()> {
            self.ingress.commit_tool_results(results)
        }
    }

    impl ThreadOperationExecutor for InterruptedReplyExecutor {
        fn run_turn(
            &self,
            thread: &mut RuntimeThread,
            request: &HostedTurnRequest,
            generation: &GenerationContext,
            events: &mut EventFactory,
            writer: &mut (dyn io::Write + Send),
            cancel: &CancelToken,
        ) -> io::Result<ThreadOperationOutcome> {
            let mut generation = generation.clone();
            let ingress = generation
                .handlers
                .provider_response_ingress
                .take()
                .unwrap();
            generation.handlers.provider_response_ingress = Some(Arc::new(GatedReplyIngress {
                ingress,
                gate: self.clone(),
            }));
            LegacyThreadOperationExecutor.run_turn(
                thread,
                request,
                &generation,
                events,
                writer,
                cancel,
            )
        }
    }

    for reason in [
        surface::SurfaceShutdownReason::HostShutdown,
        surface::SurfaceShutdownReason::ThreadClose,
    ] {
        let cwd = tempfile::tempdir().unwrap();
        let (published_tx, published_rx) = mpsc::sync_channel(1);
        let (finish_tx, finish_rx) = mpsc::channel();
        let host = RuntimeHost::start_with_executor(Arc::new(InterruptedReplyExecutor {
            published: published_tx,
            finish_reply: Arc::new(Mutex::new(finish_rx)),
        }))
        .unwrap();
        let thread = host
            .start_thread(
                surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record),
                "interrupt and shut down",
            )
            .unwrap();
        let connection =
            surface::SurfaceConnectionId::try_from_bytes(*uuid::Uuid::now_v7().as_bytes())
                .unwrap();
        let jsonl = thread.jsonl_surface_for_connection(connection).unwrap();
        let surface::AttachResult::FreshAttached { attachment } =
            jsonl.attach_fresh(surface::FreshAttachRequest {
                request_id: surface_request_id(),
                role: surface::SurfaceAttachmentRole::Jsonl,
                requested_capabilities: BTreeSet::from([
                    surface::SurfaceCapability::ReadSnapshot,
                    surface::SurfaceCapability::SubmitOperation,
                    surface::SurfaceCapability::ControlBoundOperation,
                ]),
                interaction_capabilities: BTreeSet::new(),
            })
        else {
            panic!("attach JSONL client");
        };
        let legacy_turn_id =
            surface::LegacyTurnId(surface::DisplayText::new(TurnId::new().to_string()));
        let mut intent = surface_user_turn_intent(
            &attachment.baseline.snapshot,
            "mock_stream_delay_ms 30000",
        );
        intent.correlation = surface::OperationIngressCorrelation::JsonlThreadTurn {
            rpc_id_digest: surface_sha256(b"interrupt-then-shutdown"),
            legacy_turn_id: legacy_turn_id.clone(),
        };
        let reserved = committed_surface_value(
            attachment
                .client
                .reserve_operation(surface_request_id(), intent)
                .unwrap(),
        );
        let _admitted = committed_surface_value(
            attachment
                .client
                .admit_reserved(
                    surface_request_id(),
                    reserved.operation_id,
                    reserved.lease.lease_id,
                )
                .unwrap(),
        );
        published_rx.recv_timeout(SURFACE_TEST_TIMEOUT).unwrap();
        assert!(
            fresh_surface_attachment(&thread.surface())
                .baseline
                .snapshot
                .assistant_streams
                .iter()
                .any(|stream| stream.text.as_str() == "Mock slow stream started.")
        );
        let interrupted = host
            .handle()
            .control_jsonl_turn(
                attachment.client.clone(),
                surface_request_id(),
                Some(attachment.client.thread_id().clone()),
                legacy_turn_id,
                surface::JsonlTurnControlAction::Interrupt,
            )
            .unwrap();
        assert!(matches!(
            interrupted,
            surface::JsonlTurnControlResult::Resolved {
                mutation: surface::MutationReply::Committed { value, .. },
            } if value.echo.status == surface::JsonlResolvedTurnControlStatus::Interrupted
        ));
        let (shutdown_tx, shutdown_rx) = mpsc::sync_channel(1);
        thread
            .command_tx
            .blocking_send(ThreadCommand::ShutdownThread {
                reply: Some(shutdown_tx),
                reason,
            })
            .unwrap();
        // Wait for shutdown to stop accepting ordinary work before the
        // generation submits the final response.
        let (probe_tx, probe_rx) = mpsc::sync_channel(1);
        if thread
            .command_tx
            .blocking_send(ThreadCommand::ReadState { reply: probe_tx })
            .is_ok()
        {
            assert!(matches!(
                probe_rx.recv_timeout(SURFACE_TEST_TIMEOUT).unwrap(),
                Err(RuntimeHostError::ThreadUnavailable)
            ));
        }
        finish_tx.send(()).unwrap();
        assert!(matches!(
            shutdown_rx.recv_timeout(SURFACE_TEST_TIMEOUT).unwrap(),
            ThreadShutdownAck::Complete
        ));
        host.shutdown().unwrap();

        let transcript = SessionStore::new()
            .load_session(thread.thread_id())
            .unwrap();
        let replies = transcript
            .messages
            .iter()
            .filter_map(|message| match message {
                Message::Assistant {
                    content, cut_short, ..
                } => Some((content.as_deref(), *cut_short)),
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(
            replies,
            [(
                Some("Mock slow stream started."),
                Some(CutShort::Interrupted)
            )]
        );

        let resumed_host = RuntimeHost::start().unwrap();
        let resumed = resumed_host
            .start_thread(
                surface_test_config(
                    cwd.path().to_path_buf(),
                    HistoryMode::Resume(thread.thread_id().to_string()),
                ),
                "restart after interrupt",
            )
            .unwrap();
        let snapshot = fresh_surface_attachment(&resumed.surface())
            .baseline
            .snapshot;
        let replies = snapshot
            .items
            .iter()
            .filter_map(|item| match item {
                surface::SurfaceItem::AssistantMessage {
                    text, cut_short, ..
                } => Some((text.as_str(), *cut_short)),
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(
            replies,
            [("Mock slow stream started.", Some(CutShort::Interrupted))]
        );
        resumed_host.shutdown().unwrap();
    }
}

#[test]
fn host_shutdown_dispatches_to_later_actor_before_blocked_actor_ack() {
    let cwd = tempfile::tempdir().unwrap();
    let (entered_tx, entered_rx) = mpsc::sync_channel(2);
    let (shutdown_observed_tx, shutdown_observed_rx) = mpsc::sync_channel(2);
    let (completed_tx, completed_rx) = mpsc::sync_channel(2);
    let (blocked_release_tx, blocked_release_rx) = mpsc::sync_channel(1);
    let host = RuntimeHost::start_with_executor(Arc::new(DispatchFairShutdownExecutor {
        entered: entered_tx,
        shutdown_observed: shutdown_observed_tx,
        completed: completed_tx,
        blocked_release: Mutex::new(blocked_release_rx),
    }))
    .expect("start runtime host");
    let mut threads = vec![
        host.start_thread(
            surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record),
            "first shutdown actor",
        )
        .expect("start first runtime thread"),
        host.start_thread(
            surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record),
            "second shutdown actor",
        )
        .expect("start second runtime thread"),
    ];
    threads.sort_by_key(|thread| thread.thread_id().to_string());
    let blocked = threads.remove(0);
    let later = threads.remove(0);

    for (thread, prompt) in [(&blocked, "blocked-actor"), (&later, "later-actor")] {
        let attachment = fresh_surface_attachment(&thread.surface());
        let reserved = committed_surface_value(
            attachment
                .client
                .reserve_operation(
                    surface_request_id(),
                    surface_user_turn_intent(&attachment.baseline.snapshot, prompt),
                )
                .expect("reserve typed operation"),
        );
        let _ = committed_surface_value(
            attachment
                .client
                .admit_reserved(
                    surface_request_id(),
                    reserved.operation_id,
                    reserved.lease.lease_id,
                )
                .expect("admit typed operation"),
        );
    }
    let entered = [
        entered_rx
            .recv_timeout(SURFACE_TEST_TIMEOUT)
            .expect("first executor did not start"),
        entered_rx
            .recv_timeout(SURFACE_TEST_TIMEOUT)
            .expect("second executor did not start"),
    ];
    assert!(entered.contains(&"blocked-actor".to_string()));
    assert!(entered.contains(&"later-actor".to_string()));

    let (shutdown_tx, shutdown_rx) = mpsc::sync_channel(1);
    std::thread::spawn(move || {
        let _ = shutdown_tx.send(host.shutdown());
    });
    let first_shutdown_observed = shutdown_observed_rx.recv_timeout(SURFACE_TEST_TIMEOUT);
    let second_shutdown_observed =
        shutdown_observed_rx.recv_timeout(Duration::from_millis(500));
    let later_completed = completed_rx.recv_timeout(Duration::from_millis(500));
    let later_closed_deadline = Instant::now() + Duration::from_millis(500);
    while !later.command_tx.is_closed() && Instant::now() < later_closed_deadline {
        std::thread::yield_now();
    }
    let later_closed = later.command_tx.is_closed();
    let host_waited_for_blocked_actor = shutdown_rx.try_recv().is_err();

    blocked_release_tx
        .send(())
        .expect("release blocked shutdown actor");
    let shutdown = shutdown_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("host shutdown did not finish after releasing blocked actor");

    let shutdown_observed = [
        first_shutdown_observed.expect("no actor received shutdown"),
        second_shutdown_observed
            .expect("later actor was starved before blocked actor acknowledged"),
    ];
    assert!(shutdown_observed.contains(&"blocked-actor".to_string()));
    assert!(shutdown_observed.contains(&"later-actor".to_string()));
    assert_eq!(
        later_completed
            .expect("later actor did not complete before blocked actor acknowledged"),
        "later-actor"
    );
    assert!(
        later_closed,
        "later actor command receiver stayed open before blocked actor acknowledged"
    );
    assert!(
        host_waited_for_blocked_actor,
        "host shutdown returned before blocked actor acknowledged"
    );
    assert!(shutdown.is_ok(), "host shutdown returned {shutdown:?}");
}

#[test]
fn host_shutdown_preprepare_failure_cancels_and_joins_generation_before_returning_error() {
    let cwd = tempfile::tempdir().unwrap();
    let (entered_tx, entered_rx) = mpsc::sync_channel(1);
    let (cancel_observed_tx, cancel_observed_rx) = mpsc::sync_channel(1);
    let (completed_tx, completed_rx) = mpsc::sync_channel(1);
    let host = RuntimeHost::start_with_executor(Arc::new(CancelAwareShutdownExecutor {
        entered: entered_tx,
        cancel_observed: cancel_observed_tx,
        completed: completed_tx,
    }))
    .expect("start runtime host");
    let thread = host
        .start_thread(
            surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record),
            "fail host shutdown before prepare",
        )
        .expect("start recorded runtime thread");
    let transcript_path = SessionStore::new()
        .load_session(thread.thread_id())
        .expect("load recorded runtime thread")
        .path;
    let backup_path = transcript_path.with_extension("jsonl.host-shutdown-backup");
    let surface = thread.surface();
    let attachment = fresh_surface_attachment(&surface);
    let mut subscription = surface
        .claim_subscription(&attachment.subscription)
        .expect("claim operation subscription");
    let initial_cursor = attachment.baseline.cursor.clone();
    let reserved = committed_surface_value(
        attachment
            .client
            .reserve_operation(
                surface_request_id(),
                surface_user_turn_intent(
                    &attachment.baseline.snapshot,
                    "cancel generation after failed host shutdown prepare",
                ),
            )
            .expect("reserve typed operation"),
    );
    let operation_id = reserved.operation_id.clone();
    let _ = committed_surface_value(
        attachment
            .client
            .admit_reserved(
                surface_request_id(),
                operation_id.clone(),
                reserved.lease.lease_id,
            )
            .expect("admit typed operation"),
    );
    entered_rx
        .recv_timeout(SURFACE_TEST_TIMEOUT)
        .expect("executor did not start");
    let completion = thread
        .surface_actor_probe_for_test(operation_id.clone())
        .expect("probe active operation")
        .legacy_completion
        .expect("typed operation retains legacy completion");

    std::fs::rename(&transcript_path, &backup_path).expect("hide surface ledger");
    std::fs::create_dir(&transcript_path).expect("replace ledger with directory");
    let (shutdown_tx, shutdown_rx) = mpsc::sync_channel(1);
    std::thread::spawn(move || {
        let _ = shutdown_tx.send(host.shutdown());
    });
    let shutdown = shutdown_rx
        .recv_timeout(Duration::from_secs(1))
        .expect("host shutdown hung after pre-prepare failure");
    assert!(shutdown.is_err());
    cancel_observed_rx
        .try_recv()
        .expect("shutdown returned before the generation observed cancellation");
    completed_rx
        .try_recv()
        .expect("shutdown returned before the blocking generation completed");
    assert!(completion.try_terminal().is_none());
    std::fs::remove_dir(&transcript_path).expect("remove blocking ledger directory");
    std::fs::rename(&backup_path, &transcript_path).expect("restore surface ledger");

    while let Some(item) = subscription.try_recv() {
        let surface::SurfaceSubscriptionItem::Batch { batch } = item else {
            continue;
        };
        assert!(!batch.events.as_slice().iter().any(|event| {
            matches!(
                &event.event,
                surface::SurfaceEvent::Operation(surface::OperationPatch::Terminal { record })
                    if record.operation_id == operation_id
            )
        }));
    }
    let recovered = surface::JsonlSurfaceCommitLedger::new(transcript_path, initial_cursor)
        .recover_batches()
        .expect("recover surface batches after failed shutdown");
    assert!(!recovered
        .committed
        .iter()
        .flat_map(|batch| batch.events.as_slice())
        .any(|event| {
            matches!(
                &event.event,
                surface::SurfaceEvent::Operation(surface::OperationPatch::Terminal { record })
                    if record.operation_id == operation_id
            )
        }));
}

#[test]
fn host_shutdown_preprepare_failure_rejects_buffered_interaction_before_join() {
    let cwd = tempfile::tempdir().unwrap();
    let (entered_tx, entered_rx) = mpsc::sync_channel(1);
    let (release_tx, release_rx) = mpsc::sync_channel(1);
    let (interaction_result_tx, interaction_result_rx) = mpsc::sync_channel(1);
    let (completed_tx, completed_rx) = mpsc::sync_channel(1);
    let host = RuntimeHost::start_with_executor(Arc::new(QueuedInteractionShutdownExecutor {
        entered: entered_tx,
        release_interaction: Mutex::new(release_rx),
        interaction_result: interaction_result_tx,
        completed: completed_tx,
    }))
    .expect("start runtime host");
    let thread = host
        .start_thread(
            surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record),
            "reject buffered interaction during failed shutdown",
        )
        .expect("start recorded runtime thread");
    let transcript_path = SessionStore::new()
        .load_session(thread.thread_id())
        .expect("load recorded runtime thread")
        .path;
    let backup_path = transcript_path.with_extension("jsonl.host-shutdown-buffer-backup");
    let attachment = fresh_surface_attachment(&thread.surface());
    let reserved = committed_surface_value(
        attachment
            .client
            .reserve_operation(
                surface_request_id(),
                surface_user_turn_intent(
                    &attachment.baseline.snapshot,
                    "queue interaction behind host shutdown",
                ),
            )
            .expect("reserve typed operation"),
    );
    let operation_id = reserved.operation_id.clone();
    let _ = committed_surface_value(
        attachment
            .client
            .admit_reserved(
                surface_request_id(),
                operation_id.clone(),
                reserved.lease.lease_id,
            )
            .expect("admit typed operation"),
    );
    entered_rx
        .recv_timeout(SURFACE_TEST_TIMEOUT)
        .expect("executor did not start");

    let (barrier_tx, barrier_rx) = mpsc::sync_channel(0);
    thread
        .command_tx
        .try_send(ThreadCommand::SurfaceActorTestProbe {
            operation_id,
            reply: barrier_tx,
        })
        .expect("enqueue actor barrier");
    let barrier_deadline = Instant::now() + SURFACE_TEST_TIMEOUT;
    while thread.command_tx.capacity() != THREAD_COMMAND_CAPACITY {
        assert!(
            Instant::now() < barrier_deadline,
            "actor did not enter barrier"
        );
        std::thread::yield_now();
    }

    std::fs::rename(&transcript_path, &backup_path).expect("hide surface ledger");
    std::fs::create_dir(&transcript_path).expect("replace ledger with directory");
    let (shutdown_tx, shutdown_rx) = mpsc::sync_channel(1);
    std::thread::spawn(move || {
        let _ = shutdown_tx.send(host.shutdown());
    });
    let shutdown_queued_deadline = Instant::now() + SURFACE_TEST_TIMEOUT;
    while thread.command_tx.capacity() != THREAD_COMMAND_CAPACITY - 1 {
        assert!(
            Instant::now() < shutdown_queued_deadline,
            "host shutdown was not queued behind actor barrier"
        );
        std::thread::yield_now();
    }
    release_tx.send(()).expect("release second interaction");
    let interaction_queued_deadline = Instant::now() + SURFACE_TEST_TIMEOUT;
    while thread.command_tx.capacity() != THREAD_COMMAND_CAPACITY - 2 {
        assert!(
            Instant::now() < interaction_queued_deadline,
            "interaction was not queued behind host shutdown"
        );
        std::thread::yield_now();
    }
    let _ = barrier_rx
        .recv_timeout(SURFACE_TEST_TIMEOUT)
        .expect("release actor barrier");

    let shutdown = shutdown_rx
        .recv_timeout(Duration::from_secs(1))
        .expect("host shutdown hung on buffered interaction");
    assert!(shutdown.is_err());
    let interaction_error = interaction_result_rx
        .recv_timeout(SURFACE_TEST_TIMEOUT)
        .expect("buffered interaction did not receive rejection")
        .expect_err("buffered interaction was accepted during shutdown");
    assert_eq!(interaction_error.kind(), io::ErrorKind::NotConnected);
    completed_rx
        .try_recv()
        .expect("shutdown returned before queued-interaction worker completed");
    std::fs::remove_dir(&transcript_path).expect("remove blocking ledger directory");
    std::fs::rename(&backup_path, &transcript_path).expect("restore surface ledger");
}

#[test]
fn slow_exclusive_responder_rotates_route_before_fallback_can_wake_waiter() {
    let cwd = tempfile::tempdir().unwrap();
    let (entered_tx, entered_rx) = mpsc::sync_channel(1);
    let (release_tx, release_rx) = mpsc::sync_channel(1);
    let (answer_tx, answer_rx) = mpsc::sync_channel(1);
    let host = RuntimeHost::start_with_executor_and_surface_config(
        Arc::new(SlowSubscriberUserInputExecutor {
            entered: entered_tx,
            release: Mutex::new(release_rx),
            answer_tx,
        }),
        surface::SurfaceHubConfig {
            subscriber_event_limit: 7,
            ..surface::SurfaceHubConfig::default()
        },
    )
    .expect("start runtime host with bounded subscriber lane");
    let thread = host
        .start_thread(
            surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record),
            "reroute slow interaction responder",
        )
        .expect("start recorded runtime thread");
    let surface = thread.surface();
    let origin = fresh_surface_interaction_attachment(&surface);
    let mut origin_subscription = surface
        .claim_subscription(&origin.subscription)
        .expect("claim origin subscription");
    let reserved = committed_surface_value(
        origin
            .client
            .reserve_operation(
                surface_request_id(),
                surface_user_turn_intent(
                    &origin.baseline.snapshot,
                    "overflow origin interaction lane",
                ),
            )
            .expect("reserve typed operation"),
    );
    let operation_id = reserved.operation_id.clone();
    let _ = committed_surface_value(
        origin
            .client
            .admit_reserved(
                surface_request_id(),
                operation_id.clone(),
                reserved.lease.lease_id,
            )
            .expect("admit typed operation"),
    );
    entered_rx
        .recv_timeout(SURFACE_TEST_TIMEOUT)
        .expect("executor did not reach request gate");

    let fallback = fresh_surface_interaction_attachment(&surface);
    let mut fallback_subscription = surface
        .claim_subscription(&fallback.subscription)
        .expect("claim fallback subscription");
    release_tx.send(()).expect("release user-input request");
    let interaction = collect_requested_surface_interaction(&mut fallback_subscription);
    assert!(
        matches!(
            interaction.route,
            surface::SurfaceInteractionRoute::Exclusive {
                ref attachment_id,
                ..
            } if attachment_id == &origin.attachment_id
        ),
        "origin retired before request: queued durable events={}, initial route={:?}",
        fallback
            .baseline
            .cursor
            .next_seq
            .get()
            .saturating_sub(origin.baseline.cursor.next_seq.get()),
        interaction.route
    );
    let route = collect_surface_interaction_route(
        &mut fallback_subscription,
        &interaction.interaction_id,
    );
    assert!(matches!(
        route,
        surface::SurfaceInteractionRoute::Exclusive {
            ref attachment_id,
            epoch,
        } if attachment_id == &fallback.attachment_id
            && epoch == surface::ResponseRouteEpoch::try_new(2).unwrap()
    ));
    assert!(answer_rx.try_recv().is_err());
    let _ = committed_surface_value(
        fallback
            .client
            .respond_interaction_by_id(
                surface_request_id(),
                interaction.interaction_id.clone(),
                surface::SurfaceClientInteractionAnswer::UserInput {
                    decision: surface::SurfaceUserInputDecision::Answer(
                        surface::DisplayText::new("fallback"),
                    ),
                },
            )
            .expect("fallback response after slow-lane reroute"),
    );
    assert_eq!(
        answer_rx.recv_timeout(SURFACE_TEST_TIMEOUT).unwrap(),
        Some("fallback".to_string())
    );
    let saw_slow_gap = std::iter::from_fn(|| origin_subscription.try_recv()).any(|item| {
        matches!(
            item,
            surface::SurfaceSubscriptionItem::Gap {
                required: surface::SnapshotRequired {
                    reason: surface::SnapshotRequiredReason::SlowSubscriber,
                    ..
                },
            }
        )
    });
    assert!(
        saw_slow_gap,
        "origin lane did not retire as a slow subscriber"
    );
    let _ = fallback
        .client
        .wait_operation_terminal(surface_request_id(), operation_id)
        .expect("wait terminal operation");
    host.shutdown().expect("shutdown runtime host");
}

#[test]
fn capability_loss_append_failure_retries_under_sustained_command_traffic() {
    let cwd = tempfile::tempdir().unwrap();
    let (answer_tx, answer_rx) = mpsc::sync_channel(1);
    let host = RuntimeHost::start_with_executor(Arc::new(ExactSelectorUserInputExecutor {
        answer_tx,
    }))
    .expect("start runtime host");
    let thread = host
        .start_thread(
            surface_test_config(cwd.path().to_path_buf(), HistoryMode::Record),
            "retry capability-loss route commit",
        )
        .expect("start recorded runtime thread");
    let transcript_path = SessionStore::new()
        .load_session(thread.thread_id())
        .expect("load recorded runtime thread")
        .path;
    let surface = thread.surface();
    let origin = fresh_surface_interaction_attachment(&surface);
    let fallback = fresh_surface_interaction_attachment(&surface);
    let mut origin_subscription = surface
        .claim_subscription(&origin.subscription)
        .expect("claim origin subscription");
    let mut fallback_subscription = surface
        .claim_subscription(&fallback.subscription)
        .expect("claim fallback subscription");
    let reserved = committed_surface_value(
        origin
            .client
            .reserve_operation(
                surface_request_id(),
                surface_user_turn_intent(
                    &origin.baseline.snapshot,
                    "retry capability loss internally",
                ),
            )
            .expect("reserve typed operation"),
    );
    let operation_id = reserved.operation_id.clone();
    let _ = committed_surface_value(
        origin
            .client
            .admit_reserved(
                surface_request_id(),
                operation_id.clone(),
                reserved.lease.lease_id,
            )
            .expect("admit typed operation"),
    );
    let interaction = collect_requested_surface_interaction(&mut origin_subscription);
    surface::JsonlSurfaceCommitLedger::inject_interaction_route_append_failure_once(
        transcript_path,
    );
    drop(origin_subscription);

    // The actor processes the detach and the injected commit failure on
    // its own scheduling; under heavy test parallelism the first probe
    // may race it, so poll briefly for the retained transition.
    let pending_deadline = Instant::now() + SURFACE_TEST_TIMEOUT;
    let pending = loop {
        match thread.surface_actor_probe_for_test(operation_id.clone()) {
            Ok(probe) if probe.pending_capability_loss.is_some() => {
                break probe.pending_capability_loss;
            }
            Ok(_) if Instant::now() < pending_deadline => {
                std::thread::yield_now();
            }
            Ok(probe) => break probe.pending_capability_loss,
            Err(error) => panic!("probe retained capability-loss transition failed: {error}"),
        }
    };
    let traffic_deadline = Instant::now() + Duration::from_millis(250);
    while Instant::now() < traffic_deadline {
        let (reply_tx, _reply_rx) = mpsc::sync_channel(1);
        match thread
            .command_tx
