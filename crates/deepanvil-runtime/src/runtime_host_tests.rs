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
