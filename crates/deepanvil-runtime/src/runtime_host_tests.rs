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
