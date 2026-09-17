fn spill_session_context<'a>(workspace: &'a Path, spill: &'a Path) -> ToolContext<'a> {
    ToolContext::new(workspace).with_spill_directory(Some(spill))
}

fn spill_request(id: &str, name: ToolName, args: Value) -> ToolRequest {
    ToolRequest {
        id: id.to_owned(),
        name,
        action: ActionKind::Read,
        target: None,
        raw_arguments: Some(args.to_string()),
    }
}

fn mcp_spill_result(ctx: ToolContext<'_>, text: &str) -> ToolResult {
    use deepanvil_core::mcp_types::{McpResource, McpResourceContent, ReadResourceResult};
    let uri = "memo://deepanvil/result";
    let server = "notes";
    let mcp = McpRegistry::from_static_resources_for_test(
        vec![McpResource {
            server: server.into(),
            uri: uri.into(),
            name: "Result".into(),
            description: None,
            mime_type: None,
        }],
        std::collections::HashMap::from([(
            (server.into(), uri.into()),
            ReadResourceResult {
                contents: vec![McpResourceContent {
                    uri: uri.into(),
                    mime_type: None,
                    text: Some(text.into()),
                    blob: None,
                }],
            },
        )]),
    );
    default_tool_registry().execute(
        &spill_request(
            "mcp-result",
            ToolName::ReadMcpResource,
            json!({"server": server, "uri": uri}),
        ),
        &ctx.with_mcp(&mcp),
    )
}

#[test]
fn a_large_mcp_result_is_saved_and_pointed_to() {
    let cwd = crate::workspace_tempdir().unwrap();
    let session = crate::workspace_tempdir().unwrap();
    let spill = session.path().join("spill");
    let text = format!("FIRST\n{}\nLAST", " hello".repeat(34_000));
    let original = mcp_spill_result(ToolContext::new(cwd.path()), &text)
        .output
        .unwrap();
    let result = mcp_spill_result(spill_session_context(cwd.path(), &spill), &text);
    let output = result.output.unwrap();
    let file = spill.join("mcp-result.txt");
    assert!(file.is_file());
    let (preview, notice) = output.rsplit_once("\n\n").unwrap();
    let (head, tail) = preview.split_once("\n\n").unwrap();
    assert!(head.contains("FIRST"));
    assert!(tail.contains("LAST"));
    assert_eq!(
        notice,
        format!(
            "[{} bytes omitted. The full result is saved at {}; read it with read_file using unit=bytes, offset and limit, or search it with grep.]",
            original.len() - head.len() - tail.len(),
            file.display()
        )
    );
    assert_eq!(std::fs::read_to_string(&file).unwrap(), original);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            std::fs::metadata(&file).unwrap().permissions().mode() & 0o777,
            0o600
        );
    }
}

#[test]
fn a_storage_failure_keeps_the_original_result() {
    let cwd = crate::workspace_tempdir().unwrap();
    let session = crate::workspace_tempdir().unwrap();
    let blocked = session.path().join("blocked");
    std::fs::write(&blocked, "occupied").unwrap();
    let text = " word".repeat(13_000);
    let normal = mcp_spill_result(ToolContext::new(cwd.path()), &text);
    let failed = mcp_spill_result(
        spill_session_context(cwd.path(), &blocked.join("spill")),
        &text,
    );
    assert_eq!(failed.output, normal.output);
    assert_eq!(failed.truncated, normal.truncated);
    let stored = mcp_spill_result(
        spill_session_context(cwd.path(), &session.path().join("spill")),
        &text,
    );
    assert!(stored.truncated);
}

fn spill_read(name: ToolName, args: Value, cwd: &Path, spill: &Path) -> ToolResult {
    default_tool_registry().execute(
        &spill_request("read", name, args),
        &spill_session_context(cwd, spill),
    )
}

#[test]
fn read_file_reads_a_spill_file_with_offset_and_limit() {
    let cwd = crate::workspace_tempdir().unwrap();
    let spill = crate::workspace_tempdir().unwrap();
    let file = spill.path().join("call.txt");
    std::fs::write(&file, "first\nsecond\nthird\n").unwrap();
    let result = spill_read(
        ToolName::ReadFile,
        json!({"path": file, "offset": 2, "limit": 1}),
        cwd.path(),
        spill.path(),
    );
    assert_eq!(result.status, ToolStatus::Completed, "{result:?}");
    let output = result.output.unwrap();
    assert!(
        output.contains("2: second") && !output.contains("first") && !output.contains("third")
    );
}

#[test]
fn grep_searches_a_spill_file() {
    let cwd = crate::workspace_tempdir().unwrap();
    let spill = crate::workspace_tempdir().unwrap();
    let file = spill.path().join("call.txt");
    std::fs::write(&file, "alpha\nneedle\nomega\n").unwrap();
    let result = spill_read(
        ToolName::Grep,
        json!({"path": file, "pattern": "needle"}),
        cwd.path(),
        spill.path(),
    );
    assert_eq!(result.status, ToolStatus::Completed, "{result:?}");
    assert!(result.output.unwrap().contains("2:needle"));
}

#[test]
fn grep_matches_beyond_the_start_of_a_long_spill_line() {
    let cwd = crate::workspace_tempdir().unwrap();
    let spill = crate::workspace_tempdir().unwrap();
    let file = spill.path().join("call.txt");
    std::fs::write(
        &file,
        format!("{}needle{}", "x".repeat(100_000), "y".repeat(100_000)),
    )
    .unwrap();
    let result = spill_read(
        ToolName::Grep,
        json!({"path": file, "pattern": "needle"}),
        cwd.path(),
        spill.path(),
    );
    assert_ne!(
        result.kind,
        deepanvil_core::tool_types::ToolResultKind::NoMatches
    );
    assert_eq!(result.status, ToolStatus::Completed);
}

#[cfg(unix)]
#[test]
fn a_symlink_in_the_spill_dir_is_refused() {
    let cwd = crate::workspace_tempdir().unwrap();
    let spill = crate::workspace_tempdir().unwrap();
    let outside = tempfile::NamedTempFile::new().unwrap();
    let link = spill.path().join("link.txt");
    let regular = spill.path().join("regular.txt");
    std::os::unix::fs::symlink(outside.path(), &link).unwrap();
    std::fs::write(&regular, "needle").unwrap();
    for (name, refused_args, allowed_args) in [
        (
            ToolName::ReadFile,
            json!({"path": link}),
            json!({"path": regular}),
        ),
        (
            ToolName::Grep,
            json!({"path": link, "pattern": "needle"}),
            json!({"path": regular, "pattern": "needle"}),
        ),
    ] {
        let refused = spill_read(name.clone(), refused_args, cwd.path(), spill.path());
        assert_eq!(refused.status, ToolStatus::Failed, "{refused:?}");
        assert!(
            refused
                .error
                .as_deref()
                .unwrap()
                .contains("escapes workspace")
        );
        let allowed = spill_read(name, allowed_args, cwd.path(), spill.path());
        assert_eq!(allowed.status, ToolStatus::Completed, "{allowed:?}");
    }
}

#[cfg(unix)]
#[test]
fn spill_reads_and_writes_refuse_a_linked_ancestor() {
    let cwd = crate::workspace_tempdir().unwrap();
    let root = crate::workspace_tempdir().unwrap();
    let outside = root.path().join("outside");
    let outside_spill = outside.join("session/spill");
    std::fs::create_dir_all(&outside_spill).unwrap();
    std::fs::write(outside_spill.join("call.txt"), "needle").unwrap();
    let alias = root.path().join("alias");
    std::os::unix::fs::symlink(&outside, &alias).unwrap();
    let spill = alias.join("session/spill");
    let file = spill.join("call.txt");
    for (name, args) in [
        (ToolName::ReadFile, json!({"path": file})),
        (ToolName::Grep, json!({"path": file, "pattern": "needle"})),
    ] {
        let result = spill_read(name, args, cwd.path(), &spill);
        assert_eq!(result.status, ToolStatus::Failed, "{result:?}");
    }
    mcp_spill_result(
        spill_session_context(cwd.path(), &spill),
        &" hello".repeat(34_000),
    );
    assert!(!outside_spill.join("mcp-result.txt").exists());
}

#[test]
fn spill_saves_the_history_redacted_result() {
    let cwd = crate::workspace_tempdir().unwrap();
    let root = crate::workspace_tempdir().unwrap();
    let spill = root.path().join("spill");
    let words = " hello".repeat(10_000);
    let value = "fixture-value";
    let text = format!("{words}\napi_key={value}\n{words}");
    mcp_spill_result(spill_session_context(cwd.path(), &spill), &text);
    let saved = std::fs::read_to_string(spill.join("mcp-result.txt")).unwrap();
    let resource: serde_json::Value = serde_json::from_str(&saved).unwrap();
    assert!(
        resource["contents"][0]["text"]
            .as_str()
            .unwrap()
            .contains("\napi_key=<redacted>\n")
    );
    assert!(!saved.contains(value));
}

#[test]
fn read_file_pages_a_single_long_spill_line_by_byte() {
    let cwd = crate::workspace_tempdir().unwrap();
    let spill = crate::workspace_tempdir().unwrap();
    let file = spill.path().join("call.txt");
    std::fs::write(
        &file,
        format!("{}needle{}", "x".repeat(100_000), "y".repeat(100_000)),
    )
    .unwrap();
    let schema = default_tool_registry()
        .get("read_file")
        .unwrap()
        .spec()
        .input_schema
        .clone();
    let result = spill_read(
        ToolName::ReadFile,
        json!({"path": file, "offset": 100001, "limit": 6, "unit": "bytes"}),
        cwd.path(),
        spill.path(),
    );
    assert_eq!(result.output.as_deref(), Some("needle"));
    assert_eq!(schema["properties"]["unit"]["enum"], json!(["bytes"]));
    assert_eq!(schema["required"], json!(["path"]));
}

#[test]
fn the_threshold_is_exclusive() {
    let session = crate::workspace_tempdir().unwrap();
    let spill = session.path().join("spill");
    let request = spill_request("threshold", ToolName::WebFetch, json!({}));
    let completed = |words| {
        let text = " hello".repeat(words);
        crate::spill::completed_text(&request, text, Some(&spill), |text| (text, false))
    };
    assert!(!completed(12_500).truncated);
    assert!(!spill.exists());
    assert!(completed(12_501).truncated);
    assert!(spill.join("threshold.txt").is_file());
}

#[test]
fn computer_description_keeps_named_apps_in_the_gui_and_stays_short() {
    let registry = default_tool_registry();
    let spec = registry.get("computer").expect("computer").spec();
    let description = spec.description.as_str();
    for phrase in [
        "when the user names an app, do the work in that app",
        "cannot reach apps from DeepAnvil's sandbox; use launch_app",
        "If actions on an app keep failing, stop and tell the user",
        "Windows the user already had open are theirs",
    ] {
        assert!(description.contains(phrase), "{phrase}");
    }
    // The previous description was 728 characters; the reliability work
    // allowed about 300 more and the user's-windows sentence about 200.
    assert!(
        description.chars().count() <= 1_210,
        "{}",
        description.chars().count()
    );
    let parameters = serde_json::to_value(&spec.input_schema).unwrap();
    let keys = parameters["properties"]["keys"]["description"]
        .as_str()
        .unwrap();
    assert!(keys.contains(r#"["shift", "right"]"#), "{keys}");
}

fn memory_tool_description(name: &str) -> String {
    let registry = tool_registry_with_memory(None, &[], false, Default::default(), true);
    let spec = registry.get(name).expect("memory tool").spec();
    spec.description.clone()
}

#[test]
fn memory_read_description_explains_keywords_separated_by_spaces() {
    let description = memory_tool_description("memory_read");
    for phrase in [
        "query is keywords separated by spaces",
        "entries whose name, description or body contains any of the keywords, ignoring case, those with more of them first",
        "Separate keywords with spaces in Chinese too: a run of characters without spaces is matched as one string.",
    ] {
        assert!(description.contains(phrase), "{phrase}");
    }
    // The description was 313 characters before query took several words.
    assert!(
        description.chars().count() <= 520,
        "{}",
        description.chars().count()
    );
}

#[test]
fn history_search_is_a_read_only_tool_offered_with_memory() {
    let registry = tool_registry_with_memory(None, &[], false, Default::default(), true);
    let spec = registry
        .get("history_search")
        .expect("history_search")
        .spec();
    assert_eq!(spec.name, ToolName::HistorySearch);
    assert!(spec.capabilities.is_read_only());
    assert_eq!(spec.capabilities.action_kind(), ActionKind::Read);
    assert_eq!(
        spec.input_schema,
        json!({"type":"object","properties":{
            "query":{"type":"string","minLength":1},
            "scope":{"type":"string","enum":["project","all"]},
            "session_id":{"type":"string","minLength":1}},
            "required":["query"],"additionalProperties":false})
    );
    let description = memory_tool_description("history_search");
    for phrase in [
        "Search your earlier conversations with the person",
        "query is keywords separated by spaces",
        "those with more of them first, then the newest",
        "Separate keywords with spaces in Chinese too: a run of characters without spaces is matched as one string.",
        r#"scope "project" (the default)"#,
        "pass its session_id",
        "Tool results and the current conversation are not searched.",
    ] {
        assert!(description.contains(phrase), "{phrase}");
    }
    assert!(
        description.chars().count() <= 820,
        "{}",
        description.chars().count()
    );
    let without_memory = tool_registry_with_memory(None, &[], false, Default::default(), false);
    assert!(without_memory.get("history_search").is_none());
    let external = ExternalTool::new(ExternalToolConfig {
        name: "history_search".to_string(),
        description: "a user tool".to_string(),
        action_kind: ActionKind::Read,
        command: "printf found".to_string(),
        schema: json!({}),
    });
    assert_eq!(
        external.spec.name,
        ToolName::External("history_search".into())
    );
}

#[test]
fn memory_write_description_asks_for_the_rule_in_the_description() {
    let description = memory_tool_description("memory_write");
    for phrase in [
        "description (one line, at most 120 characters)",
        "Later conversations see only the description unless they read the entry, so make it the fact or rule itself (what to do or not do), not its topic.",
        "After a change, say in one short sentence of your reply what you remembered and how it helps next time.",
    ] {
        assert!(description.contains(phrase), "{phrase}");
    }
    // The description was 1,546 characters before that sentence; keep it about as long.
    assert!(
        description.chars().count() <= 1_660,
        "{}",
        description.chars().count()
    );
}

#[test]
fn computer_type_schema_exposes_literal_input_rules_to_the_model() {
    let registry = default_tool_registry();
    let spec = registry.get("computer").expect("computer").spec();
    let parameters = serde_json::to_value(&spec.input_schema).unwrap();
    assert_eq!(
        parameters["properties"]["text"]["description"],
        "Insert text only at the target or current focus. An already-focused element target keeps its selection, so selected text is replaced; an element that was not focused receives text at the end of its content. Tab, newline and return are inserted only in multi-line text areas, otherwise use key. Other control characters, including macOS function-key characters, are refused."
    );
}

#[test]
fn computer_tool_has_the_direct_conservative_contract() {
    let registry = default_tool_registry();
    let resolved = registry.resolve("computer").expect("computer tool");
    let spec = resolved.tool.spec();
    assert_eq!(
        spec.capabilities,
        CapabilitySet::new(vec![ToolCapability::ComputerUse])
    );
    assert_eq!(spec.exposure, ToolExposure::Direct);
    assert_eq!(spec.renderer, RendererHint::State);
    assert!(
        !resolved
            .tool
            .is_concurrent_safe(&request(ToolName::Computer, "{}"))
    );
    assert_eq!(spec.interrupt_semantics, CONSERVATIVE_WAIT.interrupt);
    assert_eq!(spec.replay_semantics, CONSERVATIVE_WAIT.replay);
    assert_eq!(
        spec.input_schema["properties"]["action"]["enum"],
        json!([
            "list_apps",
            "launch_app",
            "observe",
            "click",
            "type",
            "key",
            "scroll"
        ])
    );
    let result = registry.execute(
        &request(ToolName::Computer, r#"{"action":"list_apps"}"#),
        &ToolContext::new(Path::new("/")),
    );
    assert_eq!(
        result.error.as_deref(),
        Some("computer is handled by the runtime")
    );
}

use super::*;
use deepanvil_core::tool_types::ToolStatus;
use deepanvil_mcp::transport::McpTransport;

#[test]
fn mcp_cancellation_mapping_requires_exact_error_and_observation() {
    let request = request(ToolName::Mcp("mcp__docs__search".to_string()), "{}");

    let cancelled = mcp_call_result_to_tool_result(
        &request,
        Err(MCP_TOOL_CALL_CANCELLED.to_string()),
        true,
    );
    assert_eq!(
        cancelled.status,
        deepanvil_core::tool_types::ToolStatus::Cancelled
    );
    assert_eq!(
        cancelled.kind,
        deepanvil_core::tool_types::ToolResultKind::Cancelled
    );

    for (error, cancellation_observed) in [
        (MCP_TOOL_CALL_CANCELLED, false),
        ("remote error: MCP tool call cancelled", true),
        ("MCP tool call cancelled after response", true),
    ] {
        let result = mcp_call_result_to_tool_result(
            &request,
            Err(error.to_string()),
            cancellation_observed,
        );
        assert_eq!(
            result.status,
            deepanvil_core::tool_types::ToolStatus::Failed,
            "error={error:?}, cancellation_observed={cancellation_observed}"
        );
    }
}

/// A tiny, valid 1x1 PNG (base64-encoded). Per `deepanvil_core::tool_images`'s
/// own note, each module that needs a sample image defines its own
/// constant rather than reuse one across crates.
const BASE64_1X1_PNG: &str = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII=";

#[test]
fn an_mcp_result_with_images_completes_with_them() {
    let request = request(ToolName::Mcp("mcp__screen__capture".to_string()), "{}");
    let image = deepanvil_core::tool_images::tool_image("image/png", BASE64_1X1_PNG.to_string())
        .expect("sample image");

    let success = mcp_call_result_to_tool_result(
        &request,
        Ok(McpCallOutput {
            output: "screenshot taken\n[1 image attached]".to_string(),
            images: vec![image.clone()],
            is_error: false,
        }),
        false,
    );
    assert_eq!(success.status, deepanvil_core::tool_types::ToolStatus::Completed);
    assert_eq!(success.images.len(), 1);

    let failed = mcp_call_result_to_tool_result(
        &request,
        Ok(McpCallOutput {
            output: "boom\n[1 image attached]".to_string(),
            images: vec![image],
            is_error: true,
        }),
        false,
    );
    assert_eq!(failed.status, deepanvil_core::tool_types::ToolStatus::Failed);
    assert_eq!(failed.images.len(), 1);
}

#[test]
fn a_read_only_mcp_tool_is_a_read_action() {
    let read_only = McpProxyTool::new(McpTool {
        server: "docs".to_string(),
        name: "search".to_string(),
        schema_name: "mcp__docs__search".to_string(),
        description: Some("search docs".to_string()),
        input_schema: json!({"type": "object", "properties": {}}),
        read_only: true,
    });
    assert_eq!(read_only.action_kind(), ActionKind::Read);

    let write = McpProxyTool::new(McpTool {
        server: "docs".to_string(),
        name: "search".to_string(),
        schema_name: "mcp__docs__search".to_string(),
        description: Some("search docs".to_string()),
        input_schema: json!({"type": "object", "properties": {}}),
        read_only: false,
    });
    assert_eq!(write.action_kind(), ActionKind::Write);
}

#[test]
fn registry_hands_deepseek_access_to_web_search() {
    // A Brave key wins the backend choice; this test covers the DeepSeek
    // route, so it has nothing to check when one is set.
    if std::env::var("BRAVE_SEARCH_API_KEY").is_ok_and(|key| !key.trim().is_empty()) {
        eprintln!("skipped: BRAVE_SEARCH_API_KEY is set, so web_search would use Brave");
        return;
    }
    let fixture = crate::test_http::serve(vec![(
        200,
        r#"{"results":[{"title":"T","url":"https://example.com/","summary":"S"}]}"#.into(),
    )]);
    let ctx = ToolContext::new(Path::new(".")).with_deepseek_web(Some(
        DeepSeekWebAccess::for_test(&fixture.origin, "sk-test"),
    ));
    let request = ToolRequest {
        id: "search-1".to_string(),
        name: ToolName::WebSearch,
        action: ActionKind::Read,
        target: None,
        raw_arguments: Some(r#"{"query":"rust"}"#.to_string()),
    };

    let result = default_tool_registry().execute(&request, &ctx);

    assert_eq!(result.status, ToolStatus::Completed, "{result:?}");
    assert_eq!(
        result.output.as_deref(),
        Some("1. T\nS\nhttps://example.com/")
    );
    assert_eq!(
        result.service_usage.deepseek_searches, 1,
        "the result says DeepSeek billed one search"
    );
    assert_eq!(fixture.requests().len(), 1);
}

#[test]
fn billed_tools_stay_outside_the_read_batch() {
    for (name, arguments) in [
        (ToolName::WebSearch, r#"{"query":"rust"}"#),
        (ToolName::WebFetch, r#"{"url":"https://example.com/"}"#),
        (ToolName::ReadDocument, r#"{"path":"report.pdf"}"#),
    ] {
        let request = ToolRequest {
            id: "billed".to_string(),
            name: name.clone(),
            action: ActionKind::Read,
            target: None,
            raw_arguments: Some(arguments.to_string()),
        };

        assert!(
            !crate::tool_is_available_readonly_concurrent(&request),
            "{}: the runtime charges tool fees only on the normal dispatch path; charge the read batch before batching this tool",
            name.as_str()
        );
    }
}

#[test]
fn registry_hands_deepseek_access_to_read_document() {
    let cwd = crate::workspace_tempdir().expect("workspace");
    std::fs::write(cwd.path().join("scan.png"), b"\x89PNG fixture").expect("image fixture");
    let fixture = crate::test_http::serve(vec![(
        200,
        r#"{"pages":[{"index":0,"text":"invoice 42","finish_reason":"stop"}]}"#.into(),
    )]);
    let ctx = ToolContext::new(cwd.path()).with_deepseek_web(Some(
        DeepSeekWebAccess::for_test(&fixture.origin, "sk-test"),
    ));
    let request = ToolRequest {
        id: "read-1".to_string(),
        name: ToolName::ReadDocument,
        action: ActionKind::Read,
        target: None,
        raw_arguments: Some(r#"{"path":"scan.png"}"#.to_string()),
    };

    let result = default_tool_registry().execute(&request, &ctx);

    assert_eq!(result.status, ToolStatus::Completed, "{result:?}");
    assert_eq!(
        result.output.as_deref(),
        Some(
            "[Text recognized by DeepSeek OCR from scan.png: 1 page(s)]\n\n--- Page 1 ---\ninvoice 42\n"
        )
    );
    assert_eq!(fixture.requests().len(), 1);
}

#[test]
fn read_document_is_a_network_tool_outside_the_read_batch() {
    // Network is what makes plan mode refuse it and suggest mode ask, as
    // for web_search's DeepSeek backend.
    let request = ToolRequest {
        id: "read-1".to_string(),
        name: ToolName::ReadDocument,
        action: ActionKind::Read,
        target: None,
        raw_arguments: Some(r#"{"path":"report.pdf"}"#.to_string()),
    };
    let registry = default_tool_registry();
    let tool = registry
        .resolve("read_document")
        .expect("read_document tool");

    assert_eq!(crate::canonical_action_kind(&request), ActionKind::Network);
    assert!(!crate::tool_is_available_readonly_concurrent(&request));
    assert_eq!(
        tool.spec.interrupt_semantics,
        InterruptSemantics::CooperativeCancel
    );
    let normalized =
        crate::schema::normalize_tool_request(&registry, &request).expect("normalized request");
    assert_eq!(normalized.action, ActionKind::Network);
    assert_eq!(normalized.target.as_deref(), Some("report.pdf"));
}

#[test]
fn web_search_schema_exposes_fresh_days() {
    let registry = default_tool_registry();
    let web_search = registry.resolve("web_search").expect("web search tool");
    let properties = &web_search.spec.input_schema["properties"];

    assert_eq!(properties["fresh_days"]["type"], "integer");
    assert!(properties.get("freshness").is_none());
}

#[test]
fn registry_control_semantics_are_conservative_by_resolved_identity() {
    let registry = default_tool_registry();

    let bash = registry.resolve("bash").expect("bash tool");
    assert_eq!(
        bash.spec.interrupt_semantics,
        InterruptSemantics::CooperativeCancel
    );
    assert_eq!(
        bash.spec.replay_semantics,
        ReplaySemantics::IndeterminateAfterStart
    );

    for name in [
        "read_file",
        "list_files",
        "glob",
        "grep",
        "git_status",
        "task_list",
        "workflow_read_messages",
        "workflow_list_tasks",
        "get_goal",
        "list_skills",
        "read_skill",
    ] {
        let resolved = registry.resolve(name).expect("local read tool");
        assert_eq!(
            resolved.spec.interrupt_semantics,
            InterruptSemantics::WaitForTerminal,
            "{name} interrupt policy"
        );
        assert_eq!(
            resolved.spec.replay_semantics,
            ReplaySemantics::SafeToRetry,
            "{name} replay policy"
        );
    }

    let web_search = registry.resolve("web_search").expect("web search tool");
    assert_eq!(
        web_search.spec.interrupt_semantics,
        InterruptSemantics::CooperativeCancel
    );
    assert_eq!(
        web_search.spec.replay_semantics,
        ReplaySemantics::IndeterminateAfterStart
    );

    for name in [
        "write_file",
        "subagent",
        "request_permissions",
        "ask_user_question",
        "list_mcp_resources",
        "read_mcp_resource",
    ] {
        let resolved = registry.resolve(name).expect("conservative tool");
        assert_eq!(
            resolved.spec.replay_semantics,
            ReplaySemantics::IndeterminateAfterStart,
            "{name} replay policy"
        );
    }

    let external = ExternalTool::new(ExternalToolConfig {
        name: "inspect_remote".to_string(),
        description: "external read-like tool".to_string(),
        action_kind: ActionKind::Read,
        command: "printf inspected".to_string(),
        schema: json!({}),
    });
    assert_eq!(
        external.spec.interrupt_semantics,
        InterruptSemantics::CooperativeCancel
    );
    assert_eq!(
        external.spec.replay_semantics,
        ReplaySemantics::IndeterminateAfterStart
    );

    let mcp = McpProxyTool::new(McpTool {
        server: "docs".to_string(),
        name: "search".to_string(),
        schema_name: "mcp__docs__search".to_string(),
        description: Some("search docs".to_string()),
        input_schema: json!({"type": "object", "properties": {}}),
        read_only: false,
    });
    assert_eq!(
        mcp.spec.interrupt_semantics,
        InterruptSemantics::CooperativeCancel
    );
    assert_eq!(
        mcp.spec.replay_semantics,
        ReplaySemantics::IndeterminateAfterStart
    );

    assert!(registry.iter().all(|tool| {
        tool.spec().interrupt_semantics != InterruptSemantics::DetachAndObserve
    }));
    assert!(registry.iter().all(|tool| {
        tool.spec().replay_semantics != ReplaySemantics::SafeToRetry
            || tool.spec().capabilities.is_read_only()
    }));

    let mut safe_to_retry = registry
        .iter()
        .filter(|tool| tool.spec().replay_semantics == ReplaySemantics::SafeToRetry)
        .map(|tool| tool.name())
        .collect::<Vec<_>>();
    safe_to_retry.sort_unstable();
    assert_eq!(
        safe_to_retry,
        [
            "get_goal",
            "git_status",
            "glob",
            "grep",
            "list_skills",
            "read_file",
            "read_skill",
            "task_list",
            "task_read_output",
            "task_wait",
            "workflow_list_tasks",
            "workflow_read_messages",
        ]
    );
}

fn request(name: ToolName, raw_arguments: &str) -> ToolRequest {
    ToolRequest {
        id: "call-1".to_string(),
        name,
        action: ActionKind::Read,
        target: None,
        raw_arguments: Some(raw_arguments.to_string()),
    }
}

#[test]
fn registry_rejects_arguments_that_do_not_match_tool_schema() {
    let registry = default_tool_registry();
    let result = registry.execute(
        &request(
            ToolName::UpdatePlan,
            r#"{"plan":[{"completed":"Inspect references"}]}"#,
        ),
        &ToolContext::new(Path::new(".")),
    );

    assert_eq!(result.status, deepanvil_core::tool_types::ToolStatus::Failed);
