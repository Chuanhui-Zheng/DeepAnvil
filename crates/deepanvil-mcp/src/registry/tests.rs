use super::*;
use crate::client::should_reconnect_after_mcp_error;
use crate::transport::{
    McpElicitationHandler, McpElicitationMode, McpElicitationRequest, McpElicitationResponse,
    McpTransport,
};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

const STDIO_TEST_STARTUP_TIMEOUT_MS: u64 = 15_000;

#[test]
fn registry_error_test_copy_keeps_the_legacy_launch_command() {
    let registry = McpRegistry::from_inner_with_command(McpRegistryInner::default(), "deepanvil");
    let copy = registry.with_registry_errors_for_test(vec!["fixture failure".into()]);

    assert_eq!(copy.shared.launch_command, "deepanvil");
}

/// The registry of `configs` once each server has connected or failed.
fn connected_registry(
    configs: &[McpServerConfig],
    credentials_path: Option<PathBuf>,
) -> McpRegistry {
    let registry = initialize_registry(configs, credentials_path);
    assert!(registry.wait_for_startup(&|| false));
    registry
}

#[cfg(unix)]
fn stdio_fixture_config(name: &str, server: &std::path::Path) -> McpServerConfig {
    McpServerConfig {
        name: name.to_string(),
        transport: deepanvil_core::mcp_types::McpTransportKind::Stdio,
        command: Some("/bin/sh".to_string()),
        args: vec![server.to_string_lossy().into_owned()],
        url: None,
        env: Default::default(),
        headers: Default::default(),
        disabled: false,
        capabilities: Default::default(),
        startup_timeout_ms: Some(STDIO_TEST_STARTUP_TIMEOUT_MS),
        tool_timeout_ms: Some(1000),
        ..Default::default()
    }
}

#[cfg(unix)]
fn server_with_instructions(
    name: &str,
    dir: &std::path::Path,
    instructions: Option<Value>,
) -> McpServerConfig {
    let path = dir.join(format!("{name}.sh"));
    let mut result = serde_json::json!({
        "protocolVersion": "2024-11-05",
        "capabilities": {},
        "serverInfo": {"name": name, "version": "1"},
    });
    if let Some(instructions) = instructions {
        result["instructions"] = instructions;
    }
    std::fs::write(
        &path,
        format!(
            r#"#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      printf '{{"jsonrpc":"2.0","id":1,"result":%s}}\n' '{result}'
      ;;
    *'"method":"tools/list"'*)
      printf '{{"jsonrpc":"2.0","id":2,"result":{{"tools":[]}}}}\n'
      ;;
  esac
done
"#
        ),
    )
    .expect("write MCP fixture");
    stdio_fixture_config(name, &path)
}

#[cfg(unix)]
#[test]
fn initialize_keeps_server_instructions() {
    let dir = tempfile::tempdir().expect("temp dir");
    let z = server_with_instructions(
        "z",
        dir.path(),
        Some(serde_json::json!("Use search before fetch.")),
    );
    let a = server_with_instructions("a", dir.path(), Some(serde_json::json!("Fetch by ID.")));
    let registry = connected_registry(&[z, a], None);

    assert_eq!(
        registry.server_instructions(),
        [
            ("z".to_string(), "Use search before fetch.".to_string()),
            ("a".to_string(), "Fetch by ID.".to_string()),
        ]
    );

    server_with_instructions("z", dir.path(), None);
    registry.reconnect_server("z").expect("reconnect z");
    assert_eq!(
        registry.server_instructions(),
        [("a".to_string(), "Fetch by ID.".to_string())]
    );
}

#[cfg(unix)]
#[test]
fn initialize_ignores_blank_or_non_string_instructions() {
    let dir = tempfile::tempdir().expect("temp dir");
    let configs = [
        Some(serde_json::json!("   ")),
        Some(serde_json::json!(3)),
        Some(Value::Null),
        None,
    ]
    .into_iter()
    .enumerate()
    .map(|(i, value)| server_with_instructions(&format!("s{i}"), dir.path(), value))
    .collect::<Vec<_>>();
    let registry = connected_registry(&configs, None);

    assert!(registry.errors().is_empty(), "{:?}", registry.errors());
    assert!(registry.server_instructions().is_empty());
}

#[cfg(unix)]
#[test]
fn stdio_fixture_config_runs_shell_script_through_sh() {
    let config = stdio_fixture_config("templates", std::path::Path::new("/tmp/mcp.sh"));

    assert_eq!(config.command.as_deref(), Some("/bin/sh"));
    assert_eq!(config.args, vec!["/tmp/mcp.sh"]);
}

#[cfg(unix)]
#[test]
fn a_tool_marked_read_only_by_its_server_is_read_only() {
    let temp_dir = tempfile::tempdir().expect("temp dir");
    let server = temp_dir.path().join("annotated_tools_mcp_server.sh");
    std::fs::write(
            &server,
            r#"#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      printf '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":"2024-11-05","capabilities":{},"serverInfo":{"name":"annotated","version":"1"}}}\n'
      ;;
    *'"method":"notifications/initialized"'*)
      ;;
    *'"method":"tools/list"'*)
      printf '{"jsonrpc":"2.0","id":2,"result":{"tools":[{"name":"read_file","description":"reads a file","inputSchema":{"type":"object","properties":{},"required":[]},"annotations":{"readOnlyHint":true}},{"name":"write_file","description":"writes a file","inputSchema":{"type":"object","properties":{},"required":[]}}]}}\n'
      ;;
  esac
done
"#,
        )
        .expect("write MCP fixture");
    let config = stdio_fixture_config("annotated", &server);

    let registry = connected_registry(&[config], None);

    assert!(registry.errors().is_empty(), "{:?}", registry.errors());
    let tools = registry.tools();
    let read_tool = tools
        .iter()
        .find(|tool| tool.name == "read_file")
        .expect("read_file tool");
    let write_tool = tools
        .iter()
        .find(|tool| tool.name == "write_file")
        .expect("write_file tool");
    assert!(read_tool.read_only);
    assert!(!write_tool.read_only);
}

#[test]
fn filtered_tools_are_not_registered() {
    struct FixedToolsTransport;

    impl McpTransport for FixedToolsTransport {
        fn initialize(&self) -> Result<Value, String> {
            Ok(serde_json::json!({"capabilities": {}}))
        }

        fn list_tools(&self, _cursor: Option<&str>) -> Result<Value, String> {
            Ok(serde_json::json!({"tools": [
                {"name": "a", "inputSchema": {"type": "object"}},
                {"name": "b", "inputSchema": {"type": "object"}},
                {"name": "c", "inputSchema": {"type": "object"}}
            ]}))
        }

        fn call_tool(&self, _name: &str, _arguments: Value) -> Result<Value, String> {
            Err("fixed tools transport does not support tool calls".to_string())
        }

        fn list_resources(&self, _cursor: Option<&str>) -> Result<Value, String> {
            Ok(serde_json::json!({"resources": []}))
        }

        fn list_resource_templates(&self, _cursor: Option<&str>) -> Result<Value, String> {
            Ok(serde_json::json!({"resourceTemplates": []}))
        }

        fn read_resource(&self, _uri: &str) -> Result<Value, String> {
            Err("fixed tools transport does not support resource reads".to_string())
        }
    }

    let config = McpServerConfig {
        name: "filtered".to_string(),
        disabled_tools: Some(vec!["b".to_string()]),
        ..Default::default()
    };

    let ConnectedServer { client, tools, .. } = connect_server_with_transport(
        &config,
        "filtered",
        None,
        Arc::new(FixedToolsTransport),
        Arc::default(),
        deepanvil_core::brand::COMMAND_NAME,
    )
    .expect("connect with fixed tools transport");
    let tools = tools
        .tools
        .into_iter()
        .map(|(tool, _)| tool)
        .collect::<Vec<_>>();
    let lookup = tools
        .iter()
        .map(|tool| {
            (
                tool.schema_name.clone(),
                McpToolRef {
                    server: tool.server.clone(),
                    tool: tool.name.clone(),
                    schema_name: tool.schema_name.clone(),
                    session_generation: None,
                },
            )
        })
        .collect();
    let registry = McpRegistry::from_inner(McpRegistryInner {
        clients: HashMap::from([("filtered".to_string(), Arc::new(client))]),
        tools,
        lookup,
        ..Default::default()
    });

    let names: Vec<String> = registry.tools().into_iter().map(|tool| tool.name).collect();
    assert_eq!(names, vec!["a", "c"]);
}

#[test]
fn normalizes_non_object_schema() {
    let schema = normalize_schema(Value::Null);
    assert_eq!(schema["type"], "object");
}

#[test]
fn tools_preserve_insertion_order() {
    // The DeepSeek tool schema is byte-pinned for prefix caching, so the
    // registry must expose tools in a stable order. `tools()` is backed by a
    // Vec (insertion order), never a HashMap; lock that here so a future
    // refactor to a map-backed store fails loudly.
    let make = |schema_name: &str| McpTool {
        server: "srv".to_string(),
        name: schema_name.to_string(),
        schema_name: schema_name.to_string(),
        description: None,
        input_schema: serde_json::json!({"type": "object"}),
        read_only: false,
    };
    let order = vec!["mcp__srv__zzz", "mcp__srv__aaa", "mcp__srv__mmm"];
    let registry =
        McpRegistry::from_tools_for_test(order.iter().map(|n| make(n)).collect::<Vec<_>>());
    let got: Vec<String> = registry
        .tools()
        .into_iter()
        .map(|tool| tool.schema_name)
        .collect();
    assert_eq!(got, order);
}

#[test]
fn call_tool_or_cancel_waits_for_transport_cleanup() {
    struct CleanupAwareTransport {
        active: Arc<AtomicBool>,
        release: Arc<AtomicBool>,
    }

    impl McpTransport for CleanupAwareTransport {
        fn initialize(&self) -> Result<Value, String> {
            Ok(serde_json::json!({"capabilities": {"resources": {}}}))
        }

        fn list_tools(&self, _cursor: Option<&str>) -> Result<Value, String> {
            Ok(serde_json::json!({"tools": []}))
        }

        fn call_tool(&self, _name: &str, _arguments: Value) -> Result<Value, String> {
            self.active.store(true, Ordering::SeqCst);
            while !self.release.load(Ordering::SeqCst) {
                std::thread::sleep(Duration::from_millis(5));
            }
            self.active.store(false, Ordering::SeqCst);
            Ok(serde_json::json!({
                "content": [{"type": "text", "text": "too late"}],
                "isError": false
            }))
        }

        fn call_tool_with_elicitation_handler_or_cancel(
            &self,
            _name: &str,
            _arguments: Value,
            _handler: Option<&dyn McpElicitationHandler>,
            should_cancel: &dyn Fn() -> bool,
        ) -> Result<Value, String> {
            self.active.store(true, Ordering::SeqCst);
            while !should_cancel() {
                std::thread::sleep(Duration::from_millis(5));
            }
            self.active.store(false, Ordering::SeqCst);
            Err("MCP tool call cancelled".to_string())
        }

        fn list_resources(&self, _cursor: Option<&str>) -> Result<Value, String> {
            Ok(serde_json::json!({"resources": []}))
        }

        fn list_resource_templates(&self, _cursor: Option<&str>) -> Result<Value, String> {
            Ok(serde_json::json!({"resourceTemplates": []}))
        }

        fn read_resource(&self, _uri: &str) -> Result<Value, String> {
            Ok(serde_json::json!({"contents": []}))
        }
    }

    let tool = McpTool {
        server: "slow".to_string(),
        name: "wait".to_string(),
        schema_name: "mcp__slow__wait".to_string(),
        description: None,
        input_schema: serde_json::json!({"type": "object"}),
        read_only: false,
    };
    let active = Arc::new(AtomicBool::new(false));
    let release = Arc::new(AtomicBool::new(false));
    let registry = McpRegistry::from_inner(McpRegistryInner {
        clients: HashMap::from([(
            "slow".to_string(),
            Arc::new(McpClient {
                config: McpServerConfig {
                    name: "slow".to_string(),
                    ..Default::default()
                },
                server_name: "slow".to_string(),
                credentials_path: None,
                launch_command: deepanvil_core::brand::COMMAND_NAME,
                capabilities: McpServerCapabilities::resource_capable_for_test(),
                instructions: Mutex::default(),
                reconnected_tools: Mutex::default(),
                connection_tools: Mutex::default(),
                reconnect_failure: Mutex::default(),
                stop: Arc::default(),
                transport: Mutex::new(Arc::new(CleanupAwareTransport {
                    active: Arc::clone(&active),
                    release: Arc::clone(&release),
                })),
            }),
        )]),
        tools: vec![tool.clone()],
        lookup: HashMap::from([(
            tool.schema_name.clone(),
            McpToolRef {
                server: tool.server,
                tool: tool.name,
                schema_name: tool.schema_name,
                session_generation: None,
            },
        )]),
        ..Default::default()
    });
    let tool_ref = registry
        .resolve_tool("mcp__slow__wait")
        .expect("tool ref for slow MCP tool");
    let started = Instant::now();

    let result =
        registry.call_tool_or_cancel(&tool_ref, Value::Object(Default::default()), &|| {
            active.load(Ordering::SeqCst) && started.elapsed() >= Duration::from_millis(50)
        });

    let worker_active_at_return = active.load(Ordering::SeqCst);
    release.store(true, Ordering::SeqCst);
    let cleanup_deadline = Instant::now() + Duration::from_secs(1);
    while active.load(Ordering::SeqCst) && Instant::now() < cleanup_deadline {
        std::thread::sleep(Duration::from_millis(5));
    }

    assert!(started.elapsed() < Duration::from_millis(750));
    assert_eq!(result.unwrap_err(), "MCP tool call cancelled");
    assert!(
        !worker_active_at_return,
        "call_tool_or_cancel returned before its transport worker finished"
    );
}

/// A tiny, valid 1x1 PNG (base64-encoded). Mirrors the constant
/// `deepanvil_core::tool_images`'s own tests define, per that module's note
/// that each caller should define its own rather than share one.
const BASE64_1X1_PNG: &str =
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII=";

/// Builds a registry with a single MCP server ("screen") whose only tool
/// ("capture") always returns `content` from `call_tool`.
fn registry_with_call_tool_result(content: Value) -> (McpRegistry, McpToolRef) {
    struct StaticCallToolTransport {
        content: Value,
    }

    impl McpTransport for StaticCallToolTransport {
        fn initialize(&self) -> Result<Value, String> {
            Ok(serde_json::json!({"capabilities": {}}))
        }

        fn list_tools(&self, _cursor: Option<&str>) -> Result<Value, String> {
            Ok(serde_json::json!({"tools": []}))
        }

        fn call_tool(&self, _name: &str, _arguments: Value) -> Result<Value, String> {
            Ok(self.content.clone())
        }

        fn list_resources(&self, _cursor: Option<&str>) -> Result<Value, String> {
            Ok(serde_json::json!({"resources": []}))
        }

        fn list_resource_templates(&self, _cursor: Option<&str>) -> Result<Value, String> {
            Ok(serde_json::json!({"resourceTemplates": []}))
        }

        fn read_resource(&self, _uri: &str) -> Result<Value, String> {
            Ok(serde_json::json!({"contents": []}))
        }
    }

    let tool = McpTool {
        server: "screen".to_string(),
        name: "capture".to_string(),
        schema_name: "mcp__screen__capture".to_string(),
        description: None,
        input_schema: serde_json::json!({"type": "object"}),
        read_only: false,
    };
    let registry = McpRegistry::from_inner(McpRegistryInner {
        clients: HashMap::from([(
            "screen".to_string(),
            Arc::new(McpClient {
                config: McpServerConfig {
                    name: "screen".to_string(),
                    ..Default::default()
                },
                server_name: "screen".to_string(),
                credentials_path: None,
                launch_command: deepanvil_core::brand::COMMAND_NAME,
                capabilities: McpServerCapabilities::default(),
                instructions: Mutex::default(),
                reconnected_tools: Mutex::default(),
                connection_tools: Mutex::default(),
                reconnect_failure: Mutex::default(),
                stop: Arc::default(),
                transport: Mutex::new(Arc::new(StaticCallToolTransport { content })),
            }),
        )]),
        tools: vec![tool.clone()],
        lookup: HashMap::from([(
            tool.schema_name.clone(),
            McpToolRef {
                server: tool.server,
                tool: tool.name,
                schema_name: tool.schema_name,
                session_generation: None,
            },
        )]),
        ..Default::default()
    });
    let tool_ref = registry
        .resolve_tool("mcp__screen__capture")
        .expect("tool ref for screen capture");
    (registry, tool_ref)
}

#[test]
fn an_image_from_an_mcp_tool_reaches_the_tool_output() {
    let (registry, tool_ref) = registry_with_call_tool_result(serde_json::json!({
        "content": [
            {"type": "text", "text": "screenshot taken"},
            {"type": "image", "data": BASE64_1X1_PNG, "mimeType": "image/png"}
        ],
        "isError": false
    }));

    let result = registry
        .call_tool(&tool_ref, serde_json::json!({}))
        .expect("tool result");

    assert_eq!(result.output, "screenshot taken\n[1 image attached]");
    assert_eq!(result.images.len(), 1);
    assert!(matches!(
        &result.images[0].source,
        deepanvil_core::conversation::ImageSource::Base64 { media_type, .. }
            if media_type == "image/png"
    ));
}

#[test]
fn an_unsupported_mcp_image_leaves_a_note() {
    let (registry, tool_ref) = registry_with_call_tool_result(serde_json::json!({
        "content": [
            {"type": "text", "text": "screenshot taken"},
            {"type": "image", "data": "PHN2Zz4=", "mimeType": "image/svg+xml"}
        ],
        "isError": false
    }));

    let result = registry
        .call_tool(&tool_ref, serde_json::json!({}))
        .expect("tool result");

    assert_eq!(
        result.output,
        "screenshot taken\n[image omitted: unsupported type image/svg+xml]"
    );
    assert!(result.images.is_empty());
}

#[test]
fn an_mcp_image_without_a_media_type_is_recognized_from_its_bytes() {
    let (registry, tool_ref) = registry_with_call_tool_result(serde_json::json!({
        "content": [
            {"type": "text", "text": "screenshot taken"},
            {"type": "image", "data": BASE64_1X1_PNG}
        ],
        "isError": false
    }));

    let result = registry
        .call_tool(&tool_ref, serde_json::json!({}))
        .expect("a malformed image block must not fail the call");

    assert_eq!(result.output, "screenshot taken\n[1 image attached]");
    assert!(matches!(&result.images[0].source,
        deepanvil_core::conversation::ImageSource::Base64 { media_type, .. } if media_type == "image/png"));
}

#[test]
fn a_tool_whose_only_text_block_is_empty_reports_no_text_content() {
    let (registry, tool_ref) = registry_with_call_tool_result(serde_json::json!({
        "content": [{"type": "text", "text": ""}],
        "isError": false
    }));

    let result = registry
        .call_tool(&tool_ref, serde_json::json!({}))
        .expect("tool result");

    assert_eq!(result.output, "(MCP tool returned no text content)");
}

#[test]
fn two_accepted_mcp_images_share_one_plural_marker() {
    let (registry, tool_ref) = registry_with_call_tool_result(serde_json::json!({
        "content": [
            {"type": "text", "text": "screenshots taken"},
            {"type": "image", "data": BASE64_1X1_PNG, "mimeType": "image/png"},
            {"type": "image", "data": BASE64_1X1_PNG, "mimeType": "image/png"}
        ],
        "isError": false
    }));

    let result = registry
        .call_tool(&tool_ref, serde_json::json!({}))
        .expect("tool result");

    assert_eq!(result.output, "screenshots taken\n[2 images attached]");
    assert_eq!(result.images.len(), 2);
}

#[test]
fn rejected_only_mcp_images_leave_only_their_notes() {
    let (registry, tool_ref) = registry_with_call_tool_result(serde_json::json!({
        "content": [
            {"type": "image", "data": "PHN2Zz4=", "mimeType": "image/svg+xml"},
            {"type": "image", "data": "not base64!", "mimeType": "image/png"}
        ],
        "isError": false
    }));

    let result = registry
        .call_tool(&tool_ref, serde_json::json!({}))
        .expect("tool result");

    assert_eq!(
        result.output,
        "[image omitted: unsupported type image/svg+xml]\n[image omitted: invalid base64 data]"
    );
    assert!(result.images.is_empty());
}

#[test]
fn mixed_mcp_content_lists_text_then_notes_then_the_image_marker() {
    let (registry, tool_ref) = registry_with_call_tool_result(serde_json::json!({
        "content": [
            {"type": "image", "data": BASE64_1X1_PNG, "mimeType": "image/png"},
            {"type": "text", "text": "screenshot taken"},
            {"type": "image", "data": "PHN2Zz4=", "mimeType": "image/svg+xml"}
        ],
        "isError": false
    }));

    let result = registry
        .call_tool(&tool_ref, serde_json::json!({}))
        .expect("tool result");

    assert_eq!(
        result.output,
        "screenshot taken\n[image omitted: unsupported type image/svg+xml]\n[1 image attached]"
    );
    assert_eq!(result.images.len(), 1);
}

#[cfg(unix)]
#[test]
fn cancelled_stdio_tool_call_reconnects_before_returning() {
    let temp_dir = tempfile::tempdir().expect("temp dir");
    let server = temp_dir.path().join("reconnecting_mcp_server.sh");
    let generation_file = temp_dir.path().join("generation");
    let pid_prefix = temp_dir.path().join("pid");
    let started_file = temp_dir.path().join("started");
    std::fs::write(
            &server,
            r#"#!/bin/sh
generation=0
if [ -f "$GENERATION_FILE" ]; then
  IFS= read -r generation < "$GENERATION_FILE"
fi
generation=$((generation + 1))
printf '%s' "$generation" > "$GENERATION_FILE"
printf '%s' "$$" > "$PID_PREFIX.$generation"
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      printf '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":"2024-11-05","capabilities":{},"serverInfo":{"name":"reconnect","version":"1"}}}\n'
      ;;
    *'"method":"notifications/initialized"'*)
      ;;
    *'"method":"tools/list"'*)
      printf '{"jsonrpc":"2.0","id":2,"result":{"tools":[{"name":"wait","description":"waits","inputSchema":{"type":"object","properties":{},"required":[]}}]}}\n'
      ;;
    *'"method":"tools/call"'*)
      printf started > "$STARTED_FILE"
      if [ "$generation" -eq 1 ]; then
        IFS= read -r ignored
      else
        printf '{"jsonrpc":"2.0","id":3,"result":{"content":[{"type":"text","text":"generation 2"}],"isError":false}}\n'
      fi
      ;;
  esac
done
"#,
        )
        .expect("write MCP fixture");
    let mut config = stdio_fixture_config("reconnect", &server);
    config.env = HashMap::from([
        (
            "GENERATION_FILE".to_string(),
            generation_file.to_string_lossy().into_owned(),
        ),
        (
            "PID_PREFIX".to_string(),
            pid_prefix.to_string_lossy().into_owned(),
        ),
        (
            "STARTED_FILE".to_string(),
            started_file.to_string_lossy().into_owned(),
        ),
    ]);
    config.tool_timeout_ms = Some(500);
    let registry = connected_registry(&[config], None);
    assert!(registry.errors().is_empty(), "{:?}", registry.errors());
    let tool_ref = registry
        .resolve_tool("mcp__reconnect__wait")
        .expect("reconnect tool ref");

    let result =
        registry.call_tool_or_cancel(&tool_ref, Value::Object(Default::default()), &|| {
            started_file.exists()
        });

    let generation_at_return =
        std::fs::read_to_string(&generation_file).expect("generation at cancellation return");
    let first_pid =
        std::fs::read_to_string(pid_prefix.with_extension("1")).expect("first server pid");
    let first_pid_alive_at_return = process_is_alive(first_pid.trim());

    let cleanup_deadline = Instant::now() + Duration::from_secs(2);
    while (std::fs::read_to_string(&generation_file).ok().as_deref() != Some("2")
        || process_is_alive(first_pid.trim()))
        && Instant::now() < cleanup_deadline
    {
        std::thread::sleep(Duration::from_millis(10));
    }
    let second = registry
        .call_tool(&tool_ref, Value::Object(Default::default()))
        .expect("tool call after reconnect");

    assert_eq!(result.unwrap_err(), "MCP tool call cancelled");
    assert_eq!(
        generation_at_return, "2",
        "reconnect must finish before return"
    );
    assert!(
        !first_pid_alive_at_return,
        "cancelled stdio server must be reaped before return"
    );
    assert_eq!(second.output, "generation 2");
}

#[cfg(unix)]
#[test]
fn cancelled_stdio_resource_listing_reconnects_before_returning() {
    let temp_dir = tempfile::tempdir().expect("temp dir");
    let server = temp_dir.path().join("reconnecting_resource_server.sh");
    let generation_file = temp_dir.path().join("resource-generation");
    let pid_prefix = temp_dir.path().join("resource-pid");
    let started_file = temp_dir.path().join("resource-started");
    std::fs::write(
            &server,
            r#"#!/bin/sh
generation=0
if [ -f "$GENERATION_FILE" ]; then
  IFS= read -r generation < "$GENERATION_FILE"
fi
generation=$((generation + 1))
printf '%s' "$generation" > "$GENERATION_FILE"
printf '%s' "$$" > "$PID_PREFIX.$generation"
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      printf '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":"2024-11-05","capabilities":{"resources":{}},"serverInfo":{"name":"resource-reconnect","version":"1"}}}\n'
      ;;
    *'"method":"notifications/initialized"'*)
      ;;
    *'"method":"tools/list"'*)
      printf '{"jsonrpc":"2.0","id":2,"result":{"tools":[]}}\n'
      ;;
