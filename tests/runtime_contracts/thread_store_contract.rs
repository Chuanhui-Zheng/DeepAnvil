use deepanvil_core::approval_rules::{PermissionRule, PermissionRules};
use deepanvil_core::approval_types::{ActionKind, ApprovalMode, Decision};
use deepanvil_core::config::ActivePermissionProfile;
use deepanvil_core::conversation::{MISSING_TOOL_TERMINAL_ERROR, Message, RawToolCall};
use deepanvil_core::thread_identity::TurnId;
use deepanvil_core::tool_types::{
    ToolInvocationStarted, ToolName, ToolRequest, ToolResult, ToolResultKind, ToolStatus,
    ToolTerminalSource,
};
use deepanvil_runtime::history::{
    LiveThread, SessionStore, SortDirection, ThreadListFilters, ThreadMetadataPatch,
    ThreadRelationFilter, ThreadSortKey, ThreadStore, TurnItemsView,
};
use tempfile::tempdir;

static ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

struct ProcessDeepAnvilHomeGuard {
    _deepanvil_home: deepanvil_core::home::TestDeepAnvilHomeGuard,
    _lock: std::sync::MutexGuard<'static, ()>,
}

impl ProcessDeepAnvilHomeGuard {
    fn new() -> Self {
        let lock = ENV_LOCK.lock().expect("env lock");
        let deepanvil_home = deepanvil_core::home::TestDeepAnvilHomeGuard::clear();
        Self {
            _deepanvil_home: deepanvil_home,
            _lock: lock,
        }
    }
}

#[test]
fn session_store_thread_store_appends_live_thread_items() {
    with_deepanvil_home(|home| {
        let store = SessionStore::new();
        let mut thread = store
            .create_live_thread(
                home,
                "mock",
                Some("deepseek-flash".to_string()),
                "thread store prompt",
            )
            .expect("create live thread");

        assert!(!thread.thread_id().is_empty());

        enter_test_turn(&mut thread);
        thread
            .append_items(&[
                Message::User {
                    content: "thread store prompt".to_string(),
                    images: Vec::new(),
                    pinned: false,
                    origin: Default::default(),
                    typed: None,
                },
                Message::Assistant {
                    cut_short: None,
                    content: Some("thread store response".to_string()),
                    reasoning_content: None,
                    tool_calls: Vec::new(),
                    pinned: false,
                },
            ])
            .expect("append thread items");
        thread.complete("success").expect("complete thread");

        let transcript = store
            .load_session(thread.thread_id())
            .expect("thread id loads transcript");
        assert_eq!(transcript.meta.session_id, thread.thread_id());
        assert_eq!(transcript.meta.title, "thread store prompt");
        assert!(transcript.messages.iter().any(|message| {
            matches!(message, Message::User { content, .. } if content == "thread store prompt")
        }));
        assert!(transcript.messages.iter().any(|message| {
            matches!(message, Message::Assistant { content: Some(content), .. } if content == "thread store response")
        }));
    });
}

#[test]
fn session_store_persists_thread_permission_profile() {
    with_deepanvil_home(|home| {
        let store = SessionStore::new();
        let mut thread = store
            .create_live_thread_with_permissions(
                home,
                "mock",
                Some("deepseek-flash".to_string()),
                "permission profile prompt",
                Some(ActivePermissionProfile::new(
                    "locked-down",
                    Some(":workspace"),
                )),
                ApprovalMode::Plan,
                PermissionRules {
                    rules: vec![PermissionRule::new("bash", "cargo *", Decision::Allow)],
                },
                Vec::new(),
            )
            .expect("create live thread with permissions");
        let thread_id = thread.thread_id().to_string();
        thread.complete("success").expect("complete thread");

        let transcript = store.load_session(&thread_id).expect("load thread");
        assert_eq!(
            transcript.meta.active_permission_profile,
            Some(ActivePermissionProfile::new(
                "locked-down",
                Some(":workspace")
            ))
        );
        assert_eq!(transcript.meta.approval_mode, Some(ApprovalMode::Plan));
        assert_eq!(transcript.meta.permission_rules.rules.len(), 1);
        assert_eq!(transcript.meta.permission_rules.rules[0].tool, "bash");

        let listed = store
            .list_threads(
                None,
                1,
                ThreadListFilters::active(),
                ThreadSortKey::UpdatedAt,
                SortDirection::Desc,
                None,
            )
            .expect("list threads");
        assert_eq!(listed.data[0].approval_mode, Some(ApprovalMode::Plan));
        assert_eq!(
            listed.data[0].active_permission_profile,
            Some(ActivePermissionProfile::new(
                "locked-down",
                Some(":workspace")
            ))
        );
        assert_eq!(listed.data[0].permission_rule_count, 1);
    });
}

#[test]
fn session_store_thread_store_updates_metadata_by_thread_id() {
    with_deepanvil_home(|home| {
        let store = SessionStore::new();
        let mut thread = store
            .create_live_thread(home, "mock", None, "old title")
            .expect("create live thread");
        let thread_id = thread.thread_id().to_string();
        thread.complete("success").expect("complete thread");

        store
            .update_thread_metadata(
                &thread_id,
                ThreadMetadataPatch {
                    title: Some("new title".to_string()),
                    ..ThreadMetadataPatch::default()
                },
            )
            .expect("update metadata");

        let transcript = store.load_session(&thread_id).expect("load updated thread");
        assert_eq!(transcript.meta.title, "new title");
        let summary = store
            .list_sessions(1)
            .expect("list sessions")
            .into_iter()
            .find(|summary| summary.session_id == thread_id)
            .expect("thread summary");
        assert_eq!(summary.title, "new title");
    });
}

#[test]
fn bounded_session_page_does_not_materialize_all_transcripts() {
    with_deepanvil_home(|home| {
        let store = SessionStore::new();
        let sessions = home.join("sessions").join("bulk");
        std::fs::create_dir_all(&sessions).expect("create bulk session directory");
        for index in 0..2_000 {
            let meta = store.create_meta(
                home,
                "mock",
                None,
                &format!("metadata-only session {index}"),
            );
            let mut wire = serde_json::to_value(meta)
                .expect("serialize session metadata")
                .as_object()
                .cloned()
                .expect("session metadata is an object");
            wire.insert(
                "type".to_string(),
                serde_json::Value::String("session.meta".to_string()),
            );
            std::fs::write(
                sessions.join(format!("session-{index:04}.jsonl")),
                format!(
                    "{}\n{{this transcript body is intentionally invalid\n",
                    serde_json::Value::Object(wire)
                ),
            )
            .expect("write metadata-only session fixture");
        }

        let page = store
            .list_threads(
                None,
                25,
                ThreadListFilters::active(),
                ThreadSortKey::UpdatedAt,
                SortDirection::Desc,
                None,
            )
            .expect("bounded metadata-only session page");

        assert_eq!(page.data.len(), 25);
        assert!(page.next_cursor.is_some());
    });
}

#[test]
fn session_store_thread_store_updates_permission_metadata_by_thread_id() {
    with_deepanvil_home(|home| {
        let store = SessionStore::new();
        let mut thread = store
            .create_live_thread_with_permissions(
                home,
                "mock",
                None,
                "old permissions",
                None,
                ApprovalMode::Plan,
                PermissionRules {
                    rules: vec![PermissionRule::new("bash", "cargo *", Decision::Allow)],
                },
                Vec::new(),
            )
            .expect("create live thread");
        let thread_id = thread.thread_id().to_string();
        thread.complete("success").expect("complete thread");

        store
            .update_thread_metadata(
                &thread_id,
                ThreadMetadataPatch {
                    active_permission_profile: Some(ActivePermissionProfile::new(
                        "workspace-plus",
                        Some(":workspace"),
                    )),
                    approval_mode: Some(ApprovalMode::AutoEdit),
                    permission_rules: Some(PermissionRules {
                        rules: vec![PermissionRule::new(
                            "bash",
                            "cargo test *",
                            Decision::Prompt,
                        )],
                    }),
                    ..ThreadMetadataPatch::default()
                },
            )
            .expect("update permission metadata");

        let transcript = store.load_session(&thread_id).expect("load updated thread");
        assert_eq!(
            transcript.meta.active_permission_profile,
            Some(ActivePermissionProfile::new(
                "workspace-plus",
                Some(":workspace")
            ))
        );
        assert_eq!(transcript.meta.approval_mode, Some(ApprovalMode::AutoEdit));
        assert_eq!(
            transcript.meta.permission_rules.rules[0].pattern.as_deref(),
            Some("cargo test *")
        );
        assert_eq!(
            transcript.meta.permission_rules.rules[0].decision,
            Decision::Prompt
        );
        let summary = store
            .list_threads(
                None,
                1,
                ThreadListFilters::active(),
                ThreadSortKey::UpdatedAt,
                SortDirection::Desc,
                None,
            )
            .expect("list threads")
            .data
            .into_iter()
            .find(|summary| summary.thread_id == thread_id)
            .expect("thread summary");
        assert_eq!(summary.approval_mode, Some(ApprovalMode::AutoEdit));
        assert_eq!(
            summary.active_permission_profile,
            Some(ActivePermissionProfile::new(
                "workspace-plus",
                Some(":workspace")
            ))
        );
        assert_eq!(summary.permission_rule_count, 1);
    });
}

#[test]
fn session_store_paginates_thread_summaries_and_search_hits() {
    with_deepanvil_home(|home| {
        let store = SessionStore::new();
        let mut first = store
            .create_live_thread(home, "mock", None, "first paginated thread")
            .expect("create first thread");
        enter_test_turn(&mut first);
        first
            .append_items(&[Message::User {
                content: "shared search needle first".to_string(),
                images: Vec::new(),
                pinned: false,
                origin: Default::default(),
                typed: None,
            }])
            .expect("append first");
        let first_id = first.thread_id().to_string();
        first.complete("success").expect("complete first");
        std::thread::sleep(std::time::Duration::from_millis(5));

        let mut second = store
            .create_live_thread(home, "mock", None, "second paginated thread")
            .expect("create second thread");
        enter_test_turn(&mut second);
        second
            .append_items(&[Message::User {
                content: "shared search needle second".to_string(),
                images: Vec::new(),
                pinned: false,
                origin: Default::default(),
                typed: None,
            }])
            .expect("append second");
        let second_id = second.thread_id().to_string();
        second.complete("success").expect("complete second");

        let first_page = store
            .list_threads(
                None,
                1,
                ThreadListFilters::active(),
                ThreadSortKey::UpdatedAt,
                SortDirection::Desc,
                None,
            )
            .expect("first list page");
        assert_eq!(first_page.data.len(), 1);
        let first_list_id = first_page.data[0].thread_id.clone();
        assert!(first_list_id == first_id || first_list_id == second_id);
        assert_eq!(first_page.next_cursor.as_deref(), Some("1"));

        let second_page = store
            .list_threads(
                first_page.next_cursor.as_deref(),
                1,
                ThreadListFilters::active(),
                ThreadSortKey::UpdatedAt,
                SortDirection::Desc,
                None,
            )
            .expect("second list page");
        assert_eq!(second_page.data.len(), 1);
        let second_list_id = second_page.data[0].thread_id.clone();
        assert!(second_list_id == first_id || second_list_id == second_id);
        assert_ne!(first_list_id, second_list_id);
        assert_eq!(second_page.next_cursor, None);
        assert_eq!(second_page.backwards_cursor.as_deref(), Some("1"));

        let asc_page = store
            .list_threads(
                None,
                1,
                ThreadListFilters::active(),
                ThreadSortKey::CreatedAt,
                SortDirection::Asc,
                None,
            )
            .expect("ascending list page");
        assert_eq!(asc_page.data.len(), 1);
        assert_eq!(asc_page.data[0].thread_id, first_id);

        let created_desc_page = store
            .list_threads(
                None,
                1,
                ThreadListFilters::active(),
                ThreadSortKey::CreatedAt,
                SortDirection::Desc,
                None,
            )
            .expect("created desc list page");
        assert_eq!(created_desc_page.data[0].thread_id, second_id);

        let filtered_page = store
            .list_threads(
                None,
                10,
                ThreadListFilters::active(),
                ThreadSortKey::UpdatedAt,
                SortDirection::Desc,
                Some("second paginated"),
            )
            .expect("filtered list page");
        assert_eq!(filtered_page.data.len(), 1);
        assert_eq!(filtered_page.data[0].thread_id, second_id);
        assert_eq!(filtered_page.next_cursor, None);

        let search_page = store
            .search_threads(
                "shared search needle",
                None,
                1,
                false,
                ThreadSortKey::UpdatedAt,
                SortDirection::Desc,
            )
            .expect("first search page");
        assert_eq!(search_page.data.len(), 1);
        let first_search_id = search_page.data[0].thread.thread_id.clone();
        assert!(first_search_id == first_id || first_search_id == second_id);
        assert_eq!(search_page.next_cursor.as_deref(), Some("1"));

        let search_page_2 = store
            .search_threads(
                "shared search needle",
                search_page.next_cursor.as_deref(),
                1,
                false,
                ThreadSortKey::UpdatedAt,
                SortDirection::Desc,
            )
            .expect("second search page");
        assert_eq!(search_page_2.data.len(), 1);
        let second_search_id = search_page_2.data[0].thread.thread_id.clone();
        assert!(second_search_id == first_id || second_search_id == second_id);
        assert_ne!(first_search_id, second_search_id);
        assert_eq!(search_page_2.next_cursor, None);
    });
}

#[test]
fn session_store_filters_thread_list_by_metadata_archival_and_relation() {
    with_deepanvil_home(|home| {
        let store = SessionStore::new();
        let alpha_cwd = home.join("alpha");
        let beta_cwd = home.join("beta");
        std::fs::create_dir_all(&alpha_cwd).expect("alpha cwd");
        std::fs::create_dir_all(&beta_cwd).expect("beta cwd");

        let mut parent = store
            .create_live_thread(
                &alpha_cwd,
                "deepseek",
                Some("deepseek-flash".to_string()),
                "parent relation thread",
            )
            .expect("create parent");
        let parent_id = parent.thread_id().to_string();
        parent.complete("success").expect("complete parent");

        let direct_child_meta = store.create_fork_meta(
            &alpha_cwd,
            "deepseek",
            Some("deepseek-reasoner".to_string()),
            "direct child relation thread",
            parent_id.clone(),
        );
        let direct_child_id = direct_child_meta.session_id.clone();
        let mut direct_child = store
            .start_writer_from_meta(direct_child_meta)
            .expect("direct child writer");
        direct_child
            .complete("success")
            .expect("complete direct child");

        let grandchild_meta = store.create_fork_meta(
            &beta_cwd,
            "openai",
            Some("gpt-5".to_string()),
            "grandchild relation thread",
            direct_child_id.clone(),
        );
        let grandchild_id = grandchild_meta.session_id.clone();
        let mut grandchild = store
            .start_writer_from_meta(grandchild_meta)
            .expect("grandchild writer");
        grandchild.complete("success").expect("complete grandchild");

        let archived_meta = store.create_meta(
            &beta_cwd,
            "deepseek",
            Some("deepseek-flash".to_string()),
            "archived beta thread",
        );
        let archived_id = archived_meta.session_id.clone();
        let mut archived = store
            .start_writer_from_meta(archived_meta)
            .expect("archived writer");
        archived.complete("success").expect("complete archived");
        store
            .archive_session(&archived_id)
            .expect("archive beta thread");

        let alpha_only = store
            .list_threads(
                None,
                10,
                ThreadListFilters {
                    cwd_filters: vec![alpha_cwd.display().to_string()],
                    ..ThreadListFilters::active()
                },
                ThreadSortKey::CreatedAt,
                SortDirection::Asc,
                None,
            )
            .expect("alpha cwd list");
        assert_eq!(
            alpha_only
                .data
                .iter()
                .map(|thread| thread.thread_id.as_str())
                .collect::<Vec<_>>(),
            vec![parent_id.as_str(), direct_child_id.as_str()]
        );

        let deepseek_flash = store
            .list_threads(
                None,
                10,
                ThreadListFilters {
                    model_providers: Some(vec!["deepseek".to_string()]),
                    model_names: Some(vec!["deepseek-flash".to_string()]),
                    ..ThreadListFilters::active()
                },
                ThreadSortKey::CreatedAt,
                SortDirection::Asc,
                None,
            )
            .expect("deepseek flash list");
        assert_eq!(deepseek_flash.data.len(), 1);
        assert_eq!(deepseek_flash.data[0].thread_id, parent_id);

        let archived_only = store
            .list_threads(
                None,
                10,
                ThreadListFilters::archived(),
                ThreadSortKey::CreatedAt,
                SortDirection::Asc,
                None,
            )
            .expect("archived list");
        assert_eq!(archived_only.data.len(), 1);
        assert_eq!(archived_only.data[0].thread_id, archived_id);
        assert!(archived_only.data[0].archived);

        let direct_children = store
            .list_threads(
                None,
                10,
                ThreadListFilters {
                    relation: Some(ThreadRelationFilter::DirectChildrenOf(parent_id.clone())),
                    ..ThreadListFilters::active()
                },
                ThreadSortKey::CreatedAt,
                SortDirection::Asc,
                None,
            )
            .expect("direct children list");
        assert_eq!(direct_children.data.len(), 1);
        assert_eq!(direct_children.data[0].thread_id, direct_child_id);

        let descendants = store
            .list_threads(
                None,
                10,
                ThreadListFilters {
                    relation: Some(ThreadRelationFilter::DescendantsOf(parent_id)),
                    ..ThreadListFilters::active()
                },
                ThreadSortKey::CreatedAt,
                SortDirection::Asc,
                None,
            )
            .expect("descendants list");
        assert_eq!(
            descendants
                .data
                .iter()
                .map(|thread| thread.thread_id.as_str())
                .collect::<Vec<_>>(),
            vec![direct_child_id.as_str(), grandchild_id.as_str()]
        );
    });
}

#[test]
fn session_store_projects_thread_turns_and_items() {
    with_deepanvil_home(|home| {
        let store = SessionStore::new();
        let mut thread = store
            .create_live_thread(home, "mock", None, "projected thread")
            .expect("create live thread");
        let thread_id = thread.thread_id().to_string();
        let turn_id = enter_test_turn(&mut thread);
        thread
            .append_items(&[
                Message::User {
                    content: "turn projection user".to_string(),
                    images: Vec::new(),
                    pinned: false,
                    origin: Default::default(),
                    typed: None,
                },
                Message::Assistant {
                    cut_short: None,
                    content: Some("turn projection assistant".to_string()),
                    reasoning_content: None,
                    tool_calls: Vec::new(),
                    pinned: false,
                },
            ])
            .expect("append projection items");
        thread.complete("success").expect("complete thread");

        let turns = store
            .list_thread_turns(
                &thread_id,
                None,
                10,
                SortDirection::Asc,
                TurnItemsView::Full,
            )
            .expect("list thread turns");
        assert_eq!(turns.data.len(), 1);
        assert_eq!(turns.data[0].items_view, TurnItemsView::Full);
        assert_eq!(turns.data[0].turn_id, turn_id.as_str());
        assert_eq!(turns.data[0].index, 0);
        assert_eq!(turns.data[0].role, "user");
        assert_eq!(turns.data[0].items.len(), 2);
        assert_eq!(turns.data[0].items[0]["content"], "turn projection user");
        assert_eq!(
            turns.data[0].items[1]["content"],
            "turn projection assistant"
        );

        let items = store
            .list_thread_items(&thread_id, None, None, 10, SortDirection::Asc)
            .expect("list thread items");
        assert_eq!(items.data.len(), 2);
        assert!(items.data[0].item_id.starts_with("item_"));
        assert_eq!(items.data[0].turn_id, turn_id.as_str());
        assert_eq!(items.data[0].item["content"], "turn projection user");
        assert!(items.data[1].item_id.starts_with("item_"));
        assert_ne!(items.data[0].item_id, items.data[1].item_id);
        assert_eq!(items.data[1].turn_id, turn_id.as_str());
        assert_eq!(items.data[1].item["content"], "turn projection assistant");

        let filtered = store
            .list_thread_items(
                &thread_id,
                Some(turn_id.as_str()),
                None,
                10,
                SortDirection::Asc,
            )
            .expect("list filtered thread items");
        assert_eq!(filtered.data.len(), 2);
        assert_eq!(filtered.data[1].turn_id, turn_id.as_str());
        assert_eq!(filtered.data[0].item_id, items.data[0].item_id);
        assert_eq!(filtered.data[1].item_id, items.data[1].item_id);
        assert_eq!(
            filtered.data[1].item["content"],
            "turn projection assistant"
        );
    });
}

#[test]
fn session_store_projects_mcp_tool_calls_as_thread_items() {
    with_deepanvil_home(|home| {
        let store = SessionStore::new();
        let mut thread = store
            .create_live_thread(home, "mock", None, "mcp projected thread")
            .expect("create live thread");
        let thread_id = thread.thread_id().to_string();
        enter_test_turn(&mut thread);
        thread
            .append_items(&[
                Message::User {
                    content: "call mcp search".to_string(),
                images: Vec::new(),
                    pinned: false,
                    origin: Default::default(),
                    typed: None,
                },
                Message::Assistant {
                    cut_short: None,
                    content: None,
                    reasoning_content: None,
                    tool_calls: vec![RawToolCall {
                        id: "mcp-call-1".to_string(),
                        function_name: "mcp__local__search".to_string(),
                        arguments: r#"{"query":"deepanvil"}"#.to_string(),
                    }],
                    pinned: false,
                },
                Message::Tool {
                    tool_call_id: "mcp-call-1".to_string(),
                    content: r#"{"content":[{"type":"text","text":"found"}],"structuredContent":{"count":1},"_meta":{"source":"test"}}"#.to_string(),
                    images: Vec::new(),
                    terminal: None,
                    pinned: false,
                },
            ])
            .expect("append mcp projection items");
        thread.complete("success").expect("complete thread");

        let items = store
            .list_thread_items(&thread_id, None, None, 10, SortDirection::Asc)
            .expect("list thread items");
        let mcp_item = items
            .data
            .iter()
            .find(|item| item.item["id"] == "mcp-call-1")
            .expect("projected mcp item");
        assert_eq!(mcp_item.item["type"], "mcpToolCall");
        assert_eq!(mcp_item.item["server"], "local");
        assert_eq!(mcp_item.item["tool"], "search");
        assert_eq!(mcp_item.item["status"], "completed");
        assert_eq!(mcp_item.item["arguments"]["query"], "deepanvil");
        assert_eq!(mcp_item.item["result"]["content"][0]["text"], "found");
        assert_eq!(mcp_item.item["result"]["structuredContent"]["count"], 1);
        assert_eq!(mcp_item.item["result"]["_meta"]["source"], "test");
        assert!(mcp_item.item["error"].is_null());
    });
}

#[test]
fn session_store_preserves_failed_mcp_tool_metadata_in_thread_items() {
    with_deepanvil_home(|home| {
        let store = SessionStore::new();
        let mut thread = store
            .create_live_thread(home, "mock", None, "failed mcp projected thread")
            .expect("create live thread");
        let thread_id = thread.thread_id().to_string();
        enter_test_turn(&mut thread);
        thread
            .append_items(&[
                Message::User {
                    content: "search failed".to_string(),
                    images: Vec::new(),
                    pinned: false,
                    origin: Default::default(),
                    typed: None,
                },
                Message::Assistant {
                    cut_short: None,
                    content: None,
                    reasoning_content: None,
                    tool_calls: vec![RawToolCall {
                        id: "mcp-call-1".to_string(),
                        function_name: "mcp__local__search".to_string(),
                        arguments: r#"{"query":"deepanvil"}"#.to_string(),
                    }],
                    pinned: false,
                },
                Message::Tool {
                    tool_call_id: "mcp-call-1".to_string(),
                    content:
                        r#"{"status":"failed","error":"MCP request timed out","exit_code":124}"#
                            .to_string(),
                    images: Vec::new(),
                    terminal: None,
                    pinned: false,
                },
            ])
            .expect("append failed mcp projection items");
        thread.complete("failed").expect("complete thread");

        let items = store
            .list_thread_items(&thread_id, None, None, 10, SortDirection::Asc)
            .expect("list thread items");
        let mcp_item = items
            .data
            .iter()
            .find(|item| item.item["id"] == "mcp-call-1")
            .expect("projected mcp item");
        assert_eq!(mcp_item.item["type"], "mcpToolCall");
        assert_eq!(mcp_item.item["status"], "failed");
        assert!(mcp_item.item["result"].is_null());
        assert_eq!(mcp_item.item["error"]["message"], "MCP request timed out");
        assert_eq!(mcp_item.item["error"]["exitCode"], 124);
    });
}

#[test]
fn session_store_projects_error_prefixed_mcp_tool_content_as_failed_item() {
    with_deepanvil_home(|home| {
        let store = SessionStore::new();
        let mut thread = store
            .create_live_thread(home, "mock", None, "error prefixed mcp thread")
            .expect("create live thread");
        let thread_id = thread.thread_id().to_string();
        enter_test_turn(&mut thread);
        thread
            .append_items(&[
                Message::User {
                    content: "slow mcp".to_string(),
                    images: Vec::new(),
                    pinned: false,
                    origin: Default::default(),
                    typed: None,
                },
                Message::Assistant {
                    cut_short: None,
                    content: None,
                    reasoning_content: None,
                    tool_calls: vec![RawToolCall {
                        id: "mcp-call-error".to_string(),
                        function_name: "mcp__slow__wait".to_string(),
                        arguments: "{}".to_string(),
                    }],
                    pinned: false,
                },
                Message::Tool {
                    tool_call_id: "mcp-call-error".to_string(),
                    content: "ERROR: MCP request 'tools/call' timed out after 100ms".to_string(),
                    images: Vec::new(),
                    terminal: None,
                    pinned: false,
                },
            ])
            .expect("append error-prefixed mcp projection items");
        thread.complete("failed").expect("complete thread");

        let items = store
            .list_thread_items(&thread_id, None, None, 10, SortDirection::Asc)
            .expect("list thread items");
        let mcp_item = items
            .data
            .iter()
            .find(|item| item.item["id"] == "mcp-call-error")
            .expect("projected mcp item");
        assert_eq!(mcp_item.item["type"], "mcpToolCall");
        assert_eq!(mcp_item.item["status"], "failed");
        assert!(mcp_item.item["result"].is_null());
        assert_eq!(
            mcp_item.item["error"]["message"],
            "MCP request 'tools/call' timed out after 100ms"
        );
    });
}

#[test]
fn session_store_projects_external_tool_calls_as_dynamic_thread_items() {
    with_deepanvil_home(|home| {
        let store = SessionStore::new();
        let mut thread = store
            .create_live_thread(home, "mock", None, "external projected thread")
            .expect("create live thread");
        let thread_id = thread.thread_id().to_string();
        enter_test_turn(&mut thread);
        thread
            .append_items(&[
                Message::User {
                    content: "deploy staging".to_string(),
                    images: Vec::new(),
                    pinned: false,
                    origin: Default::default(),
                    typed: None,
                },
                Message::Assistant {
                    cut_short: None,
                    content: None,
                    reasoning_content: None,
                    tool_calls: vec![RawToolCall {
                        id: "external-call-1".to_string(),
                        function_name: "deploy".to_string(),
                        arguments: r#"{"env":"staging"}"#.to_string(),
                    }],
                    pinned: false,
                },
                Message::Tool {
                    tool_call_id: "external-call-1".to_string(),
                    content: "deployed staging".to_string(),
                    images: Vec::new(),
                    terminal: None,
                    pinned: false,
                },
            ])
            .expect("append external projection items");
        thread.complete("success").expect("complete thread");

        let items = store
            .list_thread_items(&thread_id, None, None, 10, SortDirection::Asc)
            .expect("list thread items");
        let external_item = items
            .data
            .iter()
            .find(|item| item.item["id"] == "external-call-1")
            .expect("projected external item");
        assert_eq!(external_item.item["type"], "dynamicToolCall");
        assert!(external_item.item["namespace"].is_null());
        assert_eq!(external_item.item["tool"], "deploy");
        assert_eq!(external_item.item["status"], "completed");
        assert_eq!(external_item.item["arguments"]["env"], "staging");
        assert_eq!(external_item.item["success"], true);
        assert_eq!(external_item.item["contentItems"][0]["type"], "text");
        assert_eq!(
            external_item.item["contentItems"][0]["text"],
            "deployed staging"
        );
        assert!(external_item.item["error"].is_null());
    });
}

#[test]
fn session_store_preserves_failed_external_tool_metadata_in_dynamic_thread_items() {
    with_deepanvil_home(|home| {
        let store = SessionStore::new();
        let mut thread = store
            .create_live_thread(home, "mock", None, "failed external projected thread")
            .expect("create live thread");
        let thread_id = thread.thread_id().to_string();
