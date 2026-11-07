use super::*;
use crossterm::event::KeyCode;
use deepanvil_core::approval_types::ApprovalMode;
use deepanvil_core::model::ModelSelection;

#[test]
fn a_project_launched_inside_an_deepanvil_worktree_uses_the_main_folder() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("project");
    let project = root.join("packages/app");
    std::fs::create_dir_all(&project).unwrap();
    for directory in [".deepanvil", ".deepanvil"] {
        let worktree = root
            .join(directory)
            .join("worktrees/wt-1207-aaaa/packages/app");
        std::fs::create_dir_all(&worktree).unwrap();
        assert_eq!(
            launch_paths(&worktree),
            (
                worktree.canonicalize().unwrap(),
                project.canonicalize().unwrap()
            )
        );
    }
    let canonical = project.canonicalize().unwrap();
    assert_eq!(launch_paths(&project), (canonical.clone(), canonical));
}

#[test]
fn exit_resume_hint_matches_claude_code_style() {
    assert_eq!(
        exit_resume_hint("deepanvil", Some("a11864d0-9e08-487a-b148-da0012879b66")),
        Some(
            "Resume this session with:\n\
                 deepanvil --resume a11864d0-9e08-487a-b148-da0012879b66\n"
                .to_string()
        )
    );
}

#[test]
fn exit_resume_hint_is_absent_without_a_persisted_session() {
    assert_eq!(exit_resume_hint("deepanvil", None), None);
}

#[test]
fn exit_resume_hint_uses_the_launched_legacy_name() {
    assert_eq!(
        exit_resume_hint("deepanvil", Some("session")),
        Some("Resume this session with:\ndeepanvil --resume session\n".to_string())
    );
}

#[test]
fn exit_session_id_resolves_a_picker_selection_without_a_live_thread() {
    with_deepanvil_home(|home| {
        let meta = history::create_meta(home, "mock", None, "resume after picker");
        let expected = meta.session_id.clone();
        history::SessionWriter::start_from_meta(meta).expect("saved session");

        assert_eq!(
            exit_session_id(None, &HistoryMode::Resume("latest".to_string())),
            Some(expected)
        );
    });
}

#[test]
fn exit_session_id_prefers_the_current_picker_selection() {
    with_deepanvil_home(|home| {
        let meta = history::create_meta(home, "mock", None, "selected session");
        let expected = meta.session_id.clone();
        history::SessionWriter::start_from_meta(meta).expect("saved session");

        assert_eq!(
            exit_session_id(
                Some("11111111-1111-1111-1111-111111111111".to_string()),
                &HistoryMode::Resume("latest".to_string())
            ),
            Some(expected)
        );
    });
}
use ratatui_textarea::TextArea;

use crate::approval_actions::resolve_approval_option;
use crate::commands;
use crate::composer_textarea::{
    insert_composer_paste, insert_pasted_text, make_textarea_with_text, textarea_text,
};
use crate::idle_submit_actions::handle_idle_submit;
use crate::key_event_actions::handle_transcript_search_key;
use crate::protocol::PendingTuiInput;
use crate::protocol::TaskTranscriptRequest;
use crate::protocol::{TuiInteractionKey, TuiInteractionKind, TuiInteractionResponse};
use crate::selection::{SelectionGranularity, SelectionPos, TranscriptSelection};
use crate::slash_command_actions::handle_slash_command;
use crate::types::{ApprovalOption, SlashMenu, SlashMenuItem};
use crate::workflow_notifications::drain_pending_workflow_notifications;
use crate::workflow_notifications::{
    is_workflow_notification_turn_boundary, queue_workflow_terminal_notification,
    remove_pending_workflow_notification_by_id, submit_pending_workflow_notification,
};
use deepanvil_core::config::{
    ModelRuntimeConfig, OutputFormat, ProviderKind, ThemeName, ToolConfig, VimInsertEscapeSequence,
    WorkflowConfig,
};
use tempfile::tempdir;

fn vim_insert_input(character: char) -> ratatui_textarea::Input {
    ratatui_textarea::Input {
        key: ratatui_textarea::Key::Char(character),
        ctrl: false,
        alt: false,
        shift: false,
    }
}

#[test]
fn receive_input_batch_waits_drains_and_caps() {
    let (sender, receiver) = mpsc::bounded(128);
    for character in 'a'..='z' {
        sender
            .send(Event::Key(KeyEvent::new(
                KeyCode::Char(character),
                KeyModifiers::NONE,
            )))
            .expect("receiver alive");
    }

    let first = receive_input_batch(&receiver, Duration::from_millis(10), 5)
        .expect("queued input should be received");
    assert_eq!(first.len(), 5);
    assert_eq!(receiver.len(), 21);

    let remaining = receive_input_batch(&receiver, Duration::from_millis(10), 64)
        .expect("remaining queued input should be received");
    assert_eq!(remaining.len(), 21);
    assert!(receiver.is_empty());

    sender
        .send(Event::Key(KeyEvent::new(
            KeyCode::Char('!'),
            KeyModifiers::NONE,
        )))
        .expect("receiver alive");
    assert_eq!(
        receive_input_batch(&receiver, Duration::from_millis(10), 0),
        Ok(Vec::new())
    );
    assert_eq!(receiver.len(), 1);
}

#[test]
fn pending_insert_escape_preflight_precedes_shortcuts_only_after_sequence_started() {
    let theme = Theme::named(ThemeName::Dark);
    let sequence = VimInsertEscapeSequence::parse("jj").unwrap();
    let started = Instant::now();
    let mut vim = VimState::with_insert_escape(true, Some(sequence));
    vim.mode = crate::vim::VimMode::Insert;
    let mut textarea = TextArea::default();
    let mut state = test_state().0;
    let config = test_config(HistoryMode::Disabled);

    let first = Event::Key(KeyEvent::new(KeyCode::Char('j'), KeyModifiers::NONE));
    assert_eq!(
        resolve_pending_insert_escape_before_routing(
            &first,
            started,
            &mut vim,
            &mut textarea,
            &mut state,
            &config,
            &theme,
        ),
        PendingInsertEscapeRouting::Continue,
    );
    vim.handle_at(vim_insert_input('j'), &mut textarea, &theme, started);

    let second = Event::Key(KeyEvent::new(KeyCode::Char('j'), KeyModifiers::NONE));
    assert_eq!(
        resolve_pending_insert_escape_before_routing(
            &second,
            started + Duration::from_millis(1),
            &mut vim,
            &mut textarea,
            &mut state,
            &config,
            &theme,
        ),
        PendingInsertEscapeRouting::Consumed,
    );
    assert_eq!(vim.mode, crate::vim::VimMode::Normal);
    assert!(textarea.is_empty());
}

#[test]
fn pending_insert_escape_consumption_syncs_the_vim_mode_label() {
    // Regression: the two-character escape (e.g. "jj") exits Insert mode
    // from inside `resolve_pending_insert_escape_before_routing`'s
    // `Consumed` arm, which the live router returns from immediately —
    // never reaching `apply_composer_key_input`'s own sync call. The status
    // bar must not keep showing INSERT after the sequence completes.
    let theme = Theme::named(ThemeName::Dark);
    let sequence = VimInsertEscapeSequence::parse("jj").unwrap();
    let started = Instant::now();
    let mut vim = VimState::with_insert_escape(true, Some(sequence));
    vim.mode = crate::vim::VimMode::Insert;
    let mut textarea = TextArea::default();
    let mut state = test_state().0;
    state.vim_mode_label = Some("INSERT");
    let config = test_config(HistoryMode::Disabled);

    let first = Event::Key(KeyEvent::new(KeyCode::Char('j'), KeyModifiers::NONE));
    resolve_pending_insert_escape_before_routing(
        &first,
        started,
        &mut vim,
        &mut textarea,
        &mut state,
        &config,
        &theme,
    );
    vim.handle_at(vim_insert_input('j'), &mut textarea, &theme, started);

    let second = Event::Key(KeyEvent::new(KeyCode::Char('j'), KeyModifiers::NONE));
    assert_eq!(
        resolve_pending_insert_escape_before_routing(
            &second,
            started + Duration::from_millis(1),
            &mut vim,
            &mut textarea,
            &mut state,
            &config,
            &theme,
        ),
        PendingInsertEscapeRouting::Consumed,
    );
    assert_eq!(vim.mode, crate::vim::VimMode::Normal);
    assert_eq!(state.vim_mode_label, Some("NORMAL"));
}

#[test]
fn pending_insert_escape_flushes_before_submit_and_paste_ownership() {
    let theme = Theme::named(ThemeName::Dark);
    let started = Instant::now();
    let sequence = VimInsertEscapeSequence::parse("jj").unwrap();

    let (action_tx, action_rx) = mpsc::unbounded();
    let mut state = AppState::new(
        action_tx.clone(),
        "test".to_string(),
        "mock".to_string(),
        "/tmp".to_string(),
    );
    let mut config = test_config(HistoryMode::Disabled);
    let shared = Arc::new(Mutex::new(config.clone()));
    let mut vim = VimState::with_insert_escape(true, Some(sequence.clone()));
    vim.mode = crate::vim::VimMode::Insert;
    let mut textarea = TextArea::default();
    vim.handle_at(vim_insert_input('j'), &mut textarea, &theme, started);

    let enter = Event::Key(KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE));
    assert_eq!(
        resolve_pending_insert_escape_before_routing(
            &enter,
            started + Duration::from_millis(1),
            &mut vim,
            &mut textarea,
            &mut state,
            &config,
            &theme,
        ),
        PendingInsertEscapeRouting::Continue,
    );
    assert!(handle_idle_submit(
        &mut textarea,
        &mut vim,
        &theme,
        &mut state,
        &mut config,
        &shared,
        &action_tx,
        None,
    ));
    assert!(matches!(
        action_rx.try_recv(),
        Ok(UserAction::SubmitWithMentions { prompt, .. }) if prompt == "j"
    ));

    let mut paste_state = test_state().0;
    let paste_config = test_config(HistoryMode::Disabled);
    let mut paste_vim = VimState::with_insert_escape(true, Some(sequence));
    paste_vim.mode = crate::vim::VimMode::Insert;
    let mut paste_area = TextArea::default();
    paste_vim.handle_at(vim_insert_input('j'), &mut paste_area, &theme, started);
    assert!(flush_pending_insert_escape_before_non_key(
        &mut paste_vim,
        &mut paste_area,
        &mut paste_state,
        &paste_config,
    ));
    assert!(handle_paste_event(
        &Event::Paste("jj".to_string()),
        &mut paste_state,
        &paste_config,
        &action_tx,
        &mut paste_area,
    ));
    assert_eq!(textarea_text(&paste_area), "jjj");
}

#[test]
fn running_escape_exits_vim_insert_before_interrupting() {
    let (action_tx, action_rx) = mpsc::unbounded();
    let mut state = AppState::new(
        action_tx.clone(),
        "test".to_string(),
        "mock".to_string(),
        "/tmp".to_string(),
    );
    state.enter_running();
    let mut config = test_config(HistoryMode::Disabled);
    config.vim_mode = true;
    config.vim_insert_escape = Some(VimInsertEscapeSequence::parse("jj").unwrap());
    let shared = Arc::new(Mutex::new(config.clone()));
    let preloaded = Arc::new(Mutex::new(None));
    let theme = Theme::named(ThemeName::Dark);
    let started = Instant::now();
    let mut vim = VimState::with_insert_escape(true, config.vim_insert_escape.clone());
    vim.mode = crate::vim::VimMode::Insert;
    let mut textarea = TextArea::default();
    vim.handle_at(vim_insert_input('j'), &mut textarea, &theme, started);
    let key = KeyEvent::new(KeyCode::Esc, KeyModifiers::NONE);
    let event = Event::Key(key);

    assert_eq!(
        resolve_pending_insert_escape_before_routing(
            &event,
            started + Duration::from_millis(1),
            &mut vim,
            &mut textarea,
            &mut state,
            &config,
            &theme,
        ),
        PendingInsertEscapeRouting::Continue,
    );
    handle_status_key(
        &event,
        &key,
        &mut state,
        &mut config,
        &shared,
        &action_tx,
        &preloaded,
        &mut textarea,
        &mut vim,
        &theme,
        None,
        || Ok(()),
    )
    .unwrap();

    assert_eq!(textarea_text(&textarea), "j");
    assert_eq!(state.status, AppStatus::Running);
    assert_eq!(vim.mode, crate::vim::VimMode::Normal);
    assert!(action_rx.try_recv().is_err());
}

#[test]
fn expired_insert_escape_flush_refreshes_input_state_once() {
    let theme = Theme::named(ThemeName::Dark);
    let config = test_config(HistoryMode::Disabled);
    let started = Instant::now();
    let mut vim =
        VimState::with_insert_escape(true, Some(VimInsertEscapeSequence::parse("jj").unwrap()));
    vim.mode = crate::vim::VimMode::Insert;
    let mut textarea = TextArea::default();
    let mut state = test_state().0;
    vim.handle_at(vim_insert_input('j'), &mut textarea, &theme, started);

    assert!(flush_expired_insert_escape(
        started + Duration::from_millis(501),
        &mut vim,
        &mut textarea,
        &mut state,
        &config,
    ));
    assert_eq!(textarea_text(&textarea), "j");
    assert!(!vim.has_pending_insert_escape_for_test());
}

/// A held key written because its time ran out is what the person typed, and
/// the MCP prompt it stands in is still untyped: a word cut after it and
/// yanked back comes back untyped.
#[test]
fn an_expired_insert_escape_is_typed_beside_an_mcp_prompt() {
    use deepanvil_runtime::mentions::MentionBindings;

    let theme = Theme::named(ThemeName::Dark);
    let config = test_config(HistoryMode::Disabled);
    let started = Instant::now();
    let mut vim =
        VimState::with_insert_escape(true, Some(VimInsertEscapeSequence::parse("jj").unwrap()));
    vim.mode = crate::vim::VimMode::Insert;
    let mut textarea = TextArea::default();
    let server = "Run $deploy:prod";
    textarea.insert_str(server);
    textarea.move_cursor(ratatui_textarea::CursorMove::Head);
    let mut state = test_state().0;
    state.mention_bindings = MentionBindings::untyped(server);
    vim.handle_at(vim_insert_input('j'), &mut textarea, &theme, started);

    assert!(flush_expired_insert_escape(
        started + Duration::from_millis(501),
        &mut vim,
        &mut textarea,
        &mut state,
        &config,
    ));
    assert_eq!(textarea_text(&textarea), format!("j{server}"));
    assert_eq!(state.mention_bindings.text(), format!("j{server}"));
    assert_eq!(
        state.mention_bindings.untyped_ranges().collect::<Vec<_>>(),
        std::iter::once(1..1 + server.len()).collect::<Vec<_>>()
    );
}

#[test]
fn receive_input_batch_reports_timeout_and_disconnect() {
    let (sender, receiver) = mpsc::bounded(1);
    assert_eq!(
        receive_input_batch(&receiver, Duration::from_millis(1), 64),
        Err(mpsc::RecvTimeoutError::Timeout)
    );
    drop(sender);
    assert_eq!(
        receive_input_batch(&receiver, Duration::from_millis(1), 64),
        Err(mpsc::RecvTimeoutError::Disconnected)
    );
}

#[test]
fn receive_input_or_control_prioritizes_suspend_over_queued_keys() {
    let (event_tx, event_rx) = mpsc::bounded(1);
    event_tx
        .send(Event::Key(KeyEvent::new(
            KeyCode::Enter,
            KeyModifiers::NONE,
        )))
        .expect("event receiver alive");
    let (control_tx, control_rx) = mpsc::bounded(1);
    let (acknowledge, acknowledged) = tokio::sync::oneshot::channel();
    control_tx
        .send(InputControl::Suspend { acknowledge })
        .expect("control receiver alive");

    let wake = receive_input_or_control(&event_rx, &control_rx, Duration::from_millis(10), 64)
        .expect("suspend control should win");
    let InputWake::Suspend { acknowledge } = wake else {
        panic!("expected suspend control");
    };
    acknowledge
        .send(())
        .expect("acknowledgement receiver alive");
    assert_eq!(
        acknowledged.blocking_recv(),
        Ok(()),
        "input owner receives the frame-loop acknowledgement"
    );
    assert_eq!(event_rx.len(), 1, "queued key waits until resume");
}

#[test]
fn receive_input_or_control_prioritizes_focus_beyond_the_ordinary_input_cap() {
    for focus in [Event::FocusLost, Event::FocusGained] {
        let (event_tx, event_rx) = mpsc::bounded(128);
        for _ in 0..65 {
            event_tx
                .send(Event::Key(KeyEvent::new(
                    KeyCode::Char('x'),
                    KeyModifiers::NONE,
                )))
                .expect("event receiver alive");
        }
        let (focus_tx, focus_rx) = mpsc::bounded(8);
        focus_tx.send(focus.clone()).expect("focus receiver alive");
        let (_control_tx, control_rx) = mpsc::bounded(1);

        let wake = receive_prioritized_input_or_control(
            &event_rx,
            &focus_rx,
            &control_rx,
            Duration::from_millis(10),
            64,
        )
        .expect("queued input should be received");
        let InputWake::Events(events) = wake else {
            panic!("expected input events");
        };

        let started = Instant::now();
        let mut scheduler = FrameScheduler::new(
            started,
            Duration::from_millis(16),
            Duration::from_millis(80),
        );
        scheduler.did_draw(started);
        let mut handled_focus = false;
        let mut handled_keys = 0;
        run_event_loop_iteration(
            &mut scheduler,
            events,
            std::iter::empty::<()>(),
            usize::MAX,
            0,
            || started,
            |event| {
                if let IterationEvent::Input(event) = event {
                    match event {
                        Event::FocusLost | Event::FocusGained => handled_focus = true,
                        Event::Key(_) => handled_keys += 1,
                        _ => {}
                    }
                }
                Ok::<Option<i32>, ()>(None)
            },
        )
        .expect("prioritized iteration");

        assert!(
            handled_focus,
            "focus changes must bypass the ordinary input cap"
        );
        assert_eq!(handled_keys, 64);
        assert_eq!(event_rx.len(), 1, "ordinary overflow remains queued");

        let next = receive_prioritized_input_or_control(
            &event_rx,
            &focus_rx,
            &control_rx,
            Duration::ZERO,
            64,
        )
        .expect("queued overflow should be returned without waiting");
        let InputWake::Events(next) = next else {
            panic!("expected queued overflow");
        };
        assert!(matches!(next.as_slice(), [Event::Key(_)]));
        assert!(event_rx.is_empty());
    }
}

#[test]
fn prioritized_focus_preserves_bounded_ordinary_input_backpressure() {
    let (event_tx, event_rx) = mpsc::bounded(128);
    let (focus_tx, focus_rx) = mpsc::bounded(8);
    let (_control_tx, control_rx) = mpsc::bounded(1);

    for _ in 0..3 {
        while event_tx.len() < 128 {
            event_tx
                .send(Event::Key(KeyEvent::new(
                    KeyCode::Char('x'),
                    KeyModifiers::NONE,
                )))
                .expect("event receiver alive");
        }
        focus_tx
            .send(Event::FocusLost)
            .expect("focus receiver alive");
        let wake = receive_prioritized_input_or_control(
            &event_rx,
            &focus_rx,
            &control_rx,
            Duration::ZERO,
            64,
        )
        .expect("queued input should be received");
        assert!(matches!(wake, InputWake::Events(_)));
    }

    assert_eq!(event_rx.len(), 64);
    assert!(focus_rx.is_empty());
}

#[test]
fn clear_terminal_runs_move_all_purge_then_frame_clear() {
    let mut calls = Vec::new();

    clear_terminal_scrollback_with(
        &mut calls,
        |calls| {
            calls.push("MoveTo");
            Ok(())
        },
        |calls| {
            calls.push("All");
            Ok(())
        },
        |calls| {
            calls.push("Purge");
            Ok(())
        },
        |calls| {
            calls.push("FrameClear");
            Ok(())
        },
    )
    .expect("clear sequence should succeed");

    assert_eq!(calls, ["MoveTo", "All", "Purge", "FrameClear"]);
}

#[test]
fn clear_terminal_preserves_each_stage_error_and_short_circuits() {
    let stages = ["MoveTo", "All", "Purge", "FrameClear"];
    let kinds = [
        io::ErrorKind::NotFound,
        io::ErrorKind::PermissionDenied,
        io::ErrorKind::BrokenPipe,
        io::ErrorKind::TimedOut,
    ];
    let messages = ["move failed", "all failed", "purge failed", "frame failed"];

    for failing_stage in 0..stages.len() {
        let mut calls = Vec::new();
        let result = clear_terminal_scrollback_with(
            &mut calls,
            |calls| {
                calls.push("MoveTo");
                if failing_stage == 0 {
                    Err(io::Error::new(kinds[0], messages[0]))
                } else {
                    Ok(())
                }
            },
            |calls| {
                calls.push("All");
                if failing_stage == 1 {
                    Err(io::Error::new(kinds[1], messages[1]))
                } else {
                    Ok(())
                }
            },
            |calls| {
                calls.push("Purge");
                if failing_stage == 2 {
                    Err(io::Error::new(kinds[2], messages[2]))
                } else {
                    Ok(())
                }
            },
            |calls| {
                calls.push("FrameClear");
                if failing_stage == 3 {
                    Err(io::Error::new(kinds[3], messages[3]))
                } else {
                    Ok(())
                }
            },
        );

        let error = result.expect_err("selected clear stage should fail");
        assert_eq!(error.kind(), kinds[failing_stage]);
        assert_eq!(error.to_string(), messages[failing_stage]);
        assert_eq!(calls, stages[..=failing_stage]);
    }
}

fn test_config(history_mode: HistoryMode) -> RunConfig {
    RunConfig {
        app_version: "0.0.0-test".to_string(),
        prompt: String::new(),
        cwd: None,
        output_format: OutputFormat::Text,
        approval_mode: ApprovalMode::Suggest,
        startup_approval_mode: None,
        execution_profile: deepanvil_core::capability::ExecutionProfile::Workspace,
        provider: ProviderKind::Mock,
        verifier: None,
        model: ModelSelection::from_unchecked(Some("auto".to_string())),
        model_runtime: ModelRuntimeConfig::default(),
        reasoning_effort: deepanvil_core::config::ReasoningEffort::Max,
        api_key: Some("sk-test".to_string()),
        base_url: None,
        mcp_servers: Vec::new(),
        mcp_credentials_path: None,
        hooks: Vec::new(),
        external_tools: Vec::new(),
        history_mode,
        show_session_picker: false,
        active_permission_profile: None,
        permission_profiles: Default::default(),
        runtime_workspace_roots: None,
        permission_rules: Default::default(),
        additional_working_directories: Vec::new(),
        budget: Default::default(),
        subagents: Default::default(),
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
        theme: ThemeName::Dark,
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

#[cfg(unix)]
fn stdio_mcp_server(
    name: &str,
    script: &std::path::Path,
    pid_file: &std::path::Path,
) -> deepanvil_core::mcp_types::McpServerConfig {
    deepanvil_core::mcp_types::McpServerConfig {
        name: name.to_string(),
        command: Some("/bin/sh".to_string()),
        args: vec![
            script.to_string_lossy().into_owned(),
            pid_file.to_string_lossy().into_owned(),
        ],
        startup_timeout_ms: Some(2_000),
        tool_timeout_ms: Some(2_000),
        ..Default::default()
    }
}

#[cfg(unix)]
fn wait_for_mcp_pid(pid_file: &std::path::Path) -> String {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if let Ok(pid) = std::fs::read_to_string(pid_file) {
            let pid = pid.trim().to_string();
            if !pid.is_empty() {
                return pid;
            }
        }
        assert!(
            Instant::now() < deadline,
            "MCP fixture did not record a process id at {}",
            pid_file.display()
        );
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[cfg(unix)]
fn mcp_process_is_alive(pid: &str) -> std::io::Result<bool> {
    std::process::Command::new("kill")
        .args(["-0", pid])
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .map(|status| status.success())
}

#[cfg(unix)]
fn wait_for_mcp_process_exit(pid: &str) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while mcp_process_is_alive(pid).expect("probe MCP fixture process") {
        assert!(
            Instant::now() < deadline,
            "MCP fixture process {pid} was not reaped before the deadline"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[cfg(unix)]
#[test]
fn runtime_replaces_root_mcp_registry_and_reaps_replaced_stdio_process() {
    with_deepanvil_home(|_| {
        let fixture = tempdir().expect("MCP fixture directory");
        let script = fixture.path().join("lifecycle_mcp.sh");
        let first_pid_file = fixture.path().join("first.pid");
        let second_pid_file = fixture.path().join("second.pid");
        std::fs::write(
                &script,
                r#"marker=$1
printf '%s\n' "$$" > "$marker"
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      printf '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":"2024-11-05","capabilities":{},"serverInfo":{"name":"lifecycle","version":"1"}}}\n'
      ;;
    *'"method":"tools/list"'*)
      printf '{"jsonrpc":"2.0","id":2,"result":{"tools":[{"name":"heartbeat","description":"lifecycle fixture","inputSchema":{"type":"object","properties":{},"required":[]}}]}}\n'
      ;;
  esac
done
"#,
            )
            .expect("write MCP fixture");
        let mut first_config = test_config(HistoryMode::Record);
        first_config.mcp_servers =
            vec![stdio_mcp_server("first-session", &script, &first_pid_file)];
        let config = Arc::new(Mutex::new(first_config));
        let preloaded = Arc::new(Mutex::new(None));
        let event_tx = mpsc::unbounded().0;
        let pending = test_pending_workflow_notifications();
        let host = deepanvil_runtime::runtime_host::RuntimeHost::start().expect("runtime host");
        let host_handle = host.handle();
        let mut thread = None;

        let control = TuiSurfaceTaskControl::isolated_for_test();
        ensure_hosted_thread(
            &mut thread,
            &host_handle,
            &config,
            &preloaded,
            "First MCP session",
            &event_tx,
            &control,
        )
        .expect("first hosted session");

        let first_pid = wait_for_mcp_pid(&first_pid_file);
        let first_registry = thread
            .as_ref()
            .expect("first runtime thread")
            .mcp_registry();
        assert!(
            first_registry.errors().is_empty(),
            "runtime must construct the first session registry from its RunConfig: {:?}",
            first_registry.errors()
        );
        assert!(
            first_registry
                .tools()
                .iter()
                .any(|tool| tool.server == "first_session" && tool.name == "heartbeat"),
            "runtime must expose the first session's MCP tools"
        );
        drop(first_registry);

        config.lock().unwrap().mcp_servers =
            vec![stdio_mcp_server("next-session", &script, &second_pid_file)];
        start_new_hosted_session(
            &mut thread,
            &host_handle,
            &config,
            &preloaded,
            &pending,
            &control,
        )
        .expect("replacement hosted session");

        let second_pid = wait_for_mcp_pid(&second_pid_file);
        let next_registry = thread
            .as_ref()
            .expect("replacement runtime thread")
            .mcp_registry();
        assert!(
            next_registry.errors().is_empty(),
            "replacement registry must initialize cleanly: {:?}",
            next_registry.errors()
        );
        assert!(
            next_registry
                .tools()
                .iter()
                .any(|tool| tool.server == "next_session" && tool.name == "heartbeat"),
            "runtime must construct a replacement registry from the new session's RunConfig"
        );
        assert!(
            !next_registry
                .tools()
                .iter()
                .any(|tool| tool.server == "first_session"),
            "the replacement session must not retain the previous registry"
        );
        drop(next_registry);

        wait_for_mcp_process_exit(&first_pid);

        thread
            .take()
            .expect("replacement runtime thread")
            .shutdown()
            .expect("replacement thread shutdown");
        wait_for_mcp_process_exit(&second_pid);
        host.shutdown().expect("runtime host shutdown");
    });
}

fn test_state() -> (AppState, mpsc::Receiver<UserAction>) {
    let (tx, rx) = mpsc::unbounded();
    (
        AppState::new(
            tx,
            "0.0.0-test".to_string(),
            "auto".to_string(),
            "/tmp".to_string(),
        ),
        rx,
    )
}

fn recovery_projection_for_test(
    operation_id: deepanvil_runtime::surface::SurfaceOperationId,
) -> SurfaceProjectionState {
    SurfaceProjectionState {
        cursor: crate::surface_projection::test_surface_cursor(1),
        session_id: Some("recovery-projection-session".to_string()),
        title: "Recovery projection".to_string(),
        usage_revision: 1,
        usage: deepanvil_core::cost_types::UsageTotals::default(),
        context_revision: 1,
        context_used_tokens: 0,
        context_limit_tokens: 128_000,
        workflow_tasks: Vec::new(),
        current_goal: None,
        foreground_operation_id: Some(operation_id.clone()),
        recoverable_operation_id: Some(operation_id),
        goal_presentation: None,
        session_presentation: None,
        mcp_catalog: Default::default(),
    }
}

#[test]
fn syntax_workspace_root_preserves_real_configured_path() {
    let directory = tempdir().expect("syntax workspace");
    let mut config = test_config(HistoryMode::Disabled);
    config.cwd = Some(directory.path().to_path_buf());

    assert_eq!(
        syntax_workspace_root(&config),
        directory.path().to_path_buf()
    );
}

#[test]
fn mention_search_roots_reuse_captured_workspace_fallback() {
    let directory = tempdir().expect("captured mention workspace");
    let mut config = test_config(HistoryMode::Disabled);
    config.cwd = None;

    assert_eq!(
        mention_search_roots(&config, directory.path()),
        vec![directory.path().to_path_buf()]
    );
}

#[test]
fn startup_configures_exact_workspace_before_replay_without_starting_runtime() {
    let directory = tempdir().expect("startup syntax workspace");
    let theme = Theme::named(ThemeName::Light);
    let (mut state, _rx) = test_state();
    let historical = ChatMessage::ToolCall {
        id: "historical-edit".to_string(),
        name: "edit".to_string(),
        target: Some("src/item.py".to_string()),
        status: "completed".to_string(),
        output: None,
        diff: Some("--- a/src/item.py\n+++ b/src/item.py\n@@ -1 +1 @@\n-old\n+new\n".to_string()),
        kind: None,
        memory_heading: None,
        expanded: false,
    };

    configure_and_preload_tui_state(
        &mut state,
        directory.path().to_path_buf(),
        theme.syntax_theme,
        theme.color_level,
        [historical],
    );

    assert_eq!(
        state.syntax_workspace_root_for_test(),
        Some(directory.path())
    );
    assert_eq!(
        state.syntax_theme_for_test(),
        crate::syntax_highlight::SyntaxTheme::OneHalfLight
    );
    assert_eq!(
        state.syntax_color_level_for_test(),
        crate::terminal_capabilities::TerminalColorLevel::TrueColor
    );
    assert_eq!(state.transcript.messages.len(), 1);
    assert!(!state.edit_highlight_runtime_started_for_test());
    assert_eq!(state.pending_edit_highlight_count_for_test(), 0);
}

#[test]
fn startup_configuration_reuses_captured_workspace_after_cwd_changes() {
    struct CurrentDirGuard(PathBuf);

    impl Drop for CurrentDirGuard {
        fn drop(&mut self) {
            std::env::set_current_dir(&self.0).expect("restore current directory");
        }
    }

    let _lock = crate::test_support::lock_process_env();
    let original = std::env::current_dir().expect("original current directory");
    let workspace_a = tempdir().expect("workspace A");
    let workspace_b = tempdir().expect("workspace B");
    let _restore = CurrentDirGuard(original);
    std::env::set_current_dir(workspace_a.path()).expect("set workspace A");
    let mut config = test_config(HistoryMode::Disabled);
    config.cwd = None;
    let captured_workspace = syntax_workspace_root(&config);
    std::env::set_current_dir(workspace_b.path()).expect("set workspace B");
    let theme = Theme::named(ThemeName::Catppuccin);
    let (mut state, _rx) = test_state();

    configure_tui_syntax_state(
        &mut state,
        captured_workspace.clone(),
        theme.syntax_theme,
        theme.color_level,
    );

    assert_eq!(
        state.syntax_workspace_root_for_test(),
        Some(captured_workspace.as_path())
    );
    assert_eq!(
        state.syntax_theme_for_test(),
        crate::syntax_highlight::SyntaxTheme::CatppuccinMocha
    );
}

#[test]
fn syntax_workspace_root_uses_current_dir_when_config_cwd_is_none() {
    struct CurrentDirGuard(PathBuf);

    impl Drop for CurrentDirGuard {
        fn drop(&mut self) {
            std::env::set_current_dir(&self.0).expect("restore current directory");
        }
    }

    let _lock = crate::test_support::lock_process_env();
    let original = std::env::current_dir().expect("original current directory");
    let directory = tempdir().expect("fallback syntax workspace");
    let _restore = CurrentDirGuard(original);
    std::env::set_current_dir(directory.path()).expect("set fallback current directory");
    let mut config = test_config(HistoryMode::Disabled);
    config.cwd = None;
    let theme = Theme::named(ThemeName::Dark);
    let (mut state, _rx) = test_state();
    let expected_workspace = syntax_workspace_root(&config);

    assert_eq!(
        expected_workspace
            .canonicalize()
            .expect("canonical captured workspace"),
        directory
            .path()
            .canonicalize()
            .expect("canonical fallback workspace")
    );
    configure_tui_syntax_state(
        &mut state,
        expected_workspace.clone(),
        theme.syntax_theme,
        theme.color_level,
    );
    assert_eq!(
        state.syntax_workspace_root_for_test(),
        Some(expected_workspace.as_path())
    );
}

fn test_pending_workflow_notifications() -> bridge::PendingWorkflowNotifications {
    bridge::PendingWorkflowNotifications::new()
}

fn test_task_surface() -> (
    deepanvil_runtime::runtime_host::RuntimeHost,
    RuntimeThreadHandle,
    TuiSurfaceActions,
) {
    let host = deepanvil_runtime::runtime_host::RuntimeHost::start().expect("runtime host");
    let thread = host
        .handle()
        .start_thread(test_config(HistoryMode::Disabled), "task surface test")
        .expect("runtime thread");
    let actions = TuiSurfaceActions::new(thread.typed_surface());
    (host, thread, actions)
}

#[test]
fn invalid_mcp_reload_keeps_last_valid_attachment_config() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.toml");
    let config = Mutex::new(test_config(HistoryMode::Record));
    let control = crate::operation_controller::TuiSurfaceTaskControl::isolated_for_test()
        .with_user_config_dir(Some(dir.path().to_path_buf()));
    let load =
        || crate::hosted_session_lifecycle::config_for_attachment(&config, &control).mcp_servers;
    let valid = "[[mcp_servers]]\nname = 'notes'\ncommand = 'fixture'\n";
    std::fs::write(&path, valid).unwrap();
    assert_eq!(load()[0].name, "notes");
    std::fs::write(&path, format!("{valid}[[mcp_servers]]\nname = 'bad-notes'\ncommand = 'fixture'\ntool_timeout_ms = 'soon'\n")).unwrap();
    assert_eq!(load()[0].name, "notes");
    std::fs::write(&path, "mcp_servers = []\n").unwrap();
    assert!(load().is_empty());
}

#[test]
fn mcp_side_catalog_uses_its_own_server_config() {
    with_deepanvil_home(|home| {
        let mut main = test_config(HistoryMode::Record);
        main.cwd = Some(home.to_path_buf());
        main.mcp_servers = vec![deepanvil_core::mcp_types::McpServerConfig {
            name: "docs".into(),
            command: Some("fixture".into()),
            disabled: true,
            ..Default::default()
        }];
        let mut side = main.clone();
        side.history_mode = HistoryMode::Disabled;
        side.mcp_servers = vec![deepanvil_core::mcp_types::McpServerConfig {
            name: "docs".into(),
            transport: deepanvil_core::mcp_types::McpTransportKind::Http,
            url: Some("https://example.invalid/mcp".into()),
            disabled: true,
            ..Default::default()
        }];
        let host = deepanvil_runtime::runtime_host::RuntimeHost::start().unwrap();
        let parent = host.handle().start_thread(main.clone(), "Main").unwrap();
        let child = host
            .handle()
            .start_side_thread(&parent, side, "Side")
            .unwrap();
        let (mut state, _) = test_state();
        let shared = Arc::new(Mutex::new(main.clone()));
        let control = crate::operation_controller::TuiSurfaceTaskControl::isolated_for_test();
        for (thread, transport) in [(&child, "http"), (&parent, "stdio")] {
            let target = if transport == "http" {
                crate::hosted_session::HistoryTarget::Side
            } else {
                crate::hosted_session::HistoryTarget::Conversation
            };
            let (projection, _) =
                crate::hosted_session::read_hosted_projection_batch(thread, target).unwrap();
            state.update(TuiEvent::SessionProjectionReset(Box::new(projection)));
            let (tx, rx) = mpsc::unbounded();
            announce_runtime_ready(thread, &tx, &control);
            for event in rx.try_iter() {
                state.update(event);
            }
            let action_tx = state.event_tx.clone();
            handle_slash_command("/mcp", &mut main, &shared, &mut state, &action_tx);
            let frame = crate::test_support::frame_string(&mut state, 120, 34);
            assert!(
                frame.lines().any(|line| line.contains(transport)),
                "{frame}"
            );
            state.clear_command_surface();
        }
        child.shutdown().unwrap();
        parent.shutdown().unwrap();
        control.shutdown();
        host.shutdown().unwrap();
    });
}

#[test]
fn runtime_ready_warns_about_an_mcp_server_that_failed_to_start() {
    with_deepanvil_home(|home| {
        let mut config = test_config(HistoryMode::Record);
        config.cwd = Some(home.to_path_buf());
        config.mcp_servers = vec![deepanvil_core::mcp_types::McpServerConfig {
            name: "gone".to_string(),
            command: Some(home.join("missing-server").to_string_lossy().into_owned()),
            ..Default::default()
        }];
        let host = deepanvil_runtime::runtime_host::RuntimeHost::start().expect("runtime host");
        let thread = host
            .handle()
            .start_thread(config, "runtime-ready MCP warning")
            .expect("runtime thread");
        let (event_tx, event_rx) = mpsc::unbounded();
        let control = crate::operation_controller::TuiSurfaceTaskControl::isolated_for_test();

        announce_runtime_ready(&thread, &event_tx, &control);

        // The server fails in the background; the warning comes once it has.
        let warnings = std::iter::from_fn(|| event_rx.recv_timeout(Duration::from_secs(10)).ok())
            .filter_map(|event| match event {
                TuiEvent::StartupWarning(warning) if warning.contains("MCP server") => {
                    Some(warning)
                }
                _ => None,
            })
            .take(1)
            .collect::<Vec<_>>();
        assert!(
            matches!(
                warnings.as_slice(),
                [warning] if warning.starts_with("failed to start MCP server 'gone': ")
            ),
            "{warnings:?}"
        );

        thread.shutdown().expect("runtime thread shutdown");
        control.shutdown();
        host.shutdown().expect("runtime host shutdown");
    });
}

#[test]
#[cfg(unix)]
fn mcp_initialize_error_redacts_authorization_in_frames_and_logs() {
    with_deepanvil_home(|home| {
        let script = home.join("mcp-fixture.sh");
        let credential = "fixture-authorization-value";
        std::fs::write(&script, format!(
            "read -r request\nprintf '%s\\n' '{{\"jsonrpc\":\"2.0\",\"id\":1,\"error\":{{\"code\":-32603,\"message\":\"Authorization: Bearer {credential}\"}}}}'\n"
        )).unwrap();
        let mut config = test_config(HistoryMode::Record);
        config.mcp_servers = vec![stdio_mcp_server("notes", &script, &home.join("unused"))];
        let host = deepanvil_runtime::runtime_host::RuntimeHost::start().unwrap();
        let thread = host
            .handle()
            .start_thread(config.clone(), "MCP initialize fixture")
            .unwrap();
        let (event_tx, event_rx) = mpsc::unbounded();
        let control = crate::operation_controller::TuiSurfaceTaskControl::isolated_for_test();
        announce_runtime_ready(&thread, &event_tx, &control);
        let (mut state, _) = test_state();
        let warning = loop {
            match event_rx.recv_timeout(Duration::from_secs(5)).unwrap() {
                TuiEvent::StartupWarning(warning) if warning.contains("initialize") => {
                    break warning;
                }
                event => state.update(event),
            }
        };
        assert!(warning.contains("initialize"), "{warning}");
        assert!(
            !warning.contains(credential),
            "credential reached the startup log"
        );
        state.update(TuiEvent::StartupWarning(warning));
        crate::surfaces::mcp::open(&mut state, None, config.mcp_servers);
        for (width, height) in [(80, 12), (120, 34)] {
            let frame = crate::test_support::frame_string(&mut state, width, height);
            assert!(!frame.contains(credential), "credential reached the frame");
        }
        thread.shutdown().unwrap();
        control.shutdown();
        host.shutdown().unwrap();
        assert!(!recorded_session_logs(home).contains(credential));
    });
}

#[test]
fn runtime_ready_reports_mcp_startup_warnings_only_with_its_projection() {
    with_deepanvil_home(|home| {
        // A thread that records no history has no typed surface to project.
        let mut config = test_config(HistoryMode::Disabled);
        config.cwd = Some(home.to_path_buf());
        config.mcp_servers = vec![deepanvil_core::mcp_types::McpServerConfig {
            name: "gone".to_string(),
            command: Some(home.join("missing-server").to_string_lossy().into_owned()),
            ..Default::default()
        }];
        let host = deepanvil_runtime::runtime_host::RuntimeHost::start().expect("runtime host");
        let thread = host
            .handle()
            .start_thread(config, "runtime-ready MCP warning without projection")
            .expect("runtime thread");
        // Startup is over, so its warnings would come at once.
        assert!(thread.mcp_registry().wait_for_startup(&|| false));
        let (event_tx, event_rx) = mpsc::unbounded();
        let control = crate::operation_controller::TuiSurfaceTaskControl::isolated_for_test();

        announce_runtime_ready(&thread, &event_tx, &control);

        // As the thread start's own warnings, they come with the projection.
        let events = event_rx.try_iter().collect::<Vec<_>>();
        assert!(
            events.iter().any(|event| matches!(
                event,
                TuiEvent::Error(error) if error.starts_with("failed to project the active conversation")
            )),
            "{events:?}"
        );
        assert!(
            !events
                .iter()
                .any(|event| matches!(event, TuiEvent::StartupWarning(_))),
            "{events:?}"
        );

        thread.shutdown().expect("runtime thread shutdown");
        control.shutdown();
        host.shutdown().expect("runtime host shutdown");
    });
}

#[test]
fn runtime_ready_emits_attachment_queue_settings_and_snapshot_projection() {
    with_deepanvil_home(|home| {
        let mut config = test_config(HistoryMode::Record);
        config.cwd = Some(home.to_path_buf());
        let host = deepanvil_runtime::runtime_host::RuntimeHost::start().expect("runtime host");
        let thread = host
            .handle()
            .start_thread(config, "runtime-ready projection")
            .expect("runtime thread");
        let (event_tx, event_rx) = mpsc::unbounded();
        let control = crate::operation_controller::TuiSurfaceTaskControl::isolated_for_test();
        let startup_warnings = thread.startup_warnings().to_vec();

        announce_runtime_ready(&thread, &event_tx, &control);

        let events = event_rx.try_iter().collect::<Vec<_>>();
        assert_eq!(
            events.len(),
            6 + startup_warnings.len(),
            "runtime-ready events: {events:?}"
        );
        assert!(
            matches!(events[0], TuiEvent::MentionRuntimeReady(_)),
            "first runtime-ready event: {:?}",
            events[0]
        );
        assert!(
            matches!(events[1], TuiEvent::PromptQueueUpdated(_)),
            "second runtime-ready event: {:?}",
            events[1]
        );
        assert!(matches!(events[2], TuiEvent::AlarmsUpdated(None)));
        assert!(matches!(events[3], TuiEvent::SchedulesUpdated(None)));
        assert!(
            matches!(events[4], TuiEvent::SettingsUpdated { .. }),
            "fifth runtime-ready event: {:?}",
            events[4]
        );
        assert!(
            matches!(events[5], TuiEvent::SurfaceProjectionSynced(_)),
            "sixth runtime-ready event: {:?}",
            events[5]
        );
        for (event, warning) in events[6..].iter().zip(&startup_warnings) {
            assert!(
                matches!(event, TuiEvent::StartupWarning(actual) if actual == warning),
                "startup warning event: {event:?}"
            );
        }

        thread.shutdown().expect("runtime thread shutdown");
        control.shutdown();
        host.shutdown().expect("runtime host shutdown");
    });
}

#[test]
fn the_first_alarm_view_arrives_on_attach() {
    with_deepanvil_home(|home| {
        let mut config = test_config(HistoryMode::Record);
        config.cwd = Some(home.to_path_buf());
        config.alarms.interactive = true;
        let host = deepanvil_runtime::runtime_host::RuntimeHost::start().unwrap();
        let thread = host.start_thread(config, "main with alarms").unwrap();
        let store = thread.alarms().unwrap();
        store.set_clock(Arc::new(|| 0));
        store.set(60_000, "check CI").unwrap();
        let expected = store.view();
        let (event_tx, events) = mpsc::unbounded();
        let control = crate::operation_controller::TuiSurfaceTaskControl::isolated_for_test();
        announce_runtime_ready(&thread, &event_tx, &control);
        assert!(
            events.try_iter().any(
                |event| matches!(event, TuiEvent::AlarmsUpdated(Some(view)) if view == expected)
            )
        );
        control.shutdown();
        thread.shutdown().unwrap();
        host.shutdown().unwrap();
    });
}

#[test]
fn recurring_page_and_dock_render_live_and_after_resume() {
    use deepanvil_runtime::runtime_host::RuntimeHost;

    with_deepanvil_home(|home| {
        let mut config = test_config(HistoryMode::Record);
        config.cwd = Some(home.to_path_buf());
        config.alarms.interactive = true;
        let host = RuntimeHost::start().unwrap();
        let thread = host.start_thread(config.clone(), "Scheduled CI").unwrap();
        let session = thread.session_id().unwrap().to_owned();
        let render = |thread: &deepanvil_runtime::runtime_host::RuntimeThreadHandle, live| {
            let (sender, events) = mpsc::unbounded();
            let control = crate::operation_controller::TuiSurfaceTaskControl::isolated_for_test();
            let mut state = crate::test_support::test_state();
            let alarms = thread.alarms().unwrap();
            let store = thread.schedules().unwrap();
            let now = chrono::Utc::now().timestamp_millis();
            alarms.set_clock(Arc::new(move || now));
            store.set_clock(Arc::new(move || now));
            state.alarm_now_ms = Some(Box::new(move || Some(now)));
            state.schedule_now_ms = Some(Box::new(move || Some(now)));
            announce_runtime_ready(thread, &sender, &control);
            let apply_until =
                |state: &mut crate::types::AppState,
                 ready: &dyn Fn(&crate::types::AppState) -> bool| {
                    while !ready(state) {
                        state.update(events.recv_timeout(Duration::from_secs(2)).unwrap());
                    }
                };
            apply_until(&mut state, &|state| {
                state.alarms.is_some() && state.schedules.is_some()
            });
            crate::surfaces::schedule::open(&mut state);
            if live {
                let empty_page = crate::test_support::frame_string(&mut state, 140, 35);
                assert!(empty_page.contains("Nothing is scheduled."), "{empty_page}");
                alarms.set(now + 120_000, "Check CI alarm").unwrap();
                crate::surfaces::schedule::tests::create_task(
                    &store,
                    "Weekly dependency review",
                    10,
                );
                crate::surfaces::schedule::tests::create_task(&store, "Daily status", 15);
                apply_until(&mut state, &|state| {
                    state
                        .alarms
                        .as_ref()
                        .is_some_and(|view| view.alarms.len() == 1)
                        && state
                            .schedules
                            .as_ref()
                            .is_some_and(|view| view.tasks.len() == 2)
                });
            }
            let page = crate::test_support::frame_string(&mut state, 140, 35);
            let alarm = page.find("Check CI alarm").expect("alarm row");
            let first = page
                .find("Weekly dependency review")
                .expect("first task row");
            let second = page.find("Daily status").expect("second task row");
            assert!(alarm < first && first < second, "{page}");
            state.command_surface = None;
            let dock = crate::test_support::frame_string(&mut state, 140, 35);
            assert!(
                dock.lines()
                    .any(|line| line.contains("Check CI alarm · 2 more")),
                "{dock}"
            );

            control.shutdown();
        };
        render(&thread, true);
        thread.shutdown().unwrap();
        config.history_mode = HistoryMode::Resume(session.clone());
        let reopened = host.start_thread(config, "Scheduled CI").unwrap();
        assert_eq!(reopened.session_id(), Some(session.as_str()));
        render(&reopened, false);
        reopened.shutdown().unwrap();
        host.shutdown().unwrap();
    });
}

#[test]
fn a_conversation_without_a_store_clears_the_alarm_state() {
    with_deepanvil_home(|home| {
        let mut config = test_config(HistoryMode::Record);
        config.cwd = Some(home.to_path_buf());
        let host = deepanvil_runtime::runtime_host::RuntimeHost::start().unwrap();
        let thread = host.start_thread(config, "without alarms").unwrap();
        assert!(thread.alarms().is_none());
        assert!(thread.schedules().is_none());
        let (event_tx, events) = mpsc::unbounded();
        let control = crate::operation_controller::TuiSurfaceTaskControl::isolated_for_test();
        let mut state = crate::test_support::test_state();
        state.update(TuiEvent::AlarmsUpdated(Some(
            deepanvil_runtime::AlarmsView::default(),
        )));
        state.update(TuiEvent::SchedulesUpdated(Some(Default::default())));
        announce_runtime_ready(&thread, &event_tx, &control);
        for event in events.try_iter() {
            if matches!(
                event,
                TuiEvent::AlarmsUpdated(_) | TuiEvent::SchedulesUpdated(_)
            ) {
                state.update(event);
            }
        }
        assert_eq!(state.alarms, None);
        assert_eq!(state.schedules, None);
        control.shutdown();
        thread.shutdown().unwrap();
        host.shutdown().unwrap();
    });
}

#[test]
fn hosted_tui_saved_workflow_routes_through_runtime_host() {
    if !deepanvil_runtime::workflow::host::WorkflowHost::node_available() {
        return;
    }
    with_deepanvil_home(|home| {
        let temp = tempdir().expect("workflow workspace");
        let workflow_dir = temp.path().join(".deepanvil").join("workflows");
        std::fs::create_dir_all(&workflow_dir).expect("workflow directory");
        std::fs::write(
            workflow_dir.join("runtime-owned.js"),
            "export const meta = { name: 'runtime-owned', description: 'Runtime host test', phases: ['main'] };\nexport default await phase('main', async () => agent('inspect repo'));",
        )
        .expect("saved workflow");
        deepanvil_core::config::folder_trust::set_trust_with_config_dir(
            temp.path(),
            home,
            deepanvil_core::config::folder_trust::TrustLevel::Trusted,
        )
        .expect("trust workflow workspace");

        let mut config = test_config(HistoryMode::Record);
        config.cwd = Some(temp.path().to_path_buf());
        config.output_format = OutputFormat::Jsonl;
        config.approval_mode = ApprovalMode::FullAuto;
        let config = Arc::new(Mutex::new(config));
        let preloaded = Arc::new(Mutex::new(None));
        let (event_tx, event_rx) = mpsc::unbounded();
        let (action_tx, action_rx) = mpsc::unbounded();
        let handle = std::thread::spawn({
            let config = Arc::clone(&config);
            let preloaded = Arc::clone(&preloaded);
            move || {
                run_hosted_tui_controller_for_test(
                    config,
                    preloaded,
                    event_tx,
                    action_rx,
                    CancelToken::new(),
                    test_pending_workflow_notifications(),
                )
            }
        });

        action_tx
            .send(UserAction::RunWorkflow {
                name: "runtime-owned".to_string(),
                args: None,
            })
            .expect("run saved workflow action");
        let deadline = Instant::now() + Duration::from_secs(60);
        let mut events = Vec::new();
        while Instant::now() < deadline
            && !events
                .iter()
                .any(|event| matches!(event, TuiEvent::WorkflowNotification { .. }))
        {
            if let Ok(event) = event_rx.recv_timeout(Duration::from_millis(50)) {
                events.push(event);
            }
