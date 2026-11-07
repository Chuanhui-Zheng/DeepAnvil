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
