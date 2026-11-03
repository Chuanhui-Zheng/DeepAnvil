use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use crossbeam_channel as mpsc;
use deepanvil_core::config::{HistoryMode, RunConfig};
use ratatui_textarea::TextArea;

use crate::attachment_routing::accept_attached_tui_event;
use crate::bridge;
use crate::composer_images::DeferredImageSubmit;
use crate::composer_input_actions::refresh_input_menus;
use crate::composer_textarea::{textarea_cursor_byte_index, textarea_text};
use crate::idle_submit_actions::{
    continue_held_submissions, handle_idle_submit, release_held_submissions,
    start_turn_after_history,
};
use crate::mention_search_manager::MentionSearchManager;
use crate::protocol::{TuiEvent, UserAction};
use crate::runtime_event_actions::handle_runtime_event;
use crate::surface_actions::TuiSurfaceActions;
use crate::surface_projection::{McpServerStatusView, McpServerView};
use crate::terminal_presentation::TerminalPresentation;
use crate::theme::Theme;
use crate::transcript_state::ChatMessage;
use crate::types::AppState;
use crate::vim::VimState;
use crate::workspace_config::mention_search_roots;

pub(crate) struct RendererRuntimeEventOwner {
    mention_search: MentionSearchManager,
    pending_initial_prompt: Option<String>,
    local_shell_readiness: bool,
    finished_tx: Option<mpsc::Sender<crate::hosted_child::FinishedTask>>,
    /// The MCP servers in view when the mention catalog last looked at
    /// them.
    mcp_servers_seen: Vec<McpServerView>,
    deferred_image_paste: Option<(
        u64,
        Result<Vec<crate::clipboard_image::ClipboardImagePayload>, String>,
    )>,
}

impl RendererRuntimeEventOwner {
    pub(crate) fn new(
        mention_search: MentionSearchManager,
        pending_initial_prompt: Option<String>,
    ) -> Self {
        Self {
            mention_search,
            pending_initial_prompt,
            local_shell_readiness: true,
            finished_tx: None,
            mcp_servers_seen: Vec::new(),
            deferred_image_paste: None,
        }
    }

    pub(crate) fn with_local_shell_readiness(mut self, enabled: bool) -> Self {
        self.local_shell_readiness = enabled;
        self
    }

    pub(crate) fn connect_finished_view(
        &mut self,
        runtime: &crate::agent_runtime::TuiAgentRuntime,
    ) {
        self.finished_tx = runtime.finished_sender();
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn handle(
        &mut self,
        tui_event: TuiEvent,
        state: &mut AppState,
        config: &mut RunConfig,
        action_tx: &mpsc::Sender<UserAction>,
        pending_workflow_notifications: &bridge::PendingWorkflowNotifications,
        textarea: &mut TextArea,
        vim_state: &mut VimState,
        theme: &Theme,
        presentation: &mut TerminalPresentation,
    ) {
        if let TuiEvent::ClipboardImagePasteCompleted { request_id, result } = tui_event {
            if matches!(
                state.blocking_layer(),
                Some(
                    crate::types::BlockingLayer::CommandSurface
                        | crate::types::BlockingLayer::Confirm
                )
            ) {
                self.deferred_image_paste = Some((request_id, result));
                return;
            }
            self.handle_clipboard_image_paste(
                request_id, result, state, config, action_tx, textarea, vim_state, theme,
            );
            return;
        }
        let tui_event = match accept_attached_tui_event(state, tui_event) {
            Ok(Some(tui_event)) => tui_event,
            Ok(None) | Err(()) => return,
        };
        if let TuiEvent::BackgroundTasksUpdated(rows) = &tui_event
            && let Some(sender) = &self.finished_tx
            && let Some(notice) = crate::hosted_child::FinishedTask::for_view(state, rows)
        {
            let _ = sender.send(notice);
        }
        match tui_event {
            TuiEvent::WorkspaceFolder { path } => {
                let previous = state.workspace_path.clone();
                state.update(TuiEvent::WorkspaceFolder { path: path.clone() });
                if state.workspace_path != previous {
                    match deepanvil_runtime::config_for_folder(config, &path) {
                        Ok(next) => *config = next,
                        Err(_) => {
                            // The folder may have disappeared since the thread was installed.
                            config.cwd = Some(path);
                            config.runtime_workspace_roots = None;
                            config.tools.workspace_read_root = None;
                        }
                    }
                }
            }
            // The wait for the history of the conversation resumed at launch
            // ends when it loads, and when a new conversation takes its place
            // (`/new`): there is no history to wait for then, and none will
            // come for the prompt given with it, whose turn is the new
            // conversation's first.
            TuiEvent::HistoryLoaded { .. } | TuiEvent::NewSessionStarted => {
                let new_conversation = matches!(tui_event, TuiEvent::NewSessionStarted);
                let wait_ends = !new_conversation || state.startup_history_pending;
                if new_conversation {
                    config.history_mode = HistoryMode::Record;
                }
                handle_runtime_event(
                    tui_event,
                    state,
                    action_tx,
                    pending_workflow_notifications,
                    textarea,
                    vim_state,
                    theme,
                    presentation,
                );
                // The prompt given on the command line is sent now, and what the
                // user sent meanwhile comes after its turn: once that turn's
                // operation is active, not before, or it would wait behind the
                // whole turn in the controller's own line, where nothing shows
                // it (`TuiEvent::OperationActive`).
                if wait_ends {
                    start_turn_after_history(state, action_tx, self.pending_initial_prompt.take());
                }
            }
            TuiEvent::OperationActive { token } => {
                release_held_submissions(state, action_tx, token);
            }
            TuiEvent::TurnNotStarted { token } => {
                continue_held_submissions(state, action_tx, token);
            }
            TuiEvent::MentionSearchDirty { generation } => {
                let text = textarea_text(textarea);
                let cursor = textarea_cursor_byte_index(textarea);
                self.mention_search
                    .consume_dirty_at_cursor(generation, &text, cursor, state);
            }
            TuiEvent::MentionCatalogDirty { generation } => {
                self.mention_search.consume_catalog_dirty(generation, state);
            }
            event @ TuiEvent::ChildProjectionReset {
                input_context: Some(_),
                ..
            } => {
                handle_runtime_event(
                    event,
                    state,
                    action_tx,
                    pending_workflow_notifications,
                    textarea,
                    vim_state,
                    theme,
                    presentation,
                );
                if let Some(context) = state.child_input.clone() {
                    self.mention_search.set_roots(context.roots, state);
                    self.mention_search
                        .install_runtime_actions(TuiSurfaceActions::new(context.surface), state);
                }
            }
            TuiEvent::MentionRuntimeReady(thread) => {
                self.mention_search
                    .install_runtime_actions(TuiSurfaceActions::new(thread), state);
            }
            TuiEvent::SettingsUpdated {
                model,
                reasoning_effort,
                approval_mode,
            } => {
                config.model = config.model.with_value_unchecked(Some(model.clone()));
                config.reasoning_effort = reasoning_effort;
                config.approval_mode = approval_mode;
                config.execution_profile =
                    deepanvil_core::capability::ExecutionProfile::for_approval_mode(approval_mode);
                if approval_mode == deepanvil_core::approval_types::ApprovalMode::FullAuto {
                    config.active_permission_profile = None;
                }
                handle_runtime_event(
                    TuiEvent::SettingsUpdated {
                        model,
                        reasoning_effort,
                        approval_mode,
                    },
                    state,
                    action_tx,
                    pending_workflow_notifications,
                    textarea,
                    vim_state,
                    theme,
                    presentation,
                );
                if self.local_shell_readiness
                    && let Some(warning) = deepanvil_runtime::shell_readiness_warning(config)
                {
                    handle_runtime_event(
                        TuiEvent::StartupWarning(warning),
                        state,
                        action_tx,
                        pending_workflow_notifications,
                        textarea,
                        vim_state,
                        theme,
                        presentation,
                    );
                }
            }
            tui_event => {
                handle_runtime_event(
                    tui_event,
                    state,
                    action_tx,
                    pending_workflow_notifications,
                    textarea,
                    vim_state,
                    theme,
                    presentation,
                );
            }
        }
        crate::background_approval_actions::continue_allowed_background_approvals(
            state, config, action_tx,
        );
        self.discover_mentions_after_mcp_changes(state);
    }

    /// Has the mention catalog discovered again once the MCP servers in view
    /// have changed and none is still connecting: a server that connected
    /// after it was discovered offers resources it lacks.
    fn discover_mentions_after_mcp_changes(&mut self, state: &AppState) {
        if state.composer_mcp_catalog().servers == self.mcp_servers_seen {
            return;
        }
        self.mcp_servers_seen
            .clone_from(&state.composer_mcp_catalog().servers);
        if !self
            .mcp_servers_seen
            .iter()
            .any(|server| server.status == McpServerStatusView::Starting)
        {
            self.mention_search.rediscover_catalog();
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn replay_deferred_image_paste(
        &mut self,
        state: &mut AppState,
        config: &mut RunConfig,
        action_tx: &mpsc::Sender<UserAction>,
        textarea: &mut TextArea,
        vim_state: &mut VimState,
        theme: &Theme,
    ) -> bool {
        if state.blocking_layer().is_some() {
            return false;
        }
        let Some((request_id, result)) = self.deferred_image_paste.take() else {
            return false;
        };
        self.handle_clipboard_image_paste(
            request_id, result, state, config, action_tx, textarea, vim_state, theme,
        );
        true
    }

    #[allow(clippy::too_many_arguments)]
    fn handle_clipboard_image_paste(
        &mut self,
        request_id: u64,
        result: Result<Vec<crate::clipboard_image::ClipboardImagePayload>, String>,
        state: &mut AppState,
        config: &mut RunConfig,
        action_tx: &mpsc::Sender<UserAction>,
        textarea: &mut TextArea,
        vim_state: &mut VimState,
        theme: &Theme,
    ) {
        if !state.composer_images.is_current_request(request_id) {
            return;
        }
        let payloads = match result {
            Ok(payloads) => payloads,
            Err(error) => {
                state.composer_images.fail_paste(request_id);
                state.push_message(ChatMessage::Error(error));
                return;
            }
        };
        let visible_text = textarea_text(textarea);
        let cursor = textarea_cursor_byte_index(textarea);
        let previous_images = state.composer_images.clone();
        let (insertion, _count, deferred) =
            match state
                .composer_images
                .complete_paste(request_id, &visible_text, cursor, payloads)
            {
                Ok(completion) => completion,
                Err(error) => {
                    state.push_message(ChatMessage::Error(error));
                    return;
                }
            };
        if !textarea.insert_str(&insertion) {
            state.composer_images = previous_images;
            state.push_message(ChatMessage::Error(
                "failed to insert image attachment into the composer".to_string(),
            ));
            return;
        }
        state.reset_history_navigation();
        refresh_input_menus(textarea, state, config);

        match deferred {
            Some(DeferredImageSubmit::Submit(target)) => {
                let shared = Arc::new(Mutex::new(config.clone()));
                handle_idle_submit(
                    textarea,
                    vim_state,
                    theme,
                    state,
                    config,
                    &shared,
                    action_tx,
                    Some(target),
                );
            }
            Some(DeferredImageSubmit::FollowUp(follow_up, target)) => {
                crate::queued_input_actions::send_composer_follow_up(
                    state, action_tx, textarea, vim_state, theme, follow_up, target,
                );
            }
            None => {}
        }
    }

    pub(crate) fn sync_composer(
        &mut self,
        config: &RunConfig,
        workspace_root: &Path,
        state: &mut AppState,
        textarea: &TextArea,
        now: Instant,
    ) {
        let mention_enabled = MentionSearchManager::is_enabled(state);
        if state.conversation_target().task_id().is_none() {
            self.mention_search
                .set_roots(mention_search_roots(config, workspace_root), state);
        }
        let text = textarea_text(textarea);
        let cursor = textarea_cursor_byte_index(textarea);
        // The person's edits were read at their cursor as their keys came: a
        // change left now is none of theirs, and what it puts inside untyped
        // text stays untyped.
        state.mention_bindings.reconcile(&text);
        state.atomic_skill_tokens.reconcile_at(&text, cursor);
        state.composer_images.reconcile(&text);
        self.mention_search
            .sync_at_cursor(&text, cursor, mention_enabled, state, now);
    }

    pub(crate) fn shutdown(&mut self) {
        self.mention_search.shutdown();
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use std::sync::{Arc, Mutex};
    use std::time::Instant;

    use crossbeam_channel as mpsc;
    use crossterm::event::{Event, KeyCode, KeyEvent, KeyModifiers};
    use deepanvil_core::approval_types::ApprovalMode;
    use deepanvil_core::config::{ReasoningEffort, RunConfig, ThemeName};
    use deepanvil_runtime::prompt_queue::{
        ClientUserMessageId, PromptQueueInput, PromptQueueSnapshot, QueuedSubmission,
        QueuedSubmissionId,
    };
    use ratatui_textarea::TextArea;

    use super::RendererRuntimeEventOwner;
    use crate::bridge;
    use crate::composer_images::ComposerImageState;
    use crate::composer_textarea::{make_textarea_with_text, textarea_text};
    use crate::idle_submit_actions::handle_idle_submit;
    use crate::mention_search_manager::MentionSearchManager;
    use crate::protocol::SessionAttachmentId;
    use crate::protocol::{AttachedTuiEvent, SubmitToken, TuiEvent, UserAction};
    use crate::queued_input::HeldSubmission;
    use crate::queued_input_actions::handle_running_key;
    use crate::terminal_presentation::{TerminalPresentation, TerminalPresentationProfile};
    use crate::theme::Theme;
    use crate::transcript_state::ChatMessage;
    use crate::types::{AppState, AppStatus};
    use crate::vim::VimState;

    fn attached(attachment: SessionAttachmentId, event: TuiEvent) -> TuiEvent {
        TuiEvent::Attached(Box::new(AttachedTuiEvent {
            attachment: Some(attachment),
            event,
        }))
    }

    fn presentation() -> TerminalPresentation {
        TerminalPresentation::new(
            false,
            TerminalPresentationProfile {
                osc9_supported: false,
                tmux_passthrough: false,
            },
        )
    }

    fn clipboard_payload() -> crate::clipboard_image::ClipboardImagePayload {
        crate::clipboard_image::ClipboardImagePayload {
            media_type: "image/png".to_string(),
            data: b"\x89PNG\r\n\x1a\nfixture".to_vec(),
            width: 2,
            height: 1,
            source_name: None,
        }
    }

    #[test]
    fn mention_search_follows_the_conversation_folder() {
        let local = tempfile::tempdir().unwrap();
        let worktree = tempfile::tempdir().unwrap();
        std::fs::write(local.path().join("local-only.rs"), "").unwrap();
        std::fs::write(worktree.path().join("worktree-only.rs"), "").unwrap();
        let (events, results) = mpsc::unbounded();
        let mut renderer = RendererRuntimeEventOwner::new(
            MentionSearchManager::new(local.path().into(), events),
            None,
        );
        let mut config = crate::test_support::test_run_config();
        config.cwd = Some(local.path().into());
        config.runtime_workspace_roots = Some(vec![local.path().into()]);
        let (action_tx, _actions) = mpsc::unbounded();
        let mut state = AppState::new(
            action_tx.clone(),
            "test".into(),
            "mock".into(),
            local.path().display().to_string(),
        );
        let theme = Theme::named(ThemeName::Dark);
        let mut vim = VimState::new(false);
        let mut textarea = make_textarea_with_text("@", &vim, &theme);
        let query = textarea.clone();
        let mut presentation = presentation();
        let pending = bridge::PendingWorkflowNotifications::new();
        let mut handle = |renderer: &mut RendererRuntimeEventOwner,
                          state: &mut AppState,
                          config: &mut RunConfig,
                          event| {
            renderer.handle(
                event,
                state,
                config,
                &action_tx,
                &pending,
                &mut textarea,
                &mut vim,
                &theme,
                &mut presentation,
            );
        };
        handle(
            &mut renderer,
            &mut state,
            &mut config,
            TuiEvent::WorkspaceFolder {
                path: worktree.path().into(),
            },
        );
        assert_eq!(
            config.cwd.as_deref(),
            Some(worktree.path().canonicalize().unwrap().as_path())
        );
        let deadline = Instant::now() + std::time::Duration::from_secs(5);
        loop {
            renderer.sync_composer(&config, worktree.path(), &mut state, &query, Instant::now());
            if let Ok(event) = results.recv_timeout(std::time::Duration::from_millis(20)) {
                handle(&mut renderer, &mut state, &mut config, event);
            }
            if state
                .mention
                .candidates
                .iter()
                .any(|candidate| candidate.display == "worktree-only.rs")
            {
                break;
            }
            assert!(Instant::now() < deadline, "the worktree file was not found");
        }
        assert!(
            state
                .mention
                .candidates
                .iter()
                .all(|candidate| candidate.display != "local-only.rs")
        );
        renderer.shutdown();
    }

    #[test]
    fn clipboard_image_completion_inserts_attachment_without_blocking_input() {
        let root = tempfile::tempdir().expect("temp root");
        let (mention_event_tx, _mention_event_rx) = mpsc::unbounded();
        let mut owner = RendererRuntimeEventOwner::new(
            MentionSearchManager::new(root.path().to_path_buf(), mention_event_tx),
            None,
        );
        let (action_tx, _action_rx) = mpsc::unbounded();
        let mut state = AppState::new(
            action_tx.clone(),
            "test".to_string(),
            deepanvil_core::model::VISION_MODEL.to_string(),
            root.path().display().to_string(),
        );
        let request_id = state.composer_images.begin_paste().unwrap();
        let mut config = crate::test_support::test_run_config();
        let pending = bridge::PendingWorkflowNotifications::new();
        let theme = Theme::named(ThemeName::Dark);
        let mut vim_state = VimState::new(false);
        let mut textarea =
            crate::composer_textarea::make_textarea_with_text("describe this", &vim_state, &theme);
        let mut terminal = presentation();
        crate::command_surface::open_surface(
            &mut state,
            crate::command_surface::SurfaceKind::Sessions,
            0,
            "",
            crate::command_surface::SurfaceData::Fixture(vec![]),
        );

        owner.handle(
            TuiEvent::ClipboardImagePasteCompleted {
                request_id,
                result: Ok(vec![clipboard_payload()]),
            },
            &mut state,
            &mut config,
            &action_tx,
            &pending,
            &mut textarea,
            &mut vim_state,
            &theme,
            &mut terminal,
        );

        assert_eq!(
            crate::composer_textarea::textarea_text(&textarea),
            "describe this"
        );
        assert!(state.composer_images.is_empty());

        state.command_surface = None;
        assert!(owner.replay_deferred_image_paste(
            &mut state,
            &mut config,
            &action_tx,
            &mut textarea,
            &mut vim_state,
            &theme,
        ));

        assert_eq!(
            crate::composer_textarea::textarea_text(&textarea),
            "describe this [Image #1] "
        );
        assert_eq!(
            state
                .composer_images
                .attachments_for_text("describe this [Image #1] ")
                .len(),
            1
        );
        assert!(!state.composer_images.is_paste_in_flight());
    }

    #[test]
    fn enter_while_clipboard_read_is_pending_submits_after_attachment_arrives() {
        let root = tempfile::tempdir().expect("temp root");
        let (mention_event_tx, _mention_event_rx) = mpsc::unbounded();
        let mut owner = RendererRuntimeEventOwner::new(
            MentionSearchManager::new(root.path().to_path_buf(), mention_event_tx),
            None,
        );
        let (action_tx, action_rx) = mpsc::unbounded();
        let mut state = AppState::new(
            action_tx.clone(),
            "test".to_string(),
            deepanvil_core::model::VISION_MODEL.to_string(),
            root.path().display().to_string(),
        );
        let request_id = state.composer_images.begin_paste().unwrap();
        state
            .composer_images
            .defer_submit(crate::composer_images::DeferredImageSubmit::Submit(
                Default::default(),
            ));
        let mut config = crate::test_support::test_run_config();
        let pending = bridge::PendingWorkflowNotifications::new();
        let theme = Theme::named(ThemeName::Dark);
        let mut vim_state = VimState::new(false);
        let mut textarea =
            crate::composer_textarea::make_textarea_with_text("inspect", &vim_state, &theme);
        let mut terminal = presentation();

        owner.handle(
            TuiEvent::ClipboardImagePasteCompleted {
                request_id,
                result: Ok(vec![clipboard_payload()]),
            },
            &mut state,
            &mut config,
            &action_tx,
            &pending,
            &mut textarea,
            &mut vim_state,
            &theme,
            &mut terminal,
        );

        assert!(matches!(
            action_rx.try_recv(),
            Ok(UserAction::SubmitWithMentions { prompt, images, .. })
                if prompt == "inspect [Image #1]" && images.len() == 1
        ));
        assert!(crate::composer_textarea::textarea_text(&textarea).is_empty());
        assert!(state.composer_images.is_empty());
    }

    #[test]
    fn stale_history_preserves_initial_prompt_and_admitted_history_submits_once() {
        let root = tempfile::tempdir().expect("temp root");
        let (mention_event_tx, _mention_event_rx) = mpsc::unbounded();
        let mention_search = MentionSearchManager::new(root.path().to_path_buf(), mention_event_tx);
        let mut owner =
            RendererRuntimeEventOwner::new(mention_search, Some("follow up".to_string()));
        let (action_tx, action_rx) = mpsc::unbounded();
        let mut state = AppState::new(
            action_tx.clone(),
            "test".to_string(),
            "mock".to_string(),
            root.path().display().to_string(),
        );
        let mut config = crate::test_support::test_run_config();
        let pending = bridge::PendingWorkflowNotifications::new();
        let theme = Theme::named(ThemeName::Dark);
        let mut textarea = TextArea::default();
        let mut vim_state = VimState::new(false);
        let mut presentation = presentation();
        let stale = SessionAttachmentId::new(1);
        let active = stale.next();

        owner.handle(
            attached(active, TuiEvent::SessionAttachmentActivated),
            &mut state,
            &mut config,
            &action_tx,
            &pending,
            &mut textarea,
            &mut vim_state,
            &theme,
            &mut presentation,
        );
        owner.handle(
            attached(
                stale,
                TuiEvent::HistoryLoaded {
                    agent_lines: Default::default(),
                    messages: vec![ChatMessage::Assistant("stale".to_string())],
                    plan: None,
                    label: "stale history".to_string(),
                },
            ),
            &mut state,
            &mut config,
            &action_tx,
            &pending,
            &mut textarea,
            &mut vim_state,
            &theme,
            &mut presentation,
        );

        assert_eq!(owner.pending_initial_prompt.as_deref(), Some("follow up"));
        assert!(action_rx.try_recv().is_err());
        assert!(state.transcript.messages.is_empty());

        owner.handle(
            attached(
                active,
                TuiEvent::HistoryLoaded {
                    agent_lines: Default::default(),
                    messages: vec![ChatMessage::Assistant("hydrated".to_string())],
                    plan: None,
                    label: "loaded history".to_string(),
                },
            ),
            &mut state,
            &mut config,
            &action_tx,
            &pending,
            &mut textarea,
            &mut vim_state,
            &theme,
            &mut presentation,
        );

        assert!(owner.pending_initial_prompt.is_none());
        assert!(matches!(
            action_rx.try_recv(),
            Ok(UserAction::SubmitWithMentions { prompt, token: None, .. }) if prompt == "follow up"
        ));
        assert!(action_rx.try_recv().is_err());
        assert!(matches!(
            state.transcript.messages.as_slice(),
            [
                ChatMessage::Assistant(history),
                ChatMessage::System { text: label, .. },
                ChatMessage::User(prompt),
            ] if history == "hydrated"
                && label == "loaded history"
                && prompt == "follow up"
        ));
        assert_eq!(state.status, AppStatus::Running);

        owner.handle(
            attached(
                active,
                TuiEvent::HistoryLoaded {
                    agent_lines: Default::default(),
                    messages: vec![ChatMessage::Assistant("hydrated again".to_string())],
                    plan: None,
                    label: "loaded again".to_string(),
                },
            ),
            &mut state,
            &mut config,
            &action_tx,
            &pending,
            &mut textarea,
            &mut vim_state,
            &theme,
            &mut presentation,
        );

        assert!(action_rx.try_recv().is_err());
        assert_eq!(state.status, AppStatus::Idle);
        owner.shutdown();
    }

    #[test]
    fn stale_settings_change_nothing_and_admitted_settings_mirror_config_and_state() {
        let root = tempfile::tempdir().expect("temp root");
        let (mention_event_tx, _mention_event_rx) = mpsc::unbounded();
        let mention_search = MentionSearchManager::new(root.path().to_path_buf(), mention_event_tx);
        let mut owner = RendererRuntimeEventOwner::new(mention_search, None);
        let (action_tx, _action_rx) = mpsc::unbounded();
        let mut state = AppState::new(
            action_tx.clone(),
            "test".to_string(),
            "mock".to_string(),
            root.path().display().to_string(),
        );
        let mut config = crate::test_support::test_run_config();
        let original_model = config.model.display_name().to_string();
        let original_effort = config.reasoning_effort;
        let original_approval = config.approval_mode;
        config.active_permission_profile = Some(deepanvil_core::config::ActivePermissionProfile::new(
            "strict",
            None::<String>,
        ));
        state.reasoning_effort = original_effort;
        state.approval_mode = original_approval;
        let pending = bridge::PendingWorkflowNotifications::new();
        let theme = Theme::named(ThemeName::Dark);
        let mut textarea = TextArea::default();
        let mut vim_state = VimState::new(false);
        let mut presentation = presentation();
        let stale = SessionAttachmentId::new(1);
        let active = stale.next();
        let settings = || TuiEvent::SettingsUpdated {
            model: "deepseek-reasoner".to_string(),
            reasoning_effort: ReasoningEffort::High,
            approval_mode: ApprovalMode::FullAuto,
        };

        owner.handle(
            attached(active, TuiEvent::SessionAttachmentActivated),
            &mut state,
            &mut config,
            &action_tx,
            &pending,
            &mut textarea,
            &mut vim_state,
            &theme,
            &mut presentation,
        );
        owner.handle(
            attached(stale, settings()),
            &mut state,
            &mut config,
            &action_tx,
            &pending,
            &mut textarea,
            &mut vim_state,
            &theme,
            &mut presentation,
        );

        assert_eq!(config.model.display_name(), original_model);
        assert_eq!(config.reasoning_effort, original_effort);
        assert_eq!(config.approval_mode, original_approval);
        assert_eq!(state.model_name, "mock");
        assert_eq!(state.reasoning_effort, original_effort);
        assert_eq!(state.approval_mode, original_approval);

        owner.handle(
            attached(active, settings()),
            &mut state,
            &mut config,
            &action_tx,
            &pending,
            &mut textarea,
            &mut vim_state,
            &theme,
            &mut presentation,
        );

        assert_eq!(config.model.display_name(), "deepseek-reasoner");
        assert_eq!(config.reasoning_effort, ReasoningEffort::High);
        assert_eq!(config.approval_mode, ApprovalMode::FullAuto);
        assert_eq!(
            config.execution_profile,
            deepanvil_core::capability::ExecutionProfile::TrustedHost
        );
        assert!(config.active_permission_profile.is_none());
        assert_eq!(state.model_name, "deepseek-reasoner");
        assert_eq!(state.reasoning_effort, ReasoningEffort::High);
        assert_eq!(state.approval_mode, ApprovalMode::FullAuto);
        owner.shutdown();
    }

    #[test]
    fn the_mention_catalog_is_discovered_again_once_mcp_servers_have_connected() {
        use crate::surface_projection::{
            McpCatalogView, McpServerStatusView, McpServerView, SurfaceProjectionState,
        };

        let home = crate::test_support::isolate_deepanvil_home();
        let mut config = crate::test_support::test_run_config();
        config.cwd = Some(home.path().to_path_buf());
        config.history_mode = deepanvil_core::config::HistoryMode::Record;
        let host = deepanvil_runtime::runtime_host::RuntimeHost::start().expect("runtime host");
        let thread = host
            .start_thread(config.clone(), "mention catalog")
            .expect("runtime thread");
        let (mention_event_tx, _mention_event_rx) = mpsc::unbounded();
        let mut owner = RendererRuntimeEventOwner::new(
            MentionSearchManager::new(home.path().to_path_buf(), mention_event_tx),
            None,
        );
        let (action_tx, _action_rx) = mpsc::unbounded();
        let mut state = AppState::new(
            action_tx.clone(),
            "test".to_string(),
            "mock".to_string(),
            "/tmp".to_string(),
        );
        let pending = bridge::PendingWorkflowNotifications::new();
        let theme = Theme::named(ThemeName::Dark);
        let mut vim_state = VimState::new(false);
        let mut textarea = TextArea::default();
        let mut terminal = presentation();
        let mut handle = |owner: &mut RendererRuntimeEventOwner, event| {
            owner.handle(
                event,
                &mut state,
                &mut config,
                &action_tx,
                &pending,
                &mut textarea,
                &mut vim_state,
                &theme,
                &mut terminal,
            );
            owner.mention_search.catalog_generation()
        };
        // The thread's projections, as its MCP servers connect.
        let projection = |seq: u64, status: McpServerStatusView| {
            TuiEvent::SurfaceProjectionSynced(Box::new(SurfaceProjectionState {
