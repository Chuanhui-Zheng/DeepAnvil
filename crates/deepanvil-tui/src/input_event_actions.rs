use std::time::Instant;

use crossbeam_channel as mpsc;
use crossterm::event::{Event, MouseButton, MouseEventKind};
use ratatui_textarea::TextArea;

use deepanvil_core::config::RunConfig;

use crate::agent_workspace::{AgentHitTarget, AgentWorkspaceRow};
use crate::clipboard_image::{ImagePasteRequest, image_paths_from_paste};
use crate::composer_image_actions::begin_image_paste;
use crate::composer_input_actions::refresh_input_menus;
use crate::composer_textarea::{insert_composer_paste, insert_pasted_text};
use crate::selection::{SelectionGranularity, TranscriptSelection};
use crate::terminal_presentation::TerminalPresentation;
use crate::types::{AppState, AppStatus, BlockingLayer, PanelMode};

#[derive(Debug, PartialEq)]
pub(crate) enum BatchedInputEvent {
    #[cfg(test)]
    ScrollLines(i32),
    ScrollAt {
        lines: i32,
        column: u16,
        row: u16,
    },
    Event(Event),
}

/// Whether an input event is worth queueing at all.
///
/// crossterm's `EnableMouseCapture` turns on any-motion tracking (mode 1003),
/// so the terminal reports pointer movement with NO button held. DeepAnvil has no
/// hover UI, and the event-loop iteration marks the frame dirty for every
/// queued event — merely gliding the mouse across the window would redraw at
/// full frame rate. Drop motion events at intake instead.
pub(crate) fn should_queue_input_event(event: &Event) -> bool {
    !matches!(
        event,
        Event::Mouse(mouse) if mouse.kind == MouseEventKind::Moved
    )
}

pub(crate) fn consume_focus_event(event: &Event, presentation: &mut TerminalPresentation) -> bool {
    match event {
        Event::FocusGained => {
            presentation.set_focused(true);
            true
        }
        Event::FocusLost => {
            presentation.set_focused(false);
            true
        }
        _ => false,
    }
}

#[cfg(test)]
mod focus_tests {
    use crossterm::event::{Event, KeyCode, KeyEvent, KeyModifiers};

    use super::consume_focus_event;
    use crate::terminal_presentation::{TerminalPresentation, TerminalPresentationProfile};

    fn presentation() -> TerminalPresentation {
        TerminalPresentation::new(
            true,
            TerminalPresentationProfile {
                osc9_supported: true,
                tmux_passthrough: false,
            },
        )
    }

    #[test]
    fn consume_focus_event_updates_only_presentation_focus() {
        let mut presentation = presentation();
        presentation.set_focused(false);

        assert!(consume_focus_event(&Event::FocusGained, &mut presentation));
        assert!(presentation.is_focused());
        assert!(consume_focus_event(&Event::FocusLost, &mut presentation));
        assert!(!presentation.is_focused());
        assert!(!consume_focus_event(
            &Event::Key(KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE)),
            &mut presentation
        ));
        assert!(!presentation.is_focused());
    }
}

#[cfg(test)]
mod search_paste_tests {
    use crossterm::event::Event;
    use ratatui_textarea::TextArea;

    use super::handle_paste_event;
    use crate::composer_textarea::textarea_text;
    use crate::test_support::test_run_config;
    use crate::types::AppState;

    #[test]
    fn search_paste_updates_query_without_touching_composer() {
        let (tx, _rx) = crossbeam_channel::unbounded();
        let mut state = AppState::new(
            tx.clone(),
            "test".to_string(),
            "mock".to_string(),
            "/tmp".to_string(),
        );
        state.open_transcript_search();
        let config = test_run_config();
        let mut textarea = TextArea::from(["composer"]);

        assert!(handle_paste_event(
            &Event::Paste("one\r\ntwo".to_string()),
            &mut state,
            &config,
            &tx,
            &mut textarea,
        ));

        assert_eq!(state.transcript.search.query(), "one two");
        assert_eq!(textarea_text(&textarea), "composer");
        assert!(state.pending_pastes.is_empty());
    }
}

#[cfg(test)]
mod image_path_paste_tests {
    use crossterm::event::Event;
    use ratatui_textarea::TextArea;

    use super::handle_paste_event;
    use crate::clipboard_image::ImagePasteRequest;
    use crate::protocol::UserAction;
    use crate::test_support::test_run_config;
    use crate::types::AppState;

    #[test]
    fn pasted_image_path_routes_to_background_attachment_reader() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("screen shot.png");
        std::fs::write(&path, b"\x89PNG\r\n\x1a\n").unwrap();
        let (tx, rx) = crossbeam_channel::unbounded();
        let mut state = AppState::new(
            tx.clone(),
            "test".to_string(),
            deepanvil_core::model::VISION_MODEL.to_string(),
            root.path().display().to_string(),
        );
        let mut textarea = TextArea::from(["caption"]);

        assert!(handle_paste_event(
            &Event::Paste(format!("'{}'", path.display())),
            &mut state,
            &test_run_config(),
            &tx,
            &mut textarea,
        ));

        assert!(matches!(
            rx.try_recv(),
            Ok(UserAction::PasteImages {
                request: ImagePasteRequest::Paths(paths),
                ..
            }) if paths == vec![path]
        ));
        assert_eq!(textarea.lines(), &["caption".to_string()]);
    }
}

#[cfg(test)]
mod running_paste_tests {
    use crossterm::event::Event;
    use deepanvil_core::config::ThemeName;
    use ratatui_textarea::TextArea;

    use super::handle_paste_event;
    use crate::composer_textarea::textarea_text;
    use crate::queued_input_actions::{enqueue_composer_follow_up, restore_latest_queued_message};
    use crate::test_support::test_run_config;
    use crate::theme::Theme;
    use crate::types::AppState;
    use crate::vim::VimState;

    #[test]
    #[ignore = "legacy local queue admission shim removed"]
    fn running_large_paste_queues_placeholder_and_restores_payload() {
        let (tx, _rx) = crossbeam_channel::unbounded();
        let mut state = AppState::new(
            tx.clone(),
            "test".to_string(),
            "mock".to_string(),
            "/tmp".to_string(),
        );
        state.enter_running();
        let config = test_run_config();
        let theme = Theme::named(ThemeName::Dark);
        let mut vim = VimState::new(false);
        let mut textarea = TextArea::default();
        let pasted = "secret payload\n".repeat(100);

        assert!(handle_paste_event(
            &Event::Paste(pasted.clone()),
            &mut state,
            &config,
            &tx,
            &mut textarea,
        ));
        let placeholder = textarea_text(&textarea);
        assert!(placeholder.starts_with("[Pasted Content "));

        assert!(enqueue_composer_follow_up(
            &mut state,
            &mut textarea,
            &mut vim,
            &theme,
        ));
        state.set_status(crate::types::AppStatus::Idle);
        assert!(state.begin_next_queued_message().is_some());
        state.commit_queued_submission_admission();
        assert_eq!(state.input_history.last().unwrap(), pasted.trim());
        state.fail_queued_submission_dispatch("follow-up action queue is full".to_string());
        state.set_status(crate::types::AppStatus::Running);
        assert!(restore_latest_queued_message(&mut state, &tx,));
        assert_eq!(textarea_text(&textarea), placeholder);
        assert_eq!(state.pending_pastes.len(), 1);
        assert_eq!(state.pending_pastes[0].1, pasted);
    }
}

pub(crate) fn handle_resize_event(ev: &Event, state: &mut AppState) -> bool {
    let Event::Resize(width, height) = *ev else {
        return false;
    };
    state.clear_painted_hit_targets();
    state.set_frame_area(ratatui::layout::Rect::new(0, 0, width, height));
    true
}

#[cfg(test)]
pub(crate) fn coalesce_input_events<Region: Eq>(
    events: impl IntoIterator<Item = Event>,
    wheel_step: i32,
    region_at: impl Fn(u16, u16) -> Region,
) -> Vec<BatchedInputEvent> {
    coalesce_input_events_with_offsets(events, wheel_step, region_at)
        .into_iter()
        .map(|(_, event)| event)
        .collect()
}

pub(crate) fn coalesce_input_events_with_offsets<Region: Eq>(
    events: impl IntoIterator<Item = Event>,
    wheel_step: i32,
    region_at: impl Fn(u16, u16) -> Region,
) -> Vec<(usize, BatchedInputEvent)> {
    let mut batched = Vec::new();
    let mut pending_scroll = 0i32;
    let mut pending_position = None::<(usize, u16, u16)>;

    let flush_scroll = |batched: &mut Vec<_>, pending: &mut i32, position: &mut Option<_>| {
        if let Some((offset, column, row)) = position.take() {
            batched.push((
                offset,
                BatchedInputEvent::ScrollAt {
                    lines: *pending,
                    column,
                    row,
                },
            ));
            *pending = 0;
        }
    };

    for (index, event) in events.into_iter().enumerate() {
        let offset = index + 1;
        match event {
            Event::Mouse(mouse)
                if matches!(
                    mouse.kind,
                    MouseEventKind::ScrollUp | MouseEventKind::ScrollDown
                ) =>
            {
                let delta = if mouse.kind == MouseEventKind::ScrollUp {
                    -wheel_step
                } else {
                    wheel_step
                };
                if pending_scroll.signum() != delta.signum()
                    || pending_position.is_some_and(|(_, x, y)| {
                        region_at(x, y) != region_at(mouse.column, mouse.row)
                    })
                {
                    flush_scroll(&mut batched, &mut pending_scroll, &mut pending_position);
                }
                pending_scroll = pending_scroll.saturating_add(delta);
                pending_position = Some((offset, mouse.column, mouse.row));
            }
            event => {
                flush_scroll(&mut batched, &mut pending_scroll, &mut pending_position);
                batched.push((offset, BatchedInputEvent::Event(event)));
            }
        }
    }
    flush_scroll(&mut batched, &mut pending_scroll, &mut pending_position);
    batched
}

pub(crate) fn handle_scroll_lines(state: &mut AppState, lines: i32, now: Instant) {
    let steps = ((lines.unsigned_abs() as usize) / 3).max(1);
    let upward = lines < 0;

    // The wheel goes to the open layer before any conversation content.
    match state.blocking_layer() {
        Some(BlockingLayer::ImageViewer) => {
            if let Some(viewer) = state.image_viewer.as_mut() {
                for _ in 0..steps {
                    if upward {
                        viewer.zoom_in();
                    } else {
                        viewer.zoom_out();
                    }
                }
            }
        }
        Some(BlockingLayer::CommandSurface) => {
            let steps = steps as isize;
            crate::command_surface_actions::scroll_command_surface(
                state,
                if upward { -steps } else { steps },
            );
        }
        Some(BlockingLayer::PlanApproval) => {
            if upward {
                state.scroll_up(steps);
            } else {
                state.scroll_down(steps);
            }
        }
        Some(_) => {}
        None => scroll_conversation(state, lines, now),
    }
}

pub(crate) fn scroll_conversation(state: &mut AppState, lines: i32, now: Instant) {
    let steps = ((lines.unsigned_abs() as usize) / 3).max(1);
    let upward = lines < 0;
    if let Some(menu) = state.slash_menu.as_mut() {
        for _ in 0..steps {
            if upward {
                menu.selected = menu.selected.saturating_sub(1);
            } else if menu.selected + 1 < menu.items.len() {
                menu.selected += 1;
            }
        }
        return;
    }
    if state.mention.phase.is_some() && !state.mention.candidates.is_empty() {
        for _ in 0..steps {
            if upward {
                state.mention.selected = state.mention.selected.saturating_sub(1);
            } else {
                let max = state.mention.candidates.len().saturating_sub(1);
                if state.mention.selected < max {
                    state.mention.selected += 1;
                }
            }
        }
        crate::mention_menu_actions::mark_manual_selection(state);
        return;
    }
    match state.panel_mode {
        PanelMode::Agents => {
            for _ in 0..steps {
                if upward {
                    state.select_previous_agent();
                } else {
                    state.select_next_agent();
                }
            }
        }
        PanelMode::Conversation => {
            if !state.accepts_mouse_scroll_at(now) {
                return;
            }
            if upward {
                state.scroll_up(lines.unsigned_abs().min(u16::MAX as u32) as u16);
            } else {
                state.scroll_down((lines as u32).min(u16::MAX as u32) as u16);
            }
        }
    }
}

pub(crate) fn handle_paste_event(
    ev: &Event,
    state: &mut AppState,
    config: &RunConfig,
    action_tx: &mpsc::Sender<crate::protocol::UserAction>,
    textarea: &mut TextArea,
) -> bool {
    let Event::Paste(pasted) = ev else {
        return false;
    };
    match state.blocking_layer() {
        Some(BlockingLayer::Setup) if state.setup_step == 1 => {
            insert_pasted_text(textarea, pasted);
            return true;
        }
        Some(BlockingLayer::CommandSurface) => {
            crate::command_surface_actions::paste_into_command_surface(state, pasted);
            return true;
        }
        Some(BlockingLayer::Questionnaire) => {
            return state
                .user_input_dialog
                .as_mut()
                .is_some_and(|dialog| dialog.insert_paste(pasted));
        }
        Some(BlockingLayer::FullAccess | BlockingLayer::Confirm) => {
            return true;
        }
        _ => {}
    }
    if state.transcript.search.open {
        state.transcript.search.insert_paste(pasted);
        state.refresh_transcript_search();
        return true;
    }
    match state.status {
        AppStatus::Idle | AppStatus::Running => {
            if let Some(paths) = image_paths_from_paste(pasted) {
                return begin_image_paste(state, action_tx, ImagePasteRequest::Paths(paths));
            }
            if insert_composer_paste(textarea, &mut state.pending_pastes, pasted) {
                state.reset_history_navigation();
                refresh_input_menus(textarea, state, config);
            }
        }
        AppStatus::WaitingUserInput => {
            if insert_composer_paste(textarea, &mut state.pending_pastes, pasted) {
                state.reset_history_navigation();
                refresh_input_menus(textarea, state, config);
            }
        }
        _ => {}
    }
    true
}

/// How a mouse event was consumed.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum MouseFlow {
    /// Not a mouse event at all; fall through to key handling.
    NotMouse,
    /// Consumed by the mouse layer.
    Handled,
    /// A click confirmed the focused list row (approval option, session,
    /// menu item). The caller should run the same path a real Enter takes.
    SyntheticEnter,
    /// A click on a subagent in the agents dock, or on the selected one in the
    /// Agents panel: open it as Enter on it does.
    OpenAgent(String),
    /// A click on the dock's Main row: back to the main conversation.
    ReturnToMain,
}

pub(crate) fn handle_mouse_event(
    ev: &Event,
    state: &mut AppState,
    textarea: &mut TextArea,
    now: Instant,
) -> MouseFlow {
    let Event::Mouse(mouse) = ev else {
        return MouseFlow::NotMouse;
    };
    let layer = state.blocking_layer();
    if layer == Some(BlockingLayer::CommandSurface) {
        match mouse.kind {
            MouseEventKind::Down(MouseButton::Left)
                if crate::command_surface_actions::click_command_surface(
                    state,
                    mouse.column,
                    mouse.row,
                ) =>
            {
                return MouseFlow::SyntheticEnter;
            }
            MouseEventKind::ScrollUp | MouseEventKind::ScrollDown => {
                let inside = state.surface_geometry.as_ref().is_some_and(|geometry| {
                    geometry
                        .area
                        .contains(ratatui::layout::Position::new(mouse.column, mouse.row))
                });
                if inside {
                    handle_scroll_lines(
                        state,
                        if mouse.kind == MouseEventKind::ScrollUp {
                            -3
                        } else {
                            3
                        },
                        now,
                    );
                }
            }
            _ => {}
        }
        return MouseFlow::Handled;
    }
    if let Some(layer) = layer {
        state.viewport.selection = None;
        state.viewport.drag_edge_scroll = None;
        state.viewport.composer_mouse_selecting = false;
        match mouse.kind {
            MouseEventKind::ScrollUp | MouseEventKind::ScrollDown => {}
            MouseEventKind::Down(MouseButton::Left)
                if matches!(
                    layer,
                    BlockingLayer::PlanApproval | BlockingLayer::Approval | BlockingLayer::Recovery
                ) => {}
            _ => return MouseFlow::Handled,
        }
    }
    match mouse.kind {
        MouseEventKind::ScrollUp | MouseEventKind::ScrollDown => {
            let lines = if mouse.kind == MouseEventKind::ScrollUp {
                -3
            } else {
                3
            };
            handle_scroll_lines(state, lines, now);
        }
        MouseEventKind::Down(MouseButton::Left) => {
            const MULTI_CLICK_WINDOW: std::time::Duration = std::time::Duration::from_millis(400);
            state.viewport.drag_edge_scroll = None;

            if layer.is_none()
                && state.panel_mode == PanelMode::Conversation
                && !crate::ui::composer_popup_contains(state, mouse.column, mouse.row)
                && let Some(image) = state
                    .image_hit_areas
                    .iter()
                    .find(|hit| {
                        hit.rect
                            .contains(ratatui::layout::Position::new(mouse.column, mouse.row))
                    })
                    .map(|hit| hit.target.clone())
            {
                state.viewport.selection = None;
                match image {
                    crate::image_preview::ImageHitTarget::Image(image) => {
                        state.pending_tool_image_call_id = None;
                        match crate::image_preview::ImageViewerState::open(image) {
                            Ok(viewer) => state.image_viewer = Some(viewer),
                            Err(error) => state
                                .push_message(crate::transcript_state::ChatMessage::Error(error)),
                        }
                    }
                    crate::image_preview::ImageHitTarget::ToolResult { call_id } => {
                        state.pending_tool_image_call_id = Some(call_id.clone());
                        let _ = state
                            .event_tx
                            .send(crate::protocol::UserAction::OpenToolImages { call_id });
                    }
                }
                return MouseFlow::Handled;
            }

            if layer == Some(BlockingLayer::PlanApproval) {
                state.viewport.selection = None;
                if let Some(index) =
                    crate::ui::plan_approval_option_hit_index(state, mouse.column, mouse.row)
                    && let Some(dialog) = state.plan_approval_dialog.as_mut()
                {
                    if dialog.selected == index {
                        return MouseFlow::SyntheticEnter;
                    }
                    dialog.selected = index;
                }
                return MouseFlow::Handled;
            }

            // Modal approval dialog: clicks select options, a click on the
            // already-selected option confirms it, anywhere else is inert.
            // (Two-step so a stray click can never approve a command.)
            if layer == Some(BlockingLayer::Approval) {
                state.viewport.selection = None;
                if let Some(index) =
                    crate::ui::approval_option_hit_index(state, mouse.column, mouse.row)
                    && let Some(dialog) = state.approval_dialog.as_mut()
                {
                    if dialog.selected == index {
                        return MouseFlow::SyntheticEnter;
                    }
                    dialog.selected = index;
                }
                return MouseFlow::Handled;
            }

            // Popup menus over the composer: click selects, click on the
            // selection accepts. Clicks outside their popups fall through.
            // (The hit-tests are mutually exclusive: the mention popup only
            // renders — and only hits — while no slash menu is open.)
            if state.slash_menu.is_some()
                && let Some(index) = crate::ui::slash_menu_hit_index(state, mouse.column, mouse.row)
            {
                let menu = state.slash_menu.as_mut().expect("checked above");
                let selected = menu.selected == index;
                menu.selected = index;
                if selected {
                    return MouseFlow::SyntheticEnter;
                }
                return MouseFlow::Handled;
            }
            if state.mention.phase.is_some()
                && let Some(index) =
                    crate::ui::mention_menu_hit_index(state, mouse.column, mouse.row)
            {
                let confirm = state.mention.selected == index;
                state.mention.selected = index;
                crate::mention_menu_actions::mark_manual_selection(state);
                if confirm {
                    return MouseFlow::SyntheticEnter;
                }
                return MouseFlow::Handled;
            }
            // The rest of a popup, its border and hint row, is still the
            // popup: a click there must not reach the row drawn underneath.
            if crate::ui::composer_popup_contains(state, mouse.column, mouse.row) {
                state.viewport.selection = None;
                state.viewport.last_left_click = None;
                return MouseFlow::Handled;
            }

            if layer.is_none() && state.console_layout() != crate::console::ConsoleLayout::Off {
                let pos = ratatui::layout::Position::new(mouse.column, mouse.row);
                if state
                    .viewport
                    .option_row_location_area
                    .is_some_and(|area| area.contains(pos))
                {
                    state.viewport.selection = None;
                    state.viewport.last_left_click = None;
                    crate::surfaces::work_location::open(state);
                    return MouseFlow::Handled;
                }
                if state
                    .viewport
                    .option_row_area
                    .is_some_and(|area| area.contains(pos))
                {
                    state.viewport.selection = None;
                    state.viewport.last_left_click = None;
                    crate::surfaces::model_mode::open(state, 0);
                    return MouseFlow::Handled;
                }
                if state
                    .console
                    .as_ref()
                    .and_then(|console| console.top_bar_branch_area)
                    .is_some_and(|area| area.contains(pos))
                {
                    state.viewport.selection = None;
                    state.viewport.last_left_click = None;
                    if crate::worktrees::deepanvil_worktree_of(std::path::Path::new(
                        &state.workspace_path,
                    ))
                    .is_some()
                    {
                        crate::surfaces::work_location::open(state);
                    } else {
                        crate::surfaces::work_location::open_branches(state);
                    }
                    return MouseFlow::Handled;
                }
            }

            // A click on the recap strip opens the full text.
            if matches!(
                state.visible_recap(),
                crate::types::RecapState::Ready { .. }
            ) && state.viewport.recap_strip_area.is_some_and(|area| {
                area.contains(ratatui::layout::Position::new(mouse.column, mouse.row))
            }) {
                state.show_recap_in_transcript();
                state.viewport.selection = None;
                state.viewport.last_left_click = None;
                return MouseFlow::Handled;
            }

            // Composer: a click moves the cursor and starts a (potential)
            // in-composer drag selection.
            if matches!(
                state.status,
                AppStatus::Idle | AppStatus::WaitingUserInput | AppStatus::Setup
            ) && let Some(area) = state.viewport.input_area
                && let Some((row, col)) =
                    crate::ui::composer_click_target(textarea, area, mouse.column, mouse.row)
            {
                textarea.cancel_selection();
                textarea.move_cursor(ratatui_textarea::CursorMove::Jump(row, col));
                let text = crate::composer_textarea::textarea_text(textarea);
                let cursor = crate::composer_textarea::textarea_cursor_byte_index(textarea);
                if let Some(image) = state
                    .composer_images
                    .activatable_preview_at_cursor(&text, cursor)
                {
                    state.pending_tool_image_call_id = None;
                    match crate::image_preview::ImageViewerState::open(image) {
                        Ok(viewer) => state.image_viewer = Some(viewer),
                        Err(error) => {
                            state.push_message(crate::transcript_state::ChatMessage::Error(error));
                        }
                    }
                    state.viewport.composer_mouse_selecting = false;
                    state.viewport.last_left_click = None;
                    return MouseFlow::Handled;
                }
                textarea.start_selection();
                state.viewport.composer_mouse_selecting = true;
                state.viewport.last_left_click = None;
                return MouseFlow::Handled;
            }

            // The agents dock under the transcript and the Agents panel's
            // list: a subagent opens with one click in the dock, a panel row
            // is selected by the first click and opened by the next, and
            // Main leads back to the main conversation. Barred while a
            // decision is on screen, like the transcript's click targets.
            if layer.is_none()
                && let Some(target) = state
                    .agent_hit_areas
                    .iter()
                    .find(|hit| {
                        (!hit.target.is_dock_target() || state.conversation_includes_dock())
                            && hit
                                .rect
                                .contains(ratatui::layout::Position::new(mouse.column, mouse.row))
                    })
                    .map(|hit| hit.target.clone())
            {
                state.viewport.selection = None;
                state.viewport.last_left_click = None;
                return match target {
                    AgentHitTarget::Workspace => {
                        state.show_agents();
                        MouseFlow::Handled
                    }
                    AgentHitTarget::Main | AgentHitTarget::DockMain => MouseFlow::ReturnToMain,
                    AgentHitTarget::BackgroundApproval => {
                        // Opening it takes over the status line, so not
                        // over a running turn.
                        if state.status == AppStatus::Idle {
                            state.open_pending_background_approval_dialog();
                        }
                        MouseFlow::Handled
                    }
                    AgentHitTarget::DockAgent(task_id) => {
                        state.agent_dock_selected_task_id = Some(task_id.clone());
                        MouseFlow::OpenAgent(task_id)
                    }
                    AgentHitTarget::WorkspaceRow(index) => {
                        if state.agent_selected_index() != index {
                            state.select_agent_workspace_row(index);
                            return MouseFlow::Handled;
                        }
                        match state.selected_agent_row() {
                            Some(AgentWorkspaceRow::Subagent { task, .. }) => {
                                MouseFlow::OpenAgent(task.id.clone())
                            }
                            _ => MouseFlow::Handled,
