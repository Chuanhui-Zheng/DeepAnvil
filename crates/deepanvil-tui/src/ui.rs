use pulldown_cmark::{CodeBlockKind, Event, Options, Parser, Tag, TagEnd};
use ratatui::Frame;
use ratatui::layout::{Constraint, HorizontalAlignment, Layout, Position, Rect};
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{
    Block, BorderType, Borders, Clear, List, ListItem, ListState, Paragraph, Wrap,
};
use ratatui_textarea::{DataCursor, TextArea};
use std::ops::Range;
use unicode_segmentation::UnicodeSegmentation;
use unicode_width::UnicodeWidthStr;

use deepanvil_core::approval_types::ApprovalMode;
use deepanvil_core::task_types::{
    BackgroundTaskSummary, TaskActivitySummary, TaskStatus, TaskType, WorkflowAgentTaskSummary,
};
use deepanvil_core::workflow_types::{
    WorkflowAgentStatus, WorkflowDraft, WorkflowRunStatus, WorkflowSourceMutationRisk,
};
use deepanvil_file_search::SearchPhase;
use deepanvil_runtime::surface::{TaskTranscriptItem, TaskTranscriptToolStatus};
use deepanvil_runtime::{AlarmHold, AlarmsView, MAX_UNATTENDED_ALARM_WAKES};

use crate::agent_workspace::{AgentHitArea, AgentHitTarget, AgentWorkspaceRow};
use crate::chrome::{GUTTER_CONTINUATION, GUTTER_WIDTH, TAIL_ROW};
use crate::diagnostics::{DiagnosticContext, DiagnosticLevel, TuiDiagnostic};
use crate::display_text::{compact_long_text, path_for_display, truncate_to_display_width};
use crate::protocol::TaskTranscriptResult;
use crate::queued_input::QueuedPreviewSnapshot;
use crate::recap_view;
use crate::selection::{TranscriptSelection, apply_style_to_line_range};
use crate::surface_view;
use crate::syntax_highlight::highlight_code;
use crate::terminal_capabilities::TerminalColorLevel;
use crate::theme::Theme;
use crate::transcript_search::TranscriptSearchState;
use crate::transcript_state::ChatMessage;
use crate::transcript_view::{TranscriptRenderContext, viewport_paragraph};
use crate::types::{AppState, AppStatus, ApprovalDialog, ApprovalOption, BlockingLayer, PanelMode};
use crate::user_input_dialog::{UserInputDialog, UserInputDialogMode};
use crate::welcome_art::WelcomeArt;
use crate::workspace_status::{GitIdentity, compact_cwd};

/// What the user sees for the model: an unset/auto selection shows the model
/// it routes to by default, so the welcome screen and status bar never read "auto".
pub(crate) fn displayed_model_name(model_name: &str) -> &str {
    if model_name == deepanvil_core::model::AUTO_MODEL {
        deepanvil_core::model::FLASH_MODEL
    } else {
        model_name
    }
}

pub fn render(frame: &mut Frame, state: &mut AppState, textarea: &TextArea, theme: &Theme) {
    if state.viewport.frame_area.is_some() {
        state.set_frame_area(frame.area());
    } else {
        state.viewport.frame_area = Some(frame.area());
    }
    state.clear_painted_hit_targets();
    state.begin_image_render_frame();
    if state.status == AppStatus::Setup {
        render_setup(frame, state, textarea, theme);
        return;
    }

    if state.available_console_layout() != crate::console::ConsoleLayout::Off
        && let Some(surface) = state.command_surface.as_mut()
        && let Some(notice) = surface.notice.as_mut()
        && let Some(operation) = notice.strip_suffix(crate::console::CONSOLE_TOO_SMALL)
    {
        surface.notice = operation
            .strip_suffix(crate::chrome::HINT_SEPARATOR)
            .map(str::to_owned);
    }
    let layout = state.console_layout();
    if layout == crate::console::ConsoleLayout::Off {
        render_conversation_stack(
            frame,
            frame.area(),
            state,
            textarea,
            theme,
            StackOptions {
                status_line: true,
                option_row: false,
            },
        );
    } else {
        crate::console::view::render_console(frame, layout, state, textarea, theme);
    }

    if state.status == AppStatus::Idle && state.plan_approval_dialog.is_some() {
        render_plan_approval_dialog(frame, state, theme);
    }

    if state.status == AppStatus::Idle && state.recovery_prompt_visible {
        render_recovery_prompt(frame, state, theme);
    }

    if state.full_access_confirmation.is_some() {
        render_full_access_confirmation(frame, state, theme);
    }

    if state.blocking_layer() == Some(BlockingLayer::Confirm) {
        if state.rewind.is_some() {
            state.confirm_visible = crate::rewind_panel::render_rewind_dialog(frame, state, theme);
        } else if let Some(confirm) = &state.confirm {
            state.confirm_visible =
                surface_view::render_confirm(frame, confirm, state.confirm_body_scroll, theme);
        }
    }
    if let Some(viewer) = state.image_viewer.clone() {
        crate::image_preview::render_viewer(frame, &viewer, &mut state.image_renderer, theme);
    }
}

pub(crate) struct StackOptions {
    pub status_line: bool,
    pub option_row: bool,
}

pub(crate) fn render_conversation_stack(
    frame: &mut Frame,
    area: Rect,
    state: &mut AppState,
    textarea: &TextArea,
    theme: &Theme,
    options: StackOptions,
) {
    state.viewport.stack_area = Some(area);
    let footer_height = u16::from(options.status_line) + u16::from(options.option_row);
    let min_visible_height = 1 + footer_height;
    let previewing = options.option_row
        && state
            .console
            .as_ref()
            .is_some_and(|console| console.preview.active.is_some());
    let search_height = u16::from(!previewing && search_visible(state));
    let input_region =
        if crate::console::preview::saved_agent_open(state) && state.blocking_layer().is_none() {
            InputRegion::Hidden
        } else {
            input_region(state)
        };
    let show_composer_hardware_cursor =
        main_composer_hardware_cursor_visible(state) && search_height == 0;
    let composer_layout = (input_region == InputRegion::Composer)
        .then(|| composer_visual_layout(area.width, textarea, theme));
    let surface_view = (input_region == InputRegion::Surface).then(|| {
        let surface = state.command_surface.as_ref().expect("surface is open");
        crate::surfaces::view_with_theme(state, surface, area.width, Some(theme))
    });
    let mut input_height = match input_region {
        InputRegion::Hidden => 0,
        InputRegion::Surface => surface_view::surface_height(
            area.height,
            surface_view.as_ref().expect("surface view is ready"),
            state.command_surface.as_ref().expect("surface is open"),
            area.width,
        ),
        InputRegion::Composer => composer_layout
            .as_ref()
            .map(composer_input_height)
            .unwrap_or(0),
        InputRegion::Interaction => state
            .user_input_dialog
            .as_ref()
            .map(|dialog| user_input_region_height(area.width, dialog))
            .unwrap_or(0),
        InputRegion::Approval => state
            .approval_dialog
            .as_ref()
            .map(|dialog| approval_region_height(area, dialog))
            .unwrap_or(0),
    }
    .min(area.height.saturating_sub(min_visible_height + 1));

    let goal_height: u16 = if !previewing && state.current_goal().is_some() {
        3
    } else {
        0
    };
    let plan_height = if previewing {
        0
    } else if input_region == InputRegion::Surface {
        plan_panel_height(state).min(
            area.height
                .saturating_sub(goal_height + input_height + min_visible_height),
        )
    } else {
        plan_panel_height(state)
    };
    let (activity_lines, activity_targets): (Vec<_>, Vec<_>) = if previewing {
        (vec![], vec![])
    } else {
        activity_rows(state, theme, area.width).into_iter().unzip()
    };
    let queue_preview_lines = if previewing {
        vec![]
    } else {
        queued_preview_lines(state, area.width, theme)
    };
    let queue_preview_height = queue_preview_lines.len().min(3) as u16;
    if input_region == InputRegion::Surface {
        let surface = state.command_surface.as_ref().expect("surface is open");
        let view = surface_view.as_ref().expect("surface view is ready");
        let budget = area
            .height
            .saturating_sub(goal_height)
            .saturating_sub(plan_height)
            .saturating_sub(queue_preview_height)
            .saturating_sub(search_height)
            .saturating_sub(min_visible_height);
        input_height = surface_view::surface_height(
            budget.saturating_add(min_visible_height),
            view,
            surface,
            area.width,
        );
    }
    let available_activity_height = area
        .height
        .saturating_sub(goal_height)
        .saturating_sub(plan_height)
        .saturating_sub(search_height)
        .saturating_sub(input_height)
        .saturating_sub(queue_preview_height)
        .saturating_sub(min_visible_height);
    // The recap only gets the rows the activity rows leave over (after the
    // spacer), so a short terminal drops it before any activity row.
    let recap_lines = if state.panel_mode == PanelMode::Conversation {
        recap_view::strip_lines(
            state.visible_recap(),
            area.width,
            usize::from(available_activity_height.saturating_sub(1))
                .saturating_sub(activity_lines.len()),
            theme,
        )
    } else {
        Vec::new()
    };
    let desired_activity_height = 1_u16
        .saturating_add(activity_lines.len() as u16)
        .saturating_add(recap_lines.len() as u16);
    let activity_height: u16 =
        if activity_lines.is_empty() && recap_lines.is_empty() || available_activity_height < 2 {
            0
        } else {
            desired_activity_height.min(available_activity_height)
        };
    let chunks = main_layout(
        area,
        [
            goal_height,
            plan_height,
            activity_height,
            queue_preview_height,
            search_height,
            input_height,
            footer_height,
        ],
    );

    if goal_height > 0 {
        render_goal_banner(frame, chunks[0], state, theme);
    }
    if previewing {
        crate::console::preview::render(frame, chunks[1], state, theme);
    } else {
        match state.panel_mode {
            PanelMode::Conversation => render_live_messages(frame, chunks[1], state, theme),
            PanelMode::Agents => render_agents_panel(frame, chunks[1], state, theme),
        }
    }
    if plan_height > 0 {
        render_plan_panel(frame, chunks[2], state, theme);
    }
    if activity_height > 0 {
        let area = chunks[3];
        // `render_activity` leaves the area's first row blank as a spacer;
        // the recap rows follow the activity rows. Both the drawing and the
        // click targets below come from these two counts.
        let visible_rows = usize::from(area.height.saturating_sub(1));
        let activity_count = activity_lines.len().min(visible_rows);
        let recap_count = recap_lines.len().min(visible_rows - activity_count);
        let mut lines = activity_lines;
        lines.truncate(activity_count);
        lines.extend(recap_lines.into_iter().take(recap_count));
        render_activity(frame, area, &lines);
        state.agent_hit_areas.extend(
            activity_targets
                .into_iter()
                .take(activity_count)
                .enumerate()
                .filter_map(|(row, target)| {
                    Some(AgentHitArea {
                        rect: Rect::new(area.x, area.y + 1 + row as u16, area.width, 1),
                        target: target?,
                    })
                }),
        );
        if recap_count > 0 {
            state.viewport.recap_strip_area = Some(Rect::new(
                area.x,
                area.y + 1 + activity_count as u16,
                area.width,
                recap_count as u16,
            ));
        }
    }
    if queue_preview_height > 0 {
        frame.render_widget(Paragraph::new(queue_preview_lines), chunks[4]);
    }
    if search_height > 0 {
        state.viewport.search_area = Some(chunks[5]);
        render_search_bar(frame, chunks[5], state, theme);
    }
    match input_region {
        InputRegion::Hidden => {}
        InputRegion::Surface => {
            paint_command_surface(
                frame,
                chunks[6],
                None,
                state,
                surface_view.as_ref().expect("surface view is ready"),
                theme,
                false,
            );
        }
        InputRegion::Composer => {
            state.viewport.input_area = Some(chunks[6]);
            render_composer(
                frame,
                chunks[6],
                textarea,
                composer_layout.as_ref().expect("visible composer layout"),
                state,
                theme,
                show_composer_hardware_cursor,
            );
        }
        InputRegion::Interaction => {
            state.viewport.input_area = Some(chunks[6]);
            render_user_input_dialog(
                frame,
                chunks[6],
                state.user_input_dialog.as_ref().expect("dialog checked"),
                theme,
            );
        }
        InputRegion::Approval => {
            state.viewport.input_area = Some(chunks[6]);
            render_approval_panel(
                frame,
                chunks[6],
                state.approval_dialog.as_ref().expect("dialog checked"),
                theme,
            );
        }
    }
    if state.panel_mode == PanelMode::Conversation {
        render_jump_to_bottom_pill(frame, state, theme);
    }
    let footer = chunks[7];
    if options.status_line && !footer.is_empty() {
        render_status(
            frame,
            Rect::new(footer.x, footer.y, footer.width, 1),
            state,
            theme,
        );
    }
    if options.option_row && !footer.is_empty() {
        let row = Rect::new(footer.x, footer.bottom() - 1, footer.width, 1);
        state.viewport.option_row_area = Some(row);
        crate::console::view::render_option_row(frame, row, state, theme);
    }

    if state.blocking_layer().is_none()
        && !state.transcript.search.open
        && state.slash_menu.is_some()
    {
        render_slash_menu(frame, area, chunks[6], state, theme);
    }

    if state.blocking_layer().is_none()
        && !state.transcript.search.open
        && state.mention.phase.is_some()
        && state.slash_menu.is_none()
    {
        render_mention_candidates(frame, area, chunks[6], state, theme);
    }

    if composer_visible(state)
        && state.panel_mode == PanelMode::Conversation
        && state.blocking_layer().is_none()
        && state.slash_menu.is_none()
        && state.mention.phase.is_none()
        && let Some(image) = state.composer_images.preview_at_cursor(
            &crate::composer_textarea::textarea_text(textarea),
            crate::composer_textarea::textarea_cursor_byte_index(textarea),
        )
    {
        crate::image_preview::render_composer_preview(
            frame,
            chunks[1],
            &image,
            &mut state.image_renderer,
            theme,
        );
    }
}

fn render_recovery_prompt(frame: &mut Frame, state: &AppState, theme: &Theme) {
    let area = frame.area();
    let width = 72u16.min(area.width.saturating_sub(4));
    let inner_width = usize::from(width.saturating_sub(4));

    let labels = ["Continue", "Cancel operation"];
    let label_width = labels
        .iter()
        .map(|label| UnicodeWidthStr::width(*label))
        .max()
        .unwrap_or(0);
    // Pre-wrap instead of relying on `Paragraph::wrap`: the popup is sized from
    // `content.len()` below, so the row count has to be known before the popup
    // (and therefore the `Paragraph`) exists.
    let mut content: Vec<Line<'static>> = wrap_text(
        "A suspended operation can continue from its last checkpoint.",
        inner_width,
    )
    .into_iter()
    .map(|line| Line::from(Span::styled(line, Style::default().fg(theme.text))))
    .collect();
    content.push(Line::from(""));
    content.push(crate::chrome::option_line(
        theme,
        state.recovery_prompt_selected == 0,
        "1",
        labels[0],
        label_width,
        "",
        inner_width,
    ));
    content.push(crate::chrome::option_line(
        theme,
        state.recovery_prompt_selected == 1,
        "2",
        labels[1],
        label_width,
        "",
        inner_width,
    ));
    content.push(Line::from(""));
    content.push(crate::chrome::hint_line(
        theme,
        inner_width,
        &[("↑↓", "move"), ("Enter", "confirm"), ("Esc", "cancel")],
    ));

    let popup = crate::chrome::dialog_rect(area, width, content.len() as u16, 14);
    frame.render_widget(Clear, popup);
    let block = crate::chrome::panel_block(theme, "Recover operation", theme.border);
    frame.render_widget(Paragraph::new(content).block(block), popup);
}

fn main_layout(area: Rect, heights: [u16; 7]) -> [Rect; 8] {
    let [
        goal_height,
        plan_height,
        activity_height,
        queue_preview_height,
        search_height,
        input_height,
        footer_height,
    ] = heights;
    // The fixed chrome (goal banner, plan, activity line, input box, status line) MUST keep
    // its height so the input box stays pinned at the bottom; the message transcript takes
    // whatever is left. In ratatui 0.29 `Min` has the HIGHEST solver priority and `Fill` the
    // LOWEST, so giving the transcript `Min(5)` made it steal rows from the `Length` chrome
    // when the transcript overflowed — the input box got squeezed off-screen and the
    // auto-scrolled tail landed behind it. `Fill(1)` makes the transcript yield instead.
    let fixed_without_queue = goal_height
        .saturating_add(plan_height)
        .saturating_add(activity_height)
        .saturating_add(search_height)
        .saturating_add(input_height)
        .saturating_add(footer_height);
    let queue_preview_height =
        queue_preview_height.min(area.height.saturating_sub(fixed_without_queue));
    Layout::vertical([
        Constraint::Length(goal_height),
        Constraint::Fill(1),
        Constraint::Length(plan_height),
        Constraint::Length(activity_height),
        Constraint::Length(queue_preview_height),
        Constraint::Length(search_height),
        Constraint::Length(input_height),
        Constraint::Length(footer_height),
    ])
    .areas(area)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum InputRegion {
    Hidden,
    Composer,
    Interaction,
    Approval,
    Surface,
}

fn input_region(state: &AppState) -> InputRegion {
    if state.plan_approval_dialog.is_some() {
        InputRegion::Hidden
    } else if matches!(state.status, AppStatus::WaitingApproval) && state.approval_dialog.is_some()
    {
        InputRegion::Approval
    } else if state.user_input_dialog.is_some() {
        InputRegion::Interaction
    } else if state.command_surface.is_some()
        && matches!(
            state.blocking_layer(),
            Some(BlockingLayer::CommandSurface | BlockingLayer::Confirm)
        )
    {
        InputRegion::Surface
    } else {
        InputRegion::Composer
    }
}

pub(crate) fn command_surface_visible(state: &AppState) -> bool {
    input_region(state) == InputRegion::Surface
}

pub(crate) fn paint_command_surface(
    frame: &mut Frame,
    area: Rect,
    detail_area: Option<Rect>,
    state: &mut AppState,
    view: &crate::command_surface::SurfaceView,
    theme: &Theme,
    page: bool,
) {
    let focused = state.confirm.is_none();
    let surface = state.command_surface.as_mut().expect("surface is open");
    surface.painted_width = area.width;
    surface.painted_page = page;
    let geometry = surface_view::render_command_surface(
        frame,
        area,
        detail_area,
        view,
        surface,
        theme,
        focused,
    );
    surface.scroll = geometry.first_item;
    state.painted_surface_area = Some(geometry.area);
    state.surface_geometry = Some(geometry);
}

fn composer_visible(state: &AppState) -> bool {
    input_region(state) == InputRegion::Composer
}

fn main_composer_hardware_cursor_visible(state: &AppState) -> bool {
    composer_visible(state)
        && !crate::console::actions::side_has_focus(state)
        && state.blocking_layer().is_none()
}

fn search_visible(state: &AppState) -> bool {
    state.transcript.search.open
        && state.blocking_layer().is_none()
        && state.panel_mode == PanelMode::Conversation
        && matches!(
            state.status,
            AppStatus::Idle | AppStatus::Running | AppStatus::WaitingUserInput
        )
}

fn user_input_region_height(area_width: u16, dialog: &UserInputDialog) -> u16 {
    let inner_width = area_width.saturating_sub(4).max(1) as usize;
    let question_rows = wrap_text(dialog.question(), inner_width).len().max(1) as u16;
    let header_rows = u16::from(dialog.question_count() == 1);
    let navigation_rows = u16::from(dialog.question_count() > 1) * 2;
    let content_rows = match dialog.mode() {
        UserInputDialogMode::Choices => {
            let stacked_preview = if area_width < 72 {
                dialog
                    .selected_preview()
                    .map_or(0, |preview| preview.lines().count().clamp(1, 4) as u16 + 1)
            } else {
                0
            };
            dialog.choices().len() as u16 + 1 + stacked_preview
        }
        UserInputDialogMode::CustomAnswer { value } | UserInputDialogMode::Chat { value } => {
            wrap_text(value, inner_width.saturating_sub(4)).len().max(1) as u16 + 1
        }
        UserInputDialogMode::ConfirmUnanswered { .. } => 4,
    };
    (2 + header_rows + navigation_rows + question_rows + 1 + content_rows + 2).clamp(8, 18)
}

fn render_user_input_dialog(
    frame: &mut Frame,
    area: Rect,
    dialog: &UserInputDialog,
    theme: &Theme,
) {
    if area.is_empty() {
        return;
    }
    let block = Block::default()
        .borders(Borders::ALL)
        .border_type(BorderType::Rounded)
        .border_style(Style::default().fg(theme.border));
    let inner = block.inner(area);
    frame.render_widget(block, area);
    if inner.is_empty() {
        return;
    }

    let mut y = inner.y;
    if dialog.question_count() == 1 {
        frame.render_widget(
            Paragraph::new(Span::styled(
                format!(" ◆ {} · 1/1", dialog.header()),
                Style::default()
                    .fg(theme.border)
                    .add_modifier(Modifier::BOLD),
            )),
            Rect::new(inner.x, y, inner.width, 1),
        );
        y = y.saturating_add(1);
    } else {
        let mut tabs = Vec::new();
        let question_tabs = dialog.question_tabs().collect::<Vec<_>>();
        let position = format!(
            " {}/{} ",
            dialog.active_index() + 1,
            dialog.question_count()
        );
        let expanded_width = question_tabs
            .iter()
            .map(|(header, _)| UnicodeWidthStr::width(*header) + 4)
            .sum::<usize>()
            + UnicodeWidthStr::width(" ⏎ Submit ")
            + UnicodeWidthStr::width(position.as_str());
        if expanded_width > inner.width as usize {
            let answered = question_tabs
                .iter()
                .filter(|(_, answered)| *answered)
                .count();
            tabs.push(Span::styled(
                format!(
                    " ▸ {} · {}/{} ",
                    dialog.header(),
                    dialog.active_index() + 1,
                    dialog.question_count()
                ),
                Style::default()
                    .fg(theme.border)
                    .add_modifier(Modifier::BOLD),
            ));
            tabs.push(Span::styled(
                format!(" {answered}/{} answered ", dialog.question_count()),
                Style::default().fg(theme.muted),
            ));
        } else {
            for (index, (header, answered)) in question_tabs.into_iter().enumerate() {
                let marker = if index == dialog.active_index() {
                    "▸"
                } else if answered {
                    "✓"
                } else {
                    "○"
                };
                let style = if index == dialog.active_index() {
                    Style::default()
                        .fg(theme.border)
                        .add_modifier(Modifier::BOLD)
                } else if answered {
                    Style::default().fg(theme.success)
                } else {
                    Style::default().fg(theme.muted)
                };
                tabs.push(Span::styled(format!(" {marker} {header} "), style));
            }
        }
        tabs.push(Span::styled(
            if dialog.all_answered() {
                " ⏎ Submit "
            } else {
                " ○ Submit "
            },
            Style::default().fg(if dialog.all_answered() {
                theme.success
            } else {
                theme.muted
            }),
        ));
        if expanded_width <= inner.width as usize {
            tabs.push(Span::styled(position, Style::default().fg(theme.muted)));
        }
        frame.render_widget(
            Paragraph::new(Line::from(tabs)),
            Rect::new(inner.x, y, inner.width, 1),
        );
        y = y.saturating_add(1);
        frame.render_widget(
            Paragraph::new(Span::styled(
                "─".repeat(inner.width as usize),
                Style::default().fg(theme.muted),
            )),
            Rect::new(inner.x, y, inner.width, 1),
        );
        y = y.saturating_add(1);
    }

    let available_above_footer = inner.bottom().saturating_sub(y).saturating_sub(1);
    let question_lines = wrap_text(dialog.question(), inner.width.saturating_sub(2) as usize);
    let question_height = (question_lines.len() as u16).min(available_above_footer);
    if question_height > 0 {
        frame.render_widget(
            Paragraph::new(
                question_lines
                    .into_iter()
                    .map(|line| Line::from(Span::styled(line, Style::default().fg(theme.text))))
                    .collect::<Vec<_>>(),
            ),
            Rect::new(
                inner.x + 1,
                y,
                inner.width.saturating_sub(2),
                question_height,
            ),
        );
        y = y.saturating_add(question_height).saturating_add(1);
    }

    let footer_y = inner.bottom().saturating_sub(1);
    let content_height = footer_y.saturating_sub(y);
    let content = Rect::new(
        inner.x + 1,
        y,
        inner.width.saturating_sub(2),
        content_height,
    );
    match dialog.mode() {
        UserInputDialogMode::Choices => render_user_input_choices(frame, content, dialog, theme),
        UserInputDialogMode::CustomAnswer { value } => {
            render_user_input_text_mode(frame, content, "Custom answer", value, theme)
        }
        UserInputDialogMode::Chat { value } => {
            render_user_input_text_mode(frame, content, "Chat about this", value, theme)
        }
        UserInputDialogMode::ConfirmUnanswered { .. } => {
            render_user_input_unanswered_confirmation(frame, content, dialog, theme)
        }
    }

    let footer = match dialog.mode() {
        UserInputDialogMode::Choices if dialog.multi_select() => {
            "↑↓ select · Space toggle · ←/→ questions · Enter confirm · Ctrl+T chat".to_string()
        }
        UserInputDialogMode::Choices if dialog.choices().is_empty() => {
            "Type a custom answer · Ctrl+T chat · Esc cancel".to_string()
        }
        UserInputDialogMode::Choices => format!(
            "↑↓ select · 1-{} pick · ←/→ questions · Enter next · Ctrl+T chat",
            dialog.choices().len()
        ),
        UserInputDialogMode::CustomAnswer { .. } => "Enter save answer · Esc choices".to_string(),
        UserInputDialogMode::Chat { .. } => "Enter send to agent · Esc choices".to_string(),
        UserInputDialogMode::ConfirmUnanswered { .. } => {
            "↑↓ select · Enter confirm · Esc back".to_string()
        }
    };
    frame.render_widget(
        Paragraph::new(Span::styled(footer, Style::default().fg(theme.muted))),
        Rect::new(inner.x + 1, footer_y, inner.width.saturating_sub(2), 1),
    );
}

fn render_user_input_choices(
    frame: &mut Frame,
    area: Rect,
    dialog: &UserInputDialog,
    theme: &Theme,
) {
    let preview = dialog.selected_preview();
    let show_preview = preview.is_some() && !dialog.multi_select() && area.width >= 72;
    let (choices_area, preview_area) = if show_preview {
