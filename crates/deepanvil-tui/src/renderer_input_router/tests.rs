use std::io;
#[cfg(unix)]
use std::os::unix::fs::symlink;
#[cfg(windows)]
use std::os::windows::fs::symlink_dir as symlink;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crossbeam_channel as mpsc;
use crossterm::event::{
    Event, KeyCode, KeyEvent, KeyModifiers, MouseButton, MouseEvent, MouseEventKind,
};
use ratatui::layout::Rect;
use ratatui_textarea::{Input, Key, TextArea};

use deepanvil_core::approval_types::ApprovalMode;
use deepanvil_core::config::{RunConfig, ThemeName, VimInsertEscapeSequence};
use deepanvil_runtime::history::SessionTranscript;

use super::RendererInputRouter;
use crate::composer_textarea::textarea_text;
use crate::input_event_actions::BatchedInputEvent;
use crate::protocol::{
    TuiEvent, TuiInteractionKey, TuiInteractionKind, TuiInteractionResponse, UserAction,
};
use crate::selection::{SelectionGranularity, SelectionPos, TranscriptSelection};
use crate::terminal_presentation::{TerminalPresentation, TerminalPresentationProfile};
use crate::test_support::test_run_config;
use crate::theme::Theme;
use crate::types::{AppState, AppStatus, PlanApprovalDialog};
use crate::vim::{VimMode, VimState};

struct Fixture {
    state: AppState,
    config: RunConfig,
    shared_config: Arc<Mutex<RunConfig>>,
    action_tx: mpsc::Sender<UserAction>,
    action_rx: mpsc::Receiver<UserAction>,
    preloaded: Arc<Mutex<Option<SessionTranscript>>>,
    textarea: TextArea<'static>,
    vim: VimState,
    theme: Theme,
    presentation: TerminalPresentation,
    initial_prompt: Option<String>,
}

impl Fixture {
    fn new() -> Self {
        let config = test_run_config();
        let shared_config = Arc::new(Mutex::new(config.clone()));
        let (action_tx, action_rx) = mpsc::unbounded();
        Self {
            state: AppState::new(
                action_tx.clone(),
                "test".to_string(),
                "mock".to_string(),
                "/tmp".to_string(),
            ),
            config,
            shared_config,
            action_tx,
            action_rx,
            preloaded: Arc::new(Mutex::new(None)),
            textarea: TextArea::default(),
            vim: VimState::new(false),
            theme: Theme::named(ThemeName::Dark),
            presentation: TerminalPresentation::new(
                true,
                TerminalPresentationProfile {
                    osc9_supported: true,
                    tmux_passthrough: false,
                },
            ),
            initial_prompt: None,
        }
    }

    fn route(
        &mut self,
        input: BatchedInputEvent,
        now: Instant,
        clear_terminal: impl FnMut() -> io::Result<()>,
    ) -> io::Result<Option<i32>> {
        RendererInputRouter::new(
            &mut self.state,
            &mut self.config,
            &self.shared_config,
            &self.action_tx,
            &self.preloaded,
            &mut self.textarea,
            &mut self.vim,
            &self.theme,
            &mut self.presentation,
            &self.initial_prompt,
        )
        .route(input, now, clear_terminal)
    }

    fn seed_pending_insert_escape(&mut self, now: Instant) {
        let sequence = VimInsertEscapeSequence::parse("jj").expect("valid sequence");
        self.config.vim_mode = true;
        self.config.vim_insert_escape = Some(sequence.clone());
        *self.shared_config.lock().expect("shared config") = self.config.clone();
        self.vim = VimState::with_insert_escape(true, Some(sequence));
        self.vim.mode = VimMode::Insert;
        self.vim.handle_at(
            Input {
                key: Key::Char('j'),
                ctrl: false,
                alt: false,
                shift: false,
            },
            &mut self.textarea,
            &self.theme,
            now,
        );
        self.vim.seed_pending_count_for_test();
    }
}

fn mouse_down(column: u16, row: u16) -> Event {
    Event::Mouse(MouseEvent {
        kind: MouseEventKind::Down(MouseButton::Left),
        column,
        row,
        modifiers: KeyModifiers::NONE,
    })
}

#[test]
fn esc_with_nothing_to_backtrack_shows_a_temporary_composer_hint() {
    for console in [false, true] {
        let mut fixture = Fixture::new();
        fixture.state.status = AppStatus::Idle;
        fixture.state.console = console.then(|| crate::console::ConsoleState {
            focus: crate::console::ConsoleFocus::Center,
            ..Default::default()
        });
        fixture.textarea =
            crate::composer_textarea::make_textarea(&fixture.vim, &fixture.theme);
        draw_surface_fixture(&mut fixture, 120, 30);

        surface_key(&mut fixture, KeyCode::Esc, KeyModifiers::NONE);

        assert!(fixture.action_rx.try_recv().is_err());
        assert!(fixture.state.transcript.messages.is_empty());
        let screen = draw_surface_fixture(&mut fixture, 120, 30);
        assert!(
            screen.contains("Nothing earlier to go back to."),
            "{screen}"
        );

        surface_key(&mut fixture, KeyCode::Up, KeyModifiers::NONE);
        let screen = draw_surface_fixture(&mut fixture, 120, 30);
        assert!(screen.contains("Message DeepAnvil"), "{screen}");
    }
}

#[test]
fn waiting_approval_can_confirm_full_access_without_answering_the_pending_request() {
    for (permission, mode) in [
        (false, ApprovalMode::Suggest),
        (false, ApprovalMode::AutoEdit),
        (true, ApprovalMode::Suggest),
        (true, ApprovalMode::AutoEdit),
        (true, ApprovalMode::Plan),
    ] {
        for modifiers in [KeyModifiers::NONE, KeyModifiers::SHIFT] {
            let mut fixture = Fixture::new();
            fixture.state.approval_mode = mode;
            let key = TuiInteractionKey::new(
                deepanvil_core::cancel::OperationIdAllocator::new().allocate(),
                "blocked-command",
                if permission {
                    TuiInteractionKind::Permission
                } else {
                    TuiInteractionKind::Approval
                },
            );
            fixture.state.update(if permission {
                TuiEvent::PermissionApprovalNeeded {
                    key: key.clone(),
                    tool: "bash".into(),
                    target: Some("example.com".into()),
                    preview: None,
                    permission_kind:
                        deepanvil_runtime::runtime_permission::RuntimePermissionRequestKind::NetworkBlock,
                }
            } else {
                TuiEvent::ApprovalNeeded {
                    key: key.clone(),
                    tool: "bash".into(),
                    target: Some("touch result.txt".into()),
                    preview: None,
                    mcp_definition_changed: false,
                }
            });
            fixture
                .route(
                    BatchedInputEvent::Event(Event::Key(KeyEvent::new(
                        KeyCode::BackTab,
                        modifiers,
                    ))),
                    Instant::now(),
                    || Ok(()),
                )
                .unwrap();

            assert!(
                fixture.state.full_access_confirmation.is_some(),
                "Shift+Tab must open Full Access while awaiting approval"
            );
            assert_eq!(fixture.state.status, AppStatus::WaitingApproval);
            assert_eq!(fixture.state.approval_mode, mode);
            assert_eq!(
                fixture.state.approval_dialog.as_ref().unwrap().interaction,
                Some(key.clone())
            );
            assert!(fixture.action_rx.try_recv().is_err());

            // Default Enter and Esc return without answering the request.
            for cancel in [KeyCode::Enter, KeyCode::Esc] {
                fixture
                    .route(
                        BatchedInputEvent::Event(Event::Key(KeyEvent::new(
                            cancel,
                            KeyModifiers::NONE,
                        ))),
                        Instant::now(),
                        || Ok(()),
                    )
                    .unwrap();
                assert!(fixture.state.full_access_confirmation.is_none());
                assert_eq!(fixture.state.status, AppStatus::WaitingApproval);
                assert!(fixture.action_rx.try_recv().is_err());
                if cancel == KeyCode::Enter {
                    fixture
                        .route(
                            BatchedInputEvent::Event(Event::Key(KeyEvent::new(
                                KeyCode::BackTab,
                                modifiers,
                            ))),
                            Instant::now(),
                            || Ok(()),
                        )
                        .unwrap();
                }
            }

            for code in [KeyCode::BackTab, KeyCode::Up, KeyCode::Enter] {
                fixture
                    .route(
                        BatchedInputEvent::Event(Event::Key(KeyEvent::new(
                            code,
                            KeyModifiers::NONE,
                        ))),
                        Instant::now(),
                        || Ok(()),
                    )
                    .unwrap();
            }
            let UserAction::SetModel(encoded) = fixture.action_rx.try_recv().unwrap() else {
                panic!("confirmation must submit a settings change");
            };
            let intent =
                crate::slash_command_actions::decode_settings_intent(&encoded).unwrap();
            assert!(intent.full_access_confirmed);
            assert_eq!(intent.approval_mode, Some(ApprovalMode::FullAuto));
            assert_eq!(
                crate::hosted_settings::settings_intent_patches(intent),
                vec![deepanvil_runtime::surface::RuntimeSettingsPatch::EnableFullAccess]
            );
            assert_eq!(
                fixture.state.approval_dialog.as_ref().unwrap().interaction,
                Some(key)
            );
            assert!(fixture.action_rx.try_recv().is_err());
            fixture.state.approval_mode = ApprovalMode::FullAuto;
            fixture
                .route(
                    BatchedInputEvent::Event(Event::Key(KeyEvent::new(
                        KeyCode::BackTab,
                        modifiers,
                    ))),
                    Instant::now(),
                    || Ok(()),
                )
                .unwrap();
            assert!(fixture.state.full_access_confirmation.is_none());
            assert!(fixture.action_rx.try_recv().is_err());
        }
    }
}

#[test]
fn waiting_approval_tab_still_selects_an_option_before_enter_answers_it() {
    let mut fixture = Fixture::new();
    fixture.state.update(TuiEvent::ApprovalNeeded {
        key: TuiInteractionKey::new(
            deepanvil_core::cancel::OperationIdAllocator::new().allocate(),
            "approval",
            TuiInteractionKind::Approval,
        ),
        tool: "edit".into(),
        target: Some("result.txt".into()),
        preview: None,
        mcp_definition_changed: false,
    });
    for code in [KeyCode::Tab, KeyCode::Enter] {
        fixture
            .route(
                BatchedInputEvent::Event(Event::Key(KeyEvent::new(code, KeyModifiers::NONE))),
                Instant::now(),
                || Ok(()),
            )
            .unwrap();
        if code == KeyCode::Tab {
            assert_eq!(fixture.state.approval_dialog.as_ref().unwrap().selected, 1);
            assert!(fixture.state.full_access_confirmation.is_none());
            assert!(fixture.action_rx.try_recv().is_err());
        }
    }
    assert!(matches!(
        fixture.action_rx.try_recv(),
        Ok(UserAction::RespondToInteraction {
            response: TuiInteractionResponse::Approval(true),
            ..
        })
    ));
    assert!(fixture.state.approval_dialog.is_none());
    assert_eq!(fixture.state.status, AppStatus::Running);
}

#[test]
fn focus_is_consumed_before_other_semantic_routing() {
    let mut fixture = Fixture::new();
    fixture.seed_pending_insert_escape(Instant::now());
    fixture.presentation.set_focused(true);

    let exit = fixture
        .route(
            BatchedInputEvent::Event(Event::FocusLost),
            Instant::now(),
            || panic!("focus must not clear the terminal"),
        )
        .expect("focus routing");

    assert_eq!(exit, None);
    assert!(!fixture.presentation.is_focused());
    assert!(fixture.textarea.is_empty());
    assert!(fixture.vim.has_pending_command_for_test());
    assert!(fixture.action_rx.try_recv().is_err());
}

#[test]
fn eligible_focus_return_requests_one_automatic_recap() {
    let mut fixture = Fixture::new();
    let now = Instant::now();
    fixture.state.last_completed_at = Some(now - Duration::from_secs(181));

    fixture
        .route(BatchedInputEvent::Event(Event::FocusGained), now, || Ok(()))
        .expect("focus routing");

    assert!(matches!(
        fixture
            .action_rx
            .try_recv()
            .expect("automatic recap action"),
        UserAction::RequestAutomaticRecap { .. }
    ));
}

#[test]
fn scroll_flushes_insert_escape_and_cancels_pending_vim_command_first() {
    let mut fixture = Fixture::new();
    let now = Instant::now();
    fixture.seed_pending_insert_escape(now);

    let wheel = Event::Mouse(crossterm::event::MouseEvent {
        kind: crossterm::event::MouseEventKind::ScrollUp,
        column: 0,
        row: 0,
        modifiers: KeyModifiers::NONE,
    });
    for event in crate::input_event_actions::coalesce_input_events([wheel], 3, |x, y| (x, y)) {
        fixture
            .route(event, now, || Ok(()))
            .expect("scroll routing");
    }
    assert!(!fixture.vim.has_pending_command_for_test());
    fixture
        .route(
            BatchedInputEvent::Event(Event::Key(KeyEvent::new(
                KeyCode::Char('k'),
                KeyModifiers::NONE,
            ))),
            now,
            || Ok(()),
        )
        .unwrap();
    assert_eq!(textarea_text(&fixture.textarea), "jk");
    assert!(!fixture.vim.has_pending_command_for_test());
}

#[test]
fn paste_flushes_insert_escape_before_paste_ownership() {
    let mut fixture = Fixture::new();
    let now = Instant::now();
    fixture.seed_pending_insert_escape(now);

    fixture
        .route(
            BatchedInputEvent::Event(Event::Paste("xy".to_string())),
            now,
            || Ok(()),
        )
        .expect("paste routing");

    assert_eq!(textarea_text(&fixture.textarea), "jxy");
    assert!(!fixture.vim.has_pending_command_for_test());
}

#[test]
fn resize_invalidates_selection_without_key_fallthrough() {
    let mut fixture = Fixture::new();
    let pos = SelectionPos { row: 0, col: 0 };
    fixture.state.viewport.selection = Some(TranscriptSelection::unit(
        SelectionGranularity::Cell,
        pos,
        pos,
    ));

    fixture
        .route(
            BatchedInputEvent::Event(Event::Resize(120, 40)),
            Instant::now(),
            || panic!("resize must not clear the terminal"),
        )
        .expect("resize routing");

    assert!(fixture.state.viewport.selection.is_none());
    assert!(fixture.action_rx.try_recv().is_err());
}

#[test]
fn mouse_confirmation_dispatches_the_selected_plan_action() {
    let mut fixture = Fixture::new();
    fixture.state.viewport.frame_area = Some(Rect::new(0, 0, 100, 30));
    fixture.state.approval_mode = ApprovalMode::Plan;
    fixture.state.pre_plan_approval_mode = Some(ApprovalMode::FullAuto);
    fixture.state.plan_approval_dialog = Some(PlanApprovalDialog {
        plan: "- inspect\n- implement".to_string(),
        selected: 0,
    });
    let option_row = (0..30)
        .find(|row| {
            crate::ui::plan_approval_option_hit_index(&fixture.state, 50, *row) == Some(0)
        })
        .expect("first plan option must be hittable");

    fixture
        .route(
            BatchedInputEvent::Event(mouse_down(50, option_row)),
            Instant::now(),
            || Ok(()),
        )
        .expect("mouse confirmation routing");

    assert!(matches!(
        fixture.action_rx.try_recv(),
        Ok(UserAction::ImplementApprovedPlan {
            prompt,
            approval_mode: ApprovalMode::FullAuto,
        }) if prompt == crate::plan_approval_actions::IMPLEMENT_APPROVED_PLAN_PROMPT
    ));
    assert!(fixture.state.plan_approval_dialog.is_none());
}

#[test]
fn real_escape_runs_selection_preflight_before_running_status() {
    let mut fixture = Fixture::new();
    fixture.state.enter_running();
    let pos = SelectionPos { row: 0, col: 0 };
    fixture.state.viewport.selection = Some(TranscriptSelection::unit(
        SelectionGranularity::Cell,
        pos,
        pos,
    ));

    fixture
        .route(
            BatchedInputEvent::Event(Event::Key(KeyEvent::new(
                KeyCode::Esc,
                KeyModifiers::NONE,
            ))),
            Instant::now(),
            || Ok(()),
        )
        .expect("escape routing");

    assert!(fixture.state.viewport.selection.is_none());
    assert!(fixture.action_rx.try_recv().is_err());
}

#[test]
fn clear_terminal_error_is_returned_without_translation() {
    let mut fixture = Fixture::new();

    let error = fixture
        .route(
            BatchedInputEvent::Event(Event::Key(KeyEvent::new(
                KeyCode::Char('l'),
                KeyModifiers::CONTROL,
            ))),
            Instant::now(),
            || Err(io::Error::other("clear failed")),
        )
        .expect_err("clear failure must escape routing");

    assert_eq!(error.kind(), io::ErrorKind::Other);
    assert_eq!(error.to_string(), "clear failed");
}
use crate::command_surface::{
    ConfirmRequest, FormField, FormFieldKind, ItemMarker, SurfaceData, SurfaceForm,
    SurfaceItem, SurfaceKind, open_surface,
};
use crate::surface_view::{surface_height, surface_hit_index};

fn surface_fixture(rows: usize) -> Fixture {
    let mut fixture = Fixture::new();
    fixture.textarea.insert_str("hello");
    open_surface(
        &mut fixture.state,
        SurfaceKind::Sessions,
        0,
        "",
        crate::command_surface::SurfaceData::Fixture(vec![]),
    );
    fixture.state.command_surface.as_mut().unwrap().data = SurfaceData::Fixture(
        (0..rows)
            .map(|index| SurfaceItem {
                id: index.to_string(),
                title: if index == 0 {
                    "First thread".into()
                } else {
                    format!("Session {index:02}")
                },
                meta: vec![crate::chrome::MetaField {
                    text: "Today".into(),
                    priority: 3,
                }],
                marker: Some(ItemMarker::Ok),
                group: Some("Workspace".into()),
            })
            .collect(),
    );
    fixture
}

fn draw_fixture_buffer(
    fixture: &mut Fixture,
    width: u16,
    height: u16,
) -> ratatui::buffer::Buffer {
    let mut terminal =
        ratatui::Terminal::new(ratatui::backend::TestBackend::new(width, height)).unwrap();
    terminal
        .draw(|frame| {
            crate::ui::render(frame, &mut fixture.state, &fixture.textarea, &fixture.theme)
        })
        .unwrap();
    terminal.backend().buffer().clone()
}

fn draw_surface_fixture(fixture: &mut Fixture, width: u16, height: u16) -> String {
    draw_fixture_buffer(fixture, width, height)
        .content()
        .chunks(usize::from(width))
        .map(|row| {
            row.iter()
                .map(|cell| cell.symbol())
                .collect::<String>()
                .trim_end()
                .to_owned()
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn route_surface_event(fixture: &mut Fixture, event: Event) {
    fixture
        .route(BatchedInputEvent::Event(event), Instant::now(), || Ok(()))
        .unwrap();
}

fn surface_key(fixture: &mut Fixture, code: KeyCode, modifiers: KeyModifiers) {
    route_surface_event(fixture, Event::Key(KeyEvent::new(code, modifiers)));
}

#[test]
fn surface_takes_the_composer_slot_and_keeps_the_draft() {
    let mut fixture = surface_fixture(2);
    let frame = draw_surface_fixture(&mut fixture, 80, 24);
    assert!(
        !frame.lines().any(|line| line.starts_with(" › ")),
        "{frame}"
    );
    assert!(!frame.contains("hello"), "{frame}");
    surface_key(&mut fixture, KeyCode::Esc, KeyModifiers::NONE);
    assert!(fixture.state.command_surface.is_none());
    assert_eq!(textarea_text(&fixture.textarea), "hello");
    assert!(draw_surface_fixture(&mut fixture, 80, 24).contains("› hello"));
}

#[test]
fn typing_filters_items_and_ctrl_u_clears_the_query() {
    let mut fixture = surface_fixture(3);
    for c in "02".chars() {
        surface_key(&mut fixture, KeyCode::Char(c), KeyModifiers::NONE);
    }
    let frame = draw_surface_fixture(&mut fixture, 80, 24);
    assert!(frame.contains("Session 02"));
    assert!(!frame.contains("First thread"));
    surface_key(&mut fixture, KeyCode::Char('u'), KeyModifiers::CONTROL);
    assert!(
        fixture
            .state
            .command_surface
            .as_ref()
            .unwrap()
            .query
            .is_empty()
    );
    assert!(draw_surface_fixture(&mut fixture, 80, 24).contains("First thread"));
}

#[test]
fn space_toggles_detail_only_when_the_query_is_empty() {
    let mut fixture = surface_fixture(3);
    draw_surface_fixture(&mut fixture, 80, 24);
    surface_key(&mut fixture, KeyCode::Char(' '), KeyModifiers::NONE);
    assert!(fixture.state.command_surface.as_ref().unwrap().detail_open);
    surface_key(&mut fixture, KeyCode::Char(' '), KeyModifiers::NONE);
    surface_key(&mut fixture, KeyCode::Char('s'), KeyModifiers::NONE);
    surface_key(&mut fixture, KeyCode::Char(' '), KeyModifiers::NONE);
    let surface = fixture.state.command_surface.as_ref().unwrap();
    assert!(!surface.detail_open);
    assert_eq!(surface.query, "s ");
}

#[test]
fn esc_closes_form_then_query_then_detail_then_surface() {
    let mut fixture = surface_fixture(3);
    draw_surface_fixture(&mut fixture, 80, 24);
    let surface = fixture.state.command_surface.as_mut().unwrap();
    surface.query = "First".into();
    surface.query_cursor = surface.query.len();
    surface.detail_open = true;
    surface.form = Some(SurfaceForm {
        title: "Rename".into(),
        fields: vec![FormField {
            label: "Name".into(),
            kind: FormFieldKind::Text {
                value: "First".into(),
                placeholder: "Title".into(),
                masked: false,
            },
        }],
        focus: 0,
    });
    surface_key(&mut fixture, KeyCode::Esc, KeyModifiers::NONE);
    let surface = fixture.state.command_surface.as_ref().unwrap();
    assert!(surface.form.is_none());
    assert_eq!(surface.query, "First");
    surface_key(&mut fixture, KeyCode::Esc, KeyModifiers::NONE);
    let surface = fixture.state.command_surface.as_ref().unwrap();
    assert!(surface.query.is_empty() && surface.detail_open);
    surface_key(&mut fixture, KeyCode::Esc, KeyModifiers::NONE);
    assert!(!fixture.state.command_surface.as_ref().unwrap().detail_open);
    surface_key(&mut fixture, KeyCode::Esc, KeyModifiers::NONE);
    assert!(fixture.state.command_surface.is_none());
    assert_eq!(textarea_text(&fixture.textarea), "hello");
}

#[test]
fn surface_height_never_exceeds_sixty_percent_of_the_frame() {
    let fixture = surface_fixture(40);
    let surface = fixture.state.command_surface.as_ref().unwrap();
    let view = crate::surfaces::view(&fixture.state, surface, 120);
    assert!((6..=20).contains(&surface_height(34, &view, surface, 120)));
}

#[test]
fn surface_fits_a_twelve_row_terminal() {
    let mut fixture = surface_fixture(40);
    let frame = draw_surface_fixture(&mut fixture, 80, 12);
    for visible in ["⌕ Search sessions", "First thread", "Enter to select"] {
        assert!(frame.contains(visible), "{visible} missing from\n{frame}");
    }
}

#[test]
fn surface_notice_stays_visible_at_thirty_five_by_twelve() {
    let mut fixture = surface_fixture(40);
    fixture.state.command_surface.as_mut().unwrap().notice = Some("Changes are saved".into());

    let frame = draw_surface_fixture(&mut fixture, 35, 12);

    assert!(frame.contains("Changes are saved"), "{frame}");
    assert!(frame.contains("First thread"), "{frame}");
    assert!(frame.contains("Enter to select"), "{frame}");
}

#[test]
fn a_long_single_line_detail_wraps_and_scrolls() {
    let mut fixture = surface_fixture(2);
    let SurfaceData::Fixture(items) = &mut fixture.state.command_surface.as_mut().unwrap().data
    else {
        unreachable!()
    };
    items[0].id = "detail ".repeat(100);
    fixture.state.command_surface.as_mut().unwrap().detail_open = true;

    draw_surface_fixture(&mut fixture, 120, 12);
    surface_key(&mut fixture, KeyCode::PageDown, KeyModifiers::SHIFT);

    assert!(
        fixture
            .state
            .command_surface
            .as_ref()
            .unwrap()
            .detail_scroll
            > 0
    );
}

#[test]
fn surface_items_fit_cjk_titles_at_eighty_columns() {
    let mut fixture = surface_fixture(2);
    let SurfaceData::Fixture(items) = &mut fixture.state.command_surface.as_mut().unwrap().data
    else {
        unreachable!()
    };
    items[0].title = "修复登录页面在窄屏下的布局问题".repeat(4);
    items[0].meta.push(crate::chrome::MetaField {
        text: "分支".repeat(40),
        priority: 1,
    });
    let frame = draw_surface_fixture(&mut fixture, 80, 24);
    let rows: Vec<_> = frame.lines().collect();
    let title = rows
        .iter()
        .position(|row| row.replace(' ', "").contains("修复登录"))
        .unwrap();
    assert!(rows[title].ends_with('…'));
    assert_eq!(rows[title + 1].trim(), "Today");
    assert!(!frame.contains("分支"));
}

#[test]
fn detail_sits_beside_the_list_from_one_hundred_columns() {
    let mut fixture = surface_fixture(2);
    let wide = draw_surface_fixture(&mut fixture, 100, 24);
    assert!(
        wide.contains("First thread") && wide.contains("Preview for 0"),
        "{wide}"
    );
    let narrow = draw_surface_fixture(&mut fixture, 99, 24);
    assert!(narrow.contains("First thread") && !narrow.contains("Preview for 0"));
}

fn console_key(fixture: &mut Fixture, key: char) {
    surface_key(fixture, KeyCode::Char(key), KeyModifiers::CONTROL);
}

#[test]
fn layout_changes_clear_all_painted_hit_targets() {
    let mut fixture = surface_fixture(2);
    draw_surface_fixture(&mut fixture, 160, 40);
    assert!(fixture.state.viewport.transcript_area.is_some());
    assert!(fixture.state.painted_surface_area.is_some());
    assert!(fixture.state.surface_geometry.is_some());
    route_surface_event(&mut fixture, Event::Resize(150, 40));
    assert!(fixture.state.viewport.transcript_area.is_none());
    assert!(fixture.state.viewport.input_area.is_none());
    assert!(fixture.state.viewport.stack_area.is_none());
    assert!(fixture.state.painted_surface_area.is_none());
    assert!(fixture.state.surface_geometry.is_none());
    assert!(fixture.state.agent_hit_areas.is_empty());

    fixture.state.command_surface = None;
    draw_surface_fixture(&mut fixture, 150, 40);
    assert!(fixture.state.viewport.transcript_area.is_some());
    fixture.state.panel_mode = crate::types::PanelMode::Agents;
    draw_surface_fixture(&mut fixture, 150, 40);
    assert!(fixture.state.viewport.transcript_area.is_none());
}

#[test]
fn console_width_change_clears_drag_before_mouse_up() {
    let mut fixture = Fixture::new();
    fixture
        .state
        .push_message(crate::transcript_state::ChatMessage::User(
            "a long wrapped message ".repeat(30),
        ));
    draw_surface_fixture(&mut fixture, 160, 40);
    let area = fixture.state.viewport.transcript_area.unwrap();
    route_surface_event(&mut fixture, mouse_down(area.x + 4, area.y + 1));
    for kind in [
        MouseEventKind::Drag(MouseButton::Left),
        MouseEventKind::Up(MouseButton::Left),
    ] {
        if matches!(kind, MouseEventKind::Up(_)) {
            assert!(
                fixture
                    .state
                    .viewport
                    .selection
                    .is_some_and(|selection| selection.dragging)
            );
            assert!(fixture.state.viewport.drag_edge_scroll.is_some());
            console_key(&mut fixture, 't');
            draw_surface_fixture(&mut fixture, 160, 40);
        }
        route_surface_event(
            &mut fixture,
            Event::Mouse(MouseEvent {
                kind,
                column: 45,
                row: area.y,
                modifiers: KeyModifiers::NONE,
            }),
        );
    }
    assert!(fixture.state.viewport.selection.is_none());
    assert!(fixture.state.viewport.drag_edge_scroll.is_none());
    assert!(fixture.state.viewport.pending_clipboard_copy.is_none());
}

#[test]
fn ctrl_t_toggles_the_console_from_the_conversation() {
    for status in [AppStatus::Idle, AppStatus::Running] {
        let mut fixture = Fixture::new();
        fixture.state.status = status;
        draw_surface_fixture(&mut fixture, 160, 40);
        console_key(&mut fixture, 't');
        assert_eq!(
            fixture.state.console.as_ref().unwrap().focus,
            crate::console::ConsoleFocus::Center
        );
        console_key(&mut fixture, 't');
        assert!(fixture.state.console.is_none());
        assert_eq!(fixture.state.status, status);
        assert!(fixture.action_rx.is_empty());
    }
}

#[test]
fn ctrl_t_inside_sessions_still_shows_test_sessions() {
    let mut fixture = saved_sessions_fixture();
    let before = draw_surface_fixture(&mut fixture, 160, 40);
    assert!(before.contains("Ctrl+T to show test sessions"));
    let page = paged_sessions(&[("saved", "/work/demo-app")], None, true);
    crate::surfaces::sessions::with_pages([(0, page)], || console_key(&mut fixture, 't'));
    assert!(fixture.state.console.is_none());
    assert!(
        draw_surface_fixture(&mut fixture, 160, 40).contains("Ctrl+T to hide test sessions")
    );
}

#[test]
fn ctrl_t_inside_goals_still_pauses_the_goal() {
    let mut fixture = Fixture::new();
    fixture
        .state
        .replace_current_goal_for_test(Some(deepanvil_core::goal_types::ThreadGoal {
            session_id: "test".into(),
            objective: "Add a parser regression test".into(),
            status: deepanvil_core::goal_types::ThreadGoalStatus::Active,
            token_budget: None,
            tokens_used: 0,
            time_used_seconds: 0,
            created_at: 0,
            updated_at: 0,
        }));
    submit_slash(&mut fixture, "/goal");
    draw_surface_fixture(&mut fixture, 160, 40);
    console_key(&mut fixture, 't');
    assert!(fixture.state.console.is_none());
    assert!(matches!(
        fixture.action_rx.try_recv(),
        Ok(UserAction::GoalPause)
    ));
}

#[test]
fn ctrl_t_inside_questionnaire_still_begins_chat() {
    let mut fixture = Fixture::new();
    draw_surface_fixture(&mut fixture, 160, 40);
    fixture.state.update(TuiEvent::UserInputRequested {
        key: TuiInteractionKey::new(
            deepanvil_core::cancel::OperationIdAllocator::new().allocate(),
            "questionnaire",
            TuiInteractionKind::UserInput,
        ),
        questionnaire: crate::protocol::TuiUserInputQuestionnaire::single(
            "Choose one",
            vec!["Yes".into()],
        ),
    });
    console_key(&mut fixture, 't');
    assert!(fixture.state.console.is_none());
    assert!(matches!(
        fixture.state.user_input_dialog.as_ref().unwrap().mode(),
        crate::user_input_dialog::UserInputDialogMode::Chat { .. }
    ));
}

#[test]
fn ctrl_t_toggles_while_preserving_the_transcript_search() {
    let mut fixture = Fixture::new();
    draw_surface_fixture(&mut fixture, 160, 40);
    console_key(&mut fixture, 'f');
    surface_key(&mut fixture, KeyCode::Char('x'), KeyModifiers::NONE);
    for open in [true, false] {
        console_key(&mut fixture, 't');
        assert_eq!(fixture.state.console.is_some(), open);
        assert!(fixture.state.transcript.search.open);
        assert_eq!(fixture.state.transcript.search.query(), "x");
    }
}

#[test]
fn ctrl_t_after_shrinking_leaves_console_mode() {
    let mut fixture = Fixture::new();
    draw_surface_fixture(&mut fixture, 160, 40);
    console_key(&mut fixture, 't');
    draw_surface_fixture(&mut fixture, 90, 30);
    let messages = fixture.state.transcript.messages.len();
    console_key(&mut fixture, 't');
    assert!(fixture.state.console.is_none());
    assert_eq!(fixture.state.transcript.messages.len(), messages);
    draw_surface_fixture(&mut fixture, 160, 40);
    assert_eq!(
        fixture.state.console_layout(),
        crate::console::ConsoleLayout::Off
    );
}

#[test]
fn ctrl_t_after_shrinking_leaves_console_mode_with_an_open_help_panel() {
    let mut fixture = console_threads_fixture();
    draw_surface_fixture(&mut fixture, 160, 40);
    console_key(&mut fixture, 't');
    surface_key(&mut fixture, KeyCode::F(1), KeyModifiers::NONE);
    draw_surface_fixture(&mut fixture, 90, 30);
    let messages = fixture.state.transcript.messages.len();
    console_key(&mut fixture, 't');
    assert!(fixture.state.console.is_none());
    assert_eq!(fixture.state.transcript.messages.len(), messages);
    assert_eq!(
        fixture.state.command_surface.as_ref().unwrap().kind,
        SurfaceKind::Help
    );
    draw_surface_fixture(&mut fixture, 160, 40);
    assert!(!fixture.state.command_surface.as_ref().unwrap().painted_page);
}

#[test]
fn ctrl_t_on_a_small_terminal_leaves_one_line() {
    let mut fixture = Fixture::new();
    draw_surface_fixture(&mut fixture, 90, 30);
    let count = fixture.state.transcript.messages.len();
    console_key(&mut fixture, 't');
    assert!(fixture.state.console.is_none());
    assert_eq!(fixture.state.transcript.messages.len(), count + 1);
    assert_eq!(
        crate::test_support::last_notice(&fixture.state),
        Some("The console needs at least 100 columns and 24 rows.")
    );
}

#[test]
fn ctrl_o_in_a_panel_opens_the_console_with_the_same_surface() {
    let mut fixture = mcp_surface_fixture();
    draw_surface_fixture(&mut fixture, 160, 40);
    for key in ['f', 'i', 'l'] {
        surface_key(&mut fixture, KeyCode::Char(key), KeyModifiers::NONE);
    }
    let before = fixture.state.command_surface.as_ref().unwrap();
    let selection = (before.selected, before.tab);
    assert_eq!(before.query, "fil");
    for open in [true, false] {
        console_key(&mut fixture, 'o');
        assert_eq!(fixture.state.console.is_some(), open);
        let surface = fixture.state.command_surface.as_ref().unwrap();
        assert_eq!(surface.query, "fil");
        assert_eq!((surface.selected, surface.tab), selection);
    }
    draw_surface_fixture(&mut fixture, 90, 30);
    console_key(&mut fixture, 'o');
    assert!(fixture.state.console.is_none());
    assert_eq!(
        fixture
            .state
            .command_surface
            .as_ref()
            .unwrap()
            .notice
            .as_deref(),
        Some("The console needs at least 100 columns and 24 rows.")
    );
}

#[test]
fn console_chords_in_compacting_and_a_plain_input_request() {
    for compacting in [false, true] {
        let mut fixture = Fixture::new();
        if compacting {
            fixture.state.status = AppStatus::Compacting;
        } else {
            fixture.state.update(TuiEvent::UserInputRequested {
                key: TuiInteractionKey::new(
                    deepanvil_core::cancel::OperationIdAllocator::new().allocate(),
                    "question",
                    TuiInteractionKind::UserInput,
                ),
                questionnaire: crate::protocol::TuiUserInputQuestionnaire::single(
                    "Type a response",
                    vec![],
                ),
            });
            assert!(fixture.state.user_input_dialog.is_none());
            assert_eq!(fixture.state.status, AppStatus::WaitingUserInput);
        }
        draw_surface_fixture(&mut fixture, 160, 40);
        console_key(&mut fixture, 't');
        assert!(fixture.state.console.is_some());
        draw_surface_fixture(&mut fixture, 160, 40);
        console_key(&mut fixture, 'o');
        assert!(fixture.state.console.is_some());
        console_key(&mut fixture, 't');
        assert!(fixture.state.console.is_none());
        assert!(fixture.action_rx.is_empty());
    }
}

#[test]
fn mcp_test_helper_sends_the_actual_console_chord() {
    let mut fixture = mcp_surface_fixture();
    draw_surface_fixture(&mut fixture, 160, 40);
    crate::test_support::press_in_mcp_panel(&mut fixture.state, KeyCode::Char('o'));
    assert!(fixture.state.console.is_some());
}

#[test]
fn ctrl_o_draws_each_layout_without_losing_the_in_progress_mcp_form() {
    let mut fixture = mcp_surface_fixture();
    draw_surface_fixture(&mut fixture, 160, 40);
    surface_key(&mut fixture, KeyCode::Down, KeyModifiers::NONE);
    surface_key(&mut fixture, KeyCode::Enter, KeyModifiers::NONE);
    route_surface_event(&mut fixture, Event::Paste("notes".into()));
    surface_key(&mut fixture, KeyCode::Tab, KeyModifiers::NONE);
    let (tab, selected, focus) = {
        let surface = fixture.state.command_surface.as_ref().unwrap();
        (
            surface.tab,
            surface.selected,
            surface.form.as_ref().unwrap().focus,
        )
    };
    assert!(tab > 0 || selected > 0);
    for open in [true, false] {
        console_key(&mut fixture, 'o');
        draw_surface_fixture(&mut fixture, 160, 40);
        assert_eq!(fixture.state.console.is_some(), open);
        let surface = fixture.state.command_surface.as_ref().unwrap();
        let form = surface.form.as_ref().unwrap();
        assert_eq!(
            (surface.tab, surface.selected, form.focus),
            (tab, selected, focus)
        );
        assert!(
            matches!(&form.fields[0].kind, crate::command_surface::FormFieldKind::Text { value, .. } if value == "notes")
        );
    }
}

#[test]
fn ctrl_o_during_small_screen_fallback_keeps_the_console_open() {
    let mut fixture = mcp_surface_fixture();
    draw_surface_fixture(&mut fixture, 160, 40);
    route_surface_event(&mut fixture, Event::Paste("fil".into()));
    console_key(&mut fixture, 'o');
    route_surface_event(&mut fixture, Event::Resize(90, 30));
    assert_eq!(
        fixture.state.console_layout(),
        crate::console::ConsoleLayout::Off
    );
    draw_surface_fixture(&mut fixture, 90, 30);
    console_key(&mut fixture, 'o');
    let surface = fixture.state.command_surface.as_ref().unwrap();
    assert_eq!(
        surface.notice.as_deref(),
        Some(crate::console::CONSOLE_TOO_SMALL)
    );
    assert!(fixture.state.console.is_some());
    assert_eq!(surface.query, "fil");

    route_surface_event(&mut fixture, Event::Resize(160, 40));
    let frame = draw_surface_fixture(&mut fixture, 160, 40);
    assert!(frame.contains("Ctrl+O to shrink"), "{frame}");
    assert!(
        !frame.contains(crate::console::CONSOLE_TOO_SMALL),
        "{frame}"
    );
    assert_eq!(fixture.state.command_surface.as_ref().unwrap().query, "fil");
}

#[test]
fn panel_hints_offer_ctrl_o_only_when_the_console_fits() {
    let mut fixture = Fixture::new();
    surface_key(&mut fixture, KeyCode::F(1), KeyModifiers::NONE);
    assert!(
        draw_surface_fixture(&mut fixture, 120, 34)
            .lines()
            .any(|line| line.ends_with("Ctrl+O to expand"))
    );
    assert!(!draw_surface_fixture(&mut fixture, 90, 30).contains("Ctrl+O to expand"));
}

fn console_conversation_fixture() -> Fixture {
    use crate::transcript_state::ChatMessage;
    use deepanvil_core::plan_types::{PlanItem, PlanStatus};

    let mut fixture = usage_fixture();
    fixture.state.push_message(ChatMessage::User(
        "Read the todo tests and suggest a regression case.".into(),
    ));
    fixture.state.push_message(ChatMessage::ToolCall {
        id: "read".into(),
        name: "read_file".into(),
        target: Some("tests/test_todo.py".into()),
        status: "completed".into(),
        output: Some("def test_complete():\n    assert complete(todo).done".into()),
        diff: None,
        kind: None,
        memory_heading: None,
        expanded: true,
    });
    fixture.state.push_message(ChatMessage::Assistant(
        "Completing a finished todo should keep it done.".into(),
    ));
    fixture.state.apply_plan_update(
        None,
        vec![
            PlanItem {
                step: "Read the todo tests".into(),
                status: PlanStatus::Completed,
            },
            PlanItem {
                step: "Add a regression case".into(),
                status: PlanStatus::InProgress,
            },
        ],
    );
    let task = serde_json::from_value(serde_json::json!({
        "id": "reviewer", "type": "subagent", "status": "running",
        "description": "Review the test case", "createdAtMs": 0,
        "subagentChildThreadId": "reviewer-thread", "subagentTurn": 1, "publicationRevision": 7,
    }))
    .unwrap();
    fixture.state.replace_workflow_tasks_for_test(vec![task]);
    fixture.textarea.insert_str(
        "Add the regression case and check that it passes when the todo is already complete.",
    );
    fixture
}

#[test]
fn console_center_hit_targets_follow_the_composer_and_surface() {
    let mut fixture = console_conversation_fixture();
    draw_surface_fixture(&mut fixture, 160, 40);
    console_key(&mut fixture, 't');
    draw_surface_fixture(&mut fixture, 160, 40);
    let composer = fixture.state.viewport.input_area.unwrap();
    assert_eq!((composer.x, composer.width), (35, 77));
    route_surface_event(&mut fixture, mouse_down(composer.x + 5, composer.y + 1));
    assert!(fixture.state.viewport.composer_mouse_selecting);
    submit_slash(&mut fixture, "/mcp");
    draw_surface_fixture(&mut fixture, 160, 40);
    let geometry = fixture.state.surface_geometry.as_ref().unwrap();
    let area = fixture.state.painted_surface_area.unwrap();
    assert_eq!((area.x, area.width), (35, 77));
    assert!((area.y..area.bottom()).any(|row| {
        surface_hit_index(geometry, 35, row).is_some()
            && surface_hit_index(geometry, 34, row).is_none()
    }));
}

#[test]
fn console_center_clicks_do_not_open_hidden_activity_rows() {
    let mut fixture = console_conversation_fixture();
    draw_surface_fixture(&mut fixture, 77, 39);
    let activity_rows: Vec<_> = fixture
        .state
        .agent_hit_areas
        .iter()
        .map(|hit| 1 + hit.rect.y)
        .collect();
    assert!(activity_rows.len() >= 2);
    draw_surface_fixture(&mut fixture, 160, 40);
    console_key(&mut fixture, 't');
    draw_surface_fixture(&mut fixture, 160, 40);
    for row in activity_rows {
        route_surface_event(&mut fixture, mouse_down(40, row));
    }
    assert!(fixture.state.command_surface.is_none());
    assert!(fixture.state.conversation_target().task_id().is_none());
    assert!(fixture.action_rx.try_recv().is_err());
    assert!(fixture.state.agent_hit_areas.is_empty());
}

fn assert_console_keeps_foreground_activity(width: u16, height: u16) {
    let mut fixture = console_conversation_fixture();
    fixture.state.status = AppStatus::Running;
    draw_surface_fixture(&mut fixture, width, height);
    console_key(&mut fixture, 't');
    let frame = draw_surface_fixture(&mut fixture, width, height);
    let composer = fixture.state.viewport.input_area.unwrap();
    let activity = frame.lines().nth(usize::from(composer.y - 1)).unwrap();
    assert!(activity.contains("Running 0s · writing"), "{frame}");
    assert!(!frame.contains("Agents 1 active"), "{frame}");
    assert!(fixture.state.agent_hit_areas.is_empty());
}

#[test]
fn three_column_console_keeps_foreground_activity() {
    assert_console_keeps_foreground_activity(160, 40);
}

#[test]
fn two_column_console_keeps_foreground_activity() {
    assert_console_keeps_foreground_activity(120, 34);
}

#[test]
fn console_main_activity_row_returns_from_child_to_main() {
    let mut fixture = console_conversation_fixture();
    fixture.state.update(TuiEvent::ChildFocusChanged {
        task_id: Some("reviewer".into()),
    });
    fixture.state.main_behind_child = Some(crate::types::SideParentStatus::Running);
    draw_surface_fixture(&mut fixture, 160, 40);
    console_key(&mut fixture, 't');
    let frame = draw_surface_fixture(&mut fixture, 160, 40);
    let row = frame
        .lines()
        .position(|line| line.contains("Main is running · Esc return"))
        .unwrap_or_else(|| panic!("missing main activity row\n{frame}"));
    let center = fixture.state.viewport.stack_area.unwrap();
    route_surface_event(&mut fixture, mouse_down(center.x + 4, row as u16));
    assert!(matches!(
        fixture.action_rx.try_recv(),
        Ok(UserAction::ReturnToParentThread)
    ));
}

#[test]
fn console_shows_the_next_alarm_on_main() {
    let mut fixture = console_conversation_fixture();
    let now = 1_800_000_000_000;
    fixture.state.alarm_now_ms = Some(Box::new(move || Some(now)));
    fixture
        .state
        .update(TuiEvent::AlarmsUpdated(Some(deepanvil_runtime::AlarmsView {
            alarms: vec![deepanvil_runtime::Alarm {
                id: "a1".into(),
                note: "Review the build".into(),
                set_at_ms: now,
                due_at_ms: now + 120_000,
            }],
            ..Default::default()
        })));
    draw_surface_fixture(&mut fixture, 160, 40);
    console_key(&mut fixture, 't');
    let frame = draw_surface_fixture(&mut fixture, 160, 40);
    assert!(
        frame
            .lines()
            .any(|line| line.contains('◷') && line.contains("Review the build")),
        "{frame}"
    );
}

fn assert_console_overview_lists_agents(width: u16, height: u16, overview_over_center: bool) {
    let mut fixture = console_conversation_fixture();
    let ordinary = draw_surface_fixture(&mut fixture, width, height);
    assert!(ordinary.contains("Agents 1 active"), "{ordinary}");
    assert!(
        ordinary.contains("Review the test case · running"),
        "{ordinary}"
    );

    console_key(&mut fixture, 't');
    let buffer = draw_fixture_buffer(&mut fixture, width, height);
    let area = fixture.state.viewport.stack_area.unwrap();
    let center = (area.y..area.bottom())
        .map(|row| {
            (area.x..area.right())
                .map(|column| buffer[(column, row)].symbol())
                .collect::<String>()
        })
        .collect::<Vec<_>>()
        .join("\n");
    if overview_over_center {
        surface_key(&mut fixture, KeyCode::Tab, KeyModifiers::NONE);
    }
    let overview = draw_surface_fixture(&mut fixture, width, height);
    assert!(overview.contains("Subagents · 1"), "{overview}");
    assert!(
        overview.contains("Review the test case · running"),
        "{overview}"
    );
    assert!(!center.contains("Agents 1 active"), "{center}");
    assert!(!center.contains("Review the test case"), "{center}");
    assert!(center.contains("→ Add a regression case"), "{center}");

    console_key(&mut fixture, 't');
    let ordinary = draw_surface_fixture(&mut fixture, width, height);
    assert!(ordinary.contains("Agents 1 active"), "{ordinary}");
}

#[test]
fn three_column_console_lists_agents_in_overview() {
    assert_console_overview_lists_agents(160, 40, false);
}

#[test]
fn two_column_console_lists_agents_in_overview() {
    assert_console_overview_lists_agents(120, 34, true);
}

fn assert_tasks_slash_selects_overview_rows(width: u16, height: u16) {
    use crate::console::{ConsoleFocus, DetailsTab};

    for (section, selected) in [
        (Some("Background tasks"), "› ▾ Background tasks · 1"),
        (Some("Subagents"), "› ▾ Subagents · 1"),
        (None, "› Review ·"),
    ] {
        let mut fixture = console_conversation_fixture();
        if section == Some("Background tasks") {
            let mut tasks = fixture.state.workflow_tasks().to_vec();
            tasks.push(
                serde_json::from_value(serde_json::json!({
                    "id": "workflow", "type": "workflow", "status": "running",
                    "description": "Background workflow", "createdAtMs": 1,
                }))
                .unwrap(),
            );
            fixture.state.replace_workflow_tasks_for_test(tasks);
        } else if section.is_none() {
            fixture.state.replace_workflow_tasks_for_test(Vec::new());
        }

        draw_surface_fixture(&mut fixture, width, height);
        console_key(&mut fixture, 't');
        focus_overview(&mut fixture);
        let frame = draw_surface_fixture(&mut fixture, width, height);
        let step = if let Some(section) = section {
            let row = frame
                .lines()
                .position(|line| line.contains(&format!("▾ {section} · 1")))
                .expect("section is initially expanded");
            let area = fixture
                .state
                .console
                .as_ref()
                .unwrap()
                .details_area
                .unwrap();
            route_surface_event(&mut fixture, mouse_down(area.x + 1, row as u16));
            assert!(
                draw_surface_fixture(&mut fixture, width, height)
                    .contains(&format!("▸ {section} · 1"))
            );
            -1
        } else {
            1
        };
        crate::console::overview::move_selection(&mut fixture.state, step);
        // Start in the composer with a different details page open.
        let console = fixture.state.console.as_mut().unwrap();
        console.focus = ConsoleFocus::Center;
        console.details_tab = DetailsTab::Usage;

        fixture.textarea = TextArea::new(vec!["/tasks".into()]);
        surface_key(&mut fixture, KeyCode::Enter, KeyModifiers::NONE);

        let console = fixture.state.console.as_ref().unwrap();
        assert_eq!(console.focus, ConsoleFocus::Details, "{section:?}");
        assert_eq!(console.details_tab, DetailsTab::Overview);
        let frame = draw_surface_fixture(&mut fixture, width, height);
        assert!(frame.contains(selected), "{frame}");
        assert!(!fixture.state.tasks_dock_expanded);
    }
}

#[test]
fn tasks_slash_selects_overview_rows_in_three_columns() {
    assert_tasks_slash_selects_overview_rows(160, 40);
}

#[test]
fn tasks_slash_selects_overview_rows_in_two_columns() {
    assert_tasks_slash_selects_overview_rows(120, 34);
}

#[test]
fn conversation_preview_hides_activity_rows_even_with_console_layout_off() {
    let mut fixture = console_threads_fixture();
    click_console_row(&mut fixture, "Saved parser tests", 2);
    let mut terminal =
        ratatui::Terminal::new(ratatui::backend::TestBackend::new(90, 30)).unwrap();
    terminal
        .draw(|frame| {
            fixture.state.viewport.frame_area = Some(frame.area());
            crate::ui::render_conversation_stack(
                frame,
                frame.area(),
                &mut fixture.state,
                &fixture.textarea,
                &fixture.theme,
                crate::ui::StackOptions {
                    status_line: false,
                    option_row: true,
                },
            );
        })
        .unwrap();
    assert_eq!(
        fixture.state.console_layout(),
        crate::console::ConsoleLayout::Off
    );
    assert!(
        fixture
            .state
            .console
            .as_ref()
            .unwrap()
            .preview
            .area
            .is_some()
    );
    assert!(fixture.state.agent_hit_areas.is_empty());
}

#[test]
fn console_center_keeps_the_running_plan_step_and_queued_preview() {
    let mut fixture = console_conversation_fixture();
    let queued = crate::queued_input::QueuedUserMessage::from_composer(
        "Check the results next".into(),
        Vec::new(),
        deepanvil_runtime::mentions::MentionBindings::default(),
    )
    .unwrap();
    fixture.state.enqueue_user_message(queued).unwrap();
    for (width, height) in [(160, 40), (120, 34)] {
        draw_surface_fixture(&mut fixture, width, height);
        console_key(&mut fixture, 't');
        let frame = draw_surface_fixture(&mut fixture, width, height);
        assert!(frame.contains("→ Add a regression case"), "{frame}");
        assert!(frame.contains("Queued 1"), "{frame}");
        assert!(frame.contains("Check the results next"), "{frame}");
        console_key(&mut fixture, 't');
    }
}

#[test]
fn conversation_stack_in_a_rect_matches_the_full_frame_view() {
    let mut fixture = console_conversation_fixture();
    fixture.state.replace_workflow_tasks_for_test(vec![]);
    let full = draw_fixture_buffer(&mut fixture, 77, 39);
    draw_fixture_buffer(&mut fixture, 160, 40);
    console_key(&mut fixture, 't');
    let console = draw_fixture_buffer(&mut fixture, 160, 40);
    for y in 0..38 {
        for x in 0..77 {
            assert_eq!(full[(x, y)], console[(35 + x, 1 + y)], "center at {x},{y}");
        }
    }
}

fn console_threads_fixture() -> Fixture {
    use crate::session_catalog::SessionCatalog;
    let mut fixture = console_conversation_fixture();
    fixture.state.workspace_path = "/work/demo-app".into();
    fixture.state.project_path = "/work/demo-app".into();
    fixture.state.replace_session_identity_for_test(
        Some("current".into()),
        Some("Current conversation".into()),
    );
    let mut page = paged_sessions(
        &[
            ("other", "/work/tools"),
            ("current", "/work/demo-app"),
            ("saved", "/work/demo-app"),
            ("saved-child", "/work/demo-app"),
        ],
        None,
        true,
    );
    let now = chrono::Utc::now();
    for (session, title) in page.sessions.iter_mut().zip([
        "Other project task",
        "Current conversation",
        "Saved parser tests",
        "Saved helper",
    ]) {
        session.title = title.into();
        session.updated_at = now - chrono::TimeDelta::minutes(5);
        session.model = Some("deepseek-flash".into());
    }
    page.sessions[3].parent_id = Some("saved".into());
    draw_surface_fixture(&mut fixture, 160, 40);
    console_key(&mut fixture, 't');
    fixture.state.console.as_mut().unwrap().threads.catalog =
        Some(SessionCatalog::from_page(&fixture.state.project_path, page));
    draw_surface_fixture(&mut fixture, 160, 40);
    surface_key(&mut fixture, KeyCode::Tab, KeyModifiers::NONE);
    surface_key(&mut fixture, KeyCode::Tab, KeyModifiers::NONE);
    fixture
}

#[test]
fn threads_group_by_the_project_not_the_folder() {
    use crate::console::threads::{ThreadRow, thread_rows};

    let mut fixture = Fixture::new();
    let project = fixture.state.project_path.clone();
    draw_surface_fixture(&mut fixture, 160, 40);
    console_key(&mut fixture, 't');
    let threads = &fixture.state.console.as_ref().unwrap().threads;
    let before = thread_rows(&fixture.state, threads);

    fixture.state.workspace_path = "/another/.deepanvil/worktrees/wt-1207-aaaa".into();
    let after = thread_rows(&fixture.state, threads);
    assert!(after.iter().any(|row| matches!(
        row, ThreadRow::Project { label, current: true, .. } if label == &project
    )));
    assert!(Arc::ptr_eq(&before, &after));
}

#[test]
fn the_console_resumes_a_conversation_from_an_deepanvil_worktree() {
    use crate::session_catalog::SessionCatalog;

    let temp = tempfile::tempdir().unwrap();
    let project = temp.path().join("project");
    let worktree = project.join(".deepanvil/worktrees/wt-1207-aaaa");
    std::fs::create_dir_all(&worktree).unwrap();
    let folder = worktree.to_str().unwrap();
    for searching in [false, true] {
        let mut fixture = console_threads_fixture();
        fixture.state.project_path = project.display().to_string();
        let catalog = SessionCatalog::from_page(
            &fixture.state.project_path,
            paged_sessions(&[("saved-in-worktree", folder)], None, true),
        );
        if searching {
            crate::console::actions::start_resume_search(
                &mut fixture.state,
                "saved-in-worktree".into(),
            );
            let threads = &mut fixture.state.console.as_mut().unwrap().threads;
            threads.search.as_mut().unwrap().catalog = Some(catalog);
        } else {
            let threads = &mut fixture.state.console.as_mut().unwrap().threads;
            threads.expanded.insert(catalog.key(folder).into_owned());
            threads.catalog = Some(catalog);
            click_console_row(&mut fixture, "saved-in-worktree", 2);
        }

        draw_surface_fixture(&mut fixture, 160, 40);
        surface_key(&mut fixture, KeyCode::Enter, KeyModifiers::NONE);
        assert!(
            matches!(
                fixture.action_rx.try_recv(),
                Ok(UserAction::ResumeSavedSession { session_id }) if session_id == "saved-in-worktree"
            ),
            "searching={searching}"
        );
    }
}

#[test]
fn threads_search_names_the_current_worktree_folder() {
    let mut fixture = console_threads_fixture();
    fixture.state.project_path = "/app".into();
    fixture.state.workspace_path = "/app/.deepanvil/worktrees/demo".into();
    fixture
        .state
        .replace_session_identity_for_test(None, Some("Current worktree conversation".into()));
    crate::console::actions::set_threads_query(&mut fixture.state, "Current worktree".into());
    let frame = draw_surface_fixture(&mut fixture, 160, 40);
    assert!(frame.contains("just now · worktree demo"), "{frame}");
}

#[test]
fn threads_and_sessions_rows_name_the_worktree() {
    use crate::session_catalog::SessionCatalog;

    let temp = tempfile::tempdir().unwrap();
    let project = temp.path().join("project");
    let worktree = project.join(".deepanvil/worktrees/修复");
    std::fs::create_dir_all(&worktree).unwrap();
    let mut fixture = console_threads_fixture();
    fixture.state.project_path = project.display().to_string();
    let folder = worktree.to_str().unwrap();
    let mut page = paged_sessions(&[("Saved in worktree", folder)], None, true);
    page.sessions[0].updated_at = chrono::Utc::now();
    let catalog = SessionCatalog::from_page(&fixture.state.project_path, page.clone());
    let threads = &mut fixture.state.console.as_mut().unwrap().threads;
    threads.expanded.insert(catalog.key(folder).into_owned());
    threads.catalog = Some(catalog);

    let frame = draw_surface_fixture(&mut fixture, 160, 40);
    assert!(frame.contains("just now · worktree 修 复"), "{frame}");

    let mut terminal =
        ratatui::Terminal::new(ratatui::backend::TestBackend::new(14, 25)).unwrap();
    terminal
        .draw(|frame| {
            crate::console::threads::render(
                frame,
                frame.area(),
                &mut fixture.state,
                &fixture.theme,
            );
        })
        .unwrap();
    let narrow_threads = terminal.backend().buffer();
    assert!((0..25).any(|y| {
        let line: String = (0..14).map(|x| narrow_threads[(x, y)].symbol()).collect();
        line.trim() == "just now"
    }));

    crate::surfaces::sessions::show_session_page(&mut fixture.state, page);
    let frame = draw_surface_fixture(&mut fixture, 120, 34);
    assert!(frame.contains("just now · worktree 修 复"), "{frame}");
    let surface = fixture.state.command_surface.as_ref().unwrap();
    let view = crate::surfaces::view(&fixture.state, surface, 120);
    let item = &view.items[0];
    assert!(item.meta.iter().any(|field| field.text == "worktree 修复"));
    let narrow =
        crate::chrome::item_lines(&fixture.theme, false, None, &item.title, &item.meta, 14);
    assert_eq!(narrow[1].to_string().trim(), "just now");
}

#[test]
fn large_threads_catalog_reuses_its_rows_for_end_and_streaming() {
    let mut fixture = console_threads_fixture();
    let workspace = fixture.state.project_path.clone();
    let names: Vec<_> = (0..5000)
        .map(|index| format!("thread-{index:04}"))
        .collect();
    let sessions: Vec<_> = names
        .iter()
        .map(|id| (id.as_str(), workspace.as_str()))
        .collect();
    let page = paged_sessions(&sessions, None, true);
    fixture.state.console.as_mut().unwrap().threads.catalog = Some(
        crate::session_catalog::SessionCatalog::from_page(&workspace, page),
    );
    draw_surface_fixture(&mut fixture, 160, 40);
    let builds = |fixture: &Fixture| {
        fixture
            .state
            .console
            .as_ref()
            .unwrap()
            .threads
            .projection_builds
            .get()
    };
    let before = builds(&fixture);
    surface_key(&mut fixture, KeyCode::End, KeyModifiers::NONE);
    let end = draw_surface_fixture(&mut fixture, 160, 40);
    assert!(
        end.contains("› Usage") && end.contains("thread-4999"),
        "{end}"
    );
    fixture.state.update(TuiEvent::TurnStarted {
        started_at_ms: None,
        turn: 1,
        task: None,
    });
    fixture
        .state
        .update(TuiEvent::MessageDelta("Streaming answer".into()));
    let streamed = draw_surface_fixture(&mut fixture, 160, 40);
    assert!(streamed.contains("› Usage"), "{streamed}");
    assert_eq!(
        builds(&fixture),
        before,
        "stable inputs reuse the row projection"
    );
}

#[test]
fn threads_catalog_reads_on_a_worker_while_the_console_can_draw() {
    let mut fixture = Fixture::new();
    let (events, results) = mpsc::unbounded();
    fixture.state.console_event_tx = Some(events);
    let (release, proceed) = mpsc::bounded(1);
    crate::console::catalog_loading::with_catalog_loader(
        move |workspace, offset, _| {
            assert_eq!(offset, 0);
            assert_eq!(
                std::thread::current().name(),
                Some("deepanvil-tui-threads-catalog")
            );
            proceed
                .recv_timeout(std::time::Duration::from_secs(2))
                .unwrap();
            Ok(paged_sessions(
                &[("Loaded saved thread", workspace)],
                None,
                true,
            ))
        },
        || {
            draw_surface_fixture(&mut fixture, 160, 40);
            console_key(&mut fixture, 't');
            let frame = draw_surface_fixture(&mut fixture, 160, 40);
            assert!(frame.contains("New thread"));
            assert!(!frame.contains("Loaded saved thread"));
            release.send(()).unwrap();
        },
    );
    fixture.state.update(
        results
            .recv_timeout(std::time::Duration::from_secs(2))
            .unwrap(),
    );
    assert!(draw_surface_fixture(&mut fixture, 160, 40).contains("Loaded saved thread"));
}

#[test]
fn reopening_threads_waits_for_the_catalog_reader_and_uses_latest_query() {
    let mut fixture = Fixture::new();
    let (events, results) = mpsc::unbounded();
    fixture.state.console_event_tx = Some(events);
    let (reads, requests) = mpsc::unbounded();
    let (release, proceed) = mpsc::unbounded();
    let timeout = Duration::from_secs(2);
    crate::console::catalog_loading::with_catalog_loader(
        move |workspace, _, query| {
            reads.send(query.map(str::to_owned)).unwrap();
            proceed.recv_timeout(timeout).ok();
            Ok(paged_sessions(
                &[(query.unwrap_or("old"), workspace)],
                None,
                true,
            ))
        },
        || {
            draw_surface_fixture(&mut fixture, 160, 40);
            console_key(&mut fixture, 't');
            draw_surface_fixture(&mut fixture, 160, 40);
            assert_eq!(requests.recv_timeout(timeout).unwrap(), None);
            console_key(&mut fixture, 't');
            console_key(&mut fixture, 't');
            draw_surface_fixture(&mut fixture, 160, 40);
            submit_slash(&mut fixture, "/resume intermediate");
            crate::console::actions::set_threads_query(&mut fixture.state, "latest".into());
            assert_eq!(
                requests.recv_timeout(Duration::from_millis(50)),
                Err(mpsc::RecvTimeoutError::Timeout)
            );
            release.send(()).unwrap();
            fixture.state.update(results.recv_timeout(timeout).unwrap());
            assert_eq!(
                requests.recv_timeout(timeout).unwrap().as_deref(),
                Some("latest")
            );
            release.send(()).unwrap();
            fixture.state.update(results.recv_timeout(timeout).unwrap());
            let frame = draw_surface_fixture(&mut fixture, 160, 40);
            assert!(frame.contains("› latest"), "{frame}");
            assert!(requests.is_empty());
        },
    );
}

#[test]
fn threads_discards_a_browse_page_received_during_empty_search() {
    let mut fixture = Fixture::new();
    let (events, results) = mpsc::unbounded();
    fixture.state.console = Some(Default::default());
    fixture.state.console_event_tx = Some(events);
    let timeout = Duration::from_secs(2);
    let titles = std::sync::Mutex::new(
        ["First browse page", "Search page", "Restored browse page"].into_iter(),
    );
    crate::console::catalog_loading::with_catalog_loader(
        move |workspace, _, query| {
            assert_eq!(query, None);
            let title = titles.lock().unwrap().next().unwrap();
            Ok(paged_sessions(&[(title, workspace)], None, true))
        },
        || {
            crate::console::catalog_loading::request(&mut fixture.state, false);
            crate::console::actions::begin_threads_search(&mut fixture.state);
            fixture.state.update(results.recv_timeout(timeout).unwrap());
            let threads = &fixture.state.console.as_ref().unwrap().threads;
            assert!(threads.catalog.is_none());
            assert!(threads.search.as_ref().unwrap().catalog.is_none());

            fixture.state.update(results.recv_timeout(timeout).unwrap());
            assert!(draw_surface_fixture(&mut fixture, 160, 40).contains("Search page"));
            crate::console::actions::leave_search_mode(&mut fixture.state);
            fixture.state.update(results.recv_timeout(timeout).unwrap());
            assert!(
                draw_surface_fixture(&mut fixture, 160, 40).contains("Restored browse page")
            );
        },
    );
}

#[test]
fn threads_discards_a_page_from_a_closed_search_with_the_same_query() {
    let mut fixture = Fixture::new();
    let (events, results) = mpsc::unbounded();
    fixture.state.console = Some(Default::default());
    fixture.state.console_event_tx = Some(events);
    let timeout = Duration::from_secs(2);
    let titles =
        std::sync::Mutex::new(["login before closing", "login after reopening"].into_iter());
    crate::console::catalog_loading::with_catalog_loader(
        move |workspace, _, query| {
            assert_eq!(query, Some("login"));
            let title = titles.lock().unwrap().next().unwrap();
            Ok(paged_sessions(&[(title, workspace)], None, true))
        },
        || {
            crate::console::actions::set_threads_query(&mut fixture.state, "login".into());
            crate::console::actions::leave_search_mode(&mut fixture.state);
            crate::console::actions::set_threads_query(&mut fixture.state, "login".into());
            fixture.state.update(results.recv_timeout(timeout).unwrap());
            let threads = &fixture.state.console.as_ref().unwrap().threads;
            assert!(threads.search.as_ref().unwrap().catalog.is_none());

            fixture.state.update(results.recv_timeout(timeout).unwrap());
            let frame = draw_surface_fixture(&mut fixture, 160, 40);
            assert!(frame.contains("login after reopening"), "{frame}");
        },
    );
}

#[test]
fn threads_refreshes_an_empty_query_result_after_backfill() {
    let mut fixture = Fixture::new();
    let (events, results) = mpsc::unbounded();
    fixture.state.console_event_tx = Some(events);
    let (release, proceed) = mpsc::bounded(1);
    let (reads, queries) = mpsc::unbounded();
    let first_read = std::sync::atomic::AtomicBool::new(true);
    crate::console::catalog_loading::with_catalog_loader(
        move |workspace, offset, query| {
            assert_eq!(offset, 0);
            reads.send(query.map(str::to_owned)).unwrap();
            let page = if first_read.swap(false, std::sync::atomic::Ordering::Relaxed) {
                paged_sessions(&[], Some(0), false)
            } else {
                proceed
                    .recv_timeout(std::time::Duration::from_secs(2))
                    .unwrap();
                paged_sessions(&[("needle in history", workspace)], None, true)
            };
            Ok(page)
        },
        || {
            fixture.state.console = Some(Default::default());
            crate::console::actions::start_resume_search(&mut fixture.state, "needle".into());
            let timeout = std::time::Duration::from_secs(2);
            fixture.state.update(results.recv_timeout(timeout).unwrap());
            assert_eq!(
                queries.recv_timeout(timeout).unwrap().as_deref(),
                Some("needle")
            );
            assert!(
                !fixture
                    .state
                    .console
                    .as_ref()
                    .unwrap()
                    .threads
                    .visible_catalog()
                    .unwrap()
                    .backfill_complete()
            );
            release.send(()).unwrap();
            fixture
                .state
                .update(results.recv_timeout(timeout).expect("backfill refresh"));
            assert_eq!(
                queries.recv_timeout(timeout).unwrap().as_deref(),
                Some("needle")
            );
            let catalog = fixture
                .state
                .console
                .as_ref()
                .unwrap()
                .threads
                .visible_catalog()
                .unwrap();
            assert!(catalog.backfill_complete());
            assert_eq!(catalog.sessions()[0].title, "needle in history");
            let selection = &fixture.state.console.as_ref().unwrap().threads.selected_id;
            let identity =
                crate::session_picker_actions::session_catalog_identity(&catalog.sessions()[0]);
            assert!(
                matches!(selection, Some(crate::console::threads::RowIdentity::Saved(id)) if id == identity)
            );
        },
    );
}

#[test]
fn threads_ctrl_r_retries_the_same_catalog_query_after_a_failure() {
    let mut fixture = console_threads_fixture();
    let (events, results) = mpsc::unbounded();
    fixture.state.console_event_tx = Some(events);
    let timeout = std::time::Duration::from_secs(2);
    let first = std::sync::atomic::AtomicBool::new(true);
    crate::console::catalog_loading::with_catalog_loader(
        move |workspace, offset, query| {
            assert_eq!((offset, query), (0, Some("retry")));
            if first.swap(false, std::sync::atomic::Ordering::Relaxed) {
                Err(io::Error::other("offline index"))
            } else {
                Ok(paged_sessions(&[("retry result", workspace)], None, true))
            }
        },
        || {
            route_surface_event(&mut fixture, Event::Paste("retry".into()));
            fixture.state.update(results.recv_timeout(timeout).unwrap());
            let frame = draw_surface_fixture(&mut fixture, 160, 40);
            assert!(
                frame.contains("Could not load saved") && frame.contains("Ctrl+R to retry."),
                "{frame}"
            );
            console_key(&mut fixture, 'r');
            fixture.state.update(
                results
                    .recv_timeout(timeout)
                    .expect("retry of the current query"),
            );
            let frame = draw_surface_fixture(&mut fixture, 160, 40);
            assert!(
                frame.contains("retry result") && !frame.contains("Ctrl+R to retry."),
                "{frame}"
            );
        },
    );
}

#[test]
fn threads_navigation_near_the_catalog_end_reads_page_two_on_the_worker() {
    use crate::console::ConsoleFocus;
    use crate::console::threads::{ConsoleEntry, RowIdentity};
    let timeout = std::time::Duration::from_secs(2);
    for key in [KeyCode::End, KeyCode::PageDown, KeyCode::Up] {
        let mut fixture = Fixture::new();
        let (events, results) = mpsc::unbounded();
        fixture.state.console_event_tx = Some(events);
        let (reads, offsets) = mpsc::unbounded();
        let mut console = crate::console::ConsoleState {
            focus: ConsoleFocus::Threads,
            ..Default::default()
        };
        // Up crosses into the final catalog row from the first entry.
        if key == KeyCode::Up {
            console.threads.selected_id =
                Some(RowIdentity::Entry(ConsoleEntry::GoalsWorkflows));
        }
        fixture.state.console = Some(console);
        crate::console::catalog_loading::with_catalog_loader(
            move |workspace, offset, _| {
                assert_eq!(
                    std::thread::current().name(),
                    Some("deepanvil-tui-threads-catalog")
                );
                reads.send(offset).unwrap();
                let page = if offset == 0 {
                    paged_sessions(&[("Page one thread", workspace)], Some(1), true)
                } else {
                    paged_sessions(&[("Page two thread", workspace)], None, true)
                };
                Ok(page)
            },
            || {
                draw_surface_fixture(&mut fixture, 160, 40);
                fixture
                    .state
                    .update(results.recv_timeout(timeout).expect("first page"));
                draw_surface_fixture(&mut fixture, 160, 40);
                assert_eq!(offsets.recv_timeout(timeout).unwrap(), 0);
                surface_key(&mut fixture, key, KeyModifiers::NONE);
                fixture.state.update(
                    results
                        .recv_timeout(timeout)
                        .unwrap_or_else(|_| panic!("{key:?} requests page two")),
                );
                assert_eq!(offsets.recv_timeout(timeout).unwrap(), 1);
                let threads = &fixture.state.console.as_ref().unwrap().threads;
                let catalog = threads.catalog.as_ref().unwrap();
                assert_eq!(
                    catalog
                        .sessions()
                        .iter()
                        .map(|session| session.title.as_str())
                        .collect::<Vec<_>>(),
                    ["Page one thread", "Page two thread"]
                );
            },
        );
    }
}

#[test]
fn threads_refresh_preserves_the_selection_on_an_already_loaded_later_page() {
    let mut fixture = console_threads_fixture();
    let (events, results) = mpsc::unbounded();
    fixture.state.console_event_tx = Some(events);
    let timeout = Duration::from_secs(2);
    crate::console::catalog_loading::with_catalog_loader(
        |workspace, offset, _| match offset {
            0 => Ok(paged_sessions(&[("first page", workspace)], Some(1), true)),
            1 => Ok(paged_sessions(&[("second page", workspace)], None, true)),
            _ => panic!("unexpected offset {offset}"),
        },
        || {
            draw_surface_fixture(&mut fixture, 160, 40);
            fixture.state.update(results.recv_timeout(timeout).unwrap());
            draw_surface_fixture(&mut fixture, 160, 40);
            surface_key(&mut fixture, KeyCode::End, KeyModifiers::NONE);
            fixture.state.update(results.recv_timeout(timeout).unwrap());
            fixture.state.console.as_mut().unwrap().threads.selected_id = Some(
                crate::console::threads::RowIdentity::Saved("second page".into()),
            );
            assert!(draw_surface_fixture(&mut fixture, 160, 40).contains("› second page"));
            fixture.state.update(TuiEvent::SavedSessionsUpdated {
                sessions: vec![],
                next_offset: None,
                backfill_complete: true,
                notice: "Saved catalog changed".into(),
            });
            fixture.state.update(results.recv_timeout(timeout).unwrap());
            let refreshed = draw_surface_fixture(&mut fixture, 160, 40);
            assert!(refreshed.contains("› second page"), "{refreshed}");
        },
    );
}

#[test]
fn threads_keeps_the_current_project_header_selected_and_collapsed_after_loading() {
    let workspace = tempfile::tempdir().unwrap();
    let mut fixture = Fixture::new();
    fixture.state.project_path = workspace.path().display().to_string();
    draw_surface_fixture(&mut fixture, 160, 40);
    console_key(&mut fixture, 't');
    fixture.state.console.as_mut().unwrap().focus = crate::console::ConsoleFocus::Threads;
    surface_key(&mut fixture, KeyCode::Down, KeyModifiers::NONE);
    surface_key(&mut fixture, KeyCode::Left, KeyModifiers::NONE);
    let page = paged_sessions(&[("saved", &fixture.state.project_path)], None, true);
    fixture.state.console.as_mut().unwrap().threads.catalog = Some(
        crate::session_catalog::SessionCatalog::from_page(&fixture.state.project_path, page),
    );
    let frame = draw_surface_fixture(&mut fixture, 160, 40);
    assert!(
        frame.contains("› ▸") && !frame.contains("Current conversation"),
        "{frame}"
    );
}

#[test]
fn threads_selects_the_nearest_surviving_row_above_a_removed_selection() {
    let mut fixture = console_threads_fixture();
    fixture.state.replace_workflow_tasks_for_test(vec![]);
    select_saved_preview(&mut fixture, "");
    surface_key(&mut fixture, KeyCode::Down, KeyModifiers::NONE);
    assert!(draw_surface_fixture(&mut fixture, 160, 40).contains("› Saved parser tests"));
    let page = paged_sessions(
        &[
            ("inserted", "/work/demo-app"),
            ("current", "/work/demo-app"),
        ],
        None,
        true,
    );
    fixture.state.console.as_mut().unwrap().threads.catalog = Some(
        crate::session_catalog::SessionCatalog::from_page(&fixture.state.project_path, page),
    );
    let frame = draw_surface_fixture(&mut fixture, 160, 40);
    assert!(frame.contains("› ● current"), "{frame}");
}

#[test]
fn threads_selection_survives_an_agent_task_update() {
    let mut fixture = console_threads_fixture();
    fixture.state.replace_workflow_tasks_for_test(vec![]);
    select_saved_preview(&mut fixture, "");
    surface_key(&mut fixture, KeyCode::Down, KeyModifiers::NONE);
    let frame = draw_surface_fixture(&mut fixture, 160, 40);
    assert!(frame.contains("› Saved parser tests"), "{frame}");
    let agent = console_conversation_fixture().state.workflow_tasks()[0].clone();
    fixture.state.replace_workflow_tasks_for_test(vec![agent]);
    surface_key(&mut fixture, KeyCode::Enter, KeyModifiers::NONE);
    assert!(
        matches!(fixture.action_rx.try_recv(), Ok(UserAction::ResumeSavedSession { session_id }) if session_id == "saved")
    );
}

#[test]
fn paste_follows_console_column_focus_and_preserves_the_draft() {
    let mut fixture = console_threads_fixture();
    let draft = textarea_text(&fixture.textarea);
    route_surface_event(&mut fixture, Event::Paste("saved parser".into()));
    assert_eq!(
        fixture.state.console.as_ref().unwrap().threads.query,
        "saved parser"
    );
    assert_eq!(textarea_text(&fixture.textarea), draft);
    draw_surface_fixture(&mut fixture, 120, 34);
    for _ in 0..2 {
        surface_key(&mut fixture, KeyCode::Tab, KeyModifiers::NONE);
    }
    route_surface_event(&mut fixture, Event::Paste("leave the draft alone".into()));
    assert_eq!(textarea_text(&fixture.textarea), draft);
}

#[test]
fn threads_lists_new_thread_current_project_first_and_entries_last() {
    let mut fixture = console_threads_fixture();
    let frame = draw_surface_fixture(&mut fixture, 160, 40);
    let mut previous = 0;
    for text in [
        "+ New thread",
        "Search threads",
        "/work/demo-app",
        "Current conversation",
        "Saved parser tests",
        "/work/tools · 1",
        "Goals & workflows",
        "Skills",
        "MCP",
        "Settings",
        "Usage",
    ] {
        let position = frame[previous..]
            .find(text)
            .unwrap_or_else(|| panic!("missing {text} in {frame}"));
        previous += position + text.len();
    }
    assert!(!frame.contains("Other project task"));
}

#[test]
fn threads_search_starts_from_the_search_row() {
    let mut fixture = console_threads_fixture();
    fixture.state.console.as_mut().unwrap().focus = crate::console::ConsoleFocus::Center;
    click_console_row(&mut fixture, "Search threads", 2);
    assert!(
        fixture
            .state
            .console
            .as_ref()
            .unwrap()
            .threads
            .search
            .is_some()
    );
    let frame = draw_surface_fixture(&mut fixture, 160, 40);
    assert!(frame.contains("Search conversations"), "{frame}");
    assert!(!frame.contains("+ New thread"), "{frame}");
    assert_eq!(
        fixture.state.console.as_ref().unwrap().focus,
        crate::console::ConsoleFocus::Threads
    );
}

#[test]
fn threads_search_starts_with_slash_or_printable_input() {
    for (key, modifiers, query) in [
        ('/', KeyModifiers::NONE, ""),
        ('登', KeyModifiers::NONE, "登"),
        ('L', KeyModifiers::SHIFT, "L"),
    ] {
        let mut fixture = console_threads_fixture();
        surface_key(&mut fixture, KeyCode::Char(key), modifiers);
        assert_eq!(fixture.state.console.as_ref().unwrap().threads.query, query);
        let frame = draw_surface_fixture(&mut fixture, 160, 40);
        assert!(!frame.contains("+ New thread"), "{frame}");
    }
}

#[test]
fn threads_search_navigation_previews_the_selected_conversation() {
    let mut fixture = console_threads_fixture();
    route_surface_event(&mut fixture, Event::Paste("saved".into()));
    draw_surface_fixture(&mut fixture, 160, 40);
    surface_key(&mut fixture, KeyCode::Down, KeyModifiers::NONE);
    assert!(
        fixture
            .state
            .console
            .as_ref()
            .unwrap()
            .preview
            .active
            .is_some()
    );
}

#[test]
fn threads_search_loads_more_matching_conversations_from_the_catalog_worker() {
    let (mut fixture, results) = preview_fixture();
    let timeout = Duration::from_secs(2);
    let (release_page, wait_for_preview) = mpsc::bounded(1);
    crate::console::catalog_loading::with_catalog_loader(
        move |workspace, offset, query| {
            assert_eq!(query, Some("login"));
            match offset {
                0 => Ok(paged_sessions(&[("login first", workspace)], Some(1), true)),
                1 => {
                    wait_for_preview.recv_timeout(timeout).unwrap();
                    Ok(paged_sessions(&[("login second", workspace)], None, true))
                }
                _ => panic!("unexpected catalog offset {offset}"),
            }
        },
        || {
            route_surface_event(&mut fixture, Event::Paste("login".into()));
            fixture.state.update(results.recv_timeout(timeout).unwrap());
            assert!(draw_surface_fixture(&mut fixture, 160, 40).contains("1 matches"));
            crate::console::preview::with_loader(
                |_| Ok(Vec::new()),
                || surface_key(&mut fixture, KeyCode::Down, KeyModifiers::NONE),
            );
            let deadline = std::time::Instant::now() + timeout;
            let preview = results
                .recv_deadline(deadline)
                .expect("preview completes first");
            assert!(matches!(
                preview,
                TuiEvent::ConversationPreviewLoaded { .. }
            ));
            release_page.send(()).unwrap();
            fixture.state.update(preview);
            loop {
                let event = results
                    .recv_deadline(deadline)
                    .expect("second catalog page");
                fixture.state.update(event);
                let threads = &fixture.state.console.as_ref().unwrap().threads;
                if threads.visible_catalog().unwrap().sessions().len() == 2 {
                    break;
                }
            }
            let frame = draw_surface_fixture(&mut fixture, 160, 40);
            assert!(frame.contains("2 matches"), "{frame}");
        },
    );
}

#[test]
fn threads_search_shortcut_moves_focus_from_the_composer() {
    let mut fixture = console_threads_fixture();
    fixture.state.console.as_mut().unwrap().focus = crate::console::ConsoleFocus::Center;
    let draft = textarea_text(&fixture.textarea);
    console_key(&mut fixture, 's');
    assert_eq!(
        fixture.state.console.as_ref().unwrap().focus,
        crate::console::ConsoleFocus::Threads
    );
    assert_eq!(textarea_text(&fixture.textarea), draft);
}

#[test]
fn threads_search_enter_opens_the_match_and_restores_the_list() {
    let mut fixture = console_threads_fixture();
    route_surface_event(&mut fixture, Event::Paste("parser".into()));
    surface_key(&mut fixture, KeyCode::Enter, KeyModifiers::NONE);
    assert!(
        matches!(fixture.action_rx.try_recv(), Ok(UserAction::ResumeSavedSession { session_id }) if session_id == "saved")
    );
    let frame = draw_surface_fixture(&mut fixture, 160, 40);
    assert!(
        frame.contains("+ New thread") && frame.contains("Search threads"),
        "{frame}"
    );
    assert!(
        matches!(fixture.state.console.as_ref().unwrap().threads.selected_id.as_ref(), Some(crate::console::threads::RowIdentity::Saved(id)) if id == "saved")
    );
}

#[test]
fn threads_search_opens_main_from_a_live_child() {
    let mut fixture = console_threads_fixture();
    fixture.state.update(TuiEvent::ChildFocusChanged {
        task_id: Some("reviewer".into()),
    });
    fixture.state.main_behind_child = Some(crate::types::SideParentStatus::Idle);
    route_surface_event(&mut fixture, Event::Paste("Current conversation".into()));
    surface_key(&mut fixture, KeyCode::Enter, KeyModifiers::NONE);
    assert!(matches!(
        fixture.action_rx.try_recv(),
        Ok(UserAction::ReturnToParentThread)
    ));
    let console = fixture.state.console.as_ref().unwrap();
    assert_eq!(console.focus, crate::console::ConsoleFocus::Center);
    assert!(console.threads.search.is_none());
}

#[test]
fn threads_search_stays_open_when_main_is_busy_behind_a_child() {
    let mut fixture = console_threads_fixture();
    fixture.state.update(TuiEvent::ChildFocusChanged {
        task_id: Some("reviewer".into()),
    });
    fixture.state.main_behind_child = Some(crate::types::SideParentStatus::Running);
    route_surface_event(&mut fixture, Event::Paste("Current conversation".into()));
    surface_key(&mut fixture, KeyCode::Enter, KeyModifiers::NONE);
    assert!(fixture.action_rx.is_empty());
    let console = fixture.state.console.as_ref().unwrap();
    assert_eq!(console.focus, crate::console::ConsoleFocus::Threads);
    assert!(console.threads.search.is_some());
    assert_eq!(
        console.threads.notice.as_deref(),
