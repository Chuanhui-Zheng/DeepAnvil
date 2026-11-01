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
