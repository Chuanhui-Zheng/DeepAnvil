use objc2_app_kit::NSRunningApplication;

use super::{
    MacDriver, apps, ax::AxElement, capture, error, events, foreground, resolve_window,
    tree::ElementTable,
};
use crate::{
    keys::{KeyStroke, parse_combo},
    protocol::{
        ActOutcome, ActParams, Action, Button, Direction, DriverError, ErrorKind, ObserveParams,
        Target,
    },
};

#[derive(Debug, PartialEq)]
enum RecipientDelivery {
    Background,
    Foreground,
}

fn recipient_delivery<T: PartialEq>(
    recipient_window: Option<&T>,
    selected_window: &T,
    foreground_fallback: bool,
    description: &str,
) -> Result<RecipientDelivery, DriverError> {
    if recipient_window == Some(selected_window) {
        Ok(RecipientDelivery::Background)
    } else if foreground_fallback {
        Ok(RecipientDelivery::Foreground)
    } else {
        Err(foreground(format!(
            "The {description} is in another window of the app; foreground delivery is required"
        )))
    }
}

// Keep the keyboard guard testable without native AX reads.
fn keyboard_recipient_delivery<T: PartialEq>(
    target: Option<Target>,
    selected_window: &T,
    foreground_fallback: bool,
    read_window: impl FnOnce() -> Result<Option<T>, DriverError>,
) -> Result<RecipientDelivery, DriverError> {
    // The target explains the request, but the app's actual focus receives keys.
    // Even an observed element cannot exempt that recipient from the boundary.
    let description = if matches!(target, Some(Target::Element { .. })) {
        "focus for the element target"
    } else {
        "focus"
    };
    let window = read_window()?;
    recipient_delivery(
        window.as_ref(),
        selected_window,
        foreground_fallback,
        description,
    )
}

struct RecipientBoundary<'a> {
    selected: &'a AxElement,
    foreground_fallback: bool,
    deadline: std::time::Instant,
}

impl RecipientBoundary<'_> {
    fn check(&self, element: &AxElement, description: &str) -> Result<(), DriverError> {
        let window = self.window_of(element)?;
        match recipient_delivery(
            window.as_ref(),
            self.selected,
            self.foreground_fallback,
            description,
        )? {
            RecipientDelivery::Background => Ok(()),
            RecipientDelivery::Foreground => Err(foreground(format!(
                "The {description} is in another window of the app"
            ))),
        }
    }

    fn window_of(&self, element: &AxElement) -> Result<Option<AxElement>, DriverError> {
        let mut current = element.clone();
        let mut visited = Vec::new();
        loop {
            check_scroll_deadline(self.deadline)?;
            if current == *self.selected {
                return Ok(Some(current));
            }
            if visited.contains(&current) {
                return Ok(None);
            }
            visited.push(current.clone());
            if let Some(window) = current.modal_attribute_element("AXWindow")?
                && window != current
            {
                current = window;
                continue;
            }
            // Some apps expose a sheet as AXWindow; resolve its attachment
            // rather than treating the sheet as an unrelated document window.
            let role = current.modal_attribute_string("AXRole")?;
            let subrole = current.modal_attribute_string("AXSubrole")?;
            if top_level_is_sheet(role.as_deref(), subrole.as_deref()) {
                let Some(parent) = current.modal_attribute_element("AXParent")? else {
                    return Ok(None);
                };
                current = parent;
            } else {
                return Ok((role.as_deref() == Some("AXWindow")).then_some(current));
            }
        }
    }

    fn keyboard(
        &self,
        application: &AxElement,
        element: &AxElement,
        target: Option<Target>,
    ) -> Result<(), DriverError> {
        match keyboard_recipient_delivery(target, self.selected, self.foreground_fallback, || {
            let focused = keyboard_recipient(application, Some(element))?
                .ok_or_else(|| foreground("The app has no focused element"))?;
            self.window_of(&focused)
        })? {
            RecipientDelivery::Background => Ok(()),
            RecipientDelivery::Foreground => {
                Err(foreground("The focus is in another window of the app"))
            }
        }
    }
}

pub(super) fn stale() -> DriverError {
    error(
        ErrorKind::Stale,
        "the window changed since the last observe; observe again",
    )
}

pub(super) fn should_collapse_type_selection(was_focused: bool) -> bool {
    !was_focused
}

fn type_target_is_still_focused<T: PartialEq>(
    was_focused: bool,
    target: &T,
    recipient: Option<&T>,
) -> bool {
    was_focused && recipient == Some(target)
}

pub(super) fn keyboard_target_is_focused<T: PartialEq>(
    target: Option<&T>,
    read_recipient: impl FnOnce(Option<&T>) -> Result<Option<T>, DriverError>,
) -> Result<bool, DriverError> {
    let Some(target) = target else {
        return Ok(false);
    };
    Ok(read_recipient(Some(target))?.as_ref() == Some(target))
}

fn foreground(message: impl Into<String>) -> DriverError {
    error(ErrorKind::NeedsForeground, message)
}

fn check_keyboard_recipient(
    app_pid: i32,
    target_pid: i32,
    focused_pid: i32,
    modal: bool,
) -> Result<(), DriverError> {
    if target_pid != app_pid || focused_pid != app_pid || modal {
        return Err(foreground(
            "Foreign keyboard recipients and modal sheets require the foreground",
        ));
    }
    Ok(())
}

enum ModalStep<T> {
    Root(bool),
    Parent(T),
    Unreadable,
}

fn modal_ancestry<T: Clone + PartialEq>(
    current: T,
    read: impl FnMut(T) -> Result<ModalStep<T>, DriverError>,
    action_deadline: std::time::Instant,
) -> Result<bool, DriverError> {
    modal_ancestry_until(current, read, action_deadline)
}

fn modal_ancestry_until<T: Clone + PartialEq>(
    mut current: T,
    mut read: impl FnMut(T) -> Result<ModalStep<T>, DriverError>,
    deadline: std::time::Instant,
) -> Result<bool, DriverError> {
    let mut visited = Vec::new();
    loop {
        if std::time::Instant::now() >= deadline {
            return Err(error(
                ErrorKind::Failed,
                "The modal check timed out; observe again",
            ));
        }
        if visited.contains(&current) {
            return Ok(true);
        }
        visited.push(current.clone());
        match read(current) {
            Ok(ModalStep::Root(modal)) => return Ok(modal),
            Ok(ModalStep::Parent(parent)) => current = parent,
            Ok(ModalStep::Unreadable) => return Ok(true),
            Err(failure) if failure.kind == ErrorKind::NeedsForeground => return Ok(true),
            Err(failure) => return Err(failure),
        }
    }
}

fn modal_for_recipient<T>(
    read_top_level: impl FnOnce() -> Result<Option<T>, DriverError>,
    inspect_top_level: impl FnOnce(T) -> Result<bool, DriverError>,
    read_window: impl FnOnce() -> Result<Option<T>, DriverError>,
    inspect_window: impl FnOnce(T) -> Result<bool, DriverError>,
    fallback: impl FnOnce() -> Result<bool, DriverError>,
) -> Result<bool, DriverError> {
    let result = (|| {
        let top = read_top_level()?;
        let has_top = top.is_some();
        if top.map(inspect_top_level).transpose()? == Some(true) {
            return Ok(true);
        }
        let window = read_window()?;
        if window.map(inspect_window).transpose()? == Some(true) {
            return Ok(true);
        }
        if has_top { Ok(false) } else { fallback() }
    })();
    match result {
        Err(failure) if failure.kind == ErrorKind::NeedsForeground => Ok(true),
        other => other,
    }
}

fn top_level_is_sheet(role: Option<&str>, subrole: Option<&str>) -> bool {
    role.is_none() || role == Some("AXSheet") || subrole == Some("AXSheet")
}

fn inspect_top_level(element: AxElement) -> Result<bool, DriverError> {
    let role = element.modal_attribute_string("AXRole")?;
    if role.as_deref() == Some("AXSheet") {
        return Ok(true);
    }
    let subrole = element.modal_attribute_string("AXSubrole")?;
    Ok(top_level_is_sheet(role.as_deref(), subrole.as_deref()))
}

fn inspect_modal_window(window: AxElement) -> Result<bool, DriverError> {
    Ok(window.modal_attribute_bool("AXModal")?.unwrap_or(false))
}

fn window_metadata_is_modal(
    role: Option<&str>,
    subrole: Option<&str>,
    modal: Option<bool>,
    parent_role: Option<&str>,
) -> bool {
    top_level_is_sheet(role, subrole) || modal == Some(true) || parent_role == Some("AXSheet")
}

fn inspect_fallback_window(window: AxElement) -> Result<bool, DriverError> {
    let role = window.modal_attribute_string("AXRole")?;
    let subrole = window.modal_attribute_string("AXSubrole")?;
    if window_metadata_is_modal(role.as_deref(), subrole.as_deref(), None, None) {
        return Ok(true);
    }
    let modal = window.modal_attribute_bool("AXModal")?;
    if modal == Some(true) {
        return Ok(true);
    }
    let parent_role = if let Some(parent) = window.modal_attribute_element("AXParent")? {
        Some(
            parent
                .modal_attribute_string("AXRole")?
                .ok_or_else(|| foreground("Unreadable window parent role"))?,
        )
    } else {
        None
    };
    Ok(window_metadata_is_modal(
        role.as_deref(),
        subrole.as_deref(),
        modal,
        parent_role.as_deref(),
    ))
}

fn in_modal_sheet(
    element: &AxElement,
    action_deadline: std::time::Instant,
) -> Result<bool, DriverError> {
    modal_for_recipient(
        || element.modal_attribute_element("AXTopLevelUIElement"),
        inspect_top_level,
        || element.modal_attribute_element("AXWindow"),
        inspect_modal_window,
        || modal_parent_walk(element, action_deadline),
    )
}

fn modal_root(
    role: &str,
    inspect_window: impl FnOnce() -> Result<bool, DriverError>,
    read_application_modal: impl FnOnce() -> Result<bool, DriverError>,
) -> Result<Option<bool>, DriverError> {
    match role {
        "AXSheet" => Ok(Some(true)),
        "AXWindow" => inspect_window().map(Some),
        "AXApplication" => read_application_modal().map(Some),
        _ => Ok(None),
    }
}

fn modal_parent_walk(
    element: &AxElement,
    action_deadline: std::time::Instant,
) -> Result<bool, DriverError> {
    modal_ancestry(
        element.clone(),
        |element| {
            let Some(role) = element.modal_attribute_string("AXRole")? else {
                return Ok(ModalStep::Unreadable);
            };
            if let Some(modal) = modal_root(
                &role,
                || inspect_fallback_window(element.clone()),
                || Ok(element.modal_attribute_bool("AXModal")?.unwrap_or(false)),
            )? {
                return Ok(ModalStep::Root(modal));
            }
            Ok(element
                .modal_attribute_element("AXParent")?
                .map_or(ModalStep::Unreadable, ModalStep::Parent))
        },
        action_deadline,
    )
}

fn check_recipient_security(
    approved: bool,
    target_secure: bool,
    app_secure: bool,
    system_secure: bool,
) -> Result<(), DriverError> {
    if !approved && (target_secure || app_secure || system_secure) {
        return Err(error(
            ErrorKind::NeedsSecureApproval,
            "Entering text into a password field requires approval",
        ));
    }
    Ok(())
}

fn check_background_keyboard(
    pid: i32,
    application: &AxElement,
    target: &AxElement,
    action_deadline: std::time::Instant,
) -> Result<(), DriverError> {
    let focused = keyboard_recipient(application, Some(target))?
        .ok_or_else(|| foreground("The app has no focused element"))?;
    let target_pid = target.pid()?;
    let focused_pid = focused.pid()?;
    // Reject foreign handles before asking their ancestry any more questions.
    check_keyboard_recipient(pid, target_pid, focused_pid, false)?;
    check_keyboard_recipient(
        pid,
        target_pid,
        focused_pid,
        in_modal_sheet(&focused, action_deadline)?,
    )
}

#[cfg(feature = "test-utils")]
static LAST_ACTION_DEADLINE: std::sync::Mutex<Option<std::time::Instant>> =
    std::sync::Mutex::new(None);
#[cfg(feature = "test-utils")]
pub fn test_last_action_deadline() -> Option<std::time::Instant> {
    *LAST_ACTION_DEADLINE.lock().unwrap()
}

impl MacDriver {
    pub(super) fn act(&mut self, params: ActParams) -> Result<ActOutcome, DriverError> {
        let action_deadline = std::time::Instant::now() + crate::timing::FOREGROUND_ACTION_LIMIT;
        #[cfg(feature = "test-utils")]
        {
            *LAST_ACTION_DEADLINE.lock().unwrap() = Some(action_deadline);
        }

        capture::check_unlocked()?;
        let app = apps::resolve_approved(&params.app)?;
        if !params.user_windows.is_empty()
            && let Action::Key { keys, .. } = &params.action
            && parse_combo(keys)
                .map_err(|message| error(ErrorKind::Failed, message))?
                .acts_on_every_window()
        {
            return Err(error(
                ErrorKind::UserWindow,
                crate::messages::app_wide_key(&app.name),
            ));
        }
        let pid = app
            .pid
            .ok_or_else(|| error(ErrorKind::AppNotFound, "The app is not running"))?;
        let application = AxElement::application(pid)?;
        let windows = capture::windows()?;
        // General shortcuts require proven AX emptiness and no real user windows.
        // A failed probe is inconclusive: let the normal resolver skip unreadable
        // candidates. With no usable window, only lone Cmd+N can recover.
        let ax_windows = if params.window.is_none() {
            super::app_window_facts(&application).ok()
        } else {
            None
        };
        let windowless = params.window.is_none()
            && super::windows::windowless(
                pid,
                &windows,
                ax_windows.as_deref(),
                &params.user_windows,
            );
        let resolved = if windowless {
            None
        } else {
            match resolve_window(
                &application,
                pid,
                &app.name,
                &windows,
                params.window,
                &params.user_windows,
            ) {
                Ok(resolved) => Some(resolved),
                Err(error) if recover_with_app_shortcut(params.window, &params.action, &error) => {
                    None
                }
                Err(error) => return Err(error),
            }
        };
        let Some((ax_window, window)) = resolved else {
            return self.app_shortcut(params, &application, &app.name, windowless, action_deadline);
        };
        let id = window.id;
        let table = self
            .element_tables
            .get(&(pid, id))
            .ok_or_else(|| error(ErrorKind::Stale, crate::messages::not_observed(id)))?;
        let frame = ax_window.position_size()?;
        if !frame
            .into_iter()
            .zip(table.window_frame)
            .all(|(a, b)| a.is_finite() && (a - b).abs() <= 1.0)
        {
            return Err(stale());
        }
        // Keep original focus for fallback unless a fresh recipient check
        // proves the target lost it before the background attempt.
        let mut type_target_was_focused = if let Action::Type {
            target: Some(target @ Target::Element { .. }),
            ..
        } = &params.action
        {
            let target = target_element(table, &application, *target)?;
            keyboard_target_is_focused(Some(&target), |target| {
                keyboard_recipient(&application, target)
            })?
        } else {
            false
        };
        let mut outcome = ActOutcome {
            foreground_used: false,
            note: None,
            scroll_position: None,
            observation: None,
        };
        let boundary = RecipientBoundary {
            selected: &ax_window,
            foreground_fallback: params.foreground_fallback,
            deadline: action_deadline,
        };
        let background = (|| {
            match &params.action {
                Action::Click {
                    target,
                    button,
                    count,
                    modifiers,
                } => {
                    // A point target only needs the window stale check above.
                    // Unsupported variants must not reach the native hit test.
                    let needs_foreground = *count == 2 || !modifiers.is_empty();
                    let click_message = "Double clicks and modified clicks require the foreground";
                    if matches!(target, Target::Point { .. }) {
                        if needs_foreground {
                            return Err(foreground(click_message));
                        }
                        if *button == Button::Right {
                            return Err(foreground("Right point clicks require the foreground"));
                        }
                    }
                    let hidden = NSRunningApplication::runningApplicationWithProcessIdentifier(pid)
                        .is_some_and(|app| app.isHidden());
                    let element = click_target_element(table, &application, *target, hidden)?;
                    if matches!(target, Target::Point { .. }) {
                        boundary.check(&element, "point")?;
                    }
                    if needs_foreground {
                        return Err(foreground(click_message));
                    }
                    match target {
                        Target::Element { .. } => {
                            let action = if *button == Button::Left {
                                "AXPress"
                            } else {
                                "AXShowMenu"
                            };
                            if !element.actions()?.iter().any(|a| a == action) {
                                return Err(foreground(format!(
                                    "The element does not support {action}"
                                )));
                            }
                            element.perform(action)?;
                        }
                        Target::Point { point } => {
                            let mut candidate = Some(element);
                            // The hit element plus at most five ancestors.
                            let mut pressed = false;
                            for depth in 0..=5 {
                                let Some(element) = candidate else { break };
                                if element.actions()?.iter().any(|a| a == "AXPress") {
                                    boundary.check(&element, "point")?;
                                    element.perform("AXPress")?;
                                    pressed = true;
                                    break;
                                }
                                if depth == 5 {
                                    break;
                                }
                                candidate = element.attribute_element("AXParent")?;
                            }
                            if !pressed {
                                return Err(foreground(format!(
                                    "no pressable element at ({},{})",
                                    point[0], point[1]
                                )));
                            }
                        }
                    }
                }
                Action::Type { text, target } => {
                    // Setting AXFocused again can replace an intentional selection.
                    let element = match target {
                        Some(target) if type_target_was_focused => {
                            let element = target_element(table, &application, *target)?;
                            let recipient = keyboard_recipient(&application, Some(&element))?;
                            type_target_was_focused = type_target_is_still_focused(
                                type_target_was_focused,
                                &element,
                                recipient.as_ref(),
                            );
                            if type_target_was_focused {
                                element
                            } else {
                                focus(table, &application, Some(*target), &boundary)?
                            }
                        }
                        _ => focus(table, &application, *target, &boundary)?,
                    };
                    check_type_recipient(&element, text)?;
                    boundary.keyboard(&application, &element, *target)?;
                    check_background_keyboard(pid, &application, &element, action_deadline)?;
                    check_secure_approval(&application, Some(&element), params.secure_approved)?;
                    if target.is_some() {
                        let focused = keyboard_recipient(&application, Some(&element))?
                            .ok_or_else(|| foreground("The app has no focused element"))?;
                        boundary.check(&focused, "focus")?;
                        if should_collapse_type_selection(type_target_was_focused) {
                            focused.collapse_selection_to_end();
                        }
                        check_secure_approval(
                            &application,
                            Some(&element),
                            params.secure_approved,
                        )?;
                    }
                    let recipient = keyboard_recipient(&application, Some(&element))?
                        .ok_or_else(|| foreground("The app has no focused element"))?;
                    boundary.check(&recipient, "focus")?;
                    check_type_recipient(&recipient, text)?;
                    events::post_unicode_text(pid, text, || {
                        verify_type_recipient(&application, &recipient, false)
                    })?;
                }
                Action::Key { keys, target } => {
                    let stroke =
                        parse_combo(keys).map_err(|message| error(ErrorKind::Failed, message))?;
                    // On the real Mac, process-directed Cmd+A/Cmd+S events
                    // reached the app but did not dispatch its menu shortcut.
                    let element = focus(table, &application, *target, &boundary)?;
                    boundary.keyboard(&application, &element, *target)?;
                    check_background_keyboard(pid, &application, &element, action_deadline)?;
                    if stroke.enters_text() {
                        check_secure_approval(
                            &application,
                            Some(&element),
                            params.secure_approved,
                        )?;
                    }
                    if stroke.modifiers.cmd {
                        return Err(foreground("Command shortcuts require the foreground"));
                    }
                    events::post_key(pid, stroke)?;
                }
                Action::Scroll {
                    target,
                    direction,
                    amount,
                } => {
                    let element = target_element(table, &application, *target)?;
                    if matches!(target, Target::Point { .. }) {
                        boundary.check(&element, "point")?;
                    }
                    outcome.scroll_position =
                        scroll(table, element, *direction, *amount, action_deadline)?;
                }
            }
            Ok(())
        })();
        if let Err(mut failure) = background {
            if failure.kind != ErrorKind::NeedsForeground {
                return Err(failure);
            }
            if !params.foreground_fallback {
                failure
                    .message
                    .push_str("; the foreground fallback is turned off");
                return Err(failure);
            }
            outcome.note = Some(foreground::run(
                type_target_was_focused,
                &application,
                &ax_window,
                table,
                &params,
                &self.aborted,
                action_deadline,
            )?);
            outcome.foreground_used = true;
        }
        if params.observe_after {
            let observation = self.observe(ObserveParams {
                app: params.app,
                window: Some(id),
                query: None,
                max_elements: 300,
                include_screenshot: params.include_screenshot,
                user_windows: params.user_windows.clone(),
            });
            match observation {
                Ok(observation) => outcome.observation = Some(observation),
                Err(_) if window_gone(&application, &ax_window, pid) => {
                    let note = outcome.note.get_or_insert_with(String::new);
                    if !note.is_empty() {
                        note.push_str("; ");
                    }
                    note.push_str("The window closed after the action; observe again.");
                }
                Err(failure)
                    if failure.kind == ErrorKind::WindowNotFound
                        && ax_window.attribute_bool("AXMinimized").ok().flatten() == Some(true) =>
                {
                    let note = outcome.note.get_or_insert_with(String::new);
                    if !note.is_empty() {
                        note.push_str("; ");
                    }
                    note.push_str(
                        "The window was minimized again after the action; observe again.",
                    );
                }
                // The action was delivered: a failure here must not look like
                // one, or the caller could send it again.
                Err(failure) if failure.kind == ErrorKind::WindowNotFound => {
                    let note = outcome.note.get_or_insert_with(String::new);
                    if !note.is_empty() {
                        note.push_str("; ");
                    }
                    note.push_str(crate::messages::WINDOW_UNUSABLE_AFTER_ACTION);
                }
                Err(failure) => return Err(failure),
            }
        }
        Ok(outcome)
    }

    /// General shortcuts require no AX window and no real user windows.
    /// Otherwise only lone Cmd+N may reach the user-window/desktop recovery path.
    fn app_shortcut(
        &mut self,
        params: ActParams,
        application: &AxElement,
        app_name: &str,
        windowless: bool,
        action_deadline: std::time::Instant,
    ) -> Result<ActOutcome, DriverError> {
        let Action::Key { keys, target: None } = &params.action else {
            return Err(error(
                ErrorKind::WindowNotFound,
                crate::messages::no_window(app_name),
            ));
        };
        let stroke = parse_combo(keys).map_err(|message| error(ErrorKind::Failed, message))?;
        if !app_shortcut_allowed(stroke, windowless) {
            return Err(error(
                ErrorKind::WindowNotFound,
                crate::messages::no_window(app_name),
            ));
        }
        if !params.foreground_fallback {
            return Err(error(
                ErrorKind::NeedsForeground,
                "A shortcut for an app without a window needs the foreground; the foreground fallback is turned off",
            ));
        }
        let note = foreground::run_app_shortcut(
            application,
            app_name,
            stroke,
            windowless,
            &params.user_windows,
            &self.aborted,
            action_deadline,
        )?;
        let mut outcome = ActOutcome {
            foreground_used: true,
            note: Some(note),
            scroll_position: None,
            observation: None,
        };
        if params.observe_after {
            // Show a new window, or warn that Cmd+N may have acted in a user window.
            match self.observe(ObserveParams {
                app: params.app,
                window: None,
                query: None,
                max_elements: 300,
                include_screenshot: params.include_screenshot,
                user_windows: params.user_windows.clone(),
            }) {
                Ok(observation) => outcome.observation = Some(observation),
                Err(_) => {
                    let note = outcome.note.get_or_insert_with(String::new);
                    note.push_str("; ");
                    note.push_str(if windowless {
                        "no window appeared yet; observe again"
                    } else {
                        crate::messages::CMD_N_OPENED_NO_WINDOW
                    });
                }
            }
        } else if !windowless {
            let note = outcome.note.get_or_insert_with(String::new);
            note.push_str("; ");
            note.push_str(crate::messages::CMD_N_OPENED_NO_WINDOW);
        }
        Ok(outcome)
    }
}

fn app_shortcut_allowed(stroke: KeyStroke, windowless: bool) -> bool {
    stroke.is_app_shortcut() && (windowless || stroke.opens_new_window())
}

fn recover_with_app_shortcut(window: Option<u32>, action: &Action, failure: &DriverError) -> bool {
    window.is_none()
        && matches!(
            failure.kind,
            ErrorKind::UserWindow | ErrorKind::WindowNotFound
        )
        && opens_new_window(action)
}

/// Lone untargeted Cmd+N is allowed when only user windows remain;
/// whether it opens a window depends on the app.
fn opens_new_window(action: &Action) -> bool {
    matches!(action, Action::Key { keys, target: None }
        if parse_combo(keys).is_ok_and(|stroke| stroke.opens_new_window()))
}

fn window_gone(application: &AxElement, window: &AxElement, pid: i32) -> bool {
    if NSRunningApplication::runningApplicationWithProcessIdentifier(pid).is_none() {
        return true;
    }
    application
        .elements("AXWindows")
        .is_ok_and(|windows| !windows.iter().any(|candidate| candidate.0 == window.0))
}

pub(super) fn check_type_recipient(element: &AxElement, text: &str) -> Result<(), DriverError> {
    validate_type_with_role(text, || element.attribute_string("AXRole"))
}

fn validate_type_with_role(
    text: &str,
    read_role: impl FnOnce() -> Result<Option<String>, DriverError>,
) -> Result<(), DriverError> {
    crate::type_text::validate_controls(text)
        .map_err(|message| error(ErrorKind::Failed, message))?;
    if !text.contains(['\t', '\n', '\r']) {
        return Ok(());
    }
    let role = read_role()?;
    crate::type_text::validate_recipient(text, role.as_deref())
        .map_err(|message| error(ErrorKind::Failed, message))
}

pub(super) fn verify_type_recipient(
    application: &AxElement,
    recipient: &AxElement,
    foreground: bool,
) -> Result<(), DriverError> {
    let focused = keyboard_recipient(application, Some(recipient))?;
    if focused.as_ref().is_none_or(|focus| focus.0 != recipient.0) {
        return Err(error(
            ErrorKind::Failed,
            "The keyboard recipient changed; observe again",
        ));
    }
    if recipient.is_secure()? {
        return Err(error(
            ErrorKind::Failed,
            "The keyboard recipient became secure; observe again",
        ));
    }
    if foreground {
        let focused = AxElement::system_wide()?.attribute_element("AXFocusedUIElement")?;
        if focused.as_ref().is_none_or(|focus| focus.0 != recipient.0) {
            return Err(error(
                ErrorKind::Failed,
                "The system keyboard recipient changed; observe again",
            ));
        }
    }
    Ok(())
}

/// Check both the requested target and the actual recipient, after focus/click.
pub(super) fn check_secure_approval(
    application: &AxElement,
    target: Option<&AxElement>,
    approved: bool,
) -> Result<(), DriverError> {
    check_secure_recipients(application, target, approved, None)
}

pub(super) fn check_foreground_secure_approval(
    application: &AxElement,
    target: Option<&AxElement>,
    approved: bool,
) -> Result<(), DriverError> {
    if approved {
        return Ok(());
    }
    let system_focus = AxElement::system_wide()?.attribute_element("AXFocusedUIElement")?;
    check_secure_recipients(application, target, approved, system_focus.as_ref())?;
    if system_focus.is_none() {
        return Err(error(
            ErrorKind::Failed,
            "The system has no focused element",
        ));
    }
    Ok(())
}

fn check_secure_recipients(
    application: &AxElement,
    target: Option<&AxElement>,
    approved: bool,
    system_focus: Option<&AxElement>,
) -> Result<(), DriverError> {
    if approved {
        return Ok(());
    }
    let focused = keyboard_recipient(application, target)?;
    check_recipient_security(
        approved,
        target
            .map(AxElement::is_secure)
            .transpose()?
            .unwrap_or(false),
        focused
            .as_ref()
            .map(AxElement::is_secure)
            .transpose()?
            .unwrap_or(false),
        system_focus
            .map(AxElement::is_secure)
            .transpose()?
            .unwrap_or(false),
    )?;
    if focused.is_none() {
        return Err(error(ErrorKind::Failed, "The app has no focused element"));
    }
    Ok(())
}

fn click_target_element(
    table: &ElementTable,
    application: &AxElement,
    target: Target,
    hidden: bool,
) -> Result<AxElement, DriverError> {
    if hidden && matches!(target, Target::Point { .. }) {
        return Err(foreground("The app is hidden"));
    }
    target_element(table, application, target)
}

pub(super) fn target_element(
    table: &ElementTable,
    application: &AxElement,
    target: Target,
) -> Result<AxElement, DriverError> {
    match target {
        Target::Element { element } => {
            let entry = element
                .checked_sub(1)
                .and_then(|id| table.entries.get(id as usize))
                .ok_or_else(stale)?;
            if entry.element.attribute_string("AXRole")?.as_deref() != Some(entry.role.as_str()) {
                return Err(stale());
            }
            let label = entry.element.label(None)?;
            if label != entry.label {
                return Err(stale());
            }
            entry.element.position_size()?;
            Ok(entry.element.clone())
        }
        Target::Point { point } => {
            let (x, y) = table.geometry.to_screen(point).ok_or_else(|| {
                error(
                    ErrorKind::Failed,
                    "The point is outside the observed window",
                )
            })?;
            application.element_at_position(x as f32, y as f32)
        }
    }
}
fn focused_or_verified_target<T: Clone>(
    focused: Option<T>,
    target: Option<&T>,
    read: impl FnOnce(&T) -> Result<Option<bool>, DriverError>,
) -> Result<Option<T>, DriverError> {
    if focused.is_some() {
        return Ok(focused);
    }
    if let Some(target) = target
        && read(target)? == Some(true)
    {
        return Ok(Some(target.clone()));
    }
    Ok(None)
}

pub(super) fn keyboard_recipient(
    application: &AxElement,
    target: Option<&AxElement>,
) -> Result<Option<AxElement>, DriverError> {
    focused_or_verified_target(
        application.attribute_element("AXFocusedUIElement")?,
        target,
        |element| element.attribute_bool("AXFocused"),
    )
}

fn focus(
    table: &ElementTable,
    application: &AxElement,
    target: Option<Target>,
    boundary: &RecipientBoundary<'_>,
) -> Result<AxElement, DriverError> {
    if let Some(target) = target {
