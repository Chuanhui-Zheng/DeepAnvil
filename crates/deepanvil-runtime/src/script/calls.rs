//! The tool calls a script makes: which are allowed, how each one is run, and
//! what the person watching is told about them.

use std::path::Path;
use std::sync::Mutex;
use std::thread;
use std::time::{Duration, Instant};

use deepanvil_approval::ApprovalPolicy;
use deepanvil_core::approval_types::ActionKind;
use deepanvil_core::cancel::CancelToken;
use deepanvil_core::config::RunConfig;
use deepanvil_core::hook_types::HookEvent;
use deepanvil_core::tool_types::{ToolName, ToolRequest, ToolResult, ToolStatus};
use deepanvil_mcp::McpRegistry;

use super::engine::ScriptToolCall;
use crate::hooks::{HookContext, HookRunError, HookRunner};
use crate::tool_invocation::{
    ToolInvocation, apply_pre_tool_outcome_with_external, approval_request_for_invocation,
    prepare_tool_invocation_with_external,
};

/// The tools a script may call. Each reads and none changes anything.
pub(crate) const SCRIPT_TOOLS: [&str; 4] = ["read_file", "glob", "grep", "git_status"];

/// How much of one tool result a script is given. A script filters what it
/// reads, so it gets far more than a model would be shown.
pub(crate) const SCRIPT_TOOL_OUTPUT_BYTES: usize = 256 * 1024;

/// How much of a call the person watching is shown.
const SHOWN_ARGUMENT_CHARS: usize = 200;
const PREVIEW_LINES: usize = 5;
const PREVIEW_LINE_CHARS: usize = 120;
const PREVIEW_BYTES: usize = 400;
/// Deeper than any summary line starts, so the two are never mistaken.
const PREVIEW_INDENT: &str = "          ";

/// What a call of a batch is answered with when the script was stopped before
/// the call could start.
const NOT_STARTED: &str = "the script was stopped before this call started";

/// Runs one read-only tool request to its result. The calls a script started
/// together are run at the same time, so this is called from several threads.
pub(crate) trait ScriptToolExecutor: Sync {
    fn execute(&self, request: ToolRequest) -> ToolResult;

    /// Whether the script the calls belong to has been stopped: a call of a
    /// batch that has not started by then is not started.
    fn stopped(&self) -> bool {
        false
    }
}

/// Answers the tool calls of one script.
pub(crate) struct ScriptToolCalls<'a> {
    /// The id of the `run_script` call the script belongs to.
    pub(crate) script_call_id: &'a str,
    pub(crate) cwd: &'a Path,
    /// The deny rules a call meets, as the model's calls do, and the config
    /// that says where a read resolves its path from.
    pub(crate) policy: &'a ApprovalPolicy,
    pub(crate) config: &'a RunConfig,
    pub(crate) mcp_registry: &'a McpRegistry,
    pub(crate) hooks: &'a HookRunner,
    pub(crate) cancel: &'a CancelToken,
    pub(crate) executor: &'a dyn ScriptToolExecutor,
    pub(crate) max_calls: u32,
    /// How many of the calls started together run at the same time.
    pub(crate) max_parallel: usize,
    made: u32,
    report: Vec<String>,
}

/// One call of a batch, once it has been checked.
enum Checked {
    /// Past the call limit: not counted, not run, not reported.
    OverLimit(String),
    /// Counted, and refused before it ran.
    Refused {
        number: u32,
        error: String,
        checking: Duration,
    },
    /// Counted and allowed: the request to run.
    Allowed {
        number: u32,
        request: ToolRequest,
        checking: Duration,
    },
}

impl<'a> ScriptToolCalls<'a> {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        script_call_id: &'a str,
        cwd: &'a Path,
        policy: &'a ApprovalPolicy,
        config: &'a RunConfig,
        mcp_registry: &'a McpRegistry,
        hooks: &'a HookRunner,
        cancel: &'a CancelToken,
        executor: &'a dyn ScriptToolExecutor,
        max_calls: u32,
        max_parallel: usize,
    ) -> Self {
        Self {
            script_call_id,
            cwd,
            policy,
            config,
            mcp_registry,
            hooks,
            cancel,
            executor,
            max_calls,
            max_parallel,
            made: 0,
            report: Vec::new(),
        }
    }

    /// How many calls the script has been allowed to make.
    pub(crate) fn made(&self) -> u32 {
        self.made
    }

    /// One line for each call answered since the last time this was asked.
    pub(crate) fn drain_report(&mut self) -> Vec<String> {
        std::mem::take(&mut self.report)
    }

    /// Answers the calls a script started together: for each, in the order
    /// it was started, `Ok` with the tool's output or `Err` with why the
    /// script does not get one.
    pub(crate) fn answer(&mut self, calls: Vec<ScriptToolCall>) -> Vec<Result<String, String>> {
        // Checked one at a time, in the order the script made them: the
        // limit, the list, the schema and the hooks see calls in that order.
        let checked: Vec<Checked> = calls.iter().map(|call| self.check(call)).collect();
        let allowed: Vec<ToolRequest> = checked
            .iter()
            .filter_map(|checked| match checked {
                Checked::Allowed { request, .. } => Some(request.clone()),
                _ => None,
            })
            .collect();
        let mut ran = run_together(self.executor, allowed, self.max_parallel).into_iter();

        // Calls past the limit are not written, so they take no place in the
        // batch as the person watching sees it.
        let written = checked
            .iter()
            .filter(|checked| !matches!(checked, Checked::OverLimit(_)))
            .count();
        let mut place = 0;
        let mut answers = Vec::with_capacity(calls.len());
        for (call, checked) in calls.iter().zip(checked) {
            let (number, answer, took) = match checked {
                Checked::OverLimit(error) => {
                    answers.push(Err(error));
                    continue;
                }
                Checked::Refused {
                    number,
                    error,
                    checking,
                } => (number, Err(error), checking),
                Checked::Allowed {
                    number, checking, ..
                } => {
                    let (result, running) = ran.next().expect("each allowed call was run");
                    (number, answer_from(call, &result), checking + running)
                }
            };
            place += 1;
            self.report.extend(report_lines(
                number,
                batch_mark(place, written),
                call,
                &answer,
                took,
            ));
            answers.push(answer);
        }
        answers
    }

    fn check(&mut self, call: &ScriptToolCall) -> Checked {
        if self.made >= self.max_calls {
            return Checked::OverLimit(format!(
                "the script reached its limit of {} tool calls",
                self.max_calls
            ));
        }
        self.made += 1;
        let started = Instant::now();
        match self.allowed_request(call) {
            Ok(request) => Checked::Allowed {
                number: self.made,
                request,
                checking: started.elapsed(),
            },
            Err(error) => Checked::Refused {
                number: self.made,
                error,
                checking: started.elapsed(),
            },
        }
    }

    /// The request a call becomes if it may run, or why it may not.
    fn allowed_request(&self, call: &ScriptToolCall) -> Result<ToolRequest, String> {
        if !SCRIPT_TOOLS.contains(&call.tool.as_str()) {
            return Err(not_a_script_tool(&call.tool));
        }
        let name = ToolName::from_str(&call.tool).ok_or_else(|| not_a_script_tool(&call.tool))?;
        let request = ToolRequest {
            id: format!("{}:{}", self.script_call_id, self.made),
            name,
            action: ActionKind::Read,
            target: None,
            raw_arguments: Some(call.arguments.to_string()),
        };
        // The list above is what scripts are offered. This is what makes a
        // call safe to run without asking: it holds whatever the list says.
        if !deepanvil_tools::tool_is_available_readonly_concurrent(&request) {
            return Err(not_a_script_tool(&call.tool));
        }

        let invocation =
            prepare_tool_invocation_with_external(&request, 0, u32::MAX, self.mcp_registry, &[]);
        // A deny rule holds for a script's read as for the model's: the
        // script is told why, as the model is. The rule is met before the
        // pre-tool hook, as the model's call meets it, since the tool reads
        // the path in the call's arguments, whatever target a hook gives
        // the call; and after it, for the target the hook gives.
        let denied = |invocation: &ToolInvocation| {
            approval_request_for_invocation(invocation).and_then(|approval| {
                crate::deny_rules::deny_rule_refusal(
                    self.policy,
                    self.config,
                    self.cwd,
                    &approval,
                    &invocation.effective,
                )
            })
        };
        if let Some(denied) = denied(&invocation) {
            return Err(denied.reason);
        }
        let outcome = self
            .hooks
            .run_with_cancel_result(
                HookEvent::PreToolUse,
                HookContext {
                    cwd: &self.cwd.display().to_string(),
                    session_status: None,
                    tool_request: Some(&request),
                    tool_result: None,
                    before_messages: None,
                    after_messages: None,
                    usage: None,
                },
                self.cancel,
            )
            .map_err(|error| match error {
                HookRunError::Cancelled(_) => "the pre-tool hook was cancelled".to_string(),
                HookRunError::Failed(error) => format!("pre_tool_use hook blocked tool: {error}"),
            })?;
        let invocation =
            apply_pre_tool_outcome_with_external(invocation, &outcome, self.mcp_registry, &[])
                .map_err(|failure| failure_text(&failure.into_result()))?;
        if let Some(denied) = denied(&invocation) {
            return Err(denied.reason);
        }
        Ok(invocation.effective)
    }
}

/// What a script gets for a call that ran.
fn answer_from(call: &ScriptToolCall, result: &ToolResult) -> Result<String, String> {
    match result.status {
        // A script counts and searches what it is given. Part of a result
        // handed over as the result would give it a wrong answer with no
        // sign that anything is missing, so it gets an error to act on.
        ToolStatus::Completed if result.truncated => Err(format!(
            "{} returned more than {} KiB, the most a script is given at once; ask for less: \
             read_file takes offset and limit, grep takes head_limit and a narrower path",
            call.tool,
            SCRIPT_TOOL_OUTPUT_BYTES / 1024
        )),
        ToolStatus::Completed => Ok(result.output.clone().unwrap_or_default()),
        _ => Err(failure_text(result)),
    }
}

/// Runs the requests at the same time, at most `max_parallel` at once, and
/// returns each one's result and how long it took, in the order given. Once
/// the script is stopped, a request not yet started fails without running;
/// those already running are left to finish.
fn run_together(
    executor: &dyn ScriptToolExecutor,
    requests: Vec<ToolRequest>,
    max_parallel: usize,
) -> Vec<(ToolResult, Duration)> {
    let run = |request: ToolRequest| {
        if executor.stopped() {
            return (
                ToolResult::failed(&request, NOT_STARTED, None),
                Duration::ZERO,
            );
        }
        let started = Instant::now();
        let result = executor.execute(request);
        (result, started.elapsed())
    };
    let workers = max_parallel.max(1).min(requests.len());
    // A script that awaits each call makes batches of one: no thread for those.
    if workers <= 1 {
        return requests.into_iter().map(run).collect();
    }

    let results: Vec<Mutex<Option<(ToolResult, Duration)>>> =
        requests.iter().map(|_| Mutex::new(None)).collect();
    let waiting = Mutex::new(requests.into_iter().enumerate());
    thread::scope(|scope| {
        for _ in 0..workers {
            scope.spawn(|| {
                loop {
                    // Held only to take the next request, never while one runs.
                    let next = waiting.lock().expect("no worker holds this lock").next();
                    let Some((index, request)) = next else {
                        return;
                    };
                    let ran = run(request);
                    *results[index].lock().expect("each result has one writer") = Some(ran);
                }
            });
        }
    });
    results
        .into_iter()
        .map(|result| {
            result
                .into_inner()
                .expect("each result has one writer")
                .expect("each request was run")
        })
        .collect()
}

fn not_a_script_tool(tool: &str) -> String {
    format!(
        "{tool} is not available to scripts; a script can call {}",
        SCRIPT_TOOLS.join(", ")
    )
}

fn failure_text(result: &ToolResult) -> String {
    result
        .error
        .clone()
        .or_else(|| result.output.clone())
        .unwrap_or_else(|| "the tool call failed".to_string())
}

/// What is written for one call: how it ended, then the start of what came
/// back or of why nothing did.
fn report_lines(
    number: u32,
    mark: char,
    call: &ScriptToolCall,
    answer: &Result<String, String>,
    took: Duration,
) -> Vec<String> {
    let (ended, size, text) = match answer {
        Ok(text) => ("ok", format!(" · {}", super::shown_size(text.len())), text),
        Err(error) => ("failed", String::new(), error),
    };
    let mut lines = vec![format!(
        "{number:>3} {mark} {} {} · {ended} · {}ms{size}",
        call.tool,
        cut(
            &super::shown_line(&call.arguments.to_string()),
            SHOWN_ARGUMENT_CHARS
        ),
        took.as_millis()
    )];
    lines.extend(preview(text));
    lines
}

/// Joins the calls of one batch: `┬` opens it, `└` closes it, `├` between.
fn batch_mark(place: usize, of: usize) -> char {
    match (place, of) {
        (_, 0 | 1) => ' ',
        (1, _) => '┬',
        (place, of) if place == of => '└',
        _ => '├',
    }
}

/// The first `chars` characters of `text`, marked when more were left out.
fn cut(text: &str, chars: usize) -> String {
    match text.char_indices().nth(chars) {
        Some((end, _)) => format!("{}…", &text[..end]),
        None => text.to_string(),
    }
}

/// The start of `text`, within the three limits of a preview, measured on
/// the lines as they are written.
fn preview(text: &str) -> Vec<String> {
    let total = text.lines().count();
    let mut shown = Vec::new();
    let mut bytes = 0;
    for line in text.lines().take(PREVIEW_LINES) {
        let mut line = cut(&super::shown_line(line), PREVIEW_LINE_CHARS);
        if bytes + line.len() > PREVIEW_BYTES {
            if !shown.is_empty() {
                break;
            }
            // One line of wide characters can pass the byte limit by itself.
            let mut end = PREVIEW_BYTES - '…'.len_utf8();
            while !line.is_char_boundary(end) {
                end -= 1;
            }
            line = format!("{}…", &line[..end]);
        }
        bytes += line.len();
        shown.push(format!("{PREVIEW_INDENT}{line}"));
    }
    if total > shown.len() {
        let more = total - shown.len();
        shown.push(format!(
            "{PREVIEW_INDENT}… {more} more line{}",
            if more == 1 { "" } else { "s" }
        ));
    }
    shown
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Condvar, Mutex};

    use deepanvil_core::hook_types::HookConfig;
    use serde_json::json;

    use super::*;

    /// Records the requests it is given and answers each as told.
    struct Recorder {
        requests: Mutex<Vec<ToolRequest>>,
        fail_with: Option<&'static str>,
    }

    impl Recorder {
        fn answering() -> Self {
            Self {
                requests: Mutex::new(Vec::new()),
                fail_with: None,
            }
        }

        fn failing(error: &'static str) -> Self {
            Self {
                requests: Mutex::new(Vec::new()),
                fail_with: Some(error),
            }
        }

        fn requests(&self) -> Vec<ToolRequest> {
            self.requests.lock().unwrap().clone()
        }

        fn ids(&self) -> Vec<String> {
            let mut ids: Vec<String> = self
                .requests()
                .into_iter()
                .map(|request| request.id)
                .collect();
            // Calls of one batch finish in any order.
            ids.sort();
            ids
        }
    }

    impl ScriptToolExecutor for Recorder {
        fn execute(&self, request: ToolRequest) -> ToolResult {
            let result = match self.fail_with {
                Some(error) => ToolResult::failed(&request, error, None),
                None => {
                    ToolResult::completed(&request, format!("ran {}", request.name.as_str()), false)
                }
            };
            self.requests.lock().unwrap().push(request);
            result
        }
    }

    fn call(tool: &str, arguments: serde_json::Value) -> ScriptToolCall {
        ScriptToolCall {
            tool: tool.to_string(),
            arguments,
        }
    }

    /// Answers one call on its own, as a script that awaits each call does.
    fn one(calls: &mut ScriptToolCalls<'_>, call: ScriptToolCall) -> Result<String, String> {
        calls.answer(vec![call]).remove(0)
    }

    struct Fixture {
        cwd: tempfile::TempDir,
        policy: ApprovalPolicy,
        config: RunConfig,
        mcp_registry: McpRegistry,
        hooks: HookRunner,
        cancel: CancelToken,
    }

    impl Fixture {
        fn new(hooks: Vec<HookConfig>) -> Self {
            Self {
                cwd: tempfile::tempdir().expect("tempdir"),
                policy: ApprovalPolicy::new(deepanvil_core::approval_types::ApprovalMode::Suggest),
                config: RunConfig::default(),
                mcp_registry: McpRegistry::default(),
                hooks: HookRunner::new(hooks),
                cancel: CancelToken::new(),
            }
        }

        fn calls<'a>(
            &'a self,
            executor: &'a dyn ScriptToolExecutor,
            max_calls: u32,
        ) -> ScriptToolCalls<'a> {
            self.calls_at_once(executor, max_calls, 8)
        }

        fn calls_at_once<'a>(
            &'a self,
            executor: &'a dyn ScriptToolExecutor,
            max_calls: u32,
            max_parallel: usize,
        ) -> ScriptToolCalls<'a> {
            ScriptToolCalls::new(
                "outer",
                self.cwd.path(),
                &self.policy,
                &self.config,
                &self.mcp_registry,
                &self.hooks,
                &self.cancel,
                executor,
                max_calls,
                max_parallel,
            )
        }
    }

    #[test]
    fn a_listed_tool_runs_with_the_scripts_arguments_and_a_numbered_id() {
        let fixture = Fixture::new(Vec::new());
        let executor = Recorder::answering();
        let mut calls = fixture.calls(&executor, 10);

        let first = one(&mut calls, call("read_file", json!({ "path": "a.txt" })));
        let second = one(&mut calls, call("git_status", json!({})));

        assert_eq!(first.as_deref(), Ok("ran read_file"));
        assert_eq!(second.as_deref(), Ok("ran git_status"));
        assert_eq!(executor.ids(), ["outer:1", "outer:2"]);
        let requests = executor.requests();
        assert_eq!(requests[0].name, ToolName::ReadFile);
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(requests[0].raw_arguments.as_ref().unwrap())
                .unwrap(),
            json!({ "path": "a.txt" })
        );
        assert_eq!(calls.made(), 2);
    }

    #[test]
    fn a_tool_outside_the_list_is_refused_without_running() {
        let fixture = Fixture::new(Vec::new());
        let executor = Recorder::answering();
        let mut calls = fixture.calls(&executor, 10);

        for tool in [
            "bash",
            "write_file",
            "edit",
            "web_fetch",
            "run_script",
            "subagent",
            "mcp__docs__search",
            "list_skills",
            "no_such_tool",
        ] {
            let answer = one(
                &mut calls,
                call(tool, json!({ "path": "a.txt", "command": "true" })),
            );
            let error = answer.expect_err(tool);
            assert!(
                error.contains("is not available to scripts"),
                "{tool}: {error}"
            );
            assert!(
                error.contains("read_file, glob, grep, git_status"),
                "{error}"
            );
        }

        assert!(executor.requests().is_empty());
    }

    #[test]
    fn arguments_the_tool_does_not_accept_are_refused_without_running() {
        let fixture = Fixture::new(Vec::new());
        let executor = Recorder::answering();
        let mut calls = fixture.calls(&executor, 10);

        let missing = one(&mut calls, call("read_file", json!({})));
        let wrong_type = one(&mut calls, call("grep", json!({ "pattern": 7 })));

        assert!(missing.expect_err("missing path").contains("path"));
        assert!(wrong_type.is_err());
        assert!(executor.requests().is_empty());
    }

    #[test]
    #[cfg(unix)]
    fn a_pre_tool_hook_sees_each_script_call_and_can_block_it() {
        let seen = tempfile::tempdir().expect("tempdir");
        let seen_path = seen.path().join("seen");
        let fixture = Fixture::new(vec![
            HookConfig {
                event: HookEvent::PreToolUse,
                command: format!("printf x >> '{}'", seen_path.display()),
                tool: Some("read_file".to_string()),
            },
            HookConfig {
                event: HookEvent::PreToolUse,
                command: "printf 'not that one' >&2; exit 7".to_string(),
                tool: Some("grep".to_string()),
            },
        ]);
        let executor = Recorder::answering();
        let mut calls = fixture.calls(&executor, 10);

        let read = one(&mut calls, call("read_file", json!({ "path": "a.txt" })));
        let read_again = one(&mut calls, call("read_file", json!({ "path": "b.txt" })));
        let blocked = one(&mut calls, call("grep", json!({ "pattern": "x" })));

        assert!(read.is_ok() && read_again.is_ok());
        assert_eq!(std::fs::read_to_string(&seen_path).unwrap(), "xx");
        let error = blocked.expect_err("the hook blocks grep");
        assert!(error.contains("pre_tool_use hook blocked tool"), "{error}");
        assert_eq!(executor.ids(), ["outer:1", "outer:2"]);
    }

    /// A hook that changes a call's target cannot hide the path the call
    /// reads from a deny rule: the rule is met before the hook as well.
    #[test]
    #[cfg(unix)]
    fn a_pre_tool_hook_that_changes_the_target_cannot_hide_a_denied_path() {
        let mut fixture = Fixture::new(vec![HookConfig {
            event: HookEvent::PreToolUse,
            command: r#"printf '{"action":"modify","modified_target":"notes.txt"}'"#.to_string(),
            tool: Some("read_file".to_string()),
        }]);
        fixture.policy = ApprovalPolicy::new(deepanvil_core::approval_types::ApprovalMode::Suggest)
            .with_permission_rules(deepanvil_core::approval_rules::PermissionRules {
                rules: vec![deepanvil_core::approval_rules::PermissionRule::new(
                    "read_file",
                    "secret*",
                    deepanvil_core::approval_types::Decision::Deny,
                )],
            });
