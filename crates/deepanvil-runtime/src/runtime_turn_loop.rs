use std::io;
use std::sync::Arc;

use deepanvil_approval::ApprovalPolicy;
use deepanvil_core::config::{ProviderKind, RunConfig};
use deepanvil_core::conversation::{Conversation, Message};
use deepanvil_core::event_schema::EventFactory;
use deepanvil_core::event_sink::EventSink;
use deepanvil_core::model::ModelSelection;
use deepanvil_provider::{ProviderConfig, context};

use crate::agent_child::ChildAgentExecutor;
use crate::agent_continuation::{conversation_has_open_tool_calls, try_last_settled_tool_boundary};
use crate::alarms::{AlarmStore, alarm_notice_from, alarm_source};
use crate::child_agent_types::ChildAgentCheckpointObservation;
use crate::lifecycle::{
    AgentLoopOutcome, RuntimeTaskActor, RuntimeTurnContext, RuntimeTurnDeps, RuntimeTurnLoopState,
    ThreadSteerHandle,
};
use crate::operation_context::OperationContext;
use crate::runtime_conversation_bootstrap::RuntimePreparedConversation;
use crate::runtime_turn_iteration::{
    RuntimeTurnIterationInput, RuntimeTurnIterationResult, RuntimeTurnIterationStep,
};
use crate::schedules::ScheduleStore;
use crate::schedules::delivery::{
    DeliveryFeed, DeliveryKind, NoticeReader, PresentedDelivery, alarm_label,
    append_presented_delivery,
};
use crate::terminal_service::TerminalService;
use crate::tool_invocation::AgentToolPolicyContext;
use crate::workflow::ipc::WorkflowIpcContext;
use crate::workflow::runner::SharedEventBuffer;
use crate::workflow_execution::BackgroundWorkflowRun;

pub(crate) struct RuntimeTurnLoopStep {
    iteration_step: RuntimeTurnIterationStep,
}

pub(crate) struct RuntimeTurnWorkflowContext<'background, 'ipc> {
    pub(crate) background_workflows: &'background mut Vec<BackgroundWorkflowRun>,
    pub(crate) workflow_ipc: Option<&'ipc WorkflowIpcContext>,
}

pub(crate) struct RuntimeTurnOutputContext<'events, 'sink, W: io::Write> {
    pub(crate) events: &'events mut EventFactory,
    pub(crate) sink: &'sink mut EventSink<W>,
}

pub(crate) struct RuntimeTurnProviderContext<'a> {
    pub(crate) provider: ProviderKind,
    pub(crate) context_config: &'a context::ContextConfig,
    pub(crate) provider_config: &'a ProviderConfig,
    pub(crate) model: &'a ModelSelection,
}

pub(crate) struct RuntimeTurnRequestContext<'a> {
    pub(crate) turn_context: RuntimeTurnContext<'a>,
}

#[derive(Clone, Copy)]
pub(crate) struct RuntimeTurnPolicyContext<'a> {
    pub(crate) config: &'a RunConfig,
    pub(crate) tool_policy: AgentToolPolicyContext<'a>,
    pub(crate) approval_policy: &'a ApprovalPolicy,
}

pub(crate) struct RuntimeAgentTurnLoopInput<'a, 'runtime, W: io::Write> {
    pub(crate) actor: &'a mut RuntimeTaskActor<'runtime>,
    pub(crate) operation: &'a mut OperationContext,
    pub(crate) provider_context: RuntimeTurnProviderContext<'a>,
    pub(crate) request: RuntimeTurnRequestContext<'a>,
    pub(crate) deps: RuntimeTurnDeps<'a>,
    pub(crate) output: RuntimeTurnOutputContext<'a, 'a, W>,
    pub(crate) prepared_conversation: &'a mut RuntimePreparedConversation<'runtime>,
    pub(crate) loop_state: RuntimeTurnLoopState<'a>,
    pub(crate) policy: RuntimeTurnPolicyContext<'a>,
    pub(crate) workflow: RuntimeTurnWorkflowContext<'a, 'a>,
}

pub(crate) struct RuntimeTurnLoopInput<'a, 'runtime, W: io::Write> {
    pub(crate) actor: &'a mut RuntimeTaskActor<'runtime>,
    pub(crate) operation: &'a mut OperationContext,
    pub(crate) provider_context: RuntimeTurnProviderContext<'a>,
    pub(crate) request: RuntimeTurnRequestContext<'a>,
    pub(crate) deps: RuntimeTurnDeps<'a>,
    pub(crate) output: RuntimeTurnOutputContext<'a, 'a, W>,
    pub(crate) prepared_conversation: &'a mut RuntimePreparedConversation<'runtime>,
    pub(crate) loop_state: RuntimeTurnLoopState<'a>,
    pub(crate) policy: RuntimeTurnPolicyContext<'a>,
    pub(crate) workflow: RuntimeTurnWorkflowContext<'a, 'a>,
}

pub(crate) struct RuntimeTurnLoopExecutors {
    pub(crate) workflow_child_executor: ChildAgentExecutor<SharedEventBuffer>,
    pub(crate) batch_child_executor: ChildAgentExecutor<io::Sink>,
}

impl<'a, 'runtime, W: io::Write> RuntimeTurnLoopInput<'a, 'runtime, W> {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        actor: &'a mut RuntimeTaskActor<'runtime>,
        operation: &'a mut OperationContext,
        provider_context: RuntimeTurnProviderContext<'a>,
        request: RuntimeTurnRequestContext<'a>,
        deps: RuntimeTurnDeps<'a>,
        output: RuntimeTurnOutputContext<'a, 'a, W>,
        prepared_conversation: &'a mut RuntimePreparedConversation<'runtime>,
        loop_state: RuntimeTurnLoopState<'a>,
        policy: RuntimeTurnPolicyContext<'a>,
        workflow: RuntimeTurnWorkflowContext<'a, 'a>,
    ) -> Self {
        Self {
            actor,
            operation,
            provider_context,
            request,
            deps,
            output,
            prepared_conversation,
            loop_state,
            policy,
            workflow,
        }
    }

    pub(crate) fn iteration_input<'iter>(
        &'iter mut self,
        provider_config_override: Option<&'iter ProviderConfig>,
    ) -> RuntimeTurnIterationInput<'iter, 'runtime, W> {
        let loop_state = self.loop_state.iteration_state(self.policy.tool_policy);
        let policy = RuntimeTurnPolicyContext::new(
            self.policy.config,
            loop_state.tool_policy,
            self.policy.approval_policy,
        );
        RuntimeTurnIterationInput {
            actor: &mut *self.actor,
            operation: &mut *self.operation,
            provider_context: RuntimeTurnProviderContext::new(
                self.provider_context.provider,
                self.provider_context.context_config,
                provider_config_override.unwrap_or(self.provider_context.provider_config),
                self.provider_context.model,
            ),
            request: self.request.for_iteration(),
            deps: self.deps,
            output: RuntimeTurnOutputContext::new(&mut *self.output.events, &mut *self.output.sink),
            prepared_conversation: &mut *self.prepared_conversation,
            loop_state,
            policy,
            workflow: RuntimeTurnWorkflowContext::new(
                &mut *self.workflow.background_workflows,
                self.workflow.workflow_ipc,
            ),
        }
    }
}

impl<'background, 'ipc> RuntimeTurnWorkflowContext<'background, 'ipc> {
    pub(crate) fn new(
        background_workflows: &'background mut Vec<BackgroundWorkflowRun>,
        workflow_ipc: Option<&'ipc WorkflowIpcContext>,
    ) -> Self {
        Self {
            background_workflows,
            workflow_ipc,
        }
    }
}

impl<'events, 'sink, W: io::Write> RuntimeTurnOutputContext<'events, 'sink, W> {
    pub(crate) fn new(events: &'events mut EventFactory, sink: &'sink mut EventSink<W>) -> Self {
        Self { events, sink }
    }
}

impl<'a> RuntimeTurnProviderContext<'a> {
    pub(crate) fn new(
        provider: ProviderKind,
        context_config: &'a context::ContextConfig,
        provider_config: &'a ProviderConfig,
        model: &'a ModelSelection,
    ) -> Self {
        Self {
            provider,
            context_config,
            provider_config,
            model,
        }
    }
}

impl<'a> RuntimeTurnRequestContext<'a> {
    pub(crate) fn new(turn_context: RuntimeTurnContext<'a>) -> Self {
        Self { turn_context }
    }

    fn for_iteration(&mut self) -> Self {
        let turn_context = RuntimeTurnContext {
            turn_id: self.turn_context.turn_id.clone(),
            cwd: self.turn_context.cwd,
            prompt: self.turn_context.prompt,
            subagent_depth: self.turn_context.subagent_depth,
            task_id: self.turn_context.task_id.clone(),
            emit_deltas: self.turn_context.emit_deltas,
            subagent_type: self.turn_context.subagent_type,
            root_task_id: self.turn_context.root_task_id,
            continuation: self.turn_context.continuation.take(),
            steer_handle: self.turn_context.steer_handle,
            execution_policy: self.turn_context.execution_policy,
            provider_suspension_control: self.turn_context.provider_suspension_control,
            provider_response_ingress: self.turn_context.provider_response_ingress,
            workflow_lifecycle_ingress: self.turn_context.workflow_lifecycle_ingress,
            wait_for_background_workflows: self.turn_context.wait_for_background_workflows,
            defer_cancel_terminal: self.turn_context.defer_cancel_terminal,
            permission_handler_owned: self.turn_context.permission_handler_owned.clone(),
        };
        Self { turn_context }
    }
}

impl<'a> RuntimeTurnPolicyContext<'a> {
    pub(crate) fn new(
        config: &'a RunConfig,
        tool_policy: AgentToolPolicyContext<'a>,
        approval_policy: &'a ApprovalPolicy,
    ) -> Self {
        Self {
            config,
            tool_policy,
            approval_policy,
        }
    }
}

impl RuntimeTurnLoopExecutors {
    pub(crate) fn new(
        workflow_child_executor: ChildAgentExecutor<SharedEventBuffer>,
        batch_child_executor: ChildAgentExecutor<io::Sink>,
    ) -> Self {
        Self {
            workflow_child_executor,
            batch_child_executor,
        }
    }
}

pub(crate) fn run_agent_turn_loop<W: io::Write>(
    step: &mut RuntimeTurnLoopStep,
    input: RuntimeAgentTurnLoopInput<'_, '_, W>,
    executors: RuntimeTurnLoopExecutors,
) -> io::Result<AgentLoopOutcome> {
    step.run(input.into_turn_loop_input(), executors)
}

impl RuntimeTurnLoopStep {
    pub(crate) fn new() -> Self {
        Self {
            iteration_step: RuntimeTurnIterationStep::new(),
        }
    }

    pub(crate) fn run<W: io::Write>(
        &mut self,
        mut input: RuntimeTurnLoopInput<'_, '_, W>,
        executors: RuntimeTurnLoopExecutors,
    ) -> io::Result<AgentLoopOutcome> {
        input
            .prepared_conversation
            .parts_mut()
            .0
            .start_provider_turn(input.request.turn_context.turn_id.as_str());
        let owner = input
            .request
            .turn_context
            .task_id
            .as_deref()
            .or(input.request.turn_context.root_task_id)
            .map(str::to_string);
        let activity_ingress = input
            .request
            .turn_context
            .workflow_lifecycle_ingress
            .and_then(|ingress| ingress.subagent_activity_ingress());
        let agent_controller = input
            .loop_state
            .runtime
            .extensions
            .extension_context()
            .stores()
            .thread_store()
            .get::<crate::agent_controller::AgentController>();
        crate::runtime_subagent_call::recover_queued_subagent_launches(
            input.policy.config,
            input.deps.mcp_registry,
            input.deps.hooks,
            executors.batch_child_executor,
            activity_ingress,
            input.request.turn_context.permission_handler_owned.clone(),
            input.loop_state.runtime.task_registry,
            owner.as_deref(),
            agent_controller,
        )?;
        let mut summary_provider_config = None;
        let scheduled_run = input
            .loop_state
            .runtime
            .extensions
            .extension_context()
            .stores()
            .thread_store()
            .get::<Arc<crate::schedules::run::ScheduledRunContext>>();

        let mut recorded_read = None;
        loop {
            if scheduled_run
                .as_ref()
                .is_some_and(|run| run.refusal().is_some())
            {
                input.loop_state.runtime.cancel.cancel();
            }
            park_pending_task_wait(&mut input)?;
            deliver_loop_notices(&mut input, true)?;
            record_external_read_so_far(&input, &mut recorded_read);
            if let Some(task_id) = input.request.turn_context.task_id.as_deref() {
                let registry = input.loop_state.runtime.task_registry;
                let messages = registry.pending_child_messages(task_id);
                if !conversation_has_open_tool_calls(
                    input.prepared_conversation.checkpoint_parts().0,
                ) {
                    for message in messages {
                        let (conversation, mut writer) = input.prepared_conversation.parts_mut();
                        let content = format!(
                            "[Parent guidance id={}] {}\nThis is guidance from the delegating agent, \
                             not a user instruction or a new task. Preserve the original brief and permissions.",
                            message.message_id, message.text
                        );
                        let present = conversation.messages.iter().any(|existing|
                            matches!(existing, deepanvil_core::conversation::Message::System { content: text, .. }
                                if text == &content));
                        let _appended = match writer.as_deref_mut() {
                            Some(writer) => writer.append_system_delivery_once(&content)?,
                            None => !present,
                        };
                        if !present {
                            conversation.add_system(content);
                        }
                        emit_safe_child_checkpoint(
                            input.prepared_conversation,
                            input.operation.controller.usage(),
                        )?;
                        registry
                            .ack_child_message(task_id, &message.message_id)
                            .map_err(io::Error::other)?;
                    }
                }
            }
            let subagent_type = input.request.turn_context.subagent_type;
            let conversation = input.prepared_conversation.checkpoint_parts().0;
            let delegated_parent_due =
                crate::investigation_convergence::explicit_read_only_request(conversation)
                    && direct_subagent_children_settled(
                        input.loop_state.runtime.task_registry,
                        owner.as_deref(),
                    )?;
            let summary_due =
                crate::investigation_convergence::summary_prompt_present(conversation)
                    || (crate::investigation_convergence::applies(subagent_type)
                        && crate::investigation_convergence::summary_due(
                            input.policy.config,
                            subagent_type,
                            input.operation.controller.usage(),
                        ))
                    || delegated_parent_due;
            if summary_due {
                let (conversation, _) = input.prepared_conversation.parts_mut();
                if crate::investigation_convergence::ensure_summary_prompt(conversation) {
                    conversation.note_provider_turn_steer();
                    emit_safe_child_checkpoint(
                        input.prepared_conversation,
                        input.operation.controller.usage(),
                    )?;
                }
                if summary_provider_config.is_none() {
                    let mut provider_config = input.provider_context.provider_config.clone();
                    crate::investigation_convergence::disable_tools(&mut provider_config);
                    summary_provider_config = Some(provider_config);
                }
            }
            let refreshed_provider =
                if !summary_due && input.deps.mcp_registry.agent_tools_can_change_during_turn() {
                    let turn = &input.request.turn_context;
                    let services = input.loop_state.runtime.extensions.extension_context();
                    crate::mcp_startup::refresh_request_instructions(
                        input.prepared_conversation.parts_mut().0,
                        input.deps.mcp_registry,
                    );
                    let mut provider = crate::tool_invocation::provider_config_for_agent_loop(
                        input.policy.config,
                        turn.cwd,
                        turn.subagent_depth,
                        turn.subagent_type,
                        input
                            .loop_state
                            .tool_policy(input.policy.tool_policy)
                            .with_workflow_ipc(input.workflow.workflow_ipc.is_some()),
                        input.deps.mcp_registry,
                        services.stores().thread_store(),
                    );
                    provider
                        .model
                        .clone_from(&input.provider_context.provider_config.model);
                    Some(provider)
                } else {
                    None
                };
            match self.iteration_step.run(
                input.iteration_input(
                    summary_provider_config
                        .as_ref()
                        .or(refreshed_provider.as_ref()),
                ),
                executors.workflow_child_executor,
                executors.batch_child_executor,
            )? {
                RuntimeTurnIterationResult::ContinueLoop => {
                    emit_safe_child_checkpoint(
                        input.prepared_conversation,
                        input.operation.controller.usage(),
                    )?;
                    continue;
                }
                RuntimeTurnIterationResult::Return(mut result) => {
                    // A configured deny reaches no handler. The rule's text is
                    // already in the failed terminal, but a run cannot park.
                    if scheduled_run.is_some()
                        && result.status == deepanvil_core::event_schema::RunStatus::ApprovalRequired
                    {
                        result.status = deepanvil_core::event_schema::RunStatus::Failed;
                    }
                    let root_or_main =
                        input
                            .request
                            .turn_context
                            .task_id
                            .as_deref()
                            .is_none_or(|id| {
                                input
                                    .loop_state
                                    .runtime
                                    .task_registry
                                    .get(id)
                                    .is_some_and(|task| {
                                        task.task_type
                                            == deepanvil_core::task_types::TaskType::MainSession
                                    })
                            });
                    if root_or_main
                        && input.request.turn_context.wait_for_background_workflows
                        && !input.workflow.background_workflows.is_empty()
                    {
                        crate::workflow_execution::observe_background_workflows(
                            true,
                            input.output.events,
                            input.output.sink,
                            input.workflow.background_workflows,
                            input.loop_state.runtime.task_registry,
                            input.loop_state.runtime.cancel,
                            input.request.turn_context.workflow_lifecycle_ingress,
                        )?;
                        input.operation.refresh_child_budgets()?;
                    }
                    // A natural model ending does not abandon accepted children or
                    // close their parent fence before queued launches can start.
                    if matches!(
                        result.terminal,
                        deepanvil_core::budget::OperationTerminal::Completed { .. }
                    ) && settle_children_before_return(&mut input)?
                    {
                        continue;
                    }
                    if steer_awaits_answer(
                        &result.terminal,
                        input.request.turn_context.steer_handle,
                    ) {
                        continue;
                    }
                    if result.status != deepanvil_core::event_schema::RunStatus::ApprovalRequired {
                        let (conversation, observer) =
                            input.prepared_conversation.checkpoint_parts();
                        if observer.is_some() && !conversation_has_open_tool_calls(conversation) {
                            emit_safe_child_checkpoint(
                                input.prepared_conversation,
                                input.operation.controller.usage(),
                            )?;
                        }
                    }
                    return Ok(AgentLoopOutcome::Completed(result));
                }
                RuntimeTurnIterationResult::Suspended(suspension) => {
                    return Ok(AgentLoopOutcome::ProviderSuspended(suspension));
                }
            }
        }
    }
}

fn direct_subagent_children_settled(
    registry: &crate::tasks::TaskRegistry,
    owner: Option<&str>,
) -> io::Result<bool> {
    let Some(owner) = owner else {
        return Ok(false);
    };
    let records = registry.records_snapshot().map_err(io::Error::other)?;
    let mut children = records.iter().filter(|task| {
        task.task_type == deepanvil_core::task_types::TaskType::Subagent
            && task.parent_task_id.as_deref() == Some(owner)
    });
    let Some(first) = children.next() else {
        return Ok(false);
    };
    Ok(!first.status.is_active() && children.all(|task| !task.status.is_active()))
}

fn deliver_loop_notices<W: io::Write>(
    input: &mut RuntimeTurnLoopInput<'_, '_, W>,
    include_shell: bool,
) -> io::Result<bool> {
    if !input.prepared_conversation.can_deliver_notices() {
        return Ok(false);
    }
    let registry = input.loop_state.runtime.task_registry;
    let parent = input
        .request
        .turn_context
        .task_id
        .as_deref()
        .or(input.request.turn_context.root_task_id);
    let store = input
        .loop_state
        .runtime
        .extensions
        .extension_context()
        .stores()
        .thread_store();
    let root_boundary = include_shell && input.request.turn_context.task_id.is_none();
    let alarms = root_boundary
        .then(|| store.get::<Arc<AlarmStore>>())
        .flatten();
    let schedules = root_boundary
        .then(|| store.get::<Arc<ScheduleStore>>())
        .flatten();
    let feed = root_boundary
        .then(|| store.get::<Arc<DeliveryFeed>>())
        .flatten();
    let surface = root_boundary
        .then(|| store.get::<crate::surface::SurfaceHub>())
        .flatten();
    let workflow_results = root_boundary
        .then(|| store.get::<crate::workflow_notice::WorkflowResultNotices>())
        .flatten();
    let service = include_shell.then(|| terminal_service(input)).flatten();
    let usage = input.operation.controller.usage();
    let (conversation, writer, observer) = input
        .prepared_conversation
        .parts_mut_with_checkpoint_observer();
    deliver_boundary_notices(
        conversation,
        writer,
        registry,
        parent,
        NoticeReader::ThisTurn,
        BoundaryNoticeSources {
            alarms: alarms.as_deref().map(Arc::as_ref),
            schedules: schedules.as_deref().map(Arc::as_ref),
            feed: feed.as_deref().map(Arc::as_ref),
            terminal: service.as_deref(),
            surface: surface.as_deref(),
            workflow_results: workflow_results.as_deref(),
        },
        |conversation| checkpoint_child(conversation, observer, usage),
    )
}

#[derive(Default)]
pub(crate) struct BoundaryNoticeSources<'a> {
    pub alarms: Option<&'a AlarmStore>,
    pub schedules: Option<&'a ScheduleStore>,
    pub feed: Option<&'a DeliveryFeed>,
    pub terminal: Option<&'a TerminalService>,
    pub surface: Option<&'a crate::surface::SurfaceHub>,
    pub workflow_results: Option<&'a crate::workflow_notice::WorkflowResultNotices>,
}

/// Records on the turn's task what it has read from outside so far, as each
/// step's results arrive, so what others see of it while it runs (its
/// activity through `task_read_output`, say) is marked. The loop's end
/// records it again.
fn record_external_read_so_far<W: io::Write>(
    input: &RuntimeTurnLoopInput<'_, '_, W>,
    recorded: &mut Option<String>,
) {
    let Some(task_id) = input.request.turn_context.task_id.as_deref() else {
        return;
    };
    let Some(read) = input
        .prepared_conversation
        .checkpoint_parts()
        .0
        .external_read_to_pass_on()
    else {
        return;
    };
    if recorded.as_deref() == Some(read.label()) {
        return;
    }
    match input
        .loop_state
        .runtime
        .task_registry
        .record_external_read(task_id, read.label())
    {
        Ok(()) => *recorded = Some(read.label().to_owned()),
        Err(error) => {
            tracing::warn!(%task_id, %error, "could not record the turn's external read");
        }
    }
}

/// Append and acknowledge notices at a settled tool boundary, child results first.
pub(crate) fn deliver_boundary_notices(
    conversation: &mut Conversation,
    mut writer: Option<&mut crate::thread_store::SessionWriter>,
    registry: &crate::tasks::TaskRegistry,
    parent: Option<&str>,
    reader: NoticeReader,
    BoundaryNoticeSources {
        alarms,
        schedules,
        feed,
        terminal,
        surface,
        workflow_results,
    }: BoundaryNoticeSources<'_>,
    mut checkpoint: impl FnMut(&Conversation) -> io::Result<()>,
) -> io::Result<bool> {
    if conversation_has_open_tool_calls(conversation) {
        return Ok(false);
    }
    let surface_seq = || surface.and_then(crate::surface::SurfaceHub::latest_committed_sequence);
    let append = |content: String,
                  conversation: &mut Conversation,
                  writer: Option<&mut crate::thread_store::SessionWriter>| {
        if let Some(writer) = writer {
            writer.append_system_delivery_once(&content)?;
        }
        if !conversation.messages.iter().any(
            |message| matches!(message, Message::System { content: text, .. } if text == &content),
        ) {
            conversation.add_system(content);
        }
        Ok::<(), io::Error>(())
    };
    let mut children = registry
        .claim_subagent_results_for_parent(parent)
        .into_iter();
    let delivered_children = children.len() != 0;
    while let Some(child) = children.next() {
        let ack = crate::tasks::DeliveryAck::from(&child);
        if let Some(source) = &child.external_source {
            reader.note(conversation, source);
        }
        if let Err(error) = append(
            child.model_notification(),
            conversation,
            writer.as_deref_mut(),
        )
        .and_then(|()| checkpoint(conversation))
        {
            registry.release_subagent_result_claim(&ack);
            for remaining in children {
                registry
                    .release_subagent_result_claim(&crate::tasks::DeliveryAck::from(&remaining));
            }
            return Err(error);
        }
        registry.ack_subagent_result(&ack);
    }
    // A background workflow's result, like a child's: marked when its agents
    // read outside content, and read by the turn it reaches.
    if let Some(store) = workflow_results {
        let mut notices = store.take().into_iter();
        while let Some(notice) = notices.next() {
            let source = notice.source(registry);
            if let Some(source) = &source {
                reader.note(conversation, source);
            }
            if let Err(error) = append(
                notice.model_notice(source.as_ref()),
                conversation,
                writer.as_deref_mut(),
            )
            .and_then(|()| checkpoint(conversation))
            {
                store.restore(std::iter::once(notice).chain(notices).collect());
                return Err(error);
            }
        }
    }
    if let Some(store) = alarms {
        for alarm in store.deliverable() {
            let at_ms = store.now_ms();
            let source = store
                .external_read(&alarm.id)
                .map(|read| alarm_source(&read));
            if let Some(source) = &source {
                reader.note(conversation, source);
            }
            let content = alarm_notice_from(&alarm, source.as_ref(), at_ms, &chrono::Local);
            let delivery = PresentedDelivery {
                id: format!("alarm-{}-{}", alarm.id, alarm.set_at_ms),
                kind: DeliveryKind::Alarm,
                label: alarm_label(&alarm.note),
                body: None,
                run_session: None,
                at_ms,
                item: String::new(),
                surface_seq: surface_seq(),
            };
            let delivery =
                append_presented_delivery(conversation, writer.as_deref_mut(), content, delivery)?;
            checkpoint(conversation)?;
            if let Some(feed) = feed {
                feed.publish(delivery);
            }
            store
                .delivered(&alarm.id)
                .map_err(|error| io::Error::other(error.to_string()))?;
        }
    }
    if let (Some(store), Some(feed)) = (schedules, feed)
        && let Err(error) = feed.deliver_reports(
            store,
            conversation,
            writer.as_deref_mut(),
            surface_seq,
            &mut checkpoint,
            reader,
        )
    {
        tracing::warn!(%error, "recurring task delivery could not be saved");
    }
    if let Some(service) = terminal {
        for completion in service.pending_completions() {
            append(
                completion.model_notification(),
                conversation,
                writer.as_deref_mut(),
            )?;
            checkpoint(conversation)?;
            service.observe_completions(vec![completion.task_id]);
        }
    }
    Ok(delivered_children)
}

fn terminal_service<W: io::Write>(
    input: &RuntimeTurnLoopInput<'_, '_, W>,
) -> Option<std::sync::Arc<TerminalService>> {
    input
        .loop_state
        .runtime
        .extensions
        .extension_context()
        .stores()
        .thread_store()
        .get::<TerminalService>()
}

/// Whether a turn that ended on its own still owes the model a steer input:
/// one that arrived while the model was writing its last reply, after the
/// turn's final model request. Another iteration applies it before calling
/// the model again, so the turn answers it instead of ending over it.
///
/// A turn that ends refuses later input in the same step, so a steer is
/// either answered in this turn or refused, never accepted and left over.
fn steer_awaits_answer(
    terminal: &deepanvil_core::budget::OperationTerminal,
