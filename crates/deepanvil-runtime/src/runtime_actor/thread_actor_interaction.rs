// Mechanical ThreadActor method boundary; state ownership lives in runtime_actor controllers.
use super::*;

const DETACHED_PERMISSION_DRAIN_LIMIT: usize = 32;

/// The person gave `answer` on the parked card `request`. A card for a call
/// to an MCP tool whose definition changed names the definition and says
/// what changed; an Allow from a surface that showed that, and so names the
/// definition back, confirms it, so the call resumes without asking again.
/// A card that did not say what changed, an answer that does not name the
/// definition, or a definition that changed after the card was raised
/// confirms nothing, and the resumed call asks again. So does an Allow for
/// a tool its server has not listed yet, as while it connects after a
/// restart: the registry does not know the tool, and the call asks again,
/// saying what changed, once the server is ready.
pub(super) fn confirm_parked_mcp_definition(
    registry: &deepanvil_mcp::McpRegistry,
    request: &surface::SurfaceInteractionRequest,
    answer: &surface::SurfaceClientInteractionAnswer,
) {
    if let surface::SurfaceInteractionRequest::BackgroundApproval {
        tool,
        mcp_definition_changed: true,
        mcp_definition_digest: Some(digest),
        mcp_definition_change: Some(_),
        ..
    } = request
        && let surface::SurfaceClientInteractionAnswer::BackgroundApproval {
            decision: surface::SurfaceAllowDeny::Allow,
            confirmed_mcp_definition_digest: Some(confirmed),
        } = answer
        && confirmed == digest
    {
        let _ = registry.confirm_shown_definition(tool.name.as_str(), digest.as_str());
    }
}

enum DetachedPermissionAdmissionError {
    Deferred(String),
    Denied(String),
}

impl ThreadActor {
    /// Consume durable permission requests emitted by detached child workers.
    ///
    /// The mailbox is intentionally drained by the actor (rather than by a
    /// UI adapter): this keeps owner/fence validation and the interaction
    /// commit in one serialization domain. A request is only removed by the
    /// child after the actor has persisted a response, so retries here are
    /// naturally idempotent.
    pub(super) fn drain_detached_permission_requests(&mut self, active: Option<&ActiveOperation>) {
        // A sessionless actor can receive the periodic tick before a typed
        // surface is admitted.  There is no resident waiter to retry in that
        // state, and touching the fail-fast surface slot would panic.
        if self.resident_surface.0.is_none() {
            return;
        }
        // A surface resolution is committed before the detached mailbox is
        // updated. Retry any response whose first persistence attempt failed
        // before admitting new requests; the resident waiter is deliberately
        // retained until this succeeds.
        self.retry_detached_permission_resolutions();
        let registry = active
            .map(|active| active.task_registry.clone())
            .or_else(|| {
                self.state
                    .as_ref()
                    .map(|state| state.thread.session().task_registry().clone())
            });
        let Some(registry) = registry else {
            return;
        };
        if let Err(error) = registry.prune_detached_permission_requests() {
            eprintln!("deepanvil: detached permission mailbox compaction failed: {error}");
        }
        let requests = match registry.detached_permission_requests() {
            Ok(requests) => requests,
            Err(error) => {
                eprintln!("deepanvil: detached permission mailbox scan failed: {error}");
                return;
            }
        };
        for request in requests
            .into_iter()
            .filter(DetachedPermissionRequest::is_pending)
            .take(DETACHED_PERMISSION_DRAIN_LIMIT)
        {
            match self.admit_detached_permission_request(&registry, &request) {
                Ok(()) => {}
                Err(DetachedPermissionAdmissionError::Deferred(_reason)) => {
                    // A child can publish its mailbox entry just before its
                    // Started/activity frame reaches the surface. Keep the
                    // entry pending and let the next actor tick retry it.
                }
                Err(DetachedPermissionAdmissionError::Denied(reason)) => {
                    // Invalid owner material is terminal for this request.
                    // Persisting a deny wakes the child and prevents an
                    // unbounded mailbox entry from blocking thread close.
                    eprintln!(
                        "deepanvil: denying detached permission request {}: {reason}",
                        request.key
                    );
                    if let Err(error) = resolve_detached_permission_deny(
                        &registry,
                        &request.key,
                        &request.request_digest,
                        &reason,
                    ) {
                        eprintln!(
                            "deepanvil: detached permission denial remains pending for {}: {error}",
                            request.key
                        );
                    }
                }
            }
        }
    }

    /// Finish mailbox settlement for a detached interaction whose public
    /// surface resolution already committed. The durable receipt contains the
    /// exact permission profile, so this remains recoverable without retaining
    /// the client's private response or issuing a second prompt.
    fn retry_detached_permission_resolutions(&mut self) {
        let candidates = self
            .resident_surface
            .interactions
            .iter()
            .filter_map(|(interaction_id, interaction)| {
                let ResidentInteractionWaiter::DetachedPermission {
                    registry,
                    key,
                    request_digest,
                } = interaction.waiter.as_ref()?
                else {
                    return None;
                };
                let receipt = interaction.winning_receipt.as_ref()?;
                let response = detached_permission_response_from_receipt(receipt)?;
                Some((
                    interaction_id.clone(),
                    registry.clone(),
                    key.clone(),
                    request_digest.clone(),
                    response,
                ))
            })
            .collect::<Vec<_>>();
        for (interaction_id, registry, key, request_digest, response) in candidates {
            let expected_response = response.clone();
            match registry.resolve_detached_permission_request(&key, &request_digest, response) {
                Ok(()) => {
                    if let Some(interaction) =
                        self.resident_surface.interactions.get_mut(&interaction_id)
                        && matches!(
                            interaction.waiter.as_ref(),
                            Some(ResidentInteractionWaiter::DetachedPermission {
                                key: current_key,
                                request_digest: current_digest,
                                ..
                            }) if current_key == &key && current_digest == &request_digest
                        )
                    {
                        interaction.waiter = None;
                        interaction.private_response = None;
                    }
                }
                Err(error) => {
                    // The child may have acknowledged the response, or a
                    // fail-closed cancellation may have won the race, between
                    // our scan and this retry. A missing record is already
                    // acknowledged; an existing record only settles this
                    // waiter when it contains the exact response we tried to
                    // persist. A different response is a conflict and must
                    // remain visible for diagnosis/recovery.
                    let terminal = match registry.detached_permission_request(&key) {
                        Ok(None) => true,
                        Ok(Some(record)) => record.response.as_ref() == Some(&expected_response),
                        Err(_) => false,
                    };
                    if terminal {
                        if let Some(interaction) =
                            self.resident_surface.interactions.get_mut(&interaction_id)
                            && matches!(
                                interaction.waiter.as_ref(),
                                Some(ResidentInteractionWaiter::DetachedPermission {
                                    key: current_key,
                                    request_digest: current_digest,
                                    ..
                                }) if current_key == &key && current_digest == &request_digest
                            )
                        {
                            interaction.waiter = None;
                            interaction.private_response = None;
                        }
                    } else {
                        eprintln!(
                            "deepanvil: detached permission response settlement deferred for {key}: {error}"
                        );
                    }
                }
            }
        }
    }

    fn admit_detached_permission_request(
        &mut self,
        registry: &TaskRegistry,
        mailbox: &DetachedPermissionRequest,
    ) -> Result<(), DetachedPermissionAdmissionError> {
        let crate::runtime_permission::RuntimePermissionContext::Child {
            task_id,
            task_revision,
            agent_id,
            agent_revision,
            activity_id: _activity_id,
            turn_id,
            tool_call_id,
            origin,
        } = &mailbox.request.context
        else {
            return Err(DetachedPermissionAdmissionError::Denied(
                "detached permission request is not child-owned".to_string(),
            ));
        };
        let binding = match registry.detached_subagent_binding(task_id.as_str()) {
            Ok(Some(binding)) => binding,
            Ok(None) => {
                return Err(DetachedPermissionAdmissionError::Denied(
                    "detached subagent owner binding is missing or stale".to_string(),
                ));
            }
            Err(error) => {
                return Err(DetachedPermissionAdmissionError::Deferred(format!(
                    "owner binding lookup failed: {error}"
                )));
            }
        };
        let expected_key = format!(
            "{}:{}:{}",
            binding.task_id,
            binding.attempt_id.as_str(),
            mailbox.request.id
        );
        if mailbox.request.id.is_empty()
            || mailbox.key != expected_key
            || mailbox.request.id != tool_call_id.as_str()
            || *origin != surface::SurfacePermissionOrigin::ChildAgent
            || *task_revision != binding.task_revision
            || agent_id.as_str() != binding.subagent_id
            || mailbox.attempt_id != binding.attempt_id
            || mailbox.authority_digest != binding.authority_digest
            || mailbox.permission_response_public_key != binding.permission_response_public_key
        {
            return Err(DetachedPermissionAdmissionError::Denied(
                "detached permission request owner tuple is invalid".to_string(),
            ));
        }
        let expected_interaction_id =
            match detached_permission_interaction_id(&binding, &mailbox.request.id) {
                Ok(interaction_id) => interaction_id,
                Err(error) => {
                    return Err(DetachedPermissionAdmissionError::Denied(format!(
                        "detached permission interaction identity is invalid: {error}"
                    )));
                }
            };
        if mailbox.interaction_id != expected_interaction_id {
            return Err(DetachedPermissionAdmissionError::Denied(
                "detached permission interaction identity is not actor-derived".to_string(),
            ));
        }
        let Some(parent_fence) = binding.parent_fence.clone() else {
            return Err(DetachedPermissionAdmissionError::Denied(
                "detached permission binding has no parent operation fence".to_string(),
            ));
        };
        let snapshot = self.resident_surface.coordinator.state().snapshot().clone();
        if snapshot.thread.thread_id != parent_fence.thread_id {
            return Err(DetachedPermissionAdmissionError::Denied(
                "detached permission parent fence belongs to another thread".to_string(),
            ));
        }
        let task = snapshot
            .tasks
            .iter()
            .find(|task| task.task_id == *task_id)
            .ok_or_else(|| {
                DetachedPermissionAdmissionError::Deferred(
                    "detached permission task projection has not arrived".to_string(),
                )
            })?;
        let subagent = snapshot
            .subagents
            .iter()
            .find(|subagent| subagent.subagent_id == *agent_id)
            .ok_or_else(|| {
                DetachedPermissionAdmissionError::Deferred(
                    "detached permission subagent projection has not arrived".to_string(),
                )
            })?;
        if task.task_type != surface::SurfaceTaskType::Subagent
            || task.subagent_id.as_ref() != Some(agent_id)
            || task.parent_task_id.as_ref().map(|parent| parent.as_str())
                != binding.parent_task_id.as_deref()
            || subagent.task_id != *task_id
            || subagent.source.attempt_id.as_str() != binding.attempt_id.as_str()
            || subagent.source.turn_id != *turn_id
            || subagent.source.attempt_id.as_str() != mailbox.attempt_id.as_str()
        {
            return Err(DetachedPermissionAdmissionError::Denied(
                "detached permission task/subagent identity is invalid".to_string(),
            ));
        }
        let surface::SurfaceSubagentOwner::DetachedTask { owner } = &subagent.owner else {
            return Err(DetachedPermissionAdmissionError::Denied(
                "detached permission subagent is generation-owned".to_string(),
            ));
        };
        if owner.task_id != *task_id
            || owner.task_revision != binding.task_revision
            || owner.attempt_id.as_str() != binding.attempt_id.as_str()
            || owner.authority_digest != binding.authority_digest
            || subagent.revision < *agent_revision
            || agent_revision.get() == 0
        {
            if subagent.revision < *agent_revision {
                return Err(DetachedPermissionAdmissionError::Deferred(
                    "detached permission activity projection has not arrived".to_string(),
                ));
            }
            return Err(DetachedPermissionAdmissionError::Denied(
                "detached permission subagent owner epoch is stale".to_string(),
            ));
        }
        if task.revision < *task_revision {
            return Err(DetachedPermissionAdmissionError::Denied(
                "detached permission task revision is behind its admission floor".to_string(),
            ));
        }
        let tool = Self::surface_child_permission_tool(&mailbox.request).map_err(|error| {
            DetachedPermissionAdmissionError::Denied(format!(
                "detached permission tool identity is invalid: {error}"
            ))
        })?;
        let permissions = surface_permission_profile_from_runtime(
            mailbox.request.permissions.clone(),
        )
        .map_err(|error| {
            DetachedPermissionAdmissionError::Denied(format!(
                "detached permission profile is invalid: {error}"
            ))
        })?;
        let authority =
            Self::surface_authority_for_tool(&snapshot, &parent_fence, &tool).map_err(|error| {
                if matches!(
                    error.kind(),
                    io::ErrorKind::NotFound | io::ErrorKind::WouldBlock
                ) {
                    DetachedPermissionAdmissionError::Deferred(format!(
                        "detached permission authority is not materialized: {error}"
                    ))
                } else {
                    DetachedPermissionAdmissionError::Denied(format!(
                        "detached permission authority is invalid: {error}"
                    ))
                }
            })?;

        // A surface resolution is committed before the actor writes the
        // process-independent mailbox response. If the actor crashes in that
        // window, recover the exact persisted answer from the receipt instead
        // of creating a second prompt or converting an allow into a deny.
        if let Some(view) = snapshot
            .interactions
            .iter()
            .find(|interaction| interaction.interaction_id == mailbox.interaction_id)
            && let surface::SurfaceInteractionLifecycle::Resolved { receipt } = &view.lifecycle
        {
            if view.fence != parent_fence
                || receipt.kind != surface::SurfaceInteractionKind::PermissionRequest
                || !detached_surface_request_matches_mailbox(
                    &view.request,
                    &mailbox.request,
                    &binding,
                    &permissions,
                    &authority,
                    task.revision,
                )
            {
                return Err(DetachedPermissionAdmissionError::Denied(
                    "detached permission resolution owner or request changed".to_string(),
                ));
            }
            let response = detached_permission_response_from_receipt(receipt).ok_or_else(|| {
                DetachedPermissionAdmissionError::Denied(
                    "detached permission resolution receipt is incomplete".to_string(),
                )
            })?;
            if response.permissions
                != mailbox
                    .request
                    .permissions
                    .clone()
                    .normalize_file_system_entries()
            {
                return Err(DetachedPermissionAdmissionError::Denied(
                    "detached permission resolution profile does not match mailbox".to_string(),
                ));
            }
            registry
                .resolve_detached_permission_request(
                    &mailbox.key,
                    &mailbox.request_digest,
                    response,
                )
                .map_err(|error| {
                    DetachedPermissionAdmissionError::Deferred(format!(
                        "detached permission recovery response persistence deferred: {error}"
                    ))
                })?;
            return Ok(());
        }

        // Cancellation/expiry is also a terminal mailbox outcome. The
        // interaction may have been removed from the resident map during the
        // capability-loss path, so recover the durable lifecycle and persist a
        // deny instead of admitting a fresh prompt after restart.
        if let Some(view) = snapshot
            .interactions
            .iter()
            .find(|interaction| interaction.interaction_id == mailbox.interaction_id)
            && matches!(
                view.lifecycle,
                surface::SurfaceInteractionLifecycle::Cancelled { .. }
                    | surface::SurfaceInteractionLifecycle::Expired { .. }
            )
        {
            if view.fence != parent_fence
                || view.kind != surface::SurfaceInteractionKind::PermissionRequest
                || !detached_surface_request_matches_mailbox(
                    &view.request,
                    &mailbox.request,
                    &binding,
                    &permissions,
                    &authority,
                    task.revision,
                )
            {
                return Err(DetachedPermissionAdmissionError::Denied(
                    "detached permission terminal interaction owner or request changed".to_string(),
                ));
            }
            resolve_detached_permission_deny(
                registry,
                &mailbox.key,
                &mailbox.request_digest,
                "surface interaction was cancelled or expired",
            )
            .map_err(DetachedPermissionAdmissionError::Deferred)?;
            return Ok(());
        }

        // A request that is already parked in ApprovalRequired state is the
        // normal restart/race case. Reattach the durable mailbox waiter to
        // that exact interaction instead of emitting a second Requested fact.
        if task.status == surface::SurfaceTaskStatus::ApprovalRequired {
            if subagent.status != surface::SurfaceSubagentStatus::Running {
                return Err(DetachedPermissionAdmissionError::Denied(
                    "detached permission subagent is no longer running".to_string(),
                ));
            }
            if task.pending_interaction_id.as_ref() != Some(&mailbox.interaction_id) {
                return Err(DetachedPermissionAdmissionError::Deferred(
                    "another child permission interaction is currently pending".to_string(),
                ));
            }
            let Some(view) = snapshot
                .interactions
                .iter()
                .find(|interaction| interaction.interaction_id == mailbox.interaction_id)
            else {
                return Err(DetachedPermissionAdmissionError::Deferred(
                    "detached permission interaction projection has not arrived".to_string(),
                ));
            };
            if !matches!(
                view.lifecycle,
                surface::SurfaceInteractionLifecycle::Requested
            ) || view.fence != parent_fence
                || !detached_surface_request_matches_mailbox(
                    &view.request,
                    &mailbox.request,
                    &binding,
                    &permissions,
                    &authority,
                    task.revision,
                )
            {
                return Err(DetachedPermissionAdmissionError::Denied(
                    "detached permission interaction owner or request changed".to_string(),
                ));
            }
            return self.ensure_detached_permission_resident(registry, mailbox, view);
        }
        if task.status != surface::SurfaceTaskStatus::Running {
            return Err(DetachedPermissionAdmissionError::Denied(
                "detached permission task is no longer running".to_string(),
            ));
        }
        if task.pending_interaction_id.is_some() {
            return Err(DetachedPermissionAdmissionError::Deferred(
                "detached permission task already has a pending interaction".to_string(),
            ));
        }
        if subagent.status != surface::SurfaceSubagentStatus::Running {
            return Err(DetachedPermissionAdmissionError::Denied(
                "detached permission subagent is no longer running".to_string(),
            ));
        }
        let context = Self::surface_permission_context_for_tool(
            &snapshot,
            &parent_fence,
            &tool,
            &mailbox.request.context,
        )
        .map_err(|error| {
            if matches!(
                error.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::WouldBlock
            ) {
                DetachedPermissionAdmissionError::Deferred(error.to_string())
            } else {
                DetachedPermissionAdmissionError::Denied(error.to_string())
            }
        })?;
        let interaction_request = surface::SurfaceInteractionRequest::PermissionRequest {
            tool_call_id: tool.tool_call_id.clone(),
            context,
            reason: mailbox
                .request
                .reason
                .clone()
                .map(surface::DisplayText::new),
            permissions,
            authority,
        };
        if let Some(view) = snapshot
            .interactions
            .iter()
            .find(|interaction| interaction.interaction_id == mailbox.interaction_id)
        {
            if !matches!(
                view.lifecycle,
                surface::SurfaceInteractionLifecycle::Requested
            ) {
                return Err(DetachedPermissionAdmissionError::Denied(
                    "detached permission interaction is already terminal".to_string(),
                ));
            }
            if view.fence != parent_fence || view.request != interaction_request {
                return Err(DetachedPermissionAdmissionError::Denied(
                    "detached permission interaction request conflicts with mailbox".to_string(),
                ));
            }
            return self.ensure_detached_permission_resident(registry, mailbox, view);
        }
        if let Some(existing) = self
            .resident_surface
            .interactions
            .get(&mailbox.interaction_id)
        {
            if existing.record.fence != parent_fence
                || existing.record.request != interaction_request
            {
                return Err(DetachedPermissionAdmissionError::Denied(
                    "resident detached permission interaction conflicts with mailbox".to_string(),
                ));
            }
            return self.attach_detached_permission_waiter(registry, mailbox);
        }
        let preferred_attachment = self
            .resident_surface
            .interactions
            .operation_origin_attachments
            .get(&parent_fence.operation_id)
            .cloned();
        let attachment_id = self.resident_surface.hub.select_interaction_attachment_for(
            surface::SurfaceInteractionKind::PermissionRequest,
            preferred_attachment.as_ref(),
        );
        let prepared = prepare_detached_interaction_request(
            parent_fence.clone(),
            mailbox.interaction_id.clone(),
            surface::SurfaceInteractionKind::PermissionRequest,
            interaction_request,
            surface::InteractionUnavailableDisposition::FailOperation,
            attachment_id,
        );
        let next_task_revision = surface::TaskRevision::try_new(
            task.revision.get().checked_add(1).ok_or_else(|| {
                DetachedPermissionAdmissionError::Denied(
                    "detached permission task revision exhausted".to_string(),
                )
            })?,
        )
        .map_err(|_| {
            DetachedPermissionAdmissionError::Denied(
                "detached permission task revision is invalid".to_string(),
            )
        })?;
        let mut events = prepared.events;
        events.push((
            surface::SurfaceScope::Thread,
            surface::SurfaceEvent::Task(surface::TaskPatch::InteractionChanged {
                task_id: task.task_id.clone(),
                expected_revision: task.revision,
                next_revision: next_task_revision,
                status: surface::SurfaceTaskStatus::ApprovalRequired,
                pending_interaction_id: Some(mailbox.interaction_id.clone()),
            }),
        ));
        let batch = self.surface_event_batch_with_commit_id(events, None);
        self.resident_surface
            .coordinator
            .commit_actor_generation_permission_request_batch(parent_fence, &batch)
            .map_err(|error| {
                DetachedPermissionAdmissionError::Deferred(format!(
                    "detached permission request commit deferred: {error:?}"
                ))
            })?;
        self.resident_surface.interactions.insert(
            mailbox.interaction_id.clone(),
            ResidentSurfaceInteraction {
                record: prepared.record,
                route: prepared.route,
                revision: prepared.revision,
                waiter: Some(ResidentInteractionWaiter::DetachedPermission {
                    registry: registry.clone(),
                    key: mailbox.key.clone(),
                    request_digest: mailbox.request_digest.clone(),
                }),
                private_response: None,
                pending_background_route: None,
                winning_receipt: None,
                resolution_ack: None,
                projected_cursor: None,
                cancelled: None,
            },
        );
        Ok(())
    }

    fn attach_detached_permission_waiter(
        &mut self,
        registry: &TaskRegistry,
        mailbox: &DetachedPermissionRequest,
    ) -> Result<(), DetachedPermissionAdmissionError> {
        let Some(interaction) = self
            .resident_surface
            .interactions
            .get_mut(&mailbox.interaction_id)
        else {
            return Err(DetachedPermissionAdmissionError::Deferred(
                "resident detached permission interaction is not available yet".to_string(),
            ));
        };
        if interaction.winning_receipt.is_some() || interaction.cancelled.is_some() {
            return Err(DetachedPermissionAdmissionError::Denied(
                "resident detached permission interaction is terminal".to_string(),
            ));
        }
        match &interaction.waiter {
            Some(ResidentInteractionWaiter::DetachedPermission {
                key,
                request_digest,
                ..
            }) if key == &mailbox.key && request_digest == &mailbox.request_digest => Ok(()),
            Some(_) => Err(DetachedPermissionAdmissionError::Denied(
                "resident interaction is owned by another waiter".to_string(),
            )),
            None => {
                interaction.waiter = Some(ResidentInteractionWaiter::DetachedPermission {
                    registry: registry.clone(),
                    key: mailbox.key.clone(),
                    request_digest: mailbox.request_digest.clone(),
                });
                Ok(())
            }
        }
    }

    fn ensure_detached_permission_resident(
        &mut self,
        registry: &TaskRegistry,
        mailbox: &DetachedPermissionRequest,
        view: &surface::SurfaceInteractionView,
    ) -> Result<(), DetachedPermissionAdmissionError> {
        if self
            .resident_surface
            .interactions
            .contains_key(&mailbox.interaction_id)
        {
            return self.attach_detached_permission_waiter(registry, mailbox);
        }
        let mut revision = view.revision;
        let route = match &view.route {
            surface::SurfaceInteractionRoute::Unassigned { epoch } => {
                surface::BrokerInteractionResponseRoute::Unassigned { epoch: *epoch }
            }
            surface::SurfaceInteractionRoute::Exclusive { epoch, .. }
            | surface::SurfaceInteractionRoute::SharedFirstCommitWins { epoch, .. } => {
                let next_revision = surface::InteractionRevision::try_new(
                    revision.get().checked_add(1).ok_or_else(|| {
                        DetachedPermissionAdmissionError::Denied(
                            "detached permission interaction revision exhausted".to_string(),
                        )
                    })?,
                )
                .map_err(|_| {
                    DetachedPermissionAdmissionError::Denied(
                        "detached permission interaction revision is invalid".to_string(),
                    )
                })?;
                let next_epoch = surface::ResponseRouteEpoch::try_new(
                    epoch.get().checked_add(1).ok_or_else(|| {
                        DetachedPermissionAdmissionError::Denied(
                            "detached permission response route epoch exhausted".to_string(),
                        )
                    })?,
                )
                .map_err(|_| {
                    DetachedPermissionAdmissionError::Denied(
                        "detached permission response route epoch is invalid".to_string(),
                    )
                })?;
                let batch = self.surface_event_batch_with_commit_id(
                    vec![(
                        surface::SurfaceScope::Thread,
                        surface::SurfaceEvent::Interaction(
                            surface::InteractionPatch::RouteChanged {
                                interaction_id: mailbox.interaction_id.clone(),
                                expected_revision: revision,
                                next_revision,
                                route: surface::SurfaceInteractionRoute::Unassigned {
                                    epoch: next_epoch,
                                },
                            },
                        ),
                    )],
                    None,
                );
                self.resident_surface
                    .coordinator
                    .commit_actor_batch(&batch)
                    .map_err(|error| {
                        DetachedPermissionAdmissionError::Deferred(format!(
                            "detached permission route repark deferred: {error:?}"
                        ))
                    })?;
                revision = next_revision;
                surface::BrokerInteractionResponseRoute::Unassigned { epoch: next_epoch }
            }
        };
        let record = surface::BrokerInteractionRequestRecord {
            thread_id: view.fence.thread_id.clone(),
            interaction_id: view.interaction_id.clone(),
            fence: view.fence.clone(),
            kind: view.kind,
            request: view.request.clone(),
            response_token: surface::SurfaceResponseToken::new(random_token_bytes()),
            answer_policy: surface::BrokerInteractionAnswerPolicy::NativeStrict,
            recovery_disposition: view.recovery_disposition.clone(),
        };
        self.resident_surface.interactions.insert(
            mailbox.interaction_id.clone(),
            ResidentSurfaceInteraction {
                record,
                route,
                revision,
                waiter: Some(ResidentInteractionWaiter::DetachedPermission {
                    registry: registry.clone(),
                    key: mailbox.key.clone(),
                    request_digest: mailbox.request_digest.clone(),
                }),
                private_response: None,
                pending_background_route: None,
                winning_receipt: None,
                resolution_ack: None,
                projected_cursor: None,
                cancelled: None,
            },
        );
        Ok(())
    }

    /// Build a surface tool identity for a child capability request. Child
    /// tools are not provider tools and therefore must never be recovered by
    /// looking in `snapshot.tools`; that table is reserved for model response
    /// tool calls. The resulting identity is only used to bind the durable
    /// interaction/capsule to the child turn and request id.
    fn surface_child_permission_tool(
        request: &crate::runtime_permission::RuntimePermissionRequest,
    ) -> io::Result<surface::SurfaceToolRequest> {
        use crate::runtime_permission::RuntimePermissionContext;

        let RuntimePermissionContext::Child {
            turn_id,
            tool_call_id,
            ..
        } = &request.context
        else {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "child permission tool requires a child owner context",
            ));
        };
        if request.id != tool_call_id.as_str() {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "child permission request id does not match its tool owner",
            ));
        }
        let name = surface::NonEmptyText::try_new("child-permission")
            .expect("child permission display name is non-empty");
        let action = if request.permissions.network.is_some() {
            surface::SurfaceToolAction::Network
        } else if request
            .permissions
            .file_system
            .as_ref()
            .is_some_and(|permissions| {
                permissions
                    .write
                    .as_ref()
                    .is_some_and(|paths| !paths.is_empty())
            })
        {
            surface::SurfaceToolAction::Write
        } else if request
            .permissions
            .file_system
            .as_ref()
            .is_some_and(|permissions| {
                permissions
                    .read
                    .as_ref()
                    .is_some_and(|paths| !paths.is_empty())
            })
        {
            surface::SurfaceToolAction::Read
        } else {
            // An empty/extension capability request still needs a stable
            // action for the authority fingerprint. Shell is the existing
            // generic effect-bearing action and does not grant anything by
            // itself; the requested profile remains the capability boundary.
            surface::SurfaceToolAction::Shell
        };
        let raw_arguments = surface::DisplayText::new("{}");
        let arguments_digest = surface_sha256(raw_arguments.as_str().as_bytes());
        Ok(surface::SurfaceToolRequest {
            tool_call_id: tool_call_id.clone(),
            source_response_id: None,
            turn_id: turn_id.clone(),
            name,
            action,
            target: request.reason.clone().map(surface::DisplayText::new),
            raw_arguments,
            arguments_digest,
        })
    }

    fn surface_permission_context_for_tool(
        snapshot: &surface::SurfaceSnapshot,
        fence: &surface::SurfaceOperationFence,
        tool: &surface::SurfaceToolRequest,
        supplied: &crate::runtime_permission::RuntimePermissionContext,
    ) -> io::Result<surface::SurfacePermissionContext> {
        use crate::runtime_permission::RuntimePermissionContext;

        match supplied {
            RuntimePermissionContext::Foreground { origin } => {
                if *origin == surface::SurfacePermissionOrigin::ChildAgent {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "child-agent origin requires a complete child permission owner",
                    ));
                }
                Ok(surface::SurfacePermissionContext::foreground_for_tool(
                    tool, *origin,
                ))
            }
            RuntimePermissionContext::Child {
                task_id,
                task_revision,
                agent_id,
                agent_revision,
                activity_id,
                turn_id,
                tool_call_id,
                origin,
            } => {
                if *origin != surface::SurfacePermissionOrigin::ChildAgent {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "child permission owner must use the child-agent origin",
                    ));
                }
                if turn_id != &tool.turn_id || tool_call_id != &tool.tool_call_id {
                    return Err(io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        "child permission context does not own the committed tool identity",
                    ));
                }
                // Activity ids are produced at a tool activity boundary. Until the
                // child relay supplies an independent activity ledger, require the
                // activity to be exactly the immutable provider tool-call id.
                if activity_id.as_str() != tool.tool_call_id.as_str() {
                    return Err(io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        "child permission activity is stale or does not match the tool call",
                    ));
                }
                let task = snapshot
                    .tasks
                    .iter()
                    .find(|task| task.task_id == *task_id)
                    .ok_or_else(|| {
                        io::Error::new(
                            io::ErrorKind::NotFound,
                            "child permission task is not committed",
                        )
                    })?;
                let subagent = snapshot
                    .subagents
                    .iter()
                    .find(|subagent| subagent.subagent_id == *agent_id)
                    .ok_or_else(|| {
                        io::Error::new(
                            io::ErrorKind::NotFound,
                            "child permission subagent is not committed",
                        )
                    })?;
                // `task_revision` is the child owner's admission floor. The
                // mutable task CAS revision can be higher because opening or
                // resolving an earlier permission prompt also advances it.
                let detached_owner = matches!(
                    &subagent.owner,
                    surface::SurfaceSubagentOwner::DetachedTask { .. }
                );
                let agent_revision_matches = if detached_owner {
                    subagent.revision >= *agent_revision
                } else {
                    subagent.revision == *agent_revision
                };
                if task.revision < *task_revision
                    || task.status != surface::SurfaceTaskStatus::Running
                    || task.pending_interaction_id.is_some()
                    || !agent_revision_matches
                    || task.subagent_id.as_ref() != Some(agent_id)
                    || subagent.task_id != *task_id
                    || subagent.source.turn_id != *turn_id
                {
                    return Err(io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        "child permission owner epoch or generation is stale",
                    ));
                }
                match &subagent.owner {
                    surface::SurfaceSubagentOwner::Generation { fence: owner }
                        if owner == fence
                            && task.parent_operation.as_ref() == Some(&fence.operation_id) => {}
                    surface::SurfaceSubagentOwner::DetachedTask { owner }
                        if owner.task_id == *task_id
                            && owner.task_revision.get() <= task.revision.get()
                            && subagent.source.attempt_id == owner.attempt_id
                            && task.parent_operation.as_ref() == Some(&fence.operation_id) => {}
                    _ => {
                        return Err(io::Error::new(
                            io::ErrorKind::PermissionDenied,
                            "child permission owner epoch or generation is stale",
                        ));
                    }
                }
                Ok(surface::SurfacePermissionContext {
                    owner: surface::SurfacePermissionOwnerRef::Child {
                        task_id: task_id.clone(),
                        // Normalize the public interaction to the actor's
                        // current task CAS revision. The worker-provided
                        // floor remains only an admission check above.
                        task_revision: task.revision,
                        agent_id: agent_id.clone(),
                        agent_revision: *agent_revision,
                        activity_id: activity_id.clone(),
                        turn_id: turn_id.clone(),
                        tool_call_id: tool_call_id.clone(),
                    },
                    origin: *origin,
                })
            }
        }
    }

    /// Build the one persistent settings snapshot that represents a session
    /// permission grant. This accepts only capabilities the runtime can carry
    /// across turns without widening a read-only or protected-metadata grant.
    fn surface_session_permission_settings(
        &self,
        permissions: &surface::SurfacePermissionProfile,
    ) -> Result<Option<(surface::SurfaceSettingsSnapshot, RunConfig)>, &'static str> {
        let current = self
            .resident_surface
            .coordinator
            .state()
            .snapshot()
            .settings
            .clone();
        let mut next = current.clone();
        let mut directories = next.effective.additional_working_directories.clone();

        if let Some(file_system) = permissions.file_system.as_ref() {
            if file_system
                .read
                .as_ref()
                .is_some_and(|paths| !paths.is_empty())
            {
                return Err("session scope cannot persist read-only filesystem grants");
            }
            for path in file_system.write.iter().flatten() {
                let path = surface::CanonicalPath::try_new(PathBuf::from(path.0.as_str()))
                    .map_err(|_| "session scope requires canonical absolute filesystem paths")?;
                if deepanvil_tools::sandbox::is_protected_metadata_root(path.as_path()) {
                    return Err("protected metadata paths are limited to the current turn");
                }
                if !directories.iter().any(|directory| directory.path == path) {
                    directories.push(surface::SurfaceAdditionalWorkingDirectory {
                        path,
                        source: surface::NonEmptyText::try_new("session")
                            .expect("session permission source is non-empty"),
                    });
                }
            }
        }

        if permissions
            .network
            .as_ref()
            .is_some_and(|network| network.enabled.is_some() || !network.domains.is_empty())
        {
            return Err(
                "session-scoped network grants are not supported for model-requested permissions; \
                 re-send with scope=turn",
            );
        }
        let network = next.effective.network_permissions.clone();

        if directories == current.effective.additional_working_directories
            && network == current.effective.network_permissions
        {
            return Ok(None);
        }

        next.effective.additional_working_directories = directories;
        next.effective.network_permissions = network;
        next.thread_revision = surface::SettingsRevision::try_new(
            current
                .thread_revision
                .get()
                .checked_add(1)
                .ok_or("session permission settings revision overflow")?,
        )
        .map_err(|_| "session permission settings revision is invalid")?;
        next.effective.policy_epoch = surface::PolicyEpoch::try_new(
            current
                .effective
                .policy_epoch
                .get()
                .checked_add(1)
                .ok_or("session permission policy epoch overflow")?,
        )
        .map_err(|_| "session permission policy epoch is invalid")?;
        next.pending = None;

        let mut next_config = self.config.clone();
        next_config.additional_working_directories = next
            .effective
            .additional_working_directories
            .iter()
            .map(|directory| deepanvil_core::config::AdditionalWorkingDirectory {
                path: directory.path.as_path().to_path_buf(),
                source: directory.source.as_str().to_string(),
            })
            .collect();
        Ok(Some((next, next_config)))
    }

    pub(super) fn surface_authority_for_tool(
        snapshot: &surface::SurfaceSnapshot,
        fence: &surface::SurfaceOperationFence,
        tool: &surface::SurfaceToolRequest,
    ) -> io::Result<surface::AuthorityFingerprint> {
        let operation = Self::surface_operation_record(snapshot, &fence.operation_id)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "surface operation missing"))?;
        let generation = operation
            .generations
            .iter()
            .find(|generation| generation.fence == *fence)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "surface generation missing"))?;
        let surface::Replayability::Replayable {
            request_digest: Some(request_digest),
            cwd,
            workspace_roots,
            policy_epoch,
            tool_schema_digest,
            ..
        } = &generation.replayability
        else {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "effect-bearing interactions require a replayable generation authority",
            ));
        };
        if *policy_epoch != operation.intent.policy_epoch {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "effect-bearing interaction policy epoch is stale",
            ));
        }
        let executable_generation = surface_sha256(
            &serde_json::to_vec(tool)
                .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?,
        );
        let workspace_roots_digest = surface_sha256(
            &serde_json::to_vec(workspace_roots)
                .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?,
        );
        Ok(surface::AuthorityFingerprint::new(
            fence.operation_id.clone(),
            request_digest.clone(),
            tool_schema_digest.clone(),
            cwd.clone(),
            workspace_roots_digest,
            *policy_epoch,
            executable_generation,
            tool.arguments_digest.clone(),
            generation.capability_fingerprint.clone(),
        ))
    }

    /// Function intent contract:
    ///
    /// - Input: an active generation, preallocated stable interaction id,
    ///   typed effect request, and its already-decided recovery disposition.
    /// - Output: durably commits the exact request before presentation and
    ///   returns the private broker record/route for the live waiter.
    /// - Errors: rejects stale or terminalizing generations and preserves the
    ///   existing capability-unavailable fail-closed behavior.
    /// - State changes: writes one interaction request batch; it never builds
    ///   or interprets a continuation capsule itself.
    pub(super) fn commit_surface_effect_interaction_request(
        &mut self,
        active: &mut ActiveOperation,
        fence: surface::SurfaceOperationFence,
        interaction_id: surface::SurfaceInteractionId,
        kind: surface::SurfaceInteractionKind,
        request: surface::SurfaceInteractionRequest,
        recovery_disposition: surface::InteractionUnavailableDisposition,
    ) -> io::Result<
        Option<(
            surface::SurfaceInteractionId,
            surface::BrokerInteractionRequestRecord,
            surface::BrokerInteractionResponseRoute,
            surface::InteractionRevision,
        )>,
    > {
        if active.surface_operation.as_ref() != Some(&fence) {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "effect interaction generation fence is stale",
            ));
        }
        if Self::surface_interaction_admission_closed(active) {
            return Err(io::Error::new(
                io::ErrorKind::Interrupted,
                "runtime generation is terminalizing",
            ));
        }
        let preferred = self
            .resident_surface
            .interactions
            .operation_origin_attachments
            .get(&fence.operation_id);
        let attachment_id = self
            .resident_surface
            .hub
            .select_interaction_attachment_for(kind, preferred);
        let PreparedInteractionRequest {
            interaction_id,
            record,
            route,
            revision,
            mut events,
            unavailable,
        } = prepare_interaction_request(
            fence.clone(),
            interaction_id,
            kind,
            request,
            recovery_disposition,
            attachment_id,
        );
        let child_permission_task = match &record.request {
            surface::SurfaceInteractionRequest::PermissionRequest { context, .. }
                if !unavailable =>
            {
                context.child_owner_task()
            }
            _ => None,
        };
        if let Some((task_id, expected_revision)) = child_permission_task {
            let task = self
                .resident_surface
                .coordinator
                .state()
                .snapshot()
                .tasks
                .iter()
                .find(|task| task.task_id == *task_id)
                .ok_or_else(|| {
                    io::Error::new(io::ErrorKind::NotFound, "permission task missing")
                })?;
            let next_revision = surface::TaskRevision::try_new(
                expected_revision
                    .get()
                    .checked_add(1)
                    .ok_or_else(|| io::Error::other("permission task revision exhausted"))?,
            )
            .map_err(|_| io::Error::other("permission task revision is invalid"))?;
            if task.revision != expected_revision
                || task.status != surface::SurfaceTaskStatus::Running
                || task.pending_interaction_id.is_some()
            {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "permission task request epoch is stale",
                ));
            }
            events.push((
                surface::SurfaceScope::Thread,
                surface::SurfaceEvent::Task(surface::TaskPatch::InteractionChanged {
                    task_id: task_id.clone(),
                    expected_revision,
                    next_revision,
                    status: surface::SurfaceTaskStatus::ApprovalRequired,
                    pending_interaction_id: Some(interaction_id.clone()),
                }),
            ));
        }
        let batch = self.surface_event_batch_with_commit_id(events, None);
        let committed = if child_permission_task.is_some() {
            self.resident_surface
                .coordinator
                .commit_actor_generation_permission_request_batch(fence, &batch)
        } else {
            self.resident_surface
                .coordinator
                .commit_generation_batch(fence, &batch)
        };
        committed.map_err(|error| {
            io::Error::other(format!("failed to commit effect interaction: {error:?}"))
        })?;
        if unavailable {
            active.surface_execution_failure =
                Some(surface::GenerationExecutionFailureClass::ClientCapabilityUnavailable);
            active.surface_execution_failure_diagnostic = None;
            return Ok(None);
        }
        Ok(Some((interaction_id, record, route, revision)))
    }

    /// Whether an attached surface can answer a tool approval for the
    /// operation `fence` names.
    fn can_answer_tool_approval(&self, fence: &surface::SurfaceOperationFence) -> bool {
        let preferred = self
            .resident_surface
            .interactions
            .operation_origin_attachments
            .get(&fence.operation_id);
        self.resident_surface
            .hub
            .select_interaction_attachment_for(
                surface::SurfaceInteractionKind::ToolApproval,
                preferred,
            )
            .is_some()
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn request_surface_tool_approval(
        &mut self,
        active: &mut ActiveOperation,
        fence: surface::SurfaceOperationFence,
        approval: deepanvil_core::approval_types::ApprovalRequest,
        request: deepanvil_core::tool_types::ToolRequest,
        only_if_answerable: bool,
        mcp_definition_changed: bool,
        reply: SyncSender<io::Result<deepanvil_core::approval_types::ApprovalResolution>>,
    ) {
        let result = (|| -> io::Result<()> {
            // An irreversible call, or a call to a changed MCP tool, asks
            // only a surface that can answer; without one it is denied and
            // the operation goes on.
            if only_if_answerable && !self.can_answer_tool_approval(&fence) {
                return Err(crate::runtime_approval::nobody_to_confirm());
            }
            let snapshot = self.resident_surface.coordinator.state().snapshot();
            let jsonl_compatibility_fallback = snapshot
                .foreground_operation
                .as_ref()
                .filter(|operation| operation.operation_id == fence.operation_id)
                .is_some_and(|operation| {
                    matches!(
                        operation.intent.origin,
                        surface::OperationOrigin::Headless
                            | surface::OperationOrigin::JsonlThreadTurn { .. }
                    )
                });
            let tool =
                self.surface_tool_for_runtime_request(snapshot, &fence, &request, &active.config)?;
            // A recurring task, or a memory change in a turn that read
            // external content, waits for a person: with nobody attached who
            // can answer, it is refused at once.
            let confirmation = active.config.alarms.interactive
                && matches!(tool.name.as_str(), "schedule" | "memory_write")
                && approval.tool.as_deref() == Some(tool.name.as_str())
                && approval.preview.is_some();
            if confirmation && !self.can_answer_tool_approval(&fence) {
                return Err(io::Error::new(
                    io::ErrorKind::NotConnected,
                    "no runtime surface can answer tool approval",
                ));
            }
            let authority = Self::surface_authority_for_tool(&snapshot, &fence, &tool)?;
            let intent = surface::ToolInvocationIntent::before_invocation(tool, authority.clone())
                .with_computer_approval(approval.clone());
            let approval_tool = intent
                .approval_tool()
                .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
            let interaction_request = surface::SurfaceInteractionRequest::ToolApproval {
                tool: approval_tool,
                description: surface::DisplayText::new(approval.description.clone()),
                preview: approval.preview.clone().map(surface::DisplayText::new),
                authority: authority.clone(),
                mcp_definition_changed,
            };
            let interaction_id =
                surface::SurfaceInteractionId::try_from_bytes(*uuid::Uuid::now_v7().as_bytes())
                    .expect("generated UUID is v7");
            // The capsule stores the call, not its tool definition. MCP
            // definitions can change on reconnect without changing the config
            // fingerprint, so any name resolved by that registry is live-only.
            // Cold external dispatch uses the actor config's first definition;
            // it must exist and match the executing turn's first definition.
            let name = request.name.as_str();
            let can_restore_tool_definition = !(name == "apply_patch"
                && (active.config.tools.apply_patch || self.config.tools.apply_patch))
                && self.handle.mcp_registry.resolve_tool(name).is_none()
                && (deepanvil_tools::registry::default_tool_registry()
                    .resolve(name)
                    .is_some()
                    || active
                        .config
                        .external_tools
                        .iter()
                        .find(|tool| tool.name == name)
                        .is_some_and(|turn_tool| {
                            self.config
                                .external_tools
                                .iter()
                                .find(|tool| tool.name == name)
                                == Some(turn_tool)
                        }));
            let recovery_disposition = if can_restore_tool_definition && !confirmation {
                let execution_context_fingerprint =
                    cold_recovery_tool_approval_config_fingerprint(&self.config, &snapshot);
                let capsule = surface::DurableInteractionContinuationCapsule::try_new_restartable(
                    interaction_id.clone(),
                    fence.clone(),
                    interaction_request.clone(),
                    execution_context_fingerprint,
                    surface::DurableInteractionContinuationIntent::ToolInvocation(intent),
                )
                .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
                surface::InteractionUnavailableDisposition::restartable_tool_approval(&capsule)
                    .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?
            } else {
                surface::InteractionUnavailableDisposition::FailOperation
            };
            let Some((interaction_id, record, route, revision)) = self
                .commit_surface_effect_interaction_request(
                    active,
                    fence,
                    interaction_id,
                    surface::SurfaceInteractionKind::ToolApproval,
                    interaction_request,
                    recovery_disposition,
                )?
            else {
                if jsonl_compatibility_fallback {
                    active.surface_execution_failure =
                        Some(surface::GenerationExecutionFailureClass::LegacyApprovalRequired);
                    active.surface_execution_failure_diagnostic = None;
                }
                let _ = reply.send(Ok(deepanvil_core::approval_types::ApprovalResolution {
                    id: approval.id,
                    decision: deepanvil_core::approval_types::ApprovalDecision::Deny,
                    reason: "no runtime surface can answer tool approval".to_string(),
                }));
                return Ok(());
            };
            self.resident_surface.interactions.insert(
                interaction_id,
                ResidentSurfaceInteraction {
                    record,
                    route,
                    revision,
                    waiter: Some(ResidentInteractionWaiter::ToolApproval {
                        approval_id: approval.id,
                        waiter: reply.clone(),
                    }),
                    private_response: None,
                    pending_background_route: None,
                    winning_receipt: None,
                    resolution_ack: None,
                    projected_cursor: None,
                    cancelled: None,
                },
            );
            Ok(())
        })();
        if let Err(error) = result {
            let _ = reply.send(Err(error));
        }
    }

    pub(super) fn request_surface_permission(
        &mut self,
        active: &mut ActiveOperation,
        fence: surface::SurfaceOperationFence,
        request: crate::runtime_permission::RuntimePermissionRequest,
        retry_overlay: Option<crate::runtime_permission::TurnPermissionOverlay>,
        reply: SyncSender<io::Result<crate::runtime_permission::RuntimePermissionResponse>>,
    ) {
        let result = (|| -> io::Result<()> {
            let snapshot = self.resident_surface.coordinator.state().snapshot();
            // Provider requests are bound to the committed model tool table;
            // child requests are bound to their durable task/subagent source
            // and intentionally do not require (or fabricate) a provider
            // `SurfaceToolView`.
            let (tool_request, context) = match &request.context {
                crate::runtime_permission::RuntimePermissionContext::Foreground { .. } => {
                    let tool_call_id = surface::SurfaceToolCallId::try_new(request.id.clone())
                        .map_err(|_| {
                            io::Error::new(
                                io::ErrorKind::InvalidInput,
                                "empty permission request id",
                            )
                        })?;
                    let tool_request = snapshot
                        .tools
                        .iter()
                        .find(|tool| tool.request.tool_call_id == tool_call_id)
                        .map(|tool| tool.request.clone())
                        .ok_or_else(|| {
                            io::Error::new(
                                io::ErrorKind::InvalidInput,
                                "permission interaction lacks a committed provider tool identity",
                            )
                        })?;
                    let context = Self::surface_permission_context_for_tool(
                        snapshot,
                        &fence,
                        &tool_request,
                        &request.context,
                    )?;
                    (tool_request, context)
                }
                crate::runtime_permission::RuntimePermissionContext::Child { .. } => {
                    let tool_request = Self::surface_child_permission_tool(&request)?;
                    let context = Self::surface_permission_context_for_tool(
                        snapshot,
                        &fence,
                        &tool_request,
                        &request.context,
                    )?;
                    (tool_request, context)
                }
            };
            let operation = Self::surface_operation_record(&snapshot, &fence.operation_id)
                .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "operation missing"))?;
            let generation = operation
                .generations
                .iter()
                .find(|generation| generation.fence == fence)
                .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "generation missing"))?;
            if matches!(
                &request.context,
                crate::runtime_permission::RuntimePermissionContext::Foreground { .. }
            ) && (tool_request.source_response_id.is_none()
                || tool_request.turn_id != generation.logical_turn_id)
            {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "permission request is not bound to the current provider tool",
                ));
            }
            let authority = Self::surface_authority_for_tool(&snapshot, &fence, &tool_request)?;
            let permissions = surface_permission_profile_from_runtime(request.permissions.clone())?;
            let interaction_request = surface::SurfaceInteractionRequest::PermissionRequest {
                tool_call_id: tool_request.tool_call_id.clone(),
                context,
                reason: request.reason.clone().map(surface::DisplayText::new),
                permissions: permissions.clone(),
                authority: authority.clone(),
            };
            let interaction_id =
                surface::SurfaceInteractionId::try_from_bytes(*uuid::Uuid::now_v7().as_bytes())
                    .expect("generated UUID is v7");
            let recovery_disposition = match retry_overlay {
                Some(retry_overlay) => surface_permission_retry_overlay_from_runtime(
                    &retry_overlay,
                )
                .ok()
                .and_then(|permission_overlay| {
                    surface::DurableInteractionContinuationCapsule::try_new_restartable(
                        interaction_id.clone(),
                        fence.clone(),
                        interaction_request.clone(),
                        cold_recovery_thread_config_fingerprint(&self.config, &snapshot),
                        surface::DurableInteractionContinuationIntent::PermissionRetry(
                            surface::PermissionRetryIntent::pre_side_effect(
                                tool_request,
                                permissions,
                                permission_overlay,
                                authority,
                            ),
                        ),
                    )
                    .ok()
                })
                .and_then(|capsule| {
                    surface::InteractionUnavailableDisposition::restartable_permission_request(
                        &capsule,
                    )
                    .ok()
                })
                .unwrap_or(surface::InteractionUnavailableDisposition::FailOperation),
                None => surface::InteractionUnavailableDisposition::FailOperation,
            };
            let Some((interaction_id, record, route, revision)) = self
                .commit_surface_effect_interaction_request(
                    active,
                    fence,
                    interaction_id,
                    surface::SurfaceInteractionKind::PermissionRequest,
                    interaction_request,
                    recovery_disposition,
                )?
            else {
                let _ = reply.send(Ok(crate::runtime_permission::RuntimePermissionResponse {
                    decision: crate::protocol::PermissionResponseDecision::Deny,
                    scope: crate::protocol::PermissionGrantScope::Turn,
                    permissions: request.permissions,
                    strict_auto_review: false,
                }));
                return Ok(());
            };
            self.resident_surface.interactions.insert(
                interaction_id,
                ResidentSurfaceInteraction {
                    record,
                    route,
                    revision,
                    waiter: Some(ResidentInteractionWaiter::Permission(reply.clone())),
                    private_response: None,
                    pending_background_route: None,
                    winning_receipt: None,
                    resolution_ack: None,
                    projected_cursor: None,
                    cancelled: None,
                },
            );
            Ok(())
        })();
        if let Err(error) = result {
            let _ = reply.send(Err(error));
        }
    }

    pub(super) fn request_surface_user_input(
        &mut self,
        active: &mut ActiveOperation,
        fence: surface::SurfaceOperationFence,
        request: crate::lifecycle::RuntimeUserInputRequest,
        reply: SyncSender<io::Result<Option<crate::lifecycle::RuntimeUserInputResponse>>>,
    ) {
        let result = self.request_surface_user_input_inner(active, fence, &request, reply.clone());
        if let Err(error) = result {
            let _ = reply.send(Err(error));
        }
    }

    pub(super) fn request_surface_user_input_inner(
        &mut self,
        active: &mut ActiveOperation,
        fence: surface::SurfaceOperationFence,
        request: &crate::lifecycle::RuntimeUserInputRequest,
        reply: SyncSender<io::Result<Option<crate::lifecycle::RuntimeUserInputResponse>>>,
    ) -> io::Result<()> {
        if active.surface_operation.as_ref() != Some(&fence) {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "user-input request generation fence is stale",
            ));
        }
        if Self::surface_interaction_admission_closed(active) {
            return Err(io::Error::new(
                io::ErrorKind::Interrupted,
                "runtime generation is terminalizing",
            ));
        }
        let request_identity = surface::NonEmptyText::try_new(request.id.clone())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "empty user-input id"))?;
        let (interaction_request, continuation_intent) = if let Some(legacy) =
            request.legacy_single_question()
        {
            let question =
                surface::NonEmptyText::try_new(legacy.question.clone()).map_err(|_| {
                    io::Error::new(io::ErrorKind::InvalidInput, "empty user-input question")
                })?;
            let suggestions = legacy
                .options
                .iter()
                .map(|option| surface::DisplayText::new(option.label.clone()))
                .collect::<Vec<_>>();
            (
                surface::SurfaceInteractionRequest::UserInput {
                    question: question.clone(),
                    suggestions: suggestions.clone(),
                },
                surface::ContinuationTurnIntent::user_input(
                    request_identity,
                    question,
                    suggestions,
                ),
            )
        } else {
            let questions = request
                .questions
                .iter()
                .map(|question| {
                    let options = question
