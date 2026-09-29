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
