// Mechanical ThreadActor method boundary; state ownership lives in runtime_actor controllers.
use super::*;

impl ThreadActor {
    pub(super) fn next_surface_transition_retry_at(&self) -> Option<tokio::time::Instant> {
        self.resident_surface
            .0
            .as_ref()
            .into_iter()
            .flat_map(|resident| {
                resident
                    .commit
                    .next_retry_at()
                    .into_iter()
                    .chain(
                        self.background_controller
                            .task_ownership()
                            .into_iter()
                            .map(|pending| pending.retry_at),
                    )
                    .chain(resident.interactions.values().filter_map(|interaction| {
                        interaction
                            .private_response
                            .as_ref()
                            .and_then(|private| private.retry_at)
                    }))
                    .chain(
                        resident
                            .interactions
                            .pending_detaches
                            .values()
                            .map(|pending| pending.retry_at),
                    )
                    .chain(
                        resident
                            .interactions
                            .pending_capability_losses
                            .values()
                            .map(|pending| pending.retry_at),
                    )
                    .chain(resident.capability.pending_transition_retry_times())
            })
            .chain(
                self.operation_recovery
                    .pending_manual_compaction
                    .iter()
                    .map(|pending| pending.retry_at),
            )
            .chain(
                self.goal_controller
                    .pending_recovery()
                    .into_iter()
                    .map(|pending| pending.retry_at),
            )
            .chain(
                self.operation_recovery
                    .pending_provider_transfer
                    .iter()
                    .map(|pending| pending.retry_at),
            )
            .chain(self.background_controller.next_retry_at().into_iter())
            .min()
    }

    pub(super) fn has_pending_surface_transition_retry(&self) -> bool {
        self.next_surface_transition_retry_at().is_some()
    }

    pub(super) fn has_pending_goal_completion_recovery_owner(&self) -> bool {
        self.goal_controller.pending_recovery().is_some()
            || self
                .resident_surface
                .0
                .as_ref()
                .into_iter()
                .any(|resident| resident.commit.has_goal_recovery_owner())
    }

    pub(super) fn pending_goal_completion_recovery_operation_id(
        &self,
    ) -> Option<surface::SurfaceOperationId> {
        self.goal_controller
            .pending_recovery()
            .and_then(|pending| {
                pending
                    .active
                    .surface_operation
                    .as_ref()
                    .map(|fence| fence.operation_id.clone())
            })
            .or_else(|| {
                self.resident_surface
                    .0
                    .as_ref()
                    .into_iter()
                    .find_map(|resident| resident.commit.goal_recovery_operation_id())
            })
    }

    pub(super) fn retry_private_surface_interaction(
        &mut self,
        interaction_id: &surface::SurfaceInteractionId,
    ) -> Result<(), surface::SurfaceClientCommandError> {
        let (fence, batch, winner_answer) = {
            let interaction = self
                .resident_surface
                .interactions
                .get(interaction_id)
                .ok_or(surface::SurfaceClientCommandError::RuntimeUnavailable)?;
            let private = interaction
                .private_response
                .as_ref()
                .ok_or(surface::SurfaceClientCommandError::RuntimeUnavailable)?;
            (
                interaction.record.fence.clone(),
                private
                    .pending_batch
                    .clone()
                    .ok_or(surface::SurfaceClientCommandError::RuntimeUnavailable)?,
                private.answer.clone(),
            )
        };
        let commit_result = match batch.events.as_slice().first().map(|event| &event.scope) {
            Some(surface::SurfaceScope::Background {
                fence: background_fence,
            }) => {
                let safe_projection = interaction_safe_projection(&winner_answer);
                self.resident_surface
                    .coordinator
                    .commit_provider_background_interaction_resolution_batch(
                        background_fence.clone(),
                        &safe_projection,
                        &batch,
                    )
            }
            _ => self
                .resident_surface
                .coordinator
                .commit_generation_batch(fence, &batch),
        };
        if commit_result.is_err() {
            if let Some(private) = self
                .resident_surface
                .interactions
                .get_mut(interaction_id)
                .and_then(|interaction| interaction.private_response.as_mut())
            {
                private.retry_at =
                    Some(tokio::time::Instant::now() + SURFACE_CAPABILITY_LOSS_RETRY_INTERVAL);
            }
            return Err(surface::SurfaceClientCommandError::RuntimeUnavailable);
        }
        self.apply_surface_interaction_resolution(interaction_id, &winner_answer);
        Ok(())
    }

    pub(super) fn drain_private_surface_interactions(
        &mut self,
        fence: &surface::SurfaceOperationFence,
    ) -> Result<(), surface::SurfaceClientCommandError> {
        let mut pending = self
            .resident_surface
            .interactions
            .iter()
            .filter_map(|(interaction_id, interaction)| {
                // Detached mailbox settlement is retried by the actor
                // directly after the public interaction commit. Its private
                // batch must not be submitted to the surface ledger a second
                // time while the mailbox write is down.
                (&interaction.record.fence == fence && interaction.winning_receipt.is_none())
                    .then_some(interaction.private_response.as_ref())
                    .flatten()
                    .and_then(|private| {
                        private
                            .pending_batch
                            .as_ref()
                            .map(|batch| (batch.cursor_before.next_seq, interaction_id.clone()))
                    })
            })
            .collect::<Vec<_>>();
        pending.sort();
        for (_, interaction_id) in pending {
            self.retry_private_surface_interaction(&interaction_id)?;
        }
        if self
            .resident_surface
            .interactions
            .values()
            .any(|interaction| {
                &interaction.record.fence == fence
                    && interaction.winning_receipt.is_none()
                    && interaction.private_response.is_some()
            })
        {
            return Err(surface::SurfaceClientCommandError::RuntimeUnavailable);
        }
        Ok(())
    }

    pub(super) fn retry_surface_admission_repair(
        &mut self,
        operation_id: &surface::SurfaceOperationId,
    ) {
        let key = SurfaceCommitRetryKey::AdmissionRepair(operation_id.clone());
        let Some(SurfaceCommitEffect::AdmissionRepair(mut pending)) =
            self.resident_surface.commit.begin_attempt(&key)
        else {
            return;
        };
        let retry_later = |actor: &mut Self, pending| {
            actor.resident_surface.commit.resolve_attempt(
                SurfaceCommitEffect::AdmissionRepair(pending),
                SurfaceCommitResolution::RetryAt(
                    tokio::time::Instant::now() + SURFACE_CAPABILITY_LOSS_RETRY_INTERVAL,
                ),
            );
        };
        // A Backtrack's end first completes the batch a failed step left in
        // part on the ledger, then stops on the surface as it is then, with
        // the terminal that goes with that stop.
        let stop = match crate::rewind_view::retry_backtrack_end(
            &mut self.resident_surface.coordinator,
            &pending.fence,
            &pending.finalize_intent_id,
            &pending.terminal_commit_id,
            &pending.terminal,
        ) {
            Ok(crate::rewind_view::BacktrackRetry::NotABacktrack) => Some(pending.batch.clone()),
            Ok(crate::rewind_view::BacktrackRetry::End { stop, terminal }) => {
                pending.terminal = terminal;
                stop.map(|stop| *stop)
            }
            Ok(crate::rewind_view::BacktrackRetry::Missing) => {
                self.resident_surface.commit.resolve_attempt(
                    SurfaceCommitEffect::AdmissionRepair(pending),
                    SurfaceCommitResolution::Committed,
                );
                if self.resident_surface.commit.pending_terminals_empty() {
                    self.operation_recovery.terminal_blocked = None;
                }
                return;
            }
            Err(_) => {
                retry_later(self, pending);
                return;
            }
        };
        if let Some(stop) = stop
            && self
                .resident_surface
                .coordinator
                .commit_live_generation_stop_disposition_batch(
                    pending.fence.clone(),
                    operation_id.clone(),
                    pending.finalize_intent_id.clone(),
                    &stop,
                )
                .is_err()
        {
            retry_later(self, pending);
            return;
        }
        let terminal_batch = self.surface_operation_batch_with_commit_id(
            operation_id,
            vec![surface::OperationPatch::Terminal {
                record: surface::OperationTerminalRecord {
                    operation_id: operation_id.clone(),
                    finalize_intent_id: pending.finalize_intent_id.clone(),
                    terminal: pending.terminal.clone(),
                    usage: surface::UsageTotals::default(),
                    source_diagnostic_digest: None,
                    settlement_receipts: Vec::new(),
                    completion_proof: surface::SurfaceOperationCompletionProof::unverified(
                        "admission repair terminal has no verifier proof",
                    ),
                    committed_at: surface::UnixMillis::new(0),
                },
            }],
            Some(pending.terminal_commit_id.clone()),
        );
        let value = surface::OperationTerminalAtCursor {
            operation_id: operation_id.clone(),
            terminal: pending.terminal.clone(),
            completion_proof: surface::SurfaceOperationCompletionProof::unverified(
                "admission repair terminal has no verifier proof",
            ),
            cursor: terminal_batch.cursor_after.clone(),
            commit_class: terminal_batch.commit_class.clone(),
            batch_digest: terminal_batch.batch_digest.clone(),
        };
        if let Err(error) = self.resident_surface.coordinator.commit_finalizer_batch(
            operation_id.clone(),
            pending.finalize_intent_id.clone(),
            &terminal_batch,
        ) {
            eprintln!("deepanvil: typed surface admission repair terminal retry failed: {error:?}");
            let finalize_intent_id = pending.finalize_intent_id.clone();
            let terminal_commit_id = pending.terminal_commit_id.clone();
            let repair = surface::RetryFinalizationToken::new(
                pending.original_request_id.clone(),
                pending.fence.thread_id.clone(),
                operation_id.clone(),
                finalize_intent_id.clone(),
                terminal_commit_id.clone(),
                pending.fence.thread_owner_epoch,
                terminal_batch.batch_digest.clone(),
            );
            self.cache_surface_admission_terminal_failure(PendingSurfaceAdmissionTerminal {
                pending: PendingSurfaceTerminalCommit {
                    batch: terminal_batch,
                    value,
                    failure: surface::WaitOperationTerminalResult::TerminalCommitFailure {
                        operation_id: operation_id.clone(),
                        finalize_intent_id,
                        commit_id: terminal_commit_id,
                        repair,
                    },
                    legacy_completion: pending.legacy_completion.clone(),
                    legacy_terminal: pending.legacy_terminal.clone(),
                },
                goal_recovery_owned: pending.goal_recovery_owned,
                retry_at: tokio::time::Instant::now() + SURFACE_CAPABILITY_LOSS_RETRY_INTERVAL,
            });
            self.resident_surface.commit.resolve_attempt(
                SurfaceCommitEffect::AdmissionRepair(pending),
                SurfaceCommitResolution::Committed,
            );
            return;
        }
        let Some(SurfaceCommitEffect::AdmissionRepair(pending)) =
            self.resident_surface.commit.resolve_attempt(
                SurfaceCommitEffect::AdmissionRepair(pending),
                SurfaceCommitResolution::Committed,
            )
        else {
            unreachable!("committed admission repair effect must be returned")
        };
        self.cache_surface_terminal(value);
        if let (Some(completion), Some(terminal)) =
            (pending.legacy_completion, pending.legacy_terminal)
        {
            self.goal_controller.clear_active(terminal.operation_id);
            let completed = completion.complete(terminal);
            debug_assert!(completed, "legacy terminal must complete exactly once");
        }
        if self.resident_surface.commit.pending_terminals_empty() {
            self.operation_recovery.terminal_blocked = None;
        }
    }

    pub(super) fn retry_surface_admission_commit(
        &mut self,
        operation_id: &surface::SurfaceOperationId,
    ) {
        let key = SurfaceCommitRetryKey::AdmissionCommit(operation_id.clone());
        let Some(SurfaceCommitEffect::AdmissionCommit(pending)) =
            self.resident_surface.commit.begin_attempt(&key)
        else {
            return;
        };
        let commit = match pending.goal.as_ref() {
            Some(goal) => self.resident_surface.coordinator.commit_actor_goal_batch(
                goal.goal_fence.clone(),
                goal.receipt_digest.clone(),
                &pending.batch,
            ),
            None => self
                .resident_surface
                .coordinator
                .commit_actor_batch(&pending.batch),
        };
        if commit.is_err() {
            self.resident_surface.commit.resolve_attempt(
                SurfaceCommitEffect::AdmissionCommit(pending),
                SurfaceCommitResolution::RetryAt(
                    tokio::time::Instant::now() + SURFACE_CAPABILITY_LOSS_RETRY_INTERVAL,
                ),
            );
            return;
        }
        let Some(SurfaceCommitEffect::AdmissionCommit(pending)) =
            self.resident_surface.commit.resolve_attempt(
                SurfaceCommitEffect::AdmissionCommit(pending),
                SurfaceCommitResolution::Committed,
            )
        else {
            unreachable!("committed admission commit effect must be returned")
        };
        if let Some(goal) = pending.goal.as_ref() {
            Self::schedule_goal_surface_acknowledgement(
                goal.runtime.clone(),
                goal.mutation.clone(),
            );
        }
        if let Err(error) = self.repair_surface_admission_failure(&pending.fence, pending.message) {
            self.operation_recovery.terminal_blocked = Some(format!(
                "typed surface admission repair failed for {:?}: {error:?}",
                pending.fence.operation_id
            ));
        }
    }

    pub(super) fn retry_surface_admission_terminal(
        &mut self,
        operation_id: &surface::SurfaceOperationId,
    ) {
        let key = SurfaceCommitRetryKey::AdmissionTerminal(operation_id.clone());
        let Some(SurfaceCommitEffect::AdmissionTerminal(mut pending)) =
            self.resident_surface.commit.begin_attempt(&key)
        else {
            return;
        };
        if self
            .resident_surface
            .coordinator
            .commit_finalizer_batch(
                operation_id.clone(),
                match &pending.pending.failure {
                    surface::WaitOperationTerminalResult::TerminalCommitFailure {
                        finalize_intent_id,
                        ..
                    } => finalize_intent_id.clone(),
                    _ => return,
                },
                &pending.pending.batch,
            )
            .is_err()
        {
            self.follow_surface(&mut pending.pending);
            self.resident_surface.commit.resolve_attempt(
                SurfaceCommitEffect::AdmissionTerminal(pending),
                SurfaceCommitResolution::RetryAt(
                    tokio::time::Instant::now() + SURFACE_CAPABILITY_LOSS_RETRY_INTERVAL,
                ),
            );
            return;
        }
        let Some(SurfaceCommitEffect::AdmissionTerminal(pending)) =
            self.resident_surface.commit.resolve_attempt(
                SurfaceCommitEffect::AdmissionTerminal(pending),
                SurfaceCommitResolution::Committed,
            )
        else {
            unreachable!("committed admission terminal effect must be returned")
        };
        let PendingSurfaceAdmissionTerminal {
            pending: terminal_pending,
            ..
        } = pending;
        self.cache_surface_terminal(terminal_pending.value);
        if let (Some(completion), Some(terminal)) = (
            terminal_pending.legacy_completion,
            terminal_pending.legacy_terminal,
        ) {
            self.goal_controller.clear_active(terminal.operation_id);
            let completed = completion.complete(terminal);
            debug_assert!(completed, "legacy terminal must complete exactly once");
        }
        if self.resident_surface.commit.pending_terminals_empty() {
            self.operation_recovery.terminal_blocked = None;
        }
    }

    /// Builds an operation's terminal again on the surface as it is now, when
    /// another commit came after the one it follows: its batch, of which
    /// nothing reached the ledger, could never commit.
    fn follow_surface(&self, terminal: &mut PendingSurfaceTerminalCommit) {
        let coordinator = &self.resident_surface.coordinator;
        if coordinator.has_incomplete_batch()
            || terminal.batch.cursor_before == coordinator.state().snapshot().cursor
        {
            return;
        }
        let surface::WaitOperationTerminalResult::TerminalCommitFailure {
            operation_id,
            commit_id,
            repair,
            ..
        } = &mut terminal.failure
        else {
            return;
        };
        let patches = terminal
            .batch
            .events
            .as_slice()
            .iter()
            .filter_map(|event| match &event.event {
                surface::SurfaceEvent::Operation(patch) => Some(patch.clone()),
                _ => None,
            })
            .collect();
        let batch = self.surface_operation_batch_with_commit_id(
            operation_id,
            patches,
            Some(commit_id.clone()),
        );
        *repair = repair.for_batch(batch.batch_digest.clone());
        terminal.value.cursor = batch.cursor_after.clone();
        terminal.value.commit_class = batch.commit_class.clone();
        terminal.value.batch_digest = batch.batch_digest.clone();
        terminal.batch = batch;
    }

    pub(super) fn mirror_surface_task_ownership(pending: &PendingSurfaceTaskOwnership) {
        let Some(task) = pending.task_registry.get(pending.task_id.as_str()) else {
            eprintln!(
                "deepanvil: durable task ownership could not find legacy task {}",
                pending.task_id.as_str()
            );
            return;
        };
        let result = match (pending.backgrounded, task.is_backgrounded) {
            (true, false) => pending
                .task_registry
                .mark_backgrounded(pending.task_id.as_str()),
            (false, true) if task.status == TaskStatus::ApprovalRequired => pending
                .task_registry
                .reconcile_main_session_backgrounded(pending.task_id.as_str(), false),
            (false, true) => pending
                .task_registry
                .mark_foregrounded(pending.task_id.as_str()),
            _ => Ok(()),
        };
        if let Err(error) = result {
            eprintln!(
                "deepanvil: durable task ownership outpaced legacy registry persistence: {error}"
            );
        }
    }

    pub(super) fn retry_surface_task_ownership(
        &mut self,
        operation_id: &surface::SurfaceOperationId,
    ) {
        let Some(mut pending) = self.background_controller.take_task_ownership() else {
            return;
        };
        if &pending.operation_id != operation_id {
            self.background_controller.retain_task_ownership(pending);
            return;
        }
        if self
            .resident_surface
            .coordinator
            .commit_actor_batch(&pending.batch)
            .is_err()
        {
            pending.retry_at = tokio::time::Instant::now() + SURFACE_CAPABILITY_LOSS_RETRY_INTERVAL;
            self.background_controller.retain_task_ownership(pending);
            return;
        }
        Self::mirror_surface_task_ownership(&pending);
    }

    pub(super) fn retry_pending_surface_transition(
        &mut self,
        mut active: Option<&mut ActiveOperation>,
    ) {
        let manual_compaction = self
            .operation_recovery
            .pending_manual_compaction
            .iter()
            .map(|pending| {
                (
                    pending.retry_at,
                    PendingSurfaceTransitionRetry::ManualCompactionCompletion,
                )
            });
        let goal_completion = self
            .goal_controller
            .pending_recovery()
            .into_iter()
            .map(|pending| {
                (
                    pending.retry_at,
                    PendingSurfaceTransitionRetry::GoalCompletionRecovery,
                )
            });
        let provider_transfer = self
            .operation_recovery
            .pending_provider_transfer
            .iter()
            .map(|pending| {
                (
                    pending.retry_at,
                    PendingSurfaceTransitionRetry::ProviderTransfer(
                        pending.fence.operation_id.clone(),
                    ),
                )
            });
        let background_retries =
            self.background_controller
                .next_retry()
                .into_iter()
                .map(|(retry_at, key)| {
                    let retry = match key {
                        BackgroundRetryKey::WorkflowCompletion(operation_id) => {
                            PendingSurfaceTransitionRetry::WorkflowCompletion(operation_id)
                        }
                        BackgroundRetryKey::ProviderPreparation(operation_id) => {
                            PendingSurfaceTransitionRetry::ProviderPreparation(operation_id)
                        }
                        BackgroundRetryKey::ProviderCompletion(operation_id) => {
                            PendingSurfaceTransitionRetry::ProviderCompletion(operation_id)
                        }
                        BackgroundRetryKey::ApprovalResolution(operation_id) => {
                            PendingSurfaceTransitionRetry::BackgroundApprovalResolution(
                                operation_id,
                            )
                        }
                        BackgroundRetryKey::Control(operation_id) => {
                            PendingSurfaceTransitionRetry::BackgroundControl(operation_id)
                        }
                    };
                    (retry_at, retry)
                });
        let background_interaction_routes = self.resident_surface.interactions.iter().filter_map(
            |(interaction_id, interaction)| {
                interaction
                    .pending_background_route
                    .as_ref()
                    .map(|pending| {
                        (
                            pending.retry_at,
                            PendingSurfaceTransitionRetry::BackgroundInteractionRoute(
                                interaction_id.clone(),
                            ),
                        )
                    })
            },
        );
        let task_ownership =
            self.background_controller
                .task_ownership()
                .into_iter()
                .map(|pending| {
                    (
                        pending.retry_at,
                        PendingSurfaceTransitionRetry::TaskOwnership(pending.operation_id.clone()),
                    )
                });
        let commit_retries =
            self.resident_surface
                .commit
                .next_retry()
                .into_iter()
                .map(|(retry_at, key)| {
                    let retry = match key {
                        SurfaceCommitRetryKey::AdmissionCommit(operation_id) => {
                            PendingSurfaceTransitionRetry::AdmissionCommit(operation_id)
                        }
                        SurfaceCommitRetryKey::AdmissionRepair(operation_id) => {
                            PendingSurfaceTransitionRetry::AdmissionRepair(operation_id)
                        }
                        SurfaceCommitRetryKey::AdmissionTerminal(operation_id) => {
                            PendingSurfaceTransitionRetry::AdmissionTerminal(operation_id)
                        }
                        SurfaceCommitRetryKey::Terminalization(operation_id) => {
                            PendingSurfaceTransitionRetry::PreparedTerminalization(operation_id)
                        }
                    };
                    (retry_at, retry)
                });
        let private_responses = self.resident_surface.interactions.iter().filter_map(
            |(interaction_id, interaction)| {
                interaction
                    .private_response
                    .as_ref()
                    .and_then(|private| private.retry_at)
                    .map(|retry_at| {
                        (
                            retry_at,
                            PendingSurfaceTransitionRetry::PrivateResponse(interaction_id.clone()),
                        )
                    })
            },
        );
        let capability_retries = self
            .resident_surface
            .capability
            .pending_transition_retries()
            .map(|(call_id, retry_at)| {
                (
                    retry_at,
                    PendingSurfaceTransitionRetry::CapabilityTransition(call_id),
                )
            });
        let detaches = self
            .resident_surface
            .interactions
            .pending_detaches
            .iter()
            .map(|(attachment_id, pending)| {
                (
                    pending.retry_at,
                    PendingSurfaceTransitionRetry::Detach(attachment_id.clone()),
                )
            });
        let capability_losses = self
            .resident_surface
            .interactions
            .pending_capability_losses
            .iter()
            .map(|(attachment_id, pending)| {
                (
                    pending.retry_at,
                    PendingSurfaceTransitionRetry::CapabilityLoss(attachment_id.clone()),
                )
            });
        let Some((_, retry)) = manual_compaction
            .chain(goal_completion)
            .chain(provider_transfer)
            .chain(background_retries)
            .chain(background_interaction_routes)
            .chain(task_ownership)
            .chain(commit_retries)
            .chain(private_responses)
            .chain(capability_retries)
            .chain(detaches)
            .chain(capability_losses)
            .min()
        else {
            return;
        };
        if retry == PendingSurfaceTransitionRetry::ManualCompactionCompletion {
            let Some(mut pending) = self.operation_recovery.pending_manual_compaction.take() else {
                return;
            };
            let fence = pending
                .active
                .surface_operation
                .clone()
                .expect("pending manual compaction keeps its generation fence");
            if self
                .resident_surface
                .coordinator
                .commit_generation_batch(fence, &pending.batch)
                .is_err()
            {
                pending.retry_at =
                    tokio::time::Instant::now() + SURFACE_CAPABILITY_LOSS_RETRY_INTERVAL;
                self.operation_recovery.pending_manual_compaction = Some(pending);
                return;
            }
            if let Err(error) =
                self.finish_generation(pending.active, Ok(pending.result), pending.allow_resume)
            {
                self.operation_recovery.terminal_blocked = Some(error.to_string());
            }
            return;
        }
        if retry == PendingSurfaceTransitionRetry::GoalCompletionRecovery {
            let Some(pending) = self.goal_controller.take_pending_recovery() else {
                return;
            };
            self.dispatch_surface_goal_completion_recovery(pending.active, pending.message);
            return;
        }
        if let PendingSurfaceTransitionRetry::ProviderTransfer(operation_id) = retry {
            self.retry_typed_provider_transfer(&operation_id);
            return;
        }
        if let PendingSurfaceTransitionRetry::WorkflowCompletion(operation_id) = retry {
            self.retry_typed_workflow_completion(&operation_id);
            return;
        }
        if let PendingSurfaceTransitionRetry::ProviderPreparation(operation_id) = retry {
            self.retry_typed_provider_preparation(&operation_id);
            return;
        }
        if let PendingSurfaceTransitionRetry::ProviderCompletion(operation_id) = retry {
            self.retry_typed_provider_completion(&operation_id);
            return;
        }
        if let PendingSurfaceTransitionRetry::BackgroundApprovalResolution(operation_id) = retry {
            let key = BackgroundRetryKey::ApprovalResolution(operation_id);
            let Some(BackgroundRetryEffect::ApprovalResolution {
                operation_id,
                mut pending,
            }) = self.background_controller.begin_retry(&key)
            else {
                return;
