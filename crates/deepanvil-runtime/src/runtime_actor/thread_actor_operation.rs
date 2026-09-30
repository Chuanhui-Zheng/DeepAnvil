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
            };
            let resolution = if self
                .settle_background_approval_resolution(&mut pending)
                .is_err()
            {
                BackgroundRetryResolution::RetryAt(
                    tokio::time::Instant::now() + SURFACE_CAPABILITY_LOSS_RETRY_INTERVAL,
                )
            } else {
                BackgroundRetryResolution::Settled
            };
            self.background_controller.resolve_retry(
                BackgroundRetryEffect::ApprovalResolution {
                    operation_id,
                    pending,
                },
                resolution,
            );
            return;
        }
        if let PendingSurfaceTransitionRetry::BackgroundInteractionRoute(interaction_id) = retry {
            self.retry_background_interaction_route(&interaction_id);
            return;
        }
        if let PendingSurfaceTransitionRetry::TaskOwnership(operation_id) = retry {
            self.retry_surface_task_ownership(&operation_id);
            return;
        }
        if let PendingSurfaceTransitionRetry::BackgroundControl(operation_id) = retry {
            self.retry_surface_background_control(&operation_id);
            return;
        }
        if let PendingSurfaceTransitionRetry::AdmissionCommit(operation_id) = retry {
            self.retry_surface_admission_commit(&operation_id);
            return;
        }
        if let PendingSurfaceTransitionRetry::AdmissionRepair(operation_id) = retry {
            self.retry_surface_admission_repair(&operation_id);
            return;
        }
        if let PendingSurfaceTransitionRetry::AdmissionTerminal(operation_id) = retry {
            self.retry_surface_admission_terminal(&operation_id);
            return;
        }
        if let PendingSurfaceTransitionRetry::PreparedTerminalization(operation_id) = retry {
            let key = SurfaceCommitRetryKey::Terminalization(operation_id.clone());
            let Some(SurfaceCommitEffect::Terminalization(pending)) =
                self.resident_surface.commit.begin_attempt(&key)
            else {
                return;
            };
            debug_assert_eq!(pending.fence.operation_id, operation_id);
            if self
                .resident_surface
                .coordinator
                .commit_actor_generation_terminalization_batch(
                    pending.fence.clone(),
                    &pending.batch,
                )
                .is_err()
            {
                self.resident_surface.commit.resolve_attempt(
                    SurfaceCommitEffect::Terminalization(pending),
                    SurfaceCommitResolution::RetryAt(
                        tokio::time::Instant::now() + SURFACE_CAPABILITY_LOSS_RETRY_INTERVAL,
                    ),
                );
                return;
            }
            let Some(SurfaceCommitEffect::Terminalization(pending)) =
                self.resident_surface.commit.resolve_attempt(
                    SurfaceCommitEffect::Terminalization(pending),
                    SurfaceCommitResolution::Committed,
                )
            else {
                unreachable!("committed terminalization effect must be returned")
            };
            if let Some(active) = active.as_deref_mut()
                && active.surface_operation.as_ref() == Some(&pending.fence)
            {
                active.surface_terminalization = Some(pending.cause);
                Self::cancel_active_task_tree(active);
            }
            self.apply_surface_interaction_cancellations(&pending.interaction_ids);
            self.apply_surface_capability_cancellations(&pending.capability_call_ids);
            return;
        }
        if let PendingSurfaceTransitionRetry::PrivateResponse(interaction_id) = retry {
            if self
                .retry_private_surface_interaction(&interaction_id)
                .is_err()
            {
                return;
            }
            self.reconcile_surface_interaction_capabilities(active);
            return;
        }
        if let PendingSurfaceTransitionRetry::CapabilityTransition(call_id) = retry {
            self.retry_surface_capability_transition(&call_id, false);
            return;
        }
        if let PendingSurfaceTransitionRetry::Detach(attachment_id) = retry {
            let pending = self
                .resident_surface
                .interactions
                .pending_detaches
                .get(&attachment_id)
                .expect("selected detach remains pending")
                .clone();
            // Detached permission route transitions are Thread-scoped; all
            // other attachment transitions retain their generation permit.
            let thread_scoped = pending
                .transition
                .batch
                .events
                .as_slice()
                .iter()
                .all(|event| matches!(event.scope, surface::SurfaceScope::Thread));
            let committed = if thread_scoped {
                self.resident_surface
                    .coordinator
                    .commit_actor_batch(&pending.transition.batch)
            } else {
                self.resident_surface.coordinator.commit_generation_batch(
                    pending.transition.fence.clone(),
                    &pending.transition.batch,
                )
            };
            if committed.is_err() {
                if let Some(retained) = self
                    .resident_surface
                    .interactions
                    .pending_detaches
                    .get_mut(&attachment_id)
                {
                    retained.retry_at =
                        tokio::time::Instant::now() + SURFACE_CAPABILITY_LOSS_RETRY_INTERVAL;
                }
                return;
            }
            self.resident_surface
                .interactions
                .pending_detaches
                .remove(&attachment_id);
            self.resident_surface
                .interactions
                .pending_capability_losses
                .remove(&attachment_id);
            self.apply_surface_attachment_transition(active.as_deref_mut(), &pending.transition);
            let _ = self
                .resident_surface
                .hub
                .finalize_detach_local(&pending.client, pending.receipt);
            self.reconcile_surface_interaction_capabilities(active);
            return;
        }
        let PendingSurfaceTransitionRetry::CapabilityLoss(attachment_id) = retry else {
            unreachable!("private response and detach retries returned above")
        };
        let transition = self
            .resident_surface
            .interactions
            .pending_capability_losses
            .get(&attachment_id)
            .expect("selected capability loss remains pending")
            .transition
            .clone();
        // Retry with the same authority class selected when the transition
        // was prepared; a detached Thread batch cannot be replayed as a
        // retired generation batch.
        let thread_scoped = transition
            .batch
            .events
            .as_slice()
            .iter()
            .all(|event| matches!(event.scope, surface::SurfaceScope::Thread));
        let committed = if thread_scoped {
            self.resident_surface
                .coordinator
                .commit_actor_batch(&transition.batch)
        } else {
            self.resident_surface
                .coordinator
                .commit_generation_batch(transition.fence.clone(), &transition.batch)
        };
        if committed.is_err() {
            if let Some(pending) = self
                .resident_surface
                .interactions
                .pending_capability_losses
                .get_mut(&attachment_id)
            {
                pending.retry_at =
                    tokio::time::Instant::now() + SURFACE_CAPABILITY_LOSS_RETRY_INTERVAL;
            }
            return;
        }
        self.resident_surface
            .interactions
            .pending_capability_losses
            .remove(&attachment_id);
        self.apply_surface_attachment_transition(active.as_deref_mut(), &transition);
        self.reconcile_surface_interaction_capabilities(active);
    }

    pub(super) fn detach_surface_attachment(
        &mut self,
        mut active: Option<&mut ActiveOperation>,
        client: &surface::RuntimeSurfaceClientHandle,
        request: surface::DetachRequest,
    ) -> surface::DetachResult {
        let attachment_id = client.attachment_id().clone();
        if self.operation_recovery.pending_manual_compaction.is_some() {
            return surface::DetachResult::StaleAttachment {
                request_id: request.request_id,
                attachment_id,
            };
        }
        if !self
            .resident_surface
            .interactions
            .pending_capability_losses
            .is_empty()
            && !self
                .resident_surface
                .interactions
                .pending_capability_losses
                .contains_key(&attachment_id)
        {
            return surface::DetachResult::StaleAttachment {
                request_id: request.request_id,
                attachment_id,
            };
        }
        if !self
            .resident_surface
            .interactions
            .pending_detaches
            .is_empty()
            && !self
                .resident_surface
                .interactions
                .pending_detaches
                .get(&attachment_id)
                .is_some_and(|pending| pending.receipt.request_id == request.request_id)
        {
            return surface::DetachResult::StaleAttachment {
                request_id: request.request_id,
                attachment_id,
            };
        }
        let detached = self
            .resident_surface
            .hub
            .prepare_detach_local(client, request.clone());
        let mut receipt = match detached {
            surface::DetachResult::Detached { receipt } => receipt,
            other => return other,
        };
        let pending = match self
            .resident_surface
            .interactions
            .pending_detaches
            .get(&attachment_id)
            .cloned()
        {
            Some(pending) if pending.receipt.request_id == request.request_id => pending,
            Some(_) => {
                return surface::DetachResult::StaleAttachment {
                    request_id: request.request_id,
                    attachment_id,
                };
            }
            None => {
                let retained_capability_loss = self
                    .resident_surface
                    .interactions
                    .pending_capability_losses
                    .get(&attachment_id)
                    .map(|pending| pending.transition.clone());
                let transition = match retained_capability_loss.map_or_else(
                    || self.prepare_surface_attachment_transition(&attachment_id),
                    |transition| Ok(Some(transition)),
                ) {
                    Ok(Some(transition)) => transition,
                    Ok(None) => {
                        return self
                            .resident_surface
                            .hub
                            .finalize_detach_local(client, receipt);
                    }
                    Err(()) => {
                        return surface::DetachResult::StaleAttachment {
                            request_id: request.request_id,
                            attachment_id,
                        };
                    }
                };
                receipt.affected_route_epochs = transition.affected_route_epochs.clone();
                receipt.route_commit_id = Some(transition.commit_id.clone());
                receipt.route_cursor = Some(transition.batch.cursor_after.clone());
                PendingSurfaceDetach {
                    client: client.clone(),
                    transition,
                    receipt,
                    retry_at: tokio::time::Instant::now() + SURFACE_CAPABILITY_LOSS_RETRY_INTERVAL,
                }
            }
        };
        let thread_scoped = pending
            .transition
            .batch
            .events
            .as_slice()
            .iter()
            .all(|event| matches!(event.scope, surface::SurfaceScope::Thread));
        let committed = if thread_scoped {
            self.resident_surface
                .coordinator
                .commit_actor_batch(&pending.transition.batch)
        } else {
            self.resident_surface.coordinator.commit_generation_batch(
                pending.transition.fence.clone(),
                &pending.transition.batch,
            )
        };
        if committed.is_err() {
            let retry_at = tokio::time::Instant::now() + SURFACE_CAPABILITY_LOSS_RETRY_INTERVAL;
            self.resident_surface
                .interactions
                .pending_capability_losses
                .remove(&attachment_id);
            let mut pending = pending;
            pending.retry_at = retry_at;
            self.resident_surface
                .interactions
                .pending_detaches
                .insert(attachment_id.clone(), pending);
            return surface::DetachResult::StaleAttachment {
                request_id: request.request_id,
                attachment_id,
            };
        }
        self.resident_surface
            .interactions
            .pending_detaches
            .remove(&attachment_id);
        self.resident_surface
            .interactions
            .pending_capability_losses
            .remove(&attachment_id);
        self.apply_surface_attachment_transition(active.as_deref_mut(), &pending.transition);
        let result = self
            .resident_surface
            .hub
            .finalize_detach_local(client, pending.receipt);
        self.reconcile_surface_interaction_capabilities(active);
        result
    }

    pub(super) fn persist_surface_settings_metadata_if_recorded(
        &self,
        settings: &surface::SurfaceRuntimeSettings,
    ) -> io::Result<()> {
        if matches!(
            self.resident_surface
                .coordinator
                .state()
                .snapshot()
                .thread
                .persistence,
            surface::ThreadPersistence::RecordedCatalogued
        ) {
            persist_surface_settings_metadata(self.handle.thread_id(), settings)
        } else {
            Ok(())
        }
    }

    pub(super) fn reserve_surface_operation(
        &mut self,
        request_id: surface::SurfaceRequestId,
        intent: surface::OperationRequestIntent,
        origin_attachment: surface::SurfaceAttachmentId,
        origin_connection: Option<surface::SurfaceConnectionId>,
    ) -> Result<
        surface::MutationReply<surface::ReservedOperationOutput>,
        surface::SurfaceClientCommandError,
    > {
        if self.operation_recovery.pending_manual_compaction.is_some()
            || !self.resident_surface.commit.pending_terminals_empty()
            || self.resident_surface.commit.has_pending_admission()
            || self.operation_recovery.terminal_blocked.is_some()
        {
            return Err(surface::SurfaceClientCommandError::RuntimeUnavailable);
        }
        if !matches!(
            intent.correlation,
            surface::OperationIngressCorrelation::TuiUser
                | surface::OperationIngressCorrelation::Headless
                | surface::OperationIngressCorrelation::AcpPrompt { .. }
                | surface::OperationIngressCorrelation::JsonlThreadTurn { .. }
                | surface::OperationIngressCorrelation::JsonlStatelessSubmit { .. }
        ) || intent.kind != surface::OperationKind::UserTurn
        {
            return Err(surface::SurfaceClientCommandError::Unauthorized);
        }
        if let surface::OperationIngressCorrelation::JsonlThreadTurn { legacy_turn_id, .. } =
            &intent.correlation
        {
            if TurnId::parse(legacy_turn_id.0.as_str()).is_err() {
                return Err(surface::SurfaceClientCommandError::Unauthorized);
            }
        }
        let mut snapshot = self.resident_surface.coordinator.state().snapshot().clone();
        if !snapshot.session_health.accepting_admission {
            return Err(surface::SurfaceClientCommandError::RuntimeUnavailable);
        }
        if matches!(
            &snapshot.thread.persistence,
            surface::ThreadPersistence::EphemeralNonCataloguedOneShot { .. }
        ) && (snapshot.foreground_operation.is_some()
            || !snapshot.queued_operations.is_empty()
            || !snapshot.operation_history.is_empty())
        {
            return Err(surface::SurfaceClientCommandError::RuntimeUnavailable);
        }
        let (input_request, non_replayable_reason) =
            match (&intent.replayability, intent.input.as_ref()) {
                (surface::ReplayabilityRequest::CaptureReplayableCapsule, Some(input))
                    if resolve_surface_input(input).is_some() =>
                {
                    (input.clone(), None)
                }
                (surface::ReplayabilityRequest::NonReplayable { reason }, Some(input))
                    if matches!(
                        &snapshot.thread.persistence,
                        surface::ThreadPersistence::EphemeralNonCataloguedOneShot { .. }
                            | surface::ThreadPersistence::EphemeralAttached
                    ) && *reason == surface::NonReplayableReason::HistoryDisabled
                        && resolve_surface_input(input).is_some() =>
                {
                    (input.clone(), Some(*reason))
                }
                _ => return Err(surface::SurfaceClientCommandError::RuntimeUnavailable),
            };
        if matches!(
            intent.correlation,
            surface::OperationIngressCorrelation::AcpPrompt { .. }
        ) && input_request.blocks.as_slice().iter().any(|block| {
            matches!(
                block,
                surface::SurfaceInputRequestBlock::ResourceLink { .. }
            )
        }) {
            return Ok(surface::MutationReply::Uncommitted {
                mutation: surface::UncommittedMutation::Invalid {
                    request_id,
                    target: None,
                    error: surface::InvalidMutationError::new(surface::SurfaceMutationError {
                        code: surface::SurfaceMutationErrorCode::UnsupportedContent,
                        message: surface::DisplayText::new(
                            "ACP resource links require a runtime-owned read capability route",
                        ),
                        winning_request_id: None,
                        current_revision: None,
                    }),
                },
            });
        }
        let settings = &snapshot.settings;
        let (expected_settings_revision, expected_policy_epoch) = match &intent.settings_preparation
        {
            surface::OperationSettingsPreparation::UseCurrent {
                expected_settings_revision,
                expected_policy_epoch,
            }
            | surface::OperationSettingsPreparation::ApplyThreadOverridesBeforeRequested {
                expected_settings_revision,
                expected_policy_epoch,
                ..
            } => (*expected_settings_revision, *expected_policy_epoch),
        };
        let stale_settings_message = if expected_settings_revision != settings.thread_revision {
            Some("thread settings revision is stale")
        } else if expected_policy_epoch != settings.effective.policy_epoch {
            Some("thread settings policy epoch is stale")
        } else {
            None
        };
        if let Some(message) = stale_settings_message {
            return Ok(surface::MutationReply::Uncommitted {
                mutation: surface::UncommittedMutation::Stale {
                    request_id,
                    target: Some(surface::MutationTarget::RuntimeSettings {
                        host_incarnation: self
                            .resident_surface
                            .hub
                            .authority()
                            .host_incarnation()
                            .clone(),
                        thread_id: Some(snapshot.thread.thread_id.clone()),
                    }),
                    error: surface::StaleMutationError::new(surface::SurfaceMutationError {
                        code: surface::SurfaceMutationErrorCode::StaleRevision,
                        message: surface::DisplayText::new(message),
                        winning_request_id: None,
                        current_revision: Some(surface::SurfaceMutationRevision::Settings {
                            host_incarnation: self
                                .resident_surface
                                .hub
                                .authority()
                                .host_incarnation()
                                .clone(),
                            thread_id: Some(snapshot.thread.thread_id.clone()),
                            revision: settings.thread_revision,
                        }),
                    }),
                },
            });
        }
        let settings_receipt =
            match &intent.settings_preparation {
                surface::OperationSettingsPreparation::UseCurrent { .. } => {
                    surface::OperationSettingsPreparationReceipt::Current {
                        settings_revision: settings.thread_revision,
                        policy_epoch: settings.effective.policy_epoch,
                    }
                }
                surface::OperationSettingsPreparation::ApplyThreadOverridesBeforeRequested {
                    patches,
                    ..
                } => {
                    let previous_settings_revision = settings.thread_revision;
                    let mut next_settings = settings.clone();
                    let mut next_config = self.config.clone();
                    for patch in patches.as_slice() {
                        apply_runtime_settings_patch(
                            &mut next_config,
                            &mut next_settings.effective,
                            patch,
                        )?;
                    }
                    next_settings.thread_revision = surface::SettingsRevision::try_new(
                        previous_settings_revision
                            .get()
                            .checked_add(1)
                            .ok_or(surface::SurfaceClientCommandError::RuntimeUnavailable)?,
                    )
                    .map_err(|_| surface::SurfaceClientCommandError::RuntimeUnavailable)?;
                    if patches
                        .as_slice()
                        .iter()
                        .any(runtime_settings_patch_affects_policy)
                    {
                        next_settings.effective.policy_epoch =
                            surface::PolicyEpoch::try_new(
                                settings.effective.policy_epoch.get().checked_add(1).ok_or(
                                    surface::SurfaceClientCommandError::RuntimeUnavailable,
                                )?,
                            )
                            .map_err(|_| surface::SurfaceClientCommandError::RuntimeUnavailable)?;
                    }
                    next_settings.pending = None;
                    let host_commit_id =
                        surface::SurfaceCommitId::try_from_bytes(*uuid::Uuid::now_v7().as_bytes())
                            .expect("generated UUID is v7");
                    let mut settings_events = vec![(
                        surface::SurfaceScope::Thread,
                        surface::SurfaceEvent::Settings(surface::SettingsPatch::Committed {
                            previous_revision: previous_settings_revision,
                            snapshot: next_settings.clone(),
                        }),
                    )];
                    // An effort change moves the compaction line the meter counts down to.
                    settings_events.extend(surface_context_limit_event(
                        self.resident_surface.coordinator.state().snapshot(),
                        &next_config,
                    ));
                    let settings_batch = self.surface_event_batch_with_commit_id(
                        settings_events,
                        Some(host_commit_id.clone()),
                    );
                    self.commit_surface_actor_batch_with_retry(&settings_batch)
                        .map_err(|_| surface::SurfaceClientCommandError::RuntimeUnavailable)?;
                    self.config = next_config;
                    self.persist_surface_settings_metadata_if_recorded(&next_settings.effective)
                        .map_err(|_| surface::SurfaceClientCommandError::RuntimeUnavailable)?;
                    let receipt =
                        surface::OperationSettingsPreparationReceipt::ThreadOverridesCommitted {
                            previous_settings_revision,
                            settings_revision: next_settings.thread_revision,
                            policy_epoch: next_settings.effective.policy_epoch,
                            patches_digest: surface_sha256(
                                &serde_json::to_vec(patches.as_slice())
                                    .expect("runtime settings patches are serializable"),
                            ),
                            host_commit_id,
                            thread_settings_cursor: settings_batch.cursor_after.clone(),
                        };
                    snapshot = self.resident_surface.coordinator.state().snapshot().clone();
                    receipt
                }
            };
        self.persist_surface_settings_metadata_if_recorded(&snapshot.settings.effective)
            .map_err(|_| surface::SurfaceClientCommandError::RuntimeUnavailable)?;
        let settings = &snapshot.settings;
        let operation_id =
            surface::SurfaceOperationId::try_from_bytes(*uuid::Uuid::now_v7().as_bytes())
                .expect("generated UUID is v7");
        let reservation_sequence =
            surface::SequenceNumber::new(snapshot.queued_operations.len() as u64 + 1);
        let lease = surface::ReservationLease::new(
            surface::SurfaceAdmissionLeaseId::try_from_bytes(*uuid::Uuid::now_v7().as_bytes())
                .expect("generated UUID is v7"),
            operation_id.clone(),
            reservation_sequence,
            self.resident_surface
                .hub
                .authority()
                .host_incarnation()
                .clone(),
            surface::MonotonicInstant {
                clock_id: surface::HostMonotonicClockId::try_from_bytes(
                    *uuid::Uuid::now_v7().as_bytes(),
                )
                .expect("generated UUID is v7"),
                tick: surface::MonotonicTick::new(0),
            },
        );
        if matches!(
            intent.correlation,
            surface::OperationIngressCorrelation::AcpPrompt { .. }
        ) && origin_connection.is_none()
        {
            return Err(surface::SurfaceClientCommandError::Unauthorized);
        }
        let jsonl_connection_id = origin_connection.clone().or_else(|| {
            surface::SurfaceConnectionId::try_from_bytes(*origin_attachment.as_bytes()).ok()
        });
        let origin = match &intent.correlation {
            surface::OperationIngressCorrelation::TuiUser => surface::OperationOrigin::TuiUser,
            surface::OperationIngressCorrelation::Headless => surface::OperationOrigin::Headless,
            surface::OperationIngressCorrelation::AcpPrompt {
                session_id,
                inbound_seq,
                rpc_request_id,
            } => surface::OperationOrigin::AcpPrompt {
                connection_id: origin_connection.expect("ACP connection identity is bound"),
                session_id: session_id.clone(),
                inbound_seq: *inbound_seq,
                rpc_request_id: rpc_request_id.clone(),
            },
            surface::OperationIngressCorrelation::JsonlThreadTurn {
                rpc_id_digest,
                legacy_turn_id,
            } => surface::OperationOrigin::JsonlThreadTurn {
                connection_id: jsonl_connection_id
                    .clone()
                    .expect("JSONL connection identity is bound"),
                rpc_id_digest: rpc_id_digest.clone(),
                legacy_turn_id: legacy_turn_id.clone(),
            },
            surface::OperationIngressCorrelation::JsonlStatelessSubmit { rpc_id_digest } => {
                surface::OperationOrigin::JsonlStatelessSubmit {
                    connection_id: jsonl_connection_id.expect("JSONL connection identity is bound"),
                    rpc_id_digest: rpc_id_digest.clone(),
                }
            }
            _ => return Err(surface::SurfaceClientCommandError::Unauthorized),
        };
        let replayability = if let Some(reason) = non_replayable_reason {
            surface::Replayability::NonReplayable {
                reason,
                live_capsule: surface::LiveOperationCapsule::Available {
                    incarnation: snapshot.cursor.incarnation.clone(),
                },
            }
        } else {
            surface::Replayability::Replayable {
                capsule_digest: surface_sha256(
                    &serde_json::to_vec(&input_request).expect("surface input is serializable"),
                ),
                request: Some(input_request.clone()),
                request_digest: Some(surface_sha256(
                    &serde_json::to_vec(&input_request).expect("surface input is serializable"),
                )),
                cwd: settings.effective.cwd.clone(),
                workspace_roots: settings.effective.workspace_roots.clone(),
                settings_revision: settings.thread_revision,
                policy_epoch: settings.effective.policy_epoch,
                tool_schema_digest: surface_sha256(
                    &serde_json::to_vec(&snapshot.tools).expect("surface tools are serializable"),
                ),
            }
        };
        let (busy_disposition, interrupt_settlement, legacy_visibility) = match &origin {
            surface::OperationOrigin::JsonlThreadTurn { .. }
            | surface::OperationOrigin::JsonlStatelessSubmit { .. } => (
                surface::BusyDisposition::NotAdmittedImmediately,
                surface::InterruptSettlement::TerminalizeCancelledAtInterruptedStopUnlessResumeQueued,
                surface::LegacyVisibility::JsonlBindingsResolvedBeforeTurnStarted,
            ),
            _ => (
                surface::BusyDisposition::Queue,
                surface::InterruptSettlement::SuspendUntilExplicitControl,
                surface::LegacyVisibility::PublishAfterAdmitted,
            ),
        };
        let operation = surface::OperationRecord {
            operation_id: operation_id.clone(),
            request_id: request_id.clone(),
            intent: surface::OperationIntent {
                origin,
                kind: intent.kind,
                initial_replayability: replayability,
                busy_disposition,
                interrupt_settlement,
                legacy_visibility,
                settings_revision: settings.thread_revision,
                policy_epoch: settings.effective.policy_epoch,
                required_capabilities: Default::default(),
                capability_fingerprint: crate::runtime_host::surface_capability_fingerprint(
                    &settings.effective,
                    &snapshot.tools,
                ),
                settings_receipt,
            },
            phase: surface::OperationPhase::Requested,
            reservation: lease.clone(),
            ready_for_admission: false,
            initial_logical_turn_id: None,
            initial_input_item_id: None,
            generations: Vec::new(),
            agent_loop_turns: Vec::new(),
            pending_control: None,
            finalization: None,
            terminal: None,
        };
        let batch = self.surface_operation_batch(
            &operation_id,
            vec![surface::OperationPatch::Requested { operation }],
        );
        self.resident_surface
            .coordinator
            .commit_actor_batch(&batch)
            .map_err(|_| surface::SurfaceClientCommandError::RuntimeUnavailable)?;
        self.resident_surface
            .interactions
            .operation_origin_attachments
            .insert(operation_id.clone(), origin_attachment);
        if non_replayable_reason.is_some() {
            self.operation_recovery
                .live_input_capsules
                .insert(operation_id.clone(), input_request);
        }
        if matches!(
            snapshot.thread.persistence,
            surface::ThreadPersistence::EphemeralNonCataloguedOneShot { .. }
        ) {
            self.operation_recovery.ephemeral_reservation_expiry =
                Some(EphemeralReservationExpiry {
                    operation_id: operation_id.clone(),
                    expires_at: tokio::time::Instant::now() + self.ephemeral_reservation_timeout,
                });
        }
        Ok(Self::committed_surface_mutation(
            request_id,
            operation_id.clone(),
            &batch,
            surface::ReservedOperationOutput {
                operation_id,
                lease,
                requested_cursor: batch.cursor_after.clone(),
                waiter: surface::OperationWaiterHandle::new(),
            },
        ))
    }

    pub(super) fn manual_compact_surface(
        &mut self,
        client: &surface::RuntimeSurfaceClientHandle,
        request_id: surface::SurfaceRequestId,
