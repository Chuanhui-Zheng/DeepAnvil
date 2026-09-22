//! `BudgetController`: one controller owns all operation limits.
//!
//! Admission, accounting, soft-landing reminders, and child leases live here;
//! the agent loop and adapters never reconstruct limits from constants. Usage
//! counters saturate, reminders never mutate usage or success state, and a
//! `Stopped` terminal is only resumable after a checkpoint is recorded.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use deepanvil_core::budget::{BudgetSpec, BudgetStop, BudgetUsage, OperationTerminal, StopReason};

#[cfg(not(test))]
pub(crate) use std::time::Instant as BudgetClock;

#[cfg(test)]
pub(crate) use self::test_clock::BudgetClock;

#[cfg(test)]
mod test_clock {
    use std::cell::RefCell;
    use std::sync::atomic::{AtomicU64, Ordering};

    use super::*;

    #[derive(Clone, Debug)]
    pub(crate) struct BudgetClock {
        origin: Instant,
        elapsed_ms: Arc<AtomicU64>,
    }

    thread_local! {
        static CURRENT: RefCell<Option<BudgetClock>> = const { RefCell::new(None) };
    }

    impl BudgetClock {
        pub(crate) fn new() -> Self {
            Self {
                origin: Instant::now(),
                elapsed_ms: Arc::new(AtomicU64::new(0)),
            }
        }

        pub(crate) fn now() -> Instant {
            CURRENT.with_borrow(|clock| {
                clock.as_ref().map_or_else(Instant::now, |clock| {
                    clock.origin + Duration::from_millis(clock.elapsed_ms.load(Ordering::SeqCst))
                })
            })
        }

        pub(crate) fn current() -> Option<Self> {
            CURRENT.with_borrow(Clone::clone)
        }

        pub(crate) fn advance(&self, milliseconds: u64) {
            self.elapsed_ms.fetch_add(milliseconds, Ordering::SeqCst);
        }

        pub(crate) fn run<T>(clock: Option<Self>, action: impl FnOnce() -> T) -> T {
            struct RestoreClock(Option<BudgetClock>);
            impl Drop for RestoreClock {
                fn drop(&mut self) {
                    CURRENT.replace(self.0.take());
                }
            }
            let _restore = RestoreClock(CURRENT.replace(clock));
            action()
        }
    }
}

/// How the controller ended; `terminal()` projects this into the typed
/// [`OperationTerminal`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum TerminalState {
    Running,
    Stopped(StopReason),
}

/// Capacity reserved by outstanding child leases. A lease deducts its
/// effective ceiling here when granted and returns it when settled (consumed
/// usage reports upward separately via `merge_child_usage`), so concurrent
/// children can never double-spend the parent's remaining budget.
#[derive(Debug, Default)]
pub struct LeaseReservationPool {
    reserved: BudgetUsage,
}

/// The pool shared by a controller and every lease it granted.
type SharedReservations = Arc<Mutex<LeaseReservationPool>>;

pub struct BudgetController {
    spec: BudgetSpec,
    usage: BudgetUsage,
    started_at: Instant,
    state: TerminalState,
    checkpoint_id: Option<String>,
    inner_turn_reminder_index: u32,
    cost_reminder_index: u32,
    pending_soft_landing: Option<String>,
    reservations: SharedReservations,
    external_reserved: BudgetUsage,
}

impl BudgetController {
    /// Constructs a controller for the given spec. Invalid dimensions (zero or
    /// otherwise non-positive) are treated as unlimited instead of panicking:
    /// config decoding validates and rejects bad values with a clear error
    /// before the runtime worker runs, and this constructor is a last-resort
    /// safety net that must never crash the worker.
    pub fn new(spec: BudgetSpec) -> Self {
        let spec = BudgetSpec {
            max_turns: spec.max_turns.filter(|value| *value > 0),
            max_tool_calls: spec.max_tool_calls.filter(|value| *value > 0),
            max_cost_usd_micros: spec.max_cost_usd_micros.filter(|value| *value > 0),
            max_wall_time_ms: spec.max_wall_time_ms.filter(|value| *value > 0),
        };
        Self {
            spec,
            usage: BudgetUsage::default(),
            started_at: Instant::now(),
            state: TerminalState::Running,
            checkpoint_id: None,
            inner_turn_reminder_index: 0,
            cost_reminder_index: 0,
            pending_soft_landing: None,
            reservations: Arc::new(Mutex::new(LeaseReservationPool::default())),
            external_reserved: BudgetUsage::default(),
        }
    }

    pub fn spec(&self) -> &BudgetSpec {
        &self.spec
    }

    pub fn usage(&self) -> BudgetUsage {
        self.usage
    }

    /// Test helper for installing a deterministic usage baseline.
    #[cfg(test)]
    pub(crate) fn restore_usage(&mut self, usage: BudgetUsage) {
        self.usage = usage;
    }

    /// Rebuilds a controller from the journal's cumulative usage fact. The
    /// monotonic origin is reconstructed from total wall elapsed, which also
    /// includes suspension and process downtime measured by the journal's
    /// absolute operation start timestamp.
    pub(crate) fn from_durable_usage(
        spec: BudgetSpec,
        mut usage: BudgetUsage,
        total_wall_time_ms: u64,
    ) -> Self {
        usage.wall_time_ms = usage.wall_time_ms.max(total_wall_time_ms);
        let now = Instant::now();
        let started_at = now
            .checked_sub(Duration::from_millis(usage.wall_time_ms))
            .unwrap_or(now);
        let mut controller = Self {
            spec,
            usage,
            started_at,
            state: TerminalState::Running,
            checkpoint_id: None,
            inner_turn_reminder_index: 0,
            cost_reminder_index: 0,
            pending_soft_landing: None,
            reservations: Arc::new(Mutex::new(LeaseReservationPool::default())),
            external_reserved: BudgetUsage::default(),
        };
        controller.observe_inner_turn_soft_landing();
        controller.observe_cost_soft_landing();
        if let Some(max_cost_usd_micros) = controller.spec.max_cost_usd_micros
            && controller.usage.cost_usd_micros > max_cost_usd_micros
        {
            controller.state = TerminalState::Stopped(StopReason::CostBudget {
                max_cost_usd_micros,
            });
        } else if let Some(max_wall_time_ms) = controller.spec.max_wall_time_ms
            && controller.usage.wall_time_ms > max_wall_time_ms
        {
            controller.state =
                TerminalState::Stopped(StopReason::WallTimeBudget { max_wall_time_ms });
        }
        controller
    }

    pub fn is_unlimited(&self) -> bool {
        self.spec.is_unlimited()
    }

    /// Admit one model turn. On success the turn counter is incremented; on
    /// the first exhausted dimension a typed [`BudgetStop`] is returned and
    /// the controller latches the stop.
    pub fn admit_turn(&mut self) -> Result<(), BudgetStop> {
        self.sync_wall_time_inner();
        if let Some(stop) = self.stop_if_exhausted() {
            return Err(stop);
        }
        self.usage.add_turn();
        self.observe_inner_turn_soft_landing();
        Ok(())
    }

    /// Admit one tool call within the current turn. The turn dimension is not
    /// a tool constraint: a turn already admitted by [`admit_turn`] may keep
    /// using tools when `max_turns` is fully consumed (the stop lands at the
    /// next turn admit instead).
    pub fn admit_tool_call(&mut self) -> Result<(), BudgetStop> {
        self.sync_wall_time_inner();
        if let Some(stop) = self.stop_if_exhausted_without_turn_dimension() {
            return Err(stop);
        }
        self.usage.add_tool_call();
        Ok(())
    }

    /// Record provider cost (USD micros) spent so far.
    pub fn record_cost_usd_micros(&mut self, cost_usd_micros: u64) -> Result<(), BudgetStop> {
        self.sync_wall_time_inner();
        // This is a receipt for work already performed, never an admission.
        // A concurrent stop must not erase consumption reported afterwards.
        self.usage.add_cost_usd_micros(cost_usd_micros);
        self.observe_cost_soft_landing();
        self.stop_if_exhausted_without_turn_dimension()
            .map_or(Ok(()), Err)
    }

    /// Merge a child lease's consumed usage into this operation.
    pub fn merge_child_usage(&mut self, child_usage: BudgetUsage) -> Result<(), BudgetStop> {
        self.sync_wall_time_inner();
        // Child turns, tools, and cost are additive work. Wall time is not: all
        // concurrent children share this controller's monotonic deadline, so
        // their individual elapsed values must not be summed into the parent.
        self.usage.merge(BudgetUsage {
            wall_time_ms: 0,
            ..child_usage
        });
        self.observe_cost_soft_landing();
        self.stop_if_exhausted().map_or(Ok(()), Err)
    }

    /// Record a committed conversation boundary. `resumable` becomes true only
    /// after this exists; the terminal is published only with it.
    pub fn record_checkpoint(&mut self, checkpoint_id: impl Into<String>) {
        self.checkpoint_id = Some(checkpoint_id.into());
    }

    /// Soft-landing reminder produced by the latest accounting update,
    /// consumed by the next model-turn opening. Never mutates usage or
    /// success state beyond the delivery index.
    pub fn take_pending_soft_landing(&mut self) -> Option<String> {
        self.pending_soft_landing.take()
    }

    /// Reserve a child budget from this operation's remaining capacity. The
    /// child's effective spec is the intersection of its own limits with what
    /// the parent has left *after* deducting every outstanding reservation,
    /// so concurrent children can never double-spend the parent's operation.
    /// A dimension with nothing left (consumed or reserved) grants no
    /// capacity: the lease is refused instead of padding the remainder, so a
    /// child can never be handed budget the parent does not have.
    /// The reservation is held for the lease's lifetime and returned when the
    /// lease settles (RAII via [`BudgetLease::finish`] and `Drop`); consumed
    /// usage reports back through [`BudgetController::merge_child_usage`].
    pub(crate) fn set_external_reservations(&mut self, usage: BudgetUsage) {
        self.external_reserved = usage;
    }

    /// Keep a tenth of each finite dimension for the parent's final integration.
    /// Siblings in one model response receive equal shares of the remainder.
    pub(crate) fn background_child_lease(
        &mut self,
        requested: BudgetSpec,
        siblings: usize,
    ) -> Result<BudgetLease, BudgetStop> {
        let pool = self.reservations.lock().expect("lease pool").reserved;
        let available = self.remaining_spec_after(pool);
        let split = |available: Option<u64>, total: Option<u64>, requested: Option<u64>| {
            available
                .map(|value| {
                    let finish = total.unwrap_or(0).div_ceil(10);
                    let share = value.saturating_sub(finish) / siblings.max(1) as u64;
                    requested.map_or(share, |requested| requested.min(share))
                })
                .or(requested)
        };
        let spec = BudgetSpec {
            max_turns: split(
                available.max_turns.map(u64::from),
                self.spec.max_turns.map(u64::from),
                requested.max_turns.map(u64::from),
            )
            .map(|n| n as u32),
            max_tool_calls: split(
                available.max_tool_calls.map(u64::from),
                self.spec.max_tool_calls.map(u64::from),
                requested.max_tool_calls.map(u64::from),
            )
            .map(|n| n as u32),
            max_cost_usd_micros: split(
                available.max_cost_usd_micros,
                self.spec.max_cost_usd_micros,
                requested.max_cost_usd_micros,
            ),
            max_wall_time_ms: available.max_wall_time_ms,
        };
        if let Some(reason) = exhausted_dimension_of(&spec, &self.spec) {
            return Err(BudgetStop {
                reason,
                usage: self.usage(),
            });
        }
        self.child_lease(spec)
    }

    pub fn child_lease(&mut self, child_spec: BudgetSpec) -> Result<BudgetLease, BudgetStop> {
        let mut leases = self.child_leases(child_spec, 1)?;
        Ok(leases.pop().expect("one requested child lease"))
    }

    /// Atomically reserves fair leases for a concurrent child batch from the
    /// parent's current remaining capacity. Additive dimensions are split
    /// across the whole batch before any reservation is published; wall time
    /// is a shared deadline and each child receives the same remaining bound.
    pub fn child_leases(
        &mut self,
        child_spec: BudgetSpec,
        child_count: usize,
    ) -> Result<Vec<BudgetLease>, BudgetStop> {
        if child_count == 0 {
            return Ok(Vec::new());
        }
        child_spec
            .validate()
            .expect("child budget spec must validate");
        self.sync_wall_time_inner();
        if let Some(stop) = self.stop_if_exhausted() {
            return Err(stop);
        }
        let mut pool = self.reservations.lock().expect("lease reservation pool");
        let reserved = pool.reserved;
        let remaining = self.remaining_spec_after(reserved);
        if let Some(reason) = exhausted_dimension_of(&remaining, &self.spec) {
            return Err(BudgetStop {
                reason,
                usage: self.usage,
            });
        }
        let count_u32 = u32::try_from(child_count).unwrap_or(u32::MAX);
        let count_u64 = u64::try_from(child_count).unwrap_or(u64::MAX);
        for (available, reason) in [
            (
                remaining.max_turns.map(u64::from),
                self.spec
                    .max_turns
                    .map(|max_turns| StopReason::TurnBudget { max_turns }),
            ),
            (
                remaining.max_tool_calls.map(u64::from),
                self.spec
                    .max_tool_calls
                    .map(|max_tool_calls| StopReason::ToolCallBudget { max_tool_calls }),
            ),
            (
                remaining.max_cost_usd_micros,
                self.spec
                    .max_cost_usd_micros
                    .map(|max_cost_usd_micros| StopReason::CostBudget {
                        max_cost_usd_micros,
                    }),
            ),
        ] {
            if available.is_some_and(|available| available < count_u64) {
                return Err(BudgetStop {
                    reason: reason.expect("finite remaining dimension has a configured reason"),
                    usage: self.usage,
                });
            }
        }

        let split_u32 = |available: Option<u32>, requested: Option<u32>, index: usize| {
            available
                .map(|available| {
                    let base = available / count_u32;
                    let remainder = available % count_u32;
                    let share = base + u32::from((index as u32) < remainder);
                    requested.map_or(share, |requested| share.min(requested))
                })
                .or(requested)
        };
        let split_u64 = |available: Option<u64>, requested: Option<u64>, index: usize| {
            available
                .map(|available| {
                    let base = available / count_u64;
                    let remainder = available % count_u64;
                    let share = base + u64::from((index as u64) < remainder);
                    requested.map_or(share, |requested| share.min(requested))
                })
                .or(requested)
        };
        let shared_wall =
            intersect_limit_u64(remaining.max_wall_time_ms, child_spec.max_wall_time_ms);
        let effective: Vec<BudgetSpec> = (0..child_count)
            .map(|index| BudgetSpec {
                max_turns: split_u32(remaining.max_turns, child_spec.max_turns, index),
                max_tool_calls: split_u32(
                    remaining.max_tool_calls,
                    child_spec.max_tool_calls,
                    index,
                ),
                max_cost_usd_micros: split_u64(
                    remaining.max_cost_usd_micros,
                    child_spec.max_cost_usd_micros,
                    index,
                ),
                max_wall_time_ms: shared_wall,
            })
            .collect();
        for spec in &effective {
            pool.reserved.merge(reserved_additive_usage(*spec));
        }
        drop(pool);
        Ok(effective
            .into_iter()
            .map(|spec| BudgetLease::new(spec, Arc::clone(&self.reservations)))
            .collect())
    }

    /// What calls admitted together may still use: the tool calls admission
    /// still accepts, and the cost left after usage and every outstanding
    /// reservation, so a batch never counts on headroom already promised.
    pub(crate) fn batch_headroom(&self) -> BatchHeadroom {
        let reserved = self
            .reservations
            .lock()
            .expect("lease reservation pool")
            .reserved;
        BatchHeadroom {
            tool_calls: self.spec.max_tool_calls.map(|limit| {
                limit
                    .saturating_sub(self.usage.tool_calls)
                    .saturating_sub(self.external_reserved.tool_calls)
            }),
            cost_usd_micros: self.remaining_spec_after(reserved).max_cost_usd_micros,
        }
    }

    /// Holds `cost_usd_micros` of the cost left for calls about to run
    /// together, until the returned reservation is dropped; `None` when that
    /// much is not left. Without a cost limit nothing needs holding. The
    /// fees themselves are charged as receipts once the calls finish.
    pub(crate) fn reserve_cost(&mut self, cost_usd_micros: u64) -> Option<CostReservation> {
        let mut pool = self.reservations.lock().expect("lease reservation pool");
        let held = match self.remaining_spec_after(pool.reserved).max_cost_usd_micros {
            None => 0,
            Some(left) if cost_usd_micros <= left => cost_usd_micros,
            Some(_) => return None,
        };
        pool.reserved.add_cost_usd_micros(held);
        drop(pool);
        Some(CostReservation {
            cost_usd_micros: held,
            reservations: Arc::clone(&self.reservations),
        })
    }

    /// The typed operation terminal. `Completed` is returned while running;
    /// after a stop it is `Stopped` with the recorded checkpoint (empty and
    /// non-resumable when no checkpoint exists yet).
    pub fn terminal(&self) -> OperationTerminal {
        match self.state {
            TerminalState::Running => OperationTerminal::Completed { usage: self.usage },
            TerminalState::Stopped(reason) => OperationTerminal::Stopped {
                reason,
                usage: self.usage,
                checkpoint_id: self.checkpoint_id.clone().unwrap_or_default(),
                resumable: self.checkpoint_id.is_some(),
            },
        }
    }

    /// What this operation still has left, per dimension, after both consumed
    /// usage and capacity reserved by outstanding child leases. A dimension
    /// with nothing left yields `Some(0)` — never a padded minimum — so a
    /// lease can never be granted capacity the parent does not have.
    fn remaining_spec_after(&self, mut reserved: BudgetUsage) -> BudgetSpec {
        reserved.merge(self.external_reserved);
        let subtract_turns = |limit: Option<u32>| {
            limit.map(|limit| {
                limit
                    .saturating_sub(self.usage.turns)
                    .saturating_sub(reserved.turns)
            })
        };
        let subtract_tools = |limit: Option<u32>| {
            limit.map(|limit| {
                limit
                    .saturating_sub(self.usage.tool_calls)
                    .saturating_sub(reserved.tool_calls)
            })
        };
        BudgetSpec {
            max_turns: subtract_turns(self.spec.max_turns),
            max_tool_calls: subtract_tools(self.spec.max_tool_calls),
            max_cost_usd_micros: self.spec.max_cost_usd_micros.map(|limit| {
                limit
                    .saturating_sub(self.usage.cost_usd_micros)
                    .saturating_sub(reserved.cost_usd_micros)
            }),
            max_wall_time_ms: self.spec.max_wall_time_ms.map(|limit| {
                limit
                    .saturating_sub(self.usage.wall_time_ms)
                    .saturating_sub(reserved.wall_time_ms)
            }),
        }
    }

    /// Publishes elapsed wall time into usage and stops when the wall-time
    /// dimension is exhausted (or a stop was already latched). The turn
    /// dimension is never a constraint here: a turn already admitted may
    /// keep running its tools while the wall clock ticks. Call after every
    /// provider exchange so a wall-time stop lands promptly.
    pub(crate) fn sync_wall_time(&mut self) -> Result<(), BudgetStop> {
        self.sync_wall_time_inner();
        self.stop_if_wall_time_exhausted().map_or(Ok(()), Err)
    }

    fn stop_if_wall_time_exhausted(&mut self) -> Option<BudgetStop> {
        let reason = match self.state {
            TerminalState::Stopped(reason) => reason,
            TerminalState::Running => {
                let Some(max_wall_time_ms) = self.spec.max_wall_time_ms else {
                    return None;
                };
                if self.usage.wall_time_ms <= max_wall_time_ms {
                    return None;
                }
                StopReason::WallTimeBudget { max_wall_time_ms }
            }
        };
        self.state = TerminalState::Stopped(reason);
        Some(BudgetStop {
            reason,
            usage: self.usage,
        })
    }

    fn sync_wall_time_inner(&mut self) {
        let elapsed_ms = self.started_at.elapsed().as_millis() as u64;
        if elapsed_ms > self.usage.wall_time_ms {
            self.usage.wall_time_ms = elapsed_ms;
        }
    }

    fn stop_if_exhausted(&mut self) -> Option<BudgetStop> {
        let reason = match self.state {
            TerminalState::Stopped(reason) => reason,
            TerminalState::Running => self.exhausted_dimension(false)?,
        };
        self.state = TerminalState::Stopped(reason);
        Some(BudgetStop {
            reason,
            usage: self.usage,
        })
    }

    /// Stop check for in-turn accounting (tool admission, cost recording):
    /// the turn dimension is never a constraint here because the current turn
    /// was already admitted; a latched stop still short-circuits.
    fn stop_if_exhausted_without_turn_dimension(&mut self) -> Option<BudgetStop> {
        let reason = match self.state {
            TerminalState::Stopped(reason) => reason,
            TerminalState::Running => self.exhausted_dimension(true)?,
        };
        self.state = TerminalState::Stopped(reason);
        Some(BudgetStop {
            reason,
            usage: self.usage,
        })
    }

    fn exhausted_dimension(&self, skip_turn: bool) -> Option<StopReason> {
        let mut usage = self.usage;
        usage.merge(self.external_reserved);
        if !skip_turn
            && let Some(max_turns) = self.spec.max_turns
            && usage.turns >= max_turns
        {
            return Some(StopReason::TurnBudget { max_turns });
        }
        if let Some(max_tool_calls) = self.spec.max_tool_calls
            && usage.tool_calls >= max_tool_calls
        {
            return Some(StopReason::ToolCallBudget { max_tool_calls });
        }
        if let Some(max_cost_usd_micros) = self.spec.max_cost_usd_micros
            && usage.cost_usd_micros > max_cost_usd_micros
        {
            return Some(StopReason::CostBudget {
                max_cost_usd_micros,
            });
        }
        if let Some(max_wall_time_ms) = self.spec.max_wall_time_ms
            && self.usage.wall_time_ms > max_wall_time_ms
        {
            return Some(StopReason::WallTimeBudget { max_wall_time_ms });
        }
        None
    }

    fn observe_inner_turn_soft_landing(&mut self) {
        let Some(max_turns) = self.spec.max_turns else {
            return;
        };
        let Some(reminder) = crate::budget_soft_landing::pending_inner_turn_reminder(
            max_turns,
            self.usage.turns,
            self.inner_turn_reminder_index,
        ) else {
            return;
        };
        self.inner_turn_reminder_index = reminder.reminder_index;
        self.pending_soft_landing = Some(crate::budget_soft_landing::format_soft_landing_message(
            &reminder,
        ));
    }

    fn observe_cost_soft_landing(&mut self) {
        let Some(max_cost_usd_micros) = self.spec.max_cost_usd_micros else {
            return;
        };
        let Some(reminder) = crate::budget_soft_landing::pending_cost_budget_reminder(
            max_cost_usd_micros,
            self.usage.cost_usd_micros,
            self.cost_reminder_index,
        ) else {
            return;
        };
        self.cost_reminder_index = reminder.reminder_index;
        self.pending_soft_landing = Some(crate::budget_soft_landing::format_soft_landing_message(
            &reminder,
        ));
    }
}

/// What calls admitted together may still use; `None` is a dimension
/// without a limit.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
