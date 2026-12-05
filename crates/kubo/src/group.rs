//! Grouped steps — composable sub-pipelines that collapse into a single effect.
//!
//! A [`Group`] is a sequence of gates, effects, and polls that share an internal
//! state scope and produce a single output value for the outer pipeline. During
//! apply, steps in the group run sequentially — gates feed the scoped state,
//! effects mutate external state and feed the scoped state, polls observe
//! convergence. A reducer closure collapses the scoped state into the group's
//! published output.
//!
//! If any sub-step returns Wait/Pending, the group propagates this as
//! `EffectOutcome::Retry` to the outer pipeline — the entire group will be
//! re-entered on the next reconcile pass.
//!
//! During cleanup, only effects within the group run (in reverse declaration
//! order). Gates and polls have no cleanup obligations.
//!
//! A group occupies a single pipeline position. The pending-cleanup ledger
//! records it under the group's Rust type name by default, so the
//! rename-orphan caveat documented on
//! [`Effect::effect_name`] applies to
//! groups as well — but groups have no `effect_name` override, since
//! `Effect` is implemented for `Group<V, K>` inside the framework. The
//! ledger key (`type_name::<Group<V, K>>()`) is therefore stable only while
//! the group's output value type and the CR type keep their names. A group
//! registered without [`reduce`](Group::reduce) fails
//! at runtime with
//! `ReconcilerError::Env(EnvironmentError::Other("group has no reducer"))`.
//!
//! # Motivation
//!
//! Some logical operations consist of several tightly-coupled sub-steps that
//! share intermediate state (e.g. "resolve a credential, apply a ConfigMap,
//! apply a Secret, then compute a hash from both resource versions"). These
//! sub-steps aren't meaningful as independent pipeline steps — their
//! intermediate outputs are implementation details, not things downstream
//! steps should depend on.
//!
//! Groups let you compose atomic steps into a single pipeline position without
//! leaking internal state into the outer pipeline's state bag.
//!
//! # Example
//!
//! ```rust,ignore (illustrative fragment: placeholder literals)
//! use std::sync::Arc;
//!
//! use kubo::group::Group;
//! use kubo::reconcile::Reconcile;
//!
//! let obj = Arc::new(target);
//!
//! Reconcile::new(&handle, obj)
//!     .gate(ResolvePostgresDatabase { .. })
//!     .group(
//!         Group::new()
//!             .gate(ResolveAdminPassword { .. })
//!             .effect(ApplyConfig { .. })
//!             .effect(ApplySecret { .. })
//!             .reduce(|state| {
//!                 let config = state.require::<ApplyConfig>()?;
//!                 let secret = state.require::<ApplySecret>()?;
//!                 Ok(compute_hash(config, secret))
//!             }),
//!     )
//!     .effect(ApplyWorkload { .. })
//!     .poll(WaitForReady { .. })
//!     .status(|state, _prev| { ... })
//!     .execute("example.com/cleanup")
//!     .await
//! ```

use std::marker::PhantomData;

use async_trait::async_trait;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::Condition;

use crate::{
    ReconcileContext, ReconcilerError,
    backoff::Backoff,
    cleanup::CleanupAction,
    effect::{Effect, EffectOutcome},
    environment::KubeHandle,
    gate::{Gate, Outcome},
    poll::{Poll, PollState},
    state::{Readonly, State, StateError, StateKey},
};

enum SubStepResult {
    Continue,
    Wait {
        condition: Condition,
        backoff: Box<dyn Backoff>,
    },
}

#[async_trait]
trait SubStep<K: Send + Sync>: Send + Sync {
    async fn run(
        &self,
        cx: &ReconcileContext<K>,
        handle: &KubeHandle,
        state: &mut State,
    ) -> Result<SubStepResult, ReconcilerError>;
    async fn cleanup(
        &self,
        cx: &ReconcileContext<K>,
        handle: &KubeHandle,
    ) -> Result<CleanupAction, ReconcilerError>;
}

struct SubGateStep<G> {
    gate: G,
}

#[async_trait]
impl<G, K> SubStep<K> for SubGateStep<G>
where
    K: Send + Sync,
    G: Gate<K> + StateKey + Send + Sync,
    G::Error: Into<ReconcilerError>,
    <G as StateKey>::Value: Send + Sync,
{
    async fn run(
        &self,
        cx: &ReconcileContext<K>,
        handle: &KubeHandle,
        state: &mut State,
    ) -> Result<SubStepResult, ReconcilerError> {
        match self.gate.evaluate(cx, handle, Readonly::new(state)).await {
            Ok(Outcome::Pass(v)) => {
                state.insert::<G>(v);
                Ok(SubStepResult::Continue)
            }
            Ok(Outcome::Wait { condition, backoff }) => {
                Ok(SubStepResult::Wait { condition, backoff })
            }
            Err(e) => Err(e.into()),
        }
    }

    async fn cleanup(
        &self,
        _cx: &ReconcileContext<K>,
        _handle: &KubeHandle,
    ) -> Result<CleanupAction, ReconcilerError> {
        Ok(CleanupAction::Skip)
    }
}

struct SubEffectStep<F> {
    effect: F,
}

#[async_trait]
impl<F, K> SubStep<K> for SubEffectStep<F>
where
    K: Send + Sync,
    F: Effect<K> + StateKey + Send + Sync,
    F::Error: Into<ReconcilerError>,
    <F as StateKey>::Value: Send + Sync,
{
    async fn run(
        &self,
        cx: &ReconcileContext<K>,
        handle: &KubeHandle,
        state: &mut State,
    ) -> Result<SubStepResult, ReconcilerError> {
        match self.effect.apply(cx, handle, state).await {
            Ok(EffectOutcome::Done(v)) => {
                state.insert::<F>(v);
                Ok(SubStepResult::Continue)
            }
            Ok(EffectOutcome::Retry { condition, backoff }) => {
                Ok(SubStepResult::Wait { condition, backoff })
            }
            Err(e) => Err(e.into()),
        }
    }

    async fn cleanup(
        &self,
        cx: &ReconcileContext<K>,
        handle: &KubeHandle,
    ) -> Result<CleanupAction, ReconcilerError> {
        self.effect.cleanup(cx, handle).await.map_err(Into::into)
    }
}

struct SubPollStep<P> {
    poll: P,
}

#[async_trait]
impl<P, K> SubStep<K> for SubPollStep<P>
where
    K: Send + Sync,
    P: Poll<K> + Send + Sync,
    P::Error: Into<ReconcilerError>,
{
    async fn run(
        &self,
        cx: &ReconcileContext<K>,
        handle: &KubeHandle,
        _state: &mut State,
    ) -> Result<SubStepResult, ReconcilerError> {
        match self.poll.check(cx, handle).await {
            Ok(PollState::Done) => Ok(SubStepResult::Continue),
            Ok(
                PollState::Pending { condition, backoff }
                | PollState::Failed { condition, backoff },
            ) => Ok(SubStepResult::Wait { condition, backoff }),
            Err(e) => Err(e.into()),
        }
    }

    async fn cleanup(
        &self,
        _cx: &ReconcileContext<K>,
        _handle: &KubeHandle,
    ) -> Result<CleanupAction, ReconcilerError> {
        Ok(CleanupAction::Skip)
    }
}

/// A function that collapses the group's internal state into a single output.
///
/// The reducer has read-only access to the scoped state bag after all
/// sub-steps have completed. It produces the value that gets published to
/// the outer pipeline under the group's `StateKey`.
pub trait Reducer<V>: Send + Sync {
    /// Collapses the group's scoped state bag into the group's output value.
    ///
    /// Called after all sub-steps complete. Return `Err` when a required key
    /// is absent from the state.
    fn reduce(&self, state: &State) -> Result<V, StateError>;
}

impl<F, V> Reducer<V> for F
where
    F: Fn(&State) -> Result<V, StateError> + Send + Sync,
{
    fn reduce(&self, state: &State) -> Result<V, StateError> {
        (self)(state)
    }
}

/// A composable sub-pipeline that collapses into a single effect step.
///
/// The group maintains its own state bag, separate from the outer pipeline.
/// Sub-steps can read each other's outputs within the group, but those
/// intermediate values never leak into the outer state. Only the reducer's
/// output is published externally.
///
/// Cleanup walks effects in reverse declaration order (gates and polls are
/// skipped — they have no cleanup obligations).
pub struct Group<V, K: Send + Sync = ()> {
    steps: Vec<Box<dyn SubStep<K>>>,
    reducer: Option<Box<dyn Reducer<V>>>,
    _phantom: PhantomData<K>,
}

impl<V: Send + Sync + 'static, K: Send + Sync + 'static> Group<V, K> {
    /// Create an empty group.
    pub fn new() -> Self {
        Self {
            steps: Vec::new(),
            reducer: None,
            _phantom: PhantomData,
        }
    }

    /// Add a gate to the group.
    ///
    /// The gate's output is inserted into the scoped state bag and is
    /// readable by subsequent sub-steps. If the gate returns Wait, the
    /// group propagates it as a Retry to the outer pipeline.
    pub fn gate<G>(mut self, gate: G) -> Self
    where
        G: Gate<K> + StateKey + Send + Sync + 'static,
        G::Error: Into<ReconcilerError>,
        <G as StateKey>::Value: Send + Sync,
    {
        self.steps.push(Box::new(SubGateStep { gate }));
        self
    }

    /// Add an effect to the group.
    ///
    /// The effect's output is inserted into the scoped state bag. Its
    /// cleanup method is called (in reverse order) when the outer
    /// pipeline runs cleanup.
    pub fn effect<F>(mut self, effect: F) -> Self
    where
        F: Effect<K> + StateKey + Send + Sync + 'static,
        F::Error: Into<ReconcilerError>,
        <F as StateKey>::Value: Send + Sync,
    {
        self.steps.push(Box::new(SubEffectStep { effect }));
        self
    }

    /// Add a poll to the group.
    ///
    /// If the poll returns Pending or Failed, the group propagates it
    /// as a Retry to the outer pipeline.
    pub fn poll<P>(mut self, poll: P) -> Self
    where
        P: Poll<K> + Send + Sync + 'static,
        P::Error: Into<ReconcilerError>,
    {
        self.steps.push(Box::new(SubPollStep { poll }));
        self
    }

    /// Set the reducer that collapses the group's scoped state into a single
    /// output value.
    ///
    /// The reducer runs after all sub-steps complete successfully. Its
    /// output is what gets published to the outer pipeline under the group's
    /// `StateKey`.
    pub fn reduce<R>(mut self, reducer: R) -> Self
    where
        R: Reducer<V> + 'static,
    {
        self.reducer = Some(Box::new(reducer));
        self
    }
}

#[async_trait]
impl<V, K> Effect<K> for Group<V, K>
where
    V: Send + Sync + 'static,
    K: Send + Sync + 'static,
{
    type Error = ReconcilerError;

    async fn apply(
        &self,
        cx: &ReconcileContext<K>,
        handle: &KubeHandle,
        _outer_state: &State,
    ) -> Result<EffectOutcome<V>, ReconcilerError> {
        let mut scoped_state = State::new();

        for step in &self.steps {
            match step.run(cx, handle, &mut scoped_state).await? {
                SubStepResult::Continue => continue,
                SubStepResult::Wait { condition, backoff } => {
                    return Ok(EffectOutcome::Retry { condition, backoff });
                }
            }
        }

        let reducer = self.reducer.as_ref().ok_or_else(|| {
            ReconcilerError::Env(crate::environment::EnvironmentError::Other(
                "group has no reducer".into(),
            ))
        })?;

        let output = reducer
            .reduce(&scoped_state)
            .map_err(|e| ReconcilerError::MissingInput(format!("group reducer failed: {e}")))?;

        Ok(EffectOutcome::Done(output))
    }

    async fn cleanup(
        &self,
        cx: &ReconcileContext<K>,
        handle: &KubeHandle,
    ) -> Result<CleanupAction, ReconcilerError> {
        for step in self.steps.iter().rev() {
            match step.cleanup(cx, handle).await? {
                CleanupAction::Skip | CleanupAction::Done => continue,
                CleanupAction::Retry(backoff) => return Ok(CleanupAction::Retry(backoff)),
            }
        }
        Ok(CleanupAction::Done)
    }
}

impl<V: Send + Sync + 'static, K: Send + Sync + 'static> StateKey for Group<V, K> {
    type Value = V;
}
