//! Request-local, breadth-first choreography. No worker survives the caller.
use crate::{
    component::{Cause, Job},
    Activity, Error, Limit, Policy, Scope,
};
use std::{
    any::{Any, TypeId},
    collections::{HashMap, VecDeque},
    future::Future,
    sync::Arc,
};

type Event = Arc<dyn Any + Send + Sync>;
type Listener = Arc<dyn Fn(Event) -> Job<Flow> + Send + Sync>;

/// A subscriber completes this branch or publishes its next typed event.
#[must_use]
pub struct Flow(Option<Event>);
impl Flow {
    /// Stop this branch without producing another event.
    pub fn done() -> Self {
        Self(None)
    }
    /// Pass a typed event back to the dispatcher for another delivery.
    pub fn emit<E: Send + Sync + 'static>(event: E) -> Self {
        Self(Some(Arc::new(event)))
    }
}

/// Asynchronous handler for one concrete event type.
pub trait Subscriber<E>: Send + Sync + 'static {
    /// Handle an owned event and choose whether this branch produces more work.
    fn handle(&self, event: E) -> impl Future<Output = Result<Flow, Error>> + Send + 'static;
}
impl<E, F, H, X> Subscriber<E> for H
where
    H: Fn(E) -> F + Send + Sync + 'static,
    F: Future<Output = Result<Flow, X>> + Send + 'static,
    X: Into<Cause>,
{
    fn handle(&self, event: E) -> impl Future<Output = Result<Flow, Error>> + Send + 'static {
        let task = self(event);
        async move { task.await.map_err(|e| Error::Handler(e.into())) }
    }
}
/// Process-local event routing. Use the durable journal for external effects.
#[derive(Clone, Default)]
pub struct App {
    routes: HashMap<TypeId, Vec<Listener>>,
    policy: Policy,
}
impl App {
    /// Create a local event router with an empty subscription table.
    pub fn new() -> Self {
        Self::default()
    }
    /// Set the admission, deadline and delivery limits for this router.
    pub fn policy(mut self, policy: Policy) -> Self {
        self.policy = policy;
        self
    }
    /// Append a subscriber for the exact type E. Each subscriber receives its own clone.
    pub fn on<E: Clone + Send + Sync + 'static>(
        &mut self,
        subscriber: impl Subscriber<E>,
    ) -> &mut Self {
        self.routes
            .entry(TypeId::of::<E>())
            .or_default()
            .push(Arc::new(move |event| match event.downcast_ref::<E>() {
                Some(value) => Box::pin(subscriber.handle(value.clone())),
                None => Box::pin(async { Err(Error::InvalidInput) }),
            }));
        self
    }
    /// Dispatch an event and its follow-ups under one finite delivery budget.
    pub async fn emit(&self, event: impl Send + Sync + 'static) -> Result<(), Error> {
        self.dispatch(None, Arc::new(event)).await
    }
    /// Dispatch within the caller's scope so cancellation and deadlines apply to follow-ups.
    pub async fn within(
        &self,
        scope: &Scope,
        event: impl Send + Sync + 'static,
    ) -> Result<(), Error> {
        self.dispatch(Some(scope), Arc::new(event)).await
    }
    async fn dispatch(&self, scope: Option<&Scope>, first: Event) -> Result<(), Error> {
        self.policy
            .drive(scope, Activity::Coordinate, |ctx| async move {
                let mut queue = VecDeque::from([first]);
                let mut left = ctx.policy.events.get();
                while let Some(event) = queue.pop_front() {
                    let listeners = self
                        .routes
                        .get(&event.as_ref().type_id())
                        .ok_or(Error::NoSubscriber)?;
                    for listen in listeners {
                        ctx.scope.remaining()?;
                        left = left.checked_sub(1).ok_or(Error::Limit(Limit::Events))?;
                        if let Some(next) = listen(event.clone()).await?.0 {
                            queue.push_back(next)
                        }
                        tokio::task::yield_now().await;
                    }
                }
                Ok(())
            })
            .await
    }
}
