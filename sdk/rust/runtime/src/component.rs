//! Typed, reusable application components. One admission for the entire composition.
use crate::{Activity, Runtime, RuntimeError, Scope};
use std::{
    future::Future,
    num::{NonZeroU32, NonZeroUsize},
    pin::Pin,
    sync::Arc,
    time::Duration,
};

pub(crate) type Cause = Box<dyn std::error::Error + Send + Sync>;
pub(crate) type Job<T> = Pin<Box<dyn Future<Output = Result<T, Error>> + Send>>;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
/// Which finite resource prevented further execution.
pub enum Limit {
    /// The model has no remaining turns.
    ModelTurns,
    /// The run has used its permitted tool calls.
    ToolCalls,
    /// The event delivery budget was exhausted.
    Events,
    /// A request or response exceeded the size bound.
    Payload,
}

#[derive(Debug)]
#[non_exhaustive]
/// Failure to run a component. Handler failures preserve the application's error as a source.
pub enum Error {
    /// Admission, timeout, cancellation or a protocol transition failed.
    Runtime(RuntimeError),
    /// A user-supplied handler failed. Downcast the source to recover the domain error.
    Handler(Cause),
    /// A configured resource limit stopped the operation.
    Limit(Limit),
    /// The acceptance predicate rejected the output.
    Rejected,
    /// No handler was registered for this event type.
    NoSubscriber,
    /// A decision was requested without any team members.
    EmptyTeam,
    /// A tool registration or its schema is invalid.
    InvalidTool,
    /// The proposed tool is outside the registered set.
    UnknownTool,
    /// The agent proposed a duplicate call.
    DuplicateCall,
    /// An input could not be represented in the required shape.
    InvalidInput,
    /// The provider output failed decoding or completion checks.
    InvalidOutput,
    /// The provider could not serve the request.
    Unavailable,
    /// The provider refused the request. This does not authorize fallback.
    Refused,
}
impl From<RuntimeError> for Error {
    fn from(e: RuntimeError) -> Self {
        Self::Runtime(e)
    }
}
impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Runtime(e) => e.fmt(f),
            Self::Handler(_) => f.write_str("application handler failed"),
            Self::Limit(kind) => write!(f, "limit reached: {kind:?}"),
            Self::Rejected => f.write_str("domain validation rejected the result"),
            Self::NoSubscriber => f.write_str("no subscriber for event"),
            Self::EmptyTeam => f.write_str("a team needs at least one member"),
            Self::InvalidTool => f.write_str("invalid or duplicate tool name"),
            Self::UnknownTool => f.write_str("unregistered tool requested"),
            Self::DuplicateCall => f.write_str("repeated tool call"),
            Self::InvalidInput => f.write_str("invalid input or schema"),
            Self::InvalidOutput => f.write_str("unexpected model response"),
            Self::Unavailable => f.write_str("model unavailable"),
            Self::Refused => f.write_str("model refused the request"),
        }
    }
}
impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Handler(e) => Some(e.as_ref()),
            Self::Runtime(e) => Some(e),
            _ => None,
        }
    }
}

/// Clones share capacity. Each top-level invocation gets a fresh deadline and counters.
#[derive(Clone)]
pub struct Policy {
    inherit: bool,
    runtime: Runtime,
    pub(crate) timeout: Duration,
    pub(crate) turns: NonZeroU32,
    pub(crate) tools: u32,
    pub(crate) output: NonZeroU32,
    pub(crate) events: NonZeroU32,
}
impl Default for Policy {
    fn default() -> Self {
        Self {
            inherit: true,
            ..Self::new(NonZeroUsize::new(8).unwrap(), Duration::from_secs(15))
        }
    }
}
impl Policy {
    /// Limit concurrent work and give each new run a time budget.
    pub fn new(active: NonZeroUsize, timeout: Duration) -> Self {
        Self {
            runtime: Runtime::new(active),
            inherit: false,
            timeout,
            turns: NonZeroU32::new(4).unwrap(),
            tools: 3,
            output: NonZeroU32::new(512).unwrap(),
            events: NonZeroU32::new(64).unwrap(),
        }
    }
    /// Set the maximum number of model turns in a run.
    pub fn model_turns(mut self, max: NonZeroU32) -> Self {
        self.inherit = false;
        self.turns = max;
        self
    }
    /// Set the tool-call budget. Zero disables calls.
    pub fn tool_calls(mut self, max: u32) -> Self {
        self.inherit = false;
        self.tools = max;
        self
    }
    /// Maximum completion tokens requested per model turn.
    pub fn output_tokens(mut self, max: NonZeroU32) -> Self {
        self.inherit = false;
        self.output = max;
        self
    }
    /// Count deliveries, including all subscribers to the same event.
    pub fn deliveries(mut self, max: NonZeroU32) -> Self {
        self.inherit = false;
        self.events = max;
        self
    }
    /// Start a fresh deadline and cancellation scope sharing this policy's admission pool.
    pub fn scope(&self) -> Scope {
        self.runtime.scope(self.timeout)
    }
    pub(crate) async fn drive<T, F: Future<Output = Result<T, Error>>>(
        &self,
        parent: Option<&Scope>,
        activity: Activity,
        work: impl FnOnce(Context) -> F,
    ) -> Result<T, Error> {
        let mut scope = self.scope();
        let mut held = vec![scope.runtime.seats.clone()];
        let mut _parent_permit = None;
        if let Some(parent) = parent {
            parent.remaining()?;
            if !Arc::ptr_eq(&scope.runtime.seats, &parent.runtime.seats) {
                _parent_permit = Some(
                    parent
                        .runtime
                        .seats
                        .clone()
                        .try_acquire_owned()
                        .map_err(|_| RuntimeError::Busy)?,
                );
                held.push(parent.runtime.seats.clone());
            }
            scope.deadline = scope.deadline.min(parent.deadline);
            scope.cancel = parent.cancel.child_token();
        }
        let context = Context {
            held,
            scope: scope.clone(),
            policy: self.clone(),
            #[cfg(feature = "provider")]
            counts: Arc::default(),
        };
        scope
            .attempt(activity, async move { work(context).await })
            .await
    }
}
#[derive(Clone)]
pub(crate) struct Context {
    held: Vec<Arc<tokio::sync::Semaphore>>,
    pub scope: Scope,
    pub policy: Policy,
    #[cfg(feature = "provider")]
    pub counts: Arc<[std::sync::atomic::AtomicU32; 2]>,
}
impl Context {
    // Implicit defaults inherit the parent. Explicit pools are acquired only once
    // per branch and never waited on while holding another resource.
    pub fn restricted(
        &self,
        p: &Policy,
    ) -> Result<(Self, Option<tokio::sync::OwnedSemaphorePermit>), Error> {
        self.scope.remaining()?;
        let mut c = self.clone();
        if p.inherit {
            return Ok((c, None));
        }
        let pool = &p.runtime.seats;
        let permit = if self.held.iter().any(|other| Arc::ptr_eq(other, pool)) {
            None
        } else {
            c.held.push(pool.clone());
            Some(
                pool.clone()
                    .try_acquire_owned()
                    .map_err(|_| RuntimeError::Busy)?,
            )
        };
        c.scope.deadline = c.scope.deadline.min(p.scope().deadline);
        #[cfg(feature = "provider")]
        {
            use std::sync::atomic::Ordering;
            let turn_end = c.counts[0]
                .load(Ordering::Relaxed)
                .saturating_add(p.turns.get());
            let tool_end = c.counts[1].load(Ordering::Relaxed).saturating_add(p.tools);
            c.policy.turns = c.policy.turns.min(NonZeroU32::new(turn_end).unwrap());
            c.policy.tools = c.policy.tools.min(tool_end);
            c.policy.output = c.policy.output.min(p.output);
        }
        Ok((c, permit))
    }
    pub async fn wait<T>(&self, job: impl Future<Output = Result<T, Error>>) -> Result<T, Error> {
        self.scope.remaining()?;
        tokio::select! {biased;
            _=self.scope.cancel.cancelled()=>Err(RuntimeError::Cancelled.into()),
            _=tokio::time::sleep_until(self.scope.deadline)=>Err(RuntimeError::Deadline.into()),
            r=job=>{self.scope.remaining()?;r}
        }
    }
}
type Handler<I, O> = dyn Fn(Context, I) -> Job<O> + Send + Sync;
/// One signature for local computations, validated hybrid tasks and panels.
pub struct Component<I, O> {
    pub(crate) policy: Policy,
    handler: Arc<Handler<I, O>>,
}
impl<I, O> Clone for Component<I, O> {
    fn clone(&self) -> Self {
        Self {
            policy: self.policy.clone(),
            handler: self.handler.clone(),
        }
    }
}
impl<I: Send + 'static, O: Send + 'static> Component<I, O> {
    pub(crate) fn build(
        policy: Policy,
        handler: impl Fn(Context, I) -> Job<O> + Send + Sync + 'static,
    ) -> Self {
        Self {
            policy,
            handler: Arc::new(handler),
        }
    }
    /// Short, side-effect-free transformations. Use new for async I/O.
    pub fn pure(rule: impl Fn(I) -> O + Send + Sync + 'static) -> Self {
        Self::new(move |input| std::future::ready(Ok::<_, std::convert::Infallible>(rule(input))))
    }
    /// Lift a fallible async handler into a component. The original error is retained by
    /// Error::Handler.
    pub fn new<E: Into<Cause>, F: Future<Output = Result<O, E>> + Send + 'static>(
        handler: impl Fn(I) -> F + Send + Sync + 'static,
    ) -> Self {
        Self::build(Policy::default(), move |_, i| {
            let task = handler(i);
            Box::pin(async move { task.await.map_err(|e| Error::Handler(e.into())) })
        })
    }
    /// Replace the component's execution policy.
    pub fn policy(mut self, policy: Policy) -> Self {
        self.policy = policy;
        self
    }
    /// Run once with a fresh scope. Admission can fail immediately with RuntimeError::Busy.
    pub async fn run(&self, input: I) -> Result<O, Error> {
        self.start(None, input).await
    }
    /// Respect the parent deadline and cancellation while applying local limits.
    pub async fn within(&self, scope: &Scope, input: I) -> Result<O, Error> {
        self.start(Some(scope), input).await
    }
    async fn start(&self, parent: Option<&Scope>, input: I) -> Result<O, Error> {
        self.policy
            .drive(parent, Activity::Task, |ctx| (self.handler)(ctx, input))
            .await
    }
    pub(crate) async fn invoke(&self, ctx: &Context, input: I) -> Result<O, Error> {
        let (c, _permit) = ctx.restricted(&self.policy)?;
        c.wait(async { (self.handler)(c.clone(), input).await })
            .await
    }
    /// Only compatible domain types can be chained.
    ///
    /// ```compile_fail
    /// use hybrid_runtime::Component;
    /// let first = Component::pure(|s: String| s.len());
    /// let second = Component::pure(|flag: bool| !flag);
    /// let _ = first.then(second);
    /// ```
    pub fn then<T: Send + 'static>(self, next: Component<O, T>) -> Component<I, T> {
        Component::build(self.policy.clone(), move |ctx, input| {
            let (first, next) = (self.clone(), next.clone());
            Box::pin(async move {
                let value = first.invoke(&ctx, input).await?;
                next.invoke(&ctx, value).await
            })
        })
    }
    /// Check the original input and the computed result. A false verdict yields Error::Rejected.
    pub fn validate(self, accept: impl Fn(&I, &O) -> bool + Send + Sync + 'static) -> Self
    where
        I: Clone,
    {
        let accept = Arc::new(accept);
        Self::build(self.policy.clone(), move |ctx, input| {
            let (component, accept) = (self.clone(), accept.clone());
            Box::pin(async move {
                let output = component.invoke(&ctx, input.clone()).await?;
                accept(&input, &output)
                    .then_some(output)
                    .ok_or(Error::Rejected)
            })
        })
    }
}

/// Ordered independent evaluations, followed by one mandatory asynchronous judge.
pub struct Team<I, O> {
    members: Vec<Component<I, O>>,
    parallelism: NonZeroUsize,
    policy: Policy,
}
impl<I, O> Default for Team<I, O> {
    fn default() -> Self {
        Self {
            members: Vec::new(),
            parallelism: NonZeroUsize::MIN,
            policy: Policy::default(),
        }
    }
}
impl<I: Clone + Send + 'static, O: Send + 'static> Team<I, O> {
    /// Create an empty team. Members run sequentially until parallelism is configured.
    pub fn new() -> Self {
        Self::default()
    }
    /// Independent, cancel-safe members only. Results retain registration order.
    /// The first failure drops all sibling futures before leaving the parent scope.
    pub fn parallel(mut self, limit: NonZeroUsize) -> Self {
        self.parallelism = limit;
        self
    }
    /// Append a member that receives a clone of the input.
    pub fn member(mut self, member: Component<I, O>) -> Self {
        self.members.push(member);
        self
    }
    /// Set the policy shared by the team and its judge.
    pub fn policy(mut self, policy: Policy) -> Self {
        self.policy = policy;
        self
    }
    /// Build a component whose judge receives the input and successful outputs in registration
    /// order.
    pub fn judge<E: Into<Cause>, F: Future<Output = Result<O, E>> + Send + 'static>(
        self,
        judge: impl Fn(I, Vec<O>) -> F + Send + Sync + 'static,
    ) -> Component<I, O> {
        let members = Arc::new(self.members);
        let limit = self.parallelism.get();
        let judge = Arc::new(judge);
        Component::build(self.policy, move |ctx, input: I| {
            let (members, judge) = (members.clone(), judge.clone());
            Box::pin(async move {
                if members.is_empty() {
                    return Err(Error::EmptyTeam);
                }
                let votes = if limit == 1 {
                    let mut votes = Vec::with_capacity(members.len());
                    for member in members.iter() {
                        votes.push(member.invoke(&ctx, input.clone()).await?);
                        tokio::task::yield_now().await;
                    }
                    votes
                } else {
                    collect_votes(&members, &ctx, input.clone(), limit).await?
                };
                ctx.scope.remaining()?;
                judge(input, votes)
                    .await
                    .map_err(|e| Error::Handler(e.into()))
            })
        })
    }
}

// Poll children in the caller's task. No detached tasks or nested admission.
// Refill a free slot immediately, even if an earlier member is still pending.
async fn collect_votes<I: Clone + Send + 'static, O: Send + 'static>(
    members: &[Component<I, O>],
    ctx: &Context,
    input: I,
    limit: usize,
) -> Result<Vec<O>, Error> {
    use futures_util::{stream::FuturesUnordered, StreamExt};
    let mut pending = members.iter().enumerate();
    let mut running = FuturesUnordered::new();
    let mut ordered: Vec<Option<O>> = (0..members.len()).map(|_| None).collect();
    loop {
        while running.len() < limit {
            let Some((index, member)) = pending.next() else {
                break;
            };
            let item = input.clone();
            running.push(async move { (index, member.invoke(ctx, item).await) });
        }
        let Some((index, result)) = running.next().await else {
            break;
        };
        ordered[index] = Some(result?);
        tokio::task::yield_now().await;
    }
    Ok(ordered.into_iter().flatten().collect())
}
