//! Async roles identified by an application enum. The host owns the run and its policy.
use super::{Activity, RuntimeError, Scope};
pub use crate::protocol::coordination::{Bounds, Control, Fact, Halt, Report, Verdict};
use crate::protocol::coordination::{Order, Schedule};
use crate::protocol::{Event, Intent, Proposal, Run, RunError};
use std::{collections::HashSet, future::Future, hash::Hash, pin::Pin};

type Job<T> = Pin<Box<dyn Future<Output = T> + Send>>;
type Callback<I, O> = Box<dyn FnMut(I) -> Job<O> + Send>;

/// Owned projection. A role can hold its own visible facts across await points.
pub struct View<A, O> {
    /// Observations visible to this role, each paired with its action.
    pub seen: Vec<(A, O)>,
    /// Trigger for a reaction, if the stage was driven by an event.
    pub event: Option<Fact<A, O>>,
}

/// A named participant. Actions and finish permission are opt-in.
pub struct Role<N, A, O, T> {
    name: N,
    choose: Callback<View<A, O>, Option<Proposal<A, T>>>,
    reads: Vec<A>,
    visible: Option<Vec<A>>,
    finish: bool,
    model: bool,
}
impl<N, A, O, T> Role<N, A, O, T> {
    /// Create a role with no read or finish permission. Return None to abstain on a turn.
    pub fn new<F>(name: N, mut choose: impl FnMut(View<A, O>) -> F + Send + 'static) -> Self
    where
        F: Future<Output = Option<Proposal<A, T>>> + Send + 'static,
    {
        Self {
            name,
            choose: Box::new(move |v| Box::pin(choose(v))),
            reads: vec![],
            visible: None,
            finish: false,
            model: false,
        }
    }
    /// Replace the set of actions this role may propose reading.
    pub fn reads(mut self, actions: impl IntoIterator<Item = A>) -> Self {
        self.reads = actions.into_iter().collect();
        self
    }
    /// Restrict the observations shown to the role independently of its read permissions.
    pub fn visible(mut self, actions: impl IntoIterator<Item = A>) -> Self {
        self.visible = Some(actions.into_iter().collect());
        self
    }
    /// Permit a final proposal. The run still checks the acceptance predicate.
    pub fn can_finish(mut self) -> Self {
        self.finish = true;
        self
    }
    /// Reserve one model attempt before each turn. The provider owns any external tariff.
    pub fn model(mut self) -> Self {
        self.model = true;
        self
    }
}

/// A group of roles with a shared scheduling strategy.
pub struct Stage<N, A, O, T> {
    order: Order,
    roles: Vec<Role<N, A, O, T>>,
}
impl<N, A, O, T> Stage<N, A, O, T> {
    /// Visit roles in the supplied order, once each.
    pub fn pipeline(steps: impl IntoIterator<Item = Role<N, A, O, T>>) -> Self {
        let roles: Vec<_> = steps.into_iter().collect();
        Self {
            order: Order::Sequence(roles.len() as u32),
            roles,
        }
    }
    /// Rotate through members in bounded rounds.
    pub fn team(members: impl IntoIterator<Item = Role<N, A, O, T>>) -> Self {
        let roles: Vec<_> = members.into_iter().collect();
        Self {
            order: Order::Rounds(roles.len() as u32),
            roles,
        }
    }
    /// Let one controller choose the next action on each turn.
    pub fn orchestrate(controller: Role<N, A, O, T>) -> Self {
        Self::team([controller])
    }
    /// Charge a model attempt on each turn of a single controller.
    pub fn agent(controller: Role<N, A, O, T>) -> Self {
        Self::orchestrate(controller.model())
    }
    /// Register separate listeners for opening and for checked observations.
    pub fn reactions(
        opened: impl IntoIterator<Item = Role<N, A, O, T>>,
        checked: impl IntoIterator<Item = Role<N, A, O, T>>,
    ) -> Self {
        let mut roles: Vec<_> = opened.into_iter().collect();
        let opened = roles.len() as u32;
        roles.extend(checked);
        Self {
            order: Order::Events {
                opened,
                checked: roles.len() as u32 - opened,
            },
            roles,
        }
    }
}

impl<N, A, O> Stage<N, A, O, O>
where
    A: Clone + Eq + Send + 'static,
    O: Send + 'static,
{
    /// Request one authorized read on opening. A separate role may propose
    /// only the checked value for that key. The run still validates the answer.
    pub fn lookup(reader: N, publisher: N, key: A) -> Self {
        let request = key.clone();
        let read = Role::new(reader, move |_| {
            std::future::ready(Some(Proposal::Read(request.clone())))
        })
        .reads([key.clone()]);
        let publish = Role::new(publisher, move |view| {
            std::future::ready(match view.event {
                Some(Fact::Checked(action, value)) if action == key => {
                    Some(Proposal::Finish(value))
                }
                _ => None,
            })
        })
        .can_finish();
        Self::reactions([read], [publish])
    }
}

type Judge<A, O> = Callback<(A, Vec<(A, O)>), Verdict>;
/// A bounded composition. Role, judge, control and reader can all await I/O.
pub struct Plan<N, A, O, T> {
    stages: Vec<Stage<N, A, O, T>>,
    bounds: Bounds,
    judge: Option<Judge<A, O>>,
    control: Option<Callback<(), Option<Control>>>,
}

impl<N, A, O, T> Plan<N, A, O, T> {
    /// Begin a plan with one stage and the default coordination bounds.
    pub fn new(first: Stage<N, A, O, T>) -> Self {
        Self {
            stages: vec![first],
            bounds: Bounds::default(),
            judge: None,
            control: None,
        }
    }
    /// Append a stage to the same run, retaining the shared limits.
    pub fn then(mut self, next: Stage<N, A, O, T>) -> Self {
        self.stages.push(next);
        self
    }
    /// Replace the scheduler bounds for this plan.
    pub fn bounds(mut self, bounds: Bounds) -> Self {
        self.bounds = bounds;
        self
    }
    /// Evaluate proposed reads against the observations available to the judge.
    pub fn judge<F: Future<Output = Verdict> + Send + 'static>(
        mut self,
        mut judge: impl FnMut(A, Vec<(A, O)>) -> F + Send + 'static,
    ) -> Self {
        self.judge = Some(Box::new(move |(key, facts)| Box::pin(judge(key, facts))));
        self
    }
    /// Install an asynchronous control check. Return None to let scheduling continue.
    pub fn control<F: Future<Output = Option<Control>> + Send + 'static>(
        mut self,
        mut check: impl FnMut() -> F + Send + 'static,
    ) -> Self {
        self.control = Some(Box::new(move |()| Box::pin(check())));
        self
    }
}
impl<N, A, O, T> From<Stage<N, A, O, T>> for Plan<N, A, O, T> {
    fn from(stage: Stage<N, A, O, T>) -> Self {
        Self::new(stage)
    }
}

impl Scope {
    /// One permit and one absolute deadline cover all stages. Callbacks perform
    /// I/O directly. Re-entering a serial scope from a role would return Busy.
    pub async fn coordinate<
        N: Clone + Eq + Hash,
        A: Clone + Eq,
        O: Clone + Eq,
        T: Clone + Eq,
        R: Future<Output = O>,
    >(
        &self,
        run: Run<A, O, T>,
        plan: impl Into<Plan<N, A, O, T>>,
        read: impl FnMut(A) -> R,
    ) -> Result<Report<A, O, T, N>, RuntimeError> {
        self.attempt(Activity::Coordinate, async {
            drive(run, plan.into(), read)
                .await
                .map_err(RuntimeError::Protocol)
        })
        .await
    }
}

async fn stopped<A: Clone + Eq, O: Clone + Eq, T: Clone + Eq>(
    run: &mut Run<A, O, T>,
    control: &mut Option<Callback<(), Option<Control>>>,
) -> Result<bool, RunError> {
    if !run.outcome().is_terminal() {
        if let Some(check) = control {
            if let Some(signal) = check(()).await {
                let _ack = run.step(match signal {
                    Control::Cancel => Event::Cancel,
                    Control::Deny => Event::Deny,
                    Control::Deadline => Event::Deadline,
                })?;
            }
        }
    }
    Ok(run.outcome().is_terminal())
}
async fn drive<
    N: Clone + Eq + Hash,
    A: Clone + Eq,
    O: Clone + Eq,
    T: Clone + Eq,
    R: Future<Output = O>,
>(
    mut run: Run<A, O, T>,
    mut plan: Plan<N, A, O, T>,
    mut read: impl FnMut(A) -> R,
) -> Result<Report<A, O, T, N>, RunError> {
    if run.revision() != 0
        || plan.stages.iter().any(|stage| {
            let mut names = HashSet::new();
            stage.roles.is_empty() || stage.roles.iter().any(|role| !names.insert(&role.name))
        })
    {
        return Err(RunError::UnexpectedEvent);
    }
    let mut schedule = Schedule::new(plan.bounds);
    let mut turns = Vec::new();
    let mut deliveries = 0;
    let mut reviews = 0;
    let mut halt = None;
    'stages: for mut stage in plan.stages {
        schedule.begin(stage.order);
        let mut offered = false;
        while !stopped(&mut run, &mut plan.control).await? {
            // A sequence of immediately-ready callbacks must still yield to cancellation.
            tokio::task::yield_now().await;
            let ticket = match schedule.poll(offered, run.observations().len()) {
                Ok(Some(turn)) => turn,
                Ok(None) => break,
                Err(limit) => {
                    halt = Some(Halt::Limit(limit));
                    break 'stages;
                }
            };
            offered = false;
            let role = &mut stage.roles[ticket.slot as usize];
            turns.push(role.name.to_owned());
            let visible = |key: &A| {
                role.visible
                    .as_ref()
                    .is_none_or(|allowed| allowed.contains(key))
            };
            let board = run
                .observations()
                .iter()
                .filter(|(key, _)| visible(key))
                .cloned()
                .collect::<Vec<_>>();
            if ticket.publication.is_some() {
                deliveries += 1;
            }
            let fact = match ticket.publication {
                None => None,
                Some(0) => Some(Fact::Opened),
                Some(index) => {
                    let (key, value) = &run.observations()[index as usize - 1];
                    if !visible(key) {
                        continue;
                    }
                    Some(Fact::Checked(key.clone(), value.clone()))
                }
            };
            let request = if role.model {
                match run.step(Event::RequestModel) {
                    Ok(receipt) => Some(receipt.revision),
                    Err(RunError::ModelLimit) => {
                        halt = Some(Halt::Models);
                        break 'stages;
                    }
                    Err(error) => return Err(error),
                }
            } else {
                None
            };
            let choice = (role.choose)(View {
                seen: board,
                event: fact,
            })
            .await;
            if stopped(&mut run, &mut plan.control).await? {
                break 'stages;
            }
            if matches!(&choice,Some(Proposal::Read(key)) if !role.reads.contains(key))
                || matches!(&choice,Some(Proposal::Finish(_)) if !role.finish)
            {
                let _denied = run.step(if request.is_some() {
                    Event::Deny
                } else {
                    Event::RefuseChoice
                })?;
                break 'stages;
            }
            let receipt = if let Some(request) = request {
                run.step(Event::ModelReply {
                    request,
                    proposal: choice,
                })?
            } else if let Some(proposal) = choice {
                run.step(Event::Propose(proposal))?
            } else {
                continue;
            };
            offered = true;
            if let Some(Intent::Read(key)) = receipt.intent {
                if stopped(&mut run, &mut plan.control).await? {
                    break 'stages;
                }
                if let Some(judge) = plan.judge.as_mut() {
                    if let Err(limit) = schedule.review() {
                        halt = Some(Halt::Limit(limit));
                        break 'stages;
                    }
                    reviews += 1;
                    let verdict = judge((key.clone(), run.observations().to_vec())).await;
                    if stopped(&mut run, &mut plan.control).await? {
                        break 'stages;
                    }
                    match verdict {
                        Verdict::Relevant => (),
                        Verdict::OffTopic => {
                            halt = Some(Halt::OffTopic);
                            break 'stages;
                        }
                        Verdict::Uncertain => {
                            halt = Some(Halt::Uncertain);
                            break 'stages;
                        }
                    }
                }
                let value = read(key).await;
                if stopped(&mut run, &mut plan.control).await? {
                    break 'stages;
                }
                let _ack = run.step(Event::Observed {
                    request: receipt.revision,
                    value,
                })?;
            }
        }
        if run.outcome().is_terminal() {
            break;
        }
    }
    if !run.outcome().is_terminal() {
        halt.get_or_insert(Halt::Idle);
        let _ack = run.step(Event::Cancel)?;
    }
    Ok(Report {
        outcome: run.outcome().clone(),
        halt,
        seen: run.observations().to_vec(),
        remaining: run.remaining(),
        turns,
        deliveries,
        reviews,
    })
}
