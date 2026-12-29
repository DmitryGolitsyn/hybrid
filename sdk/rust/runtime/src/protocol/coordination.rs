//! Local, bounded composition. Role callbacks see facts and propose a single choice.
//! The run owner alone can issue a read or admit a result.
use super::{Event, Intent, Limits, Outcome, Proposal, Run, RunError};
pub use hybrid_core::schedule::{Bounds, Exhausted};
/// Scheduling primitives for nonblocking hosts.
pub use hybrid_core::schedule::{Schedule, Stage as Order};
use std::collections::BTreeSet;

/// A local publication. An observation can trigger multiple independent subscribers.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Fact<A, O> {
    /// This subscription group opened.
    Opened,
    /// An actual observation, never a proposal or a duplicate.
    Checked(A, O),
}

/// Projected input of a role.
pub struct View<'a, A, O> {
    /// Visible committed observations.
    pub seen: &'a [(A, O)],
    /// None for ordinary board turns.
    pub event: Option<Fact<A, O>>,
}

type Choose<'a, A, O, T> = Box<dyn FnMut(View<'_, A, O>) -> Option<Proposal<A, T>> + 'a>;

/// A named local participant. Reads and result submission are opt-in.
pub struct Role<'a, A, O, T> {
    name: &'a str,
    choose: Choose<'a, A, O, T>,
    reads: Vec<A>,
    visible: Option<Vec<A>>,
    finish: bool,
    model: bool,
}

impl<'a, A, O, T> Role<'a, A, O, T> {
    /// Bind an ordinary function. A local None abstains, a model None is a lost reply.
    pub fn new(
        name: &'a str,
        choose: impl FnMut(View<'_, A, O>) -> Option<Proposal<A, T>> + 'a,
    ) -> Self {
        Self {
            name,
            choose: Box::new(choose),
            reads: Vec::new(),
            visible: None,
            finish: false,
            model: false,
        }
    }
    /// Permit proposals for a subset of the run's allowed actions.
    pub fn reads(mut self, actions: impl IntoIterator<Item = A>) -> Self {
        self.reads = actions.into_iter().collect();
        self
    }
    /// Narrow the shared board and event visibility.
    pub fn visible(mut self, actions: impl IntoIterator<Item = A>) -> Self {
        self.visible = Some(actions.into_iter().collect());
        self
    }
    /// Allow a candidate result. Application acceptance is still mandatory.
    pub fn can_finish(mut self) -> Self {
        self.finish = true;
        self
    }
    /// Charge a model attempt before each invocation.
    pub fn model(mut self) -> Self {
        self.model = true;
        self
    }
}

/// A reusable way to activate roles. Compose stages by putting them in order.
pub struct Stage<'a, A, O, T> {
    order: Order,
    roles: Vec<Role<'a, A, O, T>>,
}

impl<'a, A, O, T> Stage<'a, A, O, T> {
    /// Visit each step once.
    pub fn pipeline(steps: Vec<Role<'a, A, O, T>>) -> Self {
        Self {
            order: Order::Sequence(steps.len() as u32),
            roles: steps,
        }
    }
    /// Let a controller branch after each observation.
    pub fn orchestrate(controller: Role<'a, A, O, T>) -> Self {
        Self::team(vec![controller])
    }
    /// Repeatedly delegate choices to a model-backed role.
    pub fn agent(actor: Role<'a, A, O, T>) -> Self {
        Self::orchestrate(actor.model())
    }
    /// Fair rounds until all participants abstain or the run closes.
    pub fn team(members: Vec<Role<'a, A, O, T>>) -> Self {
        Self {
            order: Order::Rounds(members.len() as u32),
            roles: members,
        }
    }
    /// Subscribe separate groups to opening and to accepted observations.
    pub fn reactions(mut opened: Vec<Role<'a, A, O, T>>, checked: Vec<Role<'a, A, O, T>>) -> Self {
        let order = Order::Events {
            opened: opened.len() as u32,
            checked: checked.len() as u32,
        };
        opened.extend(checked);
        Self {
            order,
            roles: opened,
        }
    }
}

/// A mandatory relevance check can veto, but cannot authorize, a read.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Verdict {
    /// Allow the previously authorized read.
    Relevant,
    /// Unrelated to the current goal.
    OffTopic,
    /// Insufficient evidence to establish relevance.
    Uncertain,
}

/// External conditions checked at cooperative boundaries.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Control {
    /// Caller cancelled.
    Cancel,
    /// Authorization revoked.
    Deny,
    /// Deadline reached.
    Deadline,
}

/// Why the host cancelled the bounded investigation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Halt {
    /// All stages drained without an accepted result.
    Idle,
    /// An additional coordination bound was reached.
    Limit(Exhausted),
    /// A model turn could not be reserved.
    Models,
    /// The proposed action left the goal.
    OffTopic,
    /// The relevance check could not establish relevance.
    Uncertain,
}

/// Local trace for trusted application code.
#[derive(Debug)]
pub struct Report<A, O, T, Name = String> {
    /// Always Finished or Stopped.
    pub outcome: Outcome<T>,
    /// Additional reason when the scheduler stopped the run.
    pub halt: Option<Halt>,
    /// Accepted observations in order.
    pub seen: Vec<(A, O)>,
    /// Unspent allowances, including all stages.
    pub remaining: Limits,
    /// Participant slots visited in order.
    pub turns: Vec<Name>,
    /// Reserved subscriber deliveries.
    pub deliveries: u32,
    /// Calls to the local judge.
    pub reviews: u32,
}

type Judge<'a, A, O> = dyn FnMut(&A, &[(A, O)]) -> Verdict + 'a;

/// Host policy for local coordination.
pub struct Policy<'a, A, O> {
    /// Finite bounds shared by all stages.
    pub bounds: Bounds,
    /// Optional mandatory, synchronous judge.
    pub judge: Option<&'a mut Judge<'a, A, O>>,
    /// Stop signal provider.
    pub control: &'a mut dyn FnMut() -> Option<Control>,
}

/// Run a trusted, cooperative composition. The driver owns the fresh run.
///
/// # Errors
/// Invalid composition, non-fresh run or an invalid run transition.
pub fn coordinate<A: Clone + Eq, O: Clone + Eq, T: Clone + Eq>(
    mut run: Run<A, O, T>,
    stages: Vec<Stage<'_, A, O, T>>,
    mut read: impl FnMut(A) -> O,
    mut policy: Policy<'_, A, O>,
) -> Result<Report<A, O, T>, RunError> {
    if run.revision() != 0
        || stages.is_empty()
        || stages.iter().any(|stage| {
            let mut names = BTreeSet::new();
            stage.roles.is_empty()
                || stage
                    .roles
                    .iter()
                    .any(|role| role.name.is_empty() || !names.insert(role.name))
        })
    {
        return Err(RunError::UnexpectedEvent);
    }
    let mut schedule = Schedule::new(policy.bounds);
    let mut turns = Vec::new();
    let mut deliveries = 0;
    let mut reviews = 0;
    let mut halt = None;
    let mut stopped = |run: &mut Run<A, O, T>| -> Result<bool, RunError> {
        if !run.outcome().is_terminal() {
            if let Some(signal) = (policy.control)() {
                let _ack = run.step(match signal {
                    Control::Cancel => Event::Cancel,
                    Control::Deny => Event::Deny,
                    Control::Deadline => Event::Deadline,
                })?;
            }
        }
        Ok(run.outcome().is_terminal())
    };
    'stages: for mut stage in stages {
        schedule.begin(stage.order);
        let mut offered = false;
        while !stopped(&mut run)? {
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
                seen: &board,
                event: fact,
            });
            if stopped(&mut run)? {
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
                if stopped(&mut run)? {
                    break 'stages;
                }
                if let Some(judge) = policy.judge.as_mut() {
                    if let Err(limit) = schedule.review() {
                        halt = Some(Halt::Limit(limit));
                        break 'stages;
                    }
                    reviews += 1;
                    let verdict = judge(&key, run.observations());
                    if stopped(&mut run)? {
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
                let value = read(key);
                if stopped(&mut run)? {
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
