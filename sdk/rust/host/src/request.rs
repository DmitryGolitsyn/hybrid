//! A bounded, single-attempt request. Losing an accepted reply never triggers a retry.
use crate::{Result, Startup};
use hybrid_runtime::{RuntimeError, Scope};
use std::{future::Future, num::NonZeroUsize};
use tokio::sync::{mpsc, oneshot};

#[derive(Debug, thiserror::Error)]
/// One request attempt failed. Check Self::delivery before deciding whether to reconcile.
pub enum AskError<E> {
    #[error("queue full")]
    /// Immediate admission found no queue capacity.
    Full,
    #[error("queue closed")]
    /// The receiver was closed before submission.
    Closed,
    #[error("request not submitted: {0}")]
    /// The caller's scope stopped before admission completed.
    NotSent(#[source] RuntimeError),
    #[error("request accepted, outcome unknown: {0}")]
    /// The scope stopped after submission. The worker may have completed the action.
    Interrupted(#[source] RuntimeError),
    #[error("request accepted, reply lost")]
    /// The reply channel closed after admission. The outcome is unknown.
    Lost,
    #[error("request handler failed")]
    /// The handler returned its domain error.
    Handler(#[source] E),
}
/// What the caller can prove about delivery. No variant authorizes an automatic retry.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Delivery {
    /// The queue never accepted the request.
    NotSubmitted,
    /// The queue accepted the request. Reconcile any effect before retrying.
    OutcomeUnknown,
    /// The worker replied with an application error.
    HandlerFailed,
}

impl<E> AskError<E> {
    /// Classify what is known about delivery without inspecting a domain error.
    pub fn delivery(&self) -> Delivery {
        match self {
            Self::Full | Self::Closed | Self::NotSent(_) => Delivery::NotSubmitted,
            Self::Interrupted(_) | Self::Lost => Delivery::OutcomeUnknown,
            Self::Handler(_) => Delivery::HandlerFailed,
        }
    }
}

struct Call<I, O, E> {
    input: I,
    reply: oneshot::Sender<std::result::Result<O, E>>,
    scope: Option<Scope>,
}
/// Cloneable sender for bounded requests with individual reply channels.
pub struct Requests<I, O, E = std::convert::Infallible>(mpsc::Sender<Call<I, O, E>>);
impl<I, O, E> Clone for Requests<I, O, E> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}
impl<I, O, E> Requests<I, O, E> {
    /// Wait for capacity and a reply. Use Self::within to bound the wait by a scope.
    pub async fn ask(&self, input: I) -> std::result::Result<O, AskError<E>> {
        self.dispatch(input, None, Admission::Wait).await
    }
    /// Fail fast at admission. Once admitted, await the reply normally.
    pub async fn try_ask(&self, input: I) -> std::result::Result<O, AskError<E>> {
        self.dispatch(input, None, Admission::Immediate).await
    }

    /// Borrow the caller's deadline and cancellation for a series of requests.
    pub fn within<'a>(&'a self, scope: &'a Scope) -> ScopedRequests<'a, I, O, E> {
        ScopedRequests { queue: self, scope }
    }

    /// Wait for admission and the reply under the same deadline and cancellation signal.
    pub async fn ask_within(&self, scope: &Scope, input: I) -> std::result::Result<O, AskError<E>> {
        self.within(scope).ask(input).await
    }

    async fn dispatch(
        &self,
        input: I,
        scope: Option<&Scope>,
        admission: Admission,
    ) -> std::result::Result<O, AskError<E>> {
        if let Some(scope) = scope {
            scope.remaining().map_err(AskError::NotSent)?;
        }
        let permit = match (admission, scope) {
            (Admission::Immediate, _) => self.0.try_reserve().map_err(|error| match error {
                mpsc::error::TrySendError::Full(_) => AskError::Full,
                mpsc::error::TrySendError::Closed(_) => AskError::Closed,
            })?,
            (Admission::Wait, None) => self.0.reserve().await.map_err(|_| AskError::Closed)?,
            (Admission::Wait, Some(scope)) => tokio::select! { biased;
                cause = scope.ended() => return Err(AskError::NotSent(cause)),
                result = self.0.reserve() => result.map_err(|_| AskError::Closed)?,
            },
        };
        if let Some(scope) = scope {
            scope.remaining().map_err(AskError::NotSent)?;
        }
        let (reply, rx) = oneshot::channel();
        permit.send(Call {
            input,
            reply,
            scope: scope.cloned(),
        });
        let answer = match scope {
            None => rx.await,
            Some(scope) => {
                let value = tokio::select! { biased;
                    cause = scope.ended() => return Err(AskError::Interrupted(cause)),
                    value = rx => value,
                };
                scope.remaining().map_err(AskError::Interrupted)?;
                value
            }
        };
        answer
            .map_err(|_| AskError::Lost)?
            .map_err(AskError::Handler)
    }
}

enum Admission {
    Wait,
    Immediate,
}

/// A request client bound to a single operation. Cloning the queue is unnecessary.
pub struct ScopedRequests<'a, I, O, E = std::convert::Infallible> {
    queue: &'a Requests<I, O, E>,
    scope: &'a Scope,
}

impl<I, O, E> ScopedRequests<'_, I, O, E> {
    /// Wait under the borrowed scope. An interruption after admission leaves the result
    /// uncertain.
    pub async fn ask(&self, input: I) -> std::result::Result<O, AskError<E>> {
        self.queue
            .dispatch(input, Some(self.scope), Admission::Wait)
            .await
    }
    /// Skip waiting for a slot, while keeping the deadline on the accepted reply.
    pub async fn try_ask(&self, input: I) -> std::result::Result<O, AskError<E>> {
        self.queue
            .dispatch(input, Some(self.scope), Admission::Immediate)
            .await
    }
}

/// A boxed host error is not itself a sized implementation of Error.
/// Only this case needs a wrapper. Domain errors keep their concrete type.
#[derive(Debug, thiserror::Error)]
#[error("host handler failed")]
pub struct HandlerFailure(#[source] pub crate::Error);

#[doc(hidden)]
pub trait Reply<O, E> {
    fn into_reply(self) -> std::result::Result<O, E>;
}
impl<O, E: std::error::Error> Reply<O, E> for std::result::Result<O, E> {
    fn into_reply(self) -> std::result::Result<O, E> {
        self
    }
}
impl<O> Reply<O, HandlerFailure> for crate::Result<O> {
    fn into_reply(self) -> std::result::Result<O, HandlerFailure> {
        self.map_err(HandlerFailure)
    }
}
impl Startup {
    /// A handler with no failure channel. The output type is inferred.
    pub fn respond<I, O, F, Fut>(
        &mut self,
        capacity: NonZeroUsize,
        handler: F,
    ) -> Result<Requests<I, O>>
    where
        I: Send + 'static,
        O: Send + 'static,
        F: Fn(I) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = O> + Send + 'static,
    {
        self.requests_raw(capacity, move |input| {
            let reply = handler(input);
            async move { Ok(reply.await) }
        })
    }

    /// Typed domain errors are preserved. Host Result also works with ask().await?.
    pub fn requests<I, O, E, F, Fut, H>(
        &mut self,
        capacity: NonZeroUsize,
        handler: F,
    ) -> Result<Requests<I, O, E>>
    where
        I: Send + 'static,
        O: Send + 'static,
        E: Send + 'static,
        std::result::Result<O, H>: Reply<O, E>,
        F: Fn(I) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = std::result::Result<O, H>> + Send + 'static,
    {
        self.requests_raw(capacity, move |input| {
            let reply = handler(input);
            async move { reply.await.into_reply() }
        })
    }
    /// Preserve any application-specific rejection payload, including non-Error types.
    pub fn requests_raw<I, O, E, F, Fut>(
        &mut self,
        capacity: NonZeroUsize,
        handler: F,
    ) -> Result<Requests<I, O, E>>
    where
        I: Send + 'static,
        O: Send + 'static,
        E: Send + 'static,
        F: Fn(I) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = std::result::Result<O, E>> + Send + 'static,
    {
        let handler = std::sync::Arc::new(handler);
        self.queue(capacity, move |call: Call<I, O, E>| {
            let handler = handler.clone();
            async move {
                let Call {
                    input,
                    mut reply,
                    scope,
                } = call;
                if reply.is_closed() {
                    return Ok(());
                }
                let expired = async {
                    match scope {
                        Some(s) => s.ended().await,
                        None => std::future::pending().await,
                    }
                };
                let answer = tokio::select! {
                    biased;
                    _ = reply.closed() => return Ok(()),
                    _ = expired => return Ok(()),
                    answer = async { handler(input).await } => answer,
                };
                let _ = reply.send(answer);
                Ok(())
            }
        })
        .map(Requests)
    }
}
