//! A provider supplies text only. Tool authorization, limits and decision validation
//! stay in the model. Streaming deltas are previews until finish succeeds.
use super::*;
use std::{num::NonZeroU32, pin::Pin, time::Duration};
use tokio::sync::mpsc;

#[derive(Clone, Copy, Serialize, Deserialize, Debug, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
/// Author of a message in an ordered provider request.
pub enum Role {
    /// Instructions supplied by the application.
    System,
    /// Input addressed to the model.
    User,
    /// A previous response from the model.
    Assistant,
}
#[derive(Serialize, Deserialize)]
/// One turn in the provider's conversation history.
pub struct Message {
    /// Identity of the message author.
    pub role: Role,
    /// Text visible to the provider. Treat it as potentially sensitive.
    pub content: String,
}
/// An owned request for one provider invocation.
pub struct Request {
    /// Messages in conversation order.
    pub messages: Vec<Message>,
    /// Maximum requested number of completion tokens for this invocation.
    pub output_tokens: NonZeroU32,
    /// Time left when the request was built. The caller still enforces the deadline.
    pub remaining: Duration,
    schema: Option<Value>,
}
impl Request {
    /// Serialize the requested response shape if structured output was requested.
    pub fn json_schema(&self) -> Option<String> {
        self.schema.as_ref().map(Value::to_string)
    }
    pub(super) fn new(
        messages: &[Value],
        shape: Option<&Value>,
        output_tokens: NonZeroU32,
        remaining: Duration,
    ) -> Result<Self, Error> {
        check_size(&json!({"messages":messages,"schema":shape}))?;
        Ok(Self {
            messages: messages
                .iter()
                .map(|message| {
                    serde_json::from_value(message.clone()).map_err(|_| Error::InvalidInput)
                })
                .collect::<Result<_, _>>()?,
            output_tokens,
            remaining,
            schema: shape.cloned(),
        })
    }
}
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
/// Reason generation stopped, used to distinguish complete text from a preview.
pub enum Finish {
    #[default]
    /// Generation completed normally.
    Stop,
    /// Generation hit the length limit. Strict consumers reject this response.
    Length,
}
#[derive(Debug, Clone, Copy, Deserialize, PartialEq, Eq)]
/// Usage reported by the provider for one completion.
pub struct Usage {
    /// Input token count, if reported.
    pub prompt_tokens: Option<u32>,
    /// Provider-reported number of output tokens.
    pub completion_tokens: u32,
}
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
/// Information about how generation ended.
pub struct Metadata {
    /// Termination reason to check before accepting output.
    pub finish: Finish,
    /// Token accounting when supplied by the provider.
    pub usage: Option<Usage>,
}
/// Collected text and provider metadata, including possible truncation.
pub struct Completion {
    /// Accumulated text. Check the finish reason before acting on it.
    pub text: String,
    /// Finish reason and any reported token counts.
    pub metadata: Metadata,
}
impl Completion {
    pub(super) fn strict(self) -> Result<String, Error> {
        if self.metadata.finish == Finish::Stop {
            Ok(self.text)
        } else {
            Err(Error::InvalidOutput)
        }
    }
}
#[derive(Default)]
/// Bounded per-request text sink. Providers must await writes to respect backpressure.
pub struct Output {
    text: String,
    deltas: Option<mpsc::Sender<String>>,
}
impl Output {
    /// Whether a consumer is receiving incremental text.
    pub fn streaming(&self) -> bool {
        self.deltas.is_some()
    }
    /// Append a fragment and forward it to a streaming consumer. The aggregate cap is 65,536
    /// bytes.
    pub async fn push(&mut self, delta: &str) -> Result<(), Error> {
        if delta.len() > 65536 - self.text.len() {
            return Err(Error::Limit(Limit::Payload));
        }
        if delta.is_empty() {
            return Ok(());
        }
        self.text.push_str(delta);
        if let Some(tx) = &self.deltas {
            tx.send(delta.to_owned())
                .await
                .map_err(|_| RuntimeError::Cancelled)?;
        }
        Ok(())
    }
    pub(super) fn finish(self, metadata: Metadata, max: NonZeroU32) -> Result<Completion, Error> {
        if self.text.trim().is_empty()
            || metadata
                .usage
                .is_some_and(|u| u.completion_tokens > max.get())
        {
            return Err(Error::InvalidOutput);
        }
        Ok(Completion {
            text: self.text,
            metadata,
        })
    }
}
/// Transport boundary for a single generation. Keep authorization and tool dispatch in the host.
pub trait Provider: Send + Sync + 'static {
    /// Send one request, write text to the output in order and return the actual finish reason.
    fn generate(
        &self,
        request: Request,
        output: &mut Output,
    ) -> impl Future<Output = Result<Metadata, Error>> + Send;
}
pub(super) trait Adapter: Send + Sync {
    fn call<'a>(
        &'a self,
        req: Request,
        out: &'a mut Output,
    ) -> Pin<Box<dyn Future<Output = Result<Metadata, Error>> + Send + 'a>>;
}
impl<P: Provider> Adapter for P {
    fn call<'a>(
        &'a self,
        req: Request,
        out: &'a mut Output,
    ) -> Pin<Box<dyn Future<Output = Result<Metadata, Error>> + Send + 'a>> {
        Box::pin(self.generate(req, out))
    }
}

impl Model {
    /// Wrap a custom provider with the default policy, including deterministic test doubles.
    pub fn from_provider(provider: impl Provider) -> Self {
        Self {
            provider: Arc::new(provider),
            policy: Policy::default(),
        }
    }
    /// Explicit inspection may return truncated text. ask and extract remain strict.
    pub async fn inspect(&self, question: impl AsRef<str>) -> Result<Completion, Error> {
        self.prompt(None, question.as_ref(), Output::default())
            .await
    }
    /// Inspect text and metadata inside a caller scope, including length-truncated completions.
    pub async fn inspect_within(
        &self,
        scope: &Scope,
        question: impl AsRef<str>,
    ) -> Result<Completion, Error> {
        self.prompt(Some(scope), question.as_ref(), Output::default())
            .await
    }
    pub(super) async fn prompt(
        &self,
        parent: Option<&Scope>,
        question: &str,
        output: Output,
    ) -> Result<Completion, Error> {
        self.policy
            .drive(parent, Activity::Model, |ctx| async move {
                self.generate(
                    &ctx,
                    &[json!({"role":"user","content":question})],
                    None,
                    output,
                )
                .await
            })
            .await
    }
    /// Lazy, bounded stream. It owns the provider future, so dropping it cancels all I/O.
    pub async fn stream(&self, question: impl Into<String>) -> Result<TextStream, Error> {
        self.open_stream(None, question.into())
    }
    /// Create a lazy stream bound to the caller's cancellation and deadline.
    pub async fn stream_within(
        &self,
        scope: &Scope,
        question: impl Into<String>,
    ) -> Result<TextStream, Error> {
        scope.remaining()?;
        self.open_stream(Some(scope.clone()), question.into())
    }
    fn open_stream(&self, scope: Option<Scope>, question: String) -> Result<TextStream, Error> {
        if question.len() > 65536 {
            return Err(Error::Limit(Limit::Payload));
        }
        let (tx, rx) = mpsc::channel(8);
        let model = self.clone();
        let job = Box::pin(async move {
            model
                .prompt(
                    scope.as_ref(),
                    &question,
                    Output {
                        text: String::new(),
                        deltas: Some(tx),
                    },
                )
                .await
        });
        Ok(TextStream {
            job: Some(job),
            rx,
            completed: None,
        })
    }
}
/// A bounded stream of previews. Drop it to abandon the provider future.
pub struct TextStream {
    job: Option<Job<Completion>>,
    rx: mpsc::Receiver<String>,
    completed: Option<Completion>,
}
impl futures_core::Stream for TextStream {
    type Item = Result<String, Error>;
    fn poll_next(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        use std::task::Poll;
        // Drive the producer in this task, never detached. An error is terminal,
        // even when a provider queued unconfirmed deltas in its last poll.
        if let Some(job) = self.job.as_mut() {
            if let Poll::Ready(result) = job.as_mut().poll(cx) {
                self.job = None;
                match result {
                    Ok(value) if value.metadata.finish == Finish::Stop => {
                        self.completed = Some(value)
                    }
                    Ok(_) => return Poll::Ready(Some(Err(Error::InvalidOutput))),
                    Err(error) => return Poll::Ready(Some(Err(error))),
                }
            }
        }
        if self.job.is_none() && self.completed.is_none() {
            return Poll::Ready(None);
        }
        match self.rx.poll_recv(cx) {
            Poll::Ready(None) if self.job.is_some() => Poll::Pending,
            poll => poll.map(|delta| delta.map(Ok)),
        }
    }
}

impl TextStream {
    /// Compatibility API. Stream consumers can also use try_next or map_ok.
    pub async fn next(&mut self) -> Result<Option<String>, Error> {
        if self.job.is_none() && self.completed.is_none() {
            return Err(Error::InvalidOutput);
        }
        futures_util::StreamExt::next(self).await.transpose()
    }
    /// Drain unread previews and return the aggregate completion. Inspect its finish reason.
    pub async fn finish(mut self) -> Result<Completion, Error> {
        while self.next().await?.is_some() {}
        self.completed.ok_or(Error::InvalidOutput)
    }
}

#[cfg(feature = "agent")]
mod http;
