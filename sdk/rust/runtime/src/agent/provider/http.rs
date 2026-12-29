use super::*;
#[derive(Deserialize)]
struct Reply {
    choices: [Choice; 1],
    usage: Option<Usage>,
}
#[derive(Deserialize)]
struct Choice {
    finish_reason: String,
    message: Content,
}
#[derive(Deserialize)]
struct Content {
    content: Option<String>,
    refusal: Option<Value>,
    tool_calls: Option<Value>,
    function_call: Option<Value>,
}
impl Content {
    fn text(&self) -> Result<&str, Error> {
        if self.refusal.is_some() {
            return Err(Error::Refused);
        }
        if self.tool_calls.is_some() || self.function_call.is_some() {
            return Err(Error::InvalidOutput);
        }
        Ok(self.content.as_deref().unwrap_or_default())
    }
}
fn reason(value: &str) -> Result<Finish, Error> {
    match value {
        "stop" => Ok(Finish::Stop),
        "length" => Ok(Finish::Length),
        "content_filter" => Err(Error::Refused),
        _ => Err(Error::InvalidOutput),
    }
}
fn transport(e: TransportError) -> Error {
    match e {
        TransportError::Deadline => RuntimeError::Deadline.into(),
        TransportError::Unavailable => Error::Unavailable,
        TransportError::Refused => Error::Refused,
    }
}
impl Provider for Chat {
    async fn generate(&self, request: Request, output: &mut Output) -> Result<Metadata, Error> {
        let mut body = json!({"model":self.model_name(),"messages":request.messages,"temperature":0,"max_tokens":request.output_tokens});
        if let Some(schema) = request.schema {
            body["response_format"] = json!({"type":"json_schema","json_schema":{"name":"result","strict":true,"schema":schema}});
        }
        if output.streaming() {
            body["stream"] = json!(true);
            body["stream_options"] = json!({"include_usage":true});
            check_size(&body)?;
            return read_events(
                self.post(&body, request.remaining)
                    .await
                    .map_err(transport)?,
                output,
            )
            .await;
        }
        check_size(&body)?;
        let bytes = self
            .exchange(&body, request.remaining)
            .await
            .map_err(transport)?;
        let response: Reply = serde_json::from_slice(&bytes).map_err(|_| Error::InvalidOutput)?;
        let [choice] = response.choices;
        let finish = reason(&choice.finish_reason)?;
        output.push(choice.message.text()?).await?;
        Ok(Metadata {
            finish,
            usage: response.usage,
        })
    }
}
#[derive(Deserialize)]
struct Frame {
    choices: Vec<Delta>,
    usage: Option<Usage>,
}
#[derive(Deserialize)]
struct Delta {
    index: Option<usize>,
    finish_reason: Option<String>,
    delta: Content,
}
async fn read_events(response: reqwest::Response, out: &mut Output) -> Result<Metadata, Error> {
    use eventsource_stream::{EventStreamError, Eventsource};
    use futures_util::{stream::try_unfold, StreamExt};
    // Charge raw bytes, including ignored comments, before decoding UTF-8/SSE.
    const MAX_WIRE_BYTES: usize = 1024 * 1024;
    let bytes = try_unfold(
        (response, MAX_WIRE_BYTES),
        |(mut response, left)| async move {
            let Some(chunk) = response.chunk().await.map_err(|e| {
                if e.is_timeout() {
                    Error::Runtime(RuntimeError::Deadline)
                } else {
                    Error::Unavailable
                }
            })?
            else {
                return Ok::<_, Error>(None);
            };
            // The provider protocol starts with an ASCII SSE field or comment.
            // Reject a BOM (even split across chunks) before the UTF-8 decoder.
            if left == MAX_WIRE_BYTES && chunk.first().is_some_and(|byte| !byte.is_ascii()) {
                return Err(Error::InvalidOutput);
            }
            let left = left
                .checked_sub(chunk.len())
                .ok_or(Error::Limit(Limit::Payload))?;
            Ok(Some((chunk, (response, left))))
        },
    );
    let events = bytes.eventsource();
    tokio::pin!(events);
    let mut usage = None;
    let mut finish = None;
    while let Some(event) = events.next().await {
        let event = event.map_err(|e| match e {
            EventStreamError::Transport(cause) => cause,
            _ => Error::InvalidOutput,
        })?;
        if event.event != "message" {
            return Err(Error::InvalidOutput);
        }
        let data = event.data.trim();
        if data == "[DONE]" {
            return Ok(Metadata {
                finish: finish.ok_or(Error::InvalidOutput)?,
                usage,
            });
        }
        let frame: Frame = serde_json::from_str(data).map_err(|_| Error::InvalidOutput)?;
        if let Some(u) = frame.usage {
            if usage.replace(u).is_some() {
                return Err(Error::InvalidOutput);
            }
        }
        match frame.choices.as_slice() {
            [] if frame.usage.is_some() && finish.is_some() => (),
            [delta] if finish.is_none() && delta.index.unwrap_or(0) == 0 => {
                finish = delta.finish_reason.as_deref().map(reason).transpose()?;
                out.push(delta.delta.text()?).await?;
            }
            _ => return Err(Error::InvalidOutput),
        }
    }
    Err(Error::InvalidOutput)
}
