//! Optional structured Chat Completions transport. One request per reserved turn.
//! Only the supplied choices can cross into the decision protocol.
use super::{RuntimeError, Scope};
use crate::protocol::{
    model::{Budget, ReadStop, Response, Tokens, Turn},
    Proposal, Run,
};
use reqwest::{header::HeaderValue, Client, Url};
use serde::Deserialize;
use std::{collections::HashSet, fmt, net::IpAddr, time::Duration};

#[derive(Debug)]
/// Reason the chat client or its closed choice set could not be constructed.
pub enum Configuration {
    /// The URL failed validation. Plain HTTP is limited to loopback IPs.
    Endpoint,
    /// The model identifier is empty or contains invalid whitespace or control characters.
    Model,
    /// The supplied authorization value cannot be used.
    Credentials,
    /// The codes do not define a valid unambiguous choice set.
    Choices,
    /// The underlying HTTP client could not be built.
    Transport,
}
impl fmt::Display for Configuration {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(out, "invalid chat configuration ({self:?})")
    }
}
impl std::error::Error for Configuration {}

#[derive(Clone)]
/// Reusable Chat Completions transport with a shared connection pool.
pub struct Chat {
    endpoint: Url,
    model: String,
    client: Client,
    authorization: Option<HeaderValue>,
}
impl Chat {
    /// Configure a reusable connection pool. Cleartext is limited to loopback IPs.
    pub fn new(endpoint: Url, model: impl Into<String>) -> Result<Self, Configuration> {
        let local = endpoint
            .host_str()
            .and_then(|host| host.trim_matches(['[', ']']).parse::<IpAddr>().ok())
            .is_some_and(|ip| ip.is_loopback());
        if !(endpoint.scheme() == "https" || (endpoint.scheme() == "http" && local))
            || endpoint.host().is_none()
            || !endpoint.username().is_empty()
            || endpoint.password().is_some()
            || endpoint.query().is_some()
            || endpoint.fragment().is_some()
        {
            return Err(Configuration::Endpoint);
        }
        let model = model.into();
        if model.trim().is_empty() || model.trim() != model || model.chars().any(char::is_control) {
            return Err(Configuration::Model);
        }
        let client = Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .build()
            .map_err(|_| Configuration::Transport)?;
        Ok(Self {
            endpoint,
            model,
            client,
            authorization: None,
        })
    }
    /// Configure a secret obtained by the host. A secret may only travel over HTTPS.
    pub fn bearer(mut self, token: &str) -> Result<Self, Configuration> {
        if self.endpoint.scheme() != "https"
            || token.is_empty()
            || token.chars().any(char::is_whitespace)
        {
            return Err(Configuration::Credentials);
        }
        let mut header = HeaderValue::from_str(&format!("Bearer {token}"))
            .map_err(|_| Configuration::Credentials)?;
        header.set_sensitive(true);
        self.authorization = Some(header);
        Ok(self)
    }
    /// Bind the closed transport vocabulary once and reuse across requests.
    pub fn choices<A, T>(
        self,
        choices: impl IntoIterator<Item = Choice<A, T>>,
    ) -> Result<Advisor<A, T>, Configuration> {
        let choices: Vec<_> = choices.into_iter().collect();
        let mut seen = HashSet::new();
        if choices.is_empty()
            || choices.len() > 128
            || choices.iter().any(|c| {
                let code = &c.code;
                code.is_empty()
                    || code.len() > 64
                    || !code
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
                    || !seen.insert(code)
            })
        {
            return Err(Configuration::Choices);
        }
        Ok(Advisor {
            chat: self,
            choices,
        })
    }
}

/// A wire label associated with a domain action or conclusion.
#[derive(Clone)]
pub struct Choice<A, T> {
    code: String,
    proposal: Proposal<A, T>,
}
impl<A, T> Choice<A, T> {
    /// Map a model-visible code to an application-defined read action.
    pub fn read(code: impl Into<String>, action: A) -> Self {
        Self {
            code: code.into(),
            proposal: Proposal::Read(action),
        }
    }
    /// Map a model-visible code to a proposed result for the run to validate.
    pub fn finish(code: impl Into<String>, answer: T) -> Self {
        Self {
            code: code.into(),
            proposal: Proposal::Finish(answer),
        }
    }
}

#[derive(Clone)]
/// Translate a response code into one of the proposals supplied by the host.
pub struct Advisor<A, T> {
    chat: Chat,
    choices: Vec<Choice<A, T>>,
}

#[derive(Deserialize)]
struct Completion {
    choices: [Candidate; 1],
    usage: Option<Usage>,
}
#[derive(Deserialize)]
struct Candidate {
    finish_reason: String,
    message: Message,
}
#[derive(Deserialize)]
struct Message {
    content: String,
}
#[derive(Deserialize)]
struct Usage {
    prompt_tokens: u32,
    completion_tokens: u32,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Selection {
    choice: String,
}

const MAX_BYTES: usize = 64 * 1024;
impl<A: Clone + Eq, T: Clone + Eq> Advisor<A, T> {
    /// Only prompt() sees facts. It is responsible for projecting authorized data.
    /// No implicit retry, tool execution, or acceptance of unverified output.
    pub async fn consult<O: Clone + Eq, R: std::future::Future<Output = Result<O, ReadStop>>>(
        &self,
        scope: &Scope,
        run: &mut Run<A, O, T>,
        budget: Budget,
        prompt: impl Fn(&[(A, O)]) -> String,
        read: impl FnMut(A) -> R,
    ) -> Result<Vec<Turn<A, O, T>>, RuntimeError> {
        scope
            .consult_io(
                run,
                budget,
                |facts, tokens, left| self.complete(prompt(facts), tokens, left),
                read,
            )
            .await
    }

    fn decode(&self, bytes: &[u8]) -> Response<A, T> {
        let Ok(reply) = serde_json::from_slice::<Completion>(bytes) else {
            return Response::Unavailable;
        };
        let [answer] = reply.choices;
        let usage = reply.usage.map(|u| Tokens {
            input: u.prompt_tokens,
            output: u.completion_tokens,
        });
        let proposal = if answer.finish_reason == "stop" {
            serde_json::from_str::<Selection>(&answer.message.content)
                .ok()
                .and_then(|item| self.choices.iter().find(|c| c.code == item.choice))
                .map_or(Proposal::Invalid, |choice| choice.proposal.clone())
        } else {
            Proposal::Invalid
        };
        Response::Answer { proposal, usage }
    }

    async fn complete(&self, prompt: String, limit: Tokens, left: Duration) -> Response<A, T> {
        if prompt.len() > MAX_BYTES {
            return Response::Unavailable;
        }
        let codes: Vec<_> = self.choices.iter().map(|c| &c.code).collect();
        // This JSON is confined to the HTTP adapter. No caller handles a wire map.
        let body = serde_json::json!({"model":self.chat.model,"temperature":0,"max_tokens":limit.output,
            "messages":[{"role":"user","content":prompt}],
            "response_format":{"type":"json_schema","json_schema":{"name":"proposal","strict":true,
                "schema":{"type":"object","properties":{"choice":{"type":"string","enum":codes}},
                "required":["choice"],"additionalProperties":false}}}});
        match self.chat.exchange(&body, left).await {
            Ok(bytes) => self.decode(&bytes),
            Err(TransportError::Deadline) => Response::Deadline,
            Err(TransportError::Unavailable | TransportError::Refused) => Response::Unavailable,
        }
    }
}

pub(crate) enum TransportError {
    Refused,
    Deadline,
    Unavailable,
}
impl Chat {
    #[cfg(feature = "agent")]
    pub(crate) fn model_name(&self) -> &str {
        &self.model
    }
    pub(crate) async fn exchange(
        &self,
        body: &serde_json::Value,
        left: Duration,
    ) -> Result<Vec<u8>, TransportError> {
        let mut http = self.post(body, left).await?;
        let mut bytes = Vec::new();
        loop {
            match http.chunk().await {
                Ok(Some(chunk)) if chunk.len() <= MAX_BYTES - bytes.len() => {
                    bytes.extend_from_slice(&chunk)
                }
                Ok(None) => return Ok(bytes),
                Err(e) if e.is_timeout() => return Err(TransportError::Deadline),
                _ => return Err(TransportError::Unavailable),
            }
        }
    }
    pub(crate) async fn post(
        &self,
        body: &serde_json::Value,
        left: Duration,
    ) -> Result<reqwest::Response, TransportError> {
        let mut request = self
            .client
            .post(self.endpoint.clone())
            .timeout(left)
            .json(body);
        if let Some(header) = &self.authorization {
            request = request.header(reqwest::header::AUTHORIZATION, header.clone());
        }
        match request.send().await {
            Ok(r) if r.status() == reqwest::StatusCode::OK => Ok(r),
            Ok(r) if matches!(r.status().as_u16(), 401 | 403) => Err(TransportError::Refused),
            Err(e) if e.is_timeout() => Err(TransportError::Deadline),
            _ => Err(TransportError::Unavailable),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn chat() -> Chat {
        Chat::new("http://127.0.0.1:8080/chat".parse().unwrap(), "local").unwrap()
    }
    #[test]
    fn rejects_ambiguous_menu_and_unsafe_transport() {
        assert!(chat()
            .choices([Choice::read("same", ()), Choice::finish("same", ())])
            .is_err());
        assert!(chat().bearer("secret").is_err());
        assert!(Chat::new("http://example.org/chat".parse().unwrap(), "remote").is_err());
    }
    #[test]
    fn only_a_single_exact_complete_choice_can_propose() {
        let model = chat()
            .choices([Choice::read("read", ()), Choice::finish("finish", ())])
            .unwrap();
        for (reason, content, expected) in [
            ("stop", r#"{"choice":"read"}"#, Proposal::Read(())),
            ("length", r#"{"choice":"read"}"#, Proposal::Invalid),
            ("stop", r#"{"choice":"READ"}"#, Proposal::Invalid),
            (
                "stop",
                r#"{"choice":"read","tool":"delete"}"#,
                Proposal::Invalid,
            ),
            (
                "stop",
                r#"{"choice":"read","choice":"finish"}"#,
                Proposal::Invalid,
            ),
        ] {
            let reply = serde_json::json!({"choices":[{"message":{"content":content},"finish_reason":reason}]});
            assert_eq!(
                model.decode(reply.to_string().as_bytes()),
                Response::Answer {
                    proposal: expected,
                    usage: None
                }
            );
        }
    }
}
