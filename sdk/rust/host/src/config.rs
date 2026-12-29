//! Typed boundaries. JSON values never cross into the application.
use serde::{de::DeserializeOwned, Deserialize};
use serde_json::{Map, Value};
use std::{collections::BTreeMap, fmt, path::PathBuf, sync::Arc};
use tokio::{io::AsyncReadExt, sync::watch};

#[derive(Clone, Deserialize)]
#[serde(transparent)]
/// String with redacted Debug output. The underlying value is still present in memory.
pub struct Secret(String);
impl Secret {
    /// Borrow the plaintext only at the consuming boundary. Keep it out of logs.
    pub fn expose(&self) -> &str {
        &self.0
    }
}
impl fmt::Debug for Secret {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        out.write_str("[redacted]")
    }
}

/// Only static field identifiers and constraints, never rejected values.
#[derive(Debug, Default)]
pub struct Problems(Vec<(&'static str, &'static str)>);
impl Problems {
    /// Iterate over failed field and constraint pairs in validation order.
    pub fn iter(&self) -> impl Iterator<Item = (&'static str, &'static str)> + '_ {
        self.0.iter().copied()
    }
    /// Record the field and constraint when the condition is false.
    pub fn require(&mut self, valid: bool, field: &'static str, constraint: &'static str) {
        if !valid {
            self.0.push((field, constraint));
        }
    }
    /// Return all recorded failures together, or success if no constraint failed.
    pub fn finish(self) -> Result<(), ConfigError> {
        if self.0.is_empty() {
            Ok(())
        } else {
            Err(ConfigError::Invalid(self))
        }
    }
}
/// Domain validation performed after decoding a settings object.
pub trait Validate {
    /// Add independent constraint failures to the supplied collection without recording input
    /// values.
    fn validate(&self, problems: &mut Problems);
}

#[derive(Debug, thiserror::Error)]
/// Failure to read, decode or validate application configuration.
pub enum ConfigError {
    #[error("cannot read configuration source ({0:?})")]
    /// A source could not be read. Only the I/O error kind is retained.
    Source(std::io::ErrorKind),
    #[error("configuration must be a JSON object up to 1 MiB")]
    /// Expected a JSON object bounded to one MiB.
    Format,
    #[error("invalid configuration at {0}")]
    /// A setting could not be decoded at the reported path.
    Field(String),
    #[error("configuration constraints failed: {0:?}")]
    /// One or more domain constraints failed.
    Invalid(Problems),
    #[error("invalid environment prefix, path or encoding")]
    /// Environment keys or their encoding are invalid.
    Environment,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
/// Source responsible for the effective setting.
pub enum Origin {
    /// Base configuration file.
    File,
    /// Environment override.
    Environment,
    /// Mounted secrets object, which takes precedence over other sources.
    Secrets,
    /// No configured source supplied the required field.
    Missing,
}

#[derive(Debug, thiserror::Error)]
#[error("{path} ({origin:?}): {reason}")]
/// Field-level diagnostic that omits the rejected value.
pub struct SettingError {
    /// Path to the setting within the configuration.
    pub path: String,
    /// Source of the effective value when known.
    pub origin: Origin,
    /// Actionable classification of the failure.
    pub reason: Reason,
}
#[derive(Debug, thiserror::Error)]
/// Cause of a field diagnostic, safe to report without the value.
pub enum Reason {
    #[error("missing required field")]
    /// A required field has no supplied value.
    Missing,
    #[error("missing required field, check {0}")]
    /// A required value was absent. The string names a possible environment key.
    CheckEnvironment(String),
    #[error("expected {0}")]
    /// Expected the indicated kind of input.
    Expected(&'static str),
    #[error("invalid type or value")]
    /// The supplied type or value was invalid.
    Invalid,
    #[error("ambiguous environment keys")]
    /// Multiple environment keys address overlapping paths.
    Conflict,
}
#[derive(Debug, thiserror::Error)]
/// Detailed loading error, preserving source and field information where possible.
pub enum Diagnostic {
    #[error(transparent)]
    /// A single setting could be identified.
    Setting(#[from] SettingError),
    #[error(transparent)]
    /// A source or validation error affecting the configuration.
    Other(#[from] ConfigError),
}
impl From<Diagnostic> for ConfigError {
    fn from(value: Diagnostic) -> Self {
        match value {
            Diagnostic::Other(err) => err,
            Diagnostic::Setting(err) => Self::Field(err.to_string()),
        }
    }
}

#[derive(Clone, Default)]
/// Layer a base JSON file, environment overrides and a secrets object in that order.
pub struct Sources {
    file: Option<PathBuf>,
    prefix: Option<String>,
    secrets: Option<PathBuf>,
}
impl Sources {
    /// Begin with no configured sources.
    pub fn new() -> Self {
        Self::default()
    }
    /// Set the path to the base JSON object. Reading is deferred until loading.
    pub fn file(mut self, path: impl Into<PathBuf>) -> Self {
        self.file = Some(path.into());
        self
    }
    /// Nested keys use double underscores. Values are JSON scalars or unquoted strings.
    pub fn env(mut self, prefix: impl Into<String>) -> Self {
        self.prefix = Some(prefix.into());
        self
    }
    /// Mount as a JSON object. Secrets override file and environment entries.
    pub fn secrets(mut self, path: impl Into<PathBuf>) -> Self {
        self.secrets = Some(path.into());
        self
    }
    /// Read, merge, decode and validate the settings. Use Self::load_detailed for typed field
    /// diagnostics.
    pub async fn load<T: DeserializeOwned + Validate>(&self) -> Result<T, ConfigError> {
        self.load_detailed().await.map_err(Into::into)
    }
    /// Preserve typed source information without formatting rejected values.
    pub async fn load_detailed<T: DeserializeOwned + Validate>(&self) -> Result<T, Diagnostic> {
        let mut data = Value::Object(Map::new());
        let mut env_paths = BTreeMap::new();
        let mut secrets = Value::Null;
        if let Some(path) = &self.file {
            data = read(path).await?;
        }
        if let Some(prefix) = &self.prefix {
            if prefix.trim().is_empty() {
                return Err(ConfigError::Environment.into());
            }
            for (key, value) in std::env::vars_os() {
                let Some(path) = key.to_str().and_then(|k| k.strip_prefix(prefix)) else {
                    continue;
                };
                let normalized = path.to_ascii_lowercase().replace("__", ".");
                if env_paths.insert(normalized.clone(), ()).is_some()
                    || env_paths.keys().any(|other| {
                        other.starts_with(&format!("{normalized}."))
                            || normalized.starts_with(&format!("{other}."))
                    })
                {
                    return Err(SettingError {
                        path: normalized,
                        origin: Origin::Environment,
                        reason: Reason::Conflict,
                    }
                    .into());
                }
                let value = value.into_string().map_err(|_| ConfigError::Environment)?;
                let mut fields = path.split("__").peekable();
                let mut node = &mut data;
                while let Some(field) = fields.next() {
                    if field.is_empty() {
                        return Err(ConfigError::Environment.into());
                    }
                    let map = node.as_object_mut().ok_or(ConfigError::Environment)?;
                    let key = field.to_ascii_lowercase();
                    if fields.peek().is_none() {
                        let parsed = serde_json::from_str(&value)
                            .unwrap_or_else(|_| Value::String(value.clone()));
                        if matches!(parsed, Value::Object(_) | Value::Array(_)) {
                            return Err(ConfigError::Environment.into());
                        }
                        map.insert(key, parsed);
                        break;
                    }
                    node = map.entry(key).or_insert_with(|| Value::Object(Map::new()));
                }
            }
        }
        if let Some(path) = &self.secrets {
            secrets = read(path).await?;
            merge(&mut data, secrets.clone());
        }
        let typed: T = serde_path_to_error::deserialize(data).map_err(|err| {
            let path = err.path().to_string();
            // Only accept the fixed missing-field diagnostic and a schema identifier.
            // Never forward the original serde message (it can include input values).
            let message = err.inner().to_string();
            if let Some(key) = message
                .strip_prefix("missing field `")
                .and_then(|v| v.strip_suffix('`'))
                .filter(|s| {
                    !s.is_empty()
                        && s.bytes()
                            .all(|b| b.is_ascii_alphanumeric() || b"_-".contains(&b))
                })
            {
                let path = if path == "." {
                    key.to_owned()
                } else {
                    format!("{path}.{key}")
                };
                let reason = self.prefix.as_ref().map_or(Reason::Missing, |prefix| {
                    Reason::CheckEnvironment(format!(
                        "{prefix}{}",
                        path.to_ascii_uppercase().replace('.', "__")
                    ))
                });
                return SettingError {
                    path,
                    origin: Origin::Missing,
                    reason,
                };
            }
            let secret = err.path().iter().try_fold(&secrets, |node, segment| {
                use serde_path_to_error::Segment;
                match segment {
                    Segment::Map { key } => node.get(key),
                    Segment::Seq { index } => node.get(*index),
                    _ => None,
                }
            });
            let origin = if self.secrets.is_some() && secret.is_some() {
                Origin::Secrets
            } else if env_paths.contains_key(&path) {
                Origin::Environment
            } else {
                Origin::File
            };
            // Only include allowlisted type names. Never interpolate serde's value.
            let expected = [
                "u8",
                "u16",
                "u32",
                "u64",
                "usize",
                "i8",
                "i16",
                "i32",
                "i64",
                "isize",
                "bool",
                "a boolean",
                "a string",
                "a sequence",
                "a map",
                "a nonzero usize",
                "a socket address",
            ];
            let reason = expected
                .into_iter()
                .find(|ty| message.ends_with(&format!(", expected {ty}")))
                .map_or(Reason::Invalid, Reason::Expected);
            SettingError {
                path,
                origin,
                reason,
            }
        })?;
        let mut problems = Problems::default();
        typed.validate(&mut problems);
        problems.finish()?;
        Ok(typed)
    }
}
async fn read(path: &PathBuf) -> Result<Value, ConfigError> {
    const MAX: u64 = 1024 * 1024;
    let mut bytes = Vec::new();
    tokio::fs::File::open(path)
        .await
        .map_err(|e| ConfigError::Source(e.kind()))?
        .take(MAX + 1)
        .read_to_end(&mut bytes)
        .await
        .map_err(|e| ConfigError::Source(e.kind()))?;
    if bytes.len() as u64 > MAX {
        return Err(ConfigError::Format);
    }
    let value: Value = serde_json::from_slice(&bytes).map_err(|_| ConfigError::Format)?;
    if !value.is_object() {
        return Err(ConfigError::Format);
    }
    Ok(value)
}
fn merge(base: &mut Value, replacement: Value) {
    match (base, replacement) {
        (Value::Object(dst), Value::Object(src)) => {
            for (k, v) in src {
                merge(dst.entry(k).or_insert(Value::Null), v);
            }
        }
        (dst, src) => *dst = src,
    }
}

/// Each request holds one consistent snapshot, including during reload.
pub struct Live<T>(pub(crate) watch::Receiver<Arc<T>>);
impl<T> Clone for Live<T> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}
impl<T> Live<T> {
    /// Borrow the latest accepted configuration by cloning its Arc. Existing snapshots remain
    /// valid.
    pub fn snapshot(&self) -> Arc<T> {
        self.0.borrow().clone()
    }
}

/// Schema-directed environment loading. No JSON guessing or implicit file access.
/// Confique can include raw rejected values in its errors. Never propagate those.
#[cfg(feature = "confique")]
pub async fn from_env<T: confique::Config + Send + 'static>() -> crate::Result<T> {
    let value = tokio::task::spawn_blocking(|| {
        T::builder()
            .env()
            .load()
            .map_err(|error| schema::diagnose(&T::META, &error.to_string()))
    })
    .await
    .map_err(|_| ConfigError::Environment)??;
    Ok(value)
}

#[cfg(feature = "confique")]
mod schema;
#[cfg(feature = "confique")]
pub use schema::{EnvironmentError, EnvironmentIssue};
