use super::{ConfigError, Diagnostic, Origin, Reason, SettingError};
use confique::meta::{FieldKind, Meta};

#[derive(Debug, thiserror::Error, Clone, Copy, PartialEq, Eq)]
/// Classification of a schema-driven environment loading failure.
pub enum EnvironmentIssue {
    #[error("invalid encoding, use UTF-8")]
    /// The value cannot be decoded as UTF-8.
    Encoding,
    #[error("invalid value, check the field type and format")]
    /// The input failed parsing for its declared type.
    Format,
    #[error("value rejected, check the field constraints")]
    /// A validation rule rejected the parsed value.
    Constraint,
}

#[derive(Debug, thiserror::Error)]
#[error("{path} (environment variable {key}): {issue}")]
/// Environment diagnostic with the schema path and key but no input value.
pub struct EnvironmentError {
    /// Path declared by the configuration schema.
    pub path: String,
    /// Name of the environment variable to inspect.
    pub key: &'static str,
    /// Whether encoding, parsing or validation failed.
    pub issue: EnvironmentIssue,
}

// Confique 0.4 has no public error variants. Match only known envelopes
// constructed from schema metadata. Never return the input, a substring of it,
// or the provider's source chain. Unknown or ambiguous shapes fail closed.
pub(super) fn diagnose(meta: &Meta, message: &str) -> crate::Error {
    let mut matches = Vec::new();
    visit(meta, "", message, &mut matches);
    if matches.len() == 1 {
        return matches.pop().unwrap();
    }
    Diagnostic::Other(ConfigError::Environment).into()
}

fn visit(meta: &Meta, prefix: &str, message: &str, matches: &mut Vec<crate::Error>) {
    for field in meta.fields {
        let path = format!("{prefix}{}", field.name);
        let key = match field.kind {
            FieldKind::Nested { meta } => {
                visit(meta, &format!("{path}."), message, matches);
                continue;
            }
            FieldKind::Leaf { env, .. } => env,
        };
        if message == format!("required configuration value is missing: '{path}'") {
            matches.push(
                Diagnostic::Setting(SettingError {
                    path,
                    origin: Origin::Missing,
                    reason: key.map_or(Reason::Missing, |key| Reason::CheckEnvironment(key.into())),
                })
                .into(),
            );
            continue;
        }
        let Some(key) = key else { continue };
        let name = field.name;
        let qualified = format!("{}::{name}", meta.name);
        let source = format!("value `{qualified}` from environment variable `{key}`");
        let validation = format!("validation failed for '{name}':");
        let issue = if message.starts_with(&format!("failed to load {source}:")) {
            EnvironmentIssue::Encoding
        } else if message.starts_with(&format!("failed to deserialize {source}: {validation}"))
            || message.starts_with(&validation)
        {
            EnvironmentIssue::Constraint
        } else if message.starts_with(&format!("failed to deserialize {source}:"))
            || message
                == format!("failed to parse environment variable `{key}` into field `{qualified}`")
        {
            EnvironmentIssue::Format
        } else {
            continue;
        };
        matches.push(EnvironmentError { path, key, issue }.into());
    }
}
