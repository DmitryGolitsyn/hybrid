use hybrid_host::config::{Problems, Secret, Sources, Validate};
use serde::Deserialize;
use std::num::NonZeroUsize;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Settings {
    #[serde(default = "default_capacity")]
    capacity: NonZeroUsize,
    pool: Pool,
    key: Secret,
}
fn default_capacity() -> NonZeroUsize {
    NonZeroUsize::new(8).unwrap()
}
#[derive(Debug, Deserialize)]
struct Pool {
    size: usize,
}
impl Validate for Settings {
    fn validate(&self, errors: &mut Problems) {
        errors.require(
            self.pool.size <= self.capacity.get(),
            "pool.size",
            "too large",
        );
        errors.require(!self.key.expose().is_empty(), "key", "required");
    }
}
#[tokio::test]
async fn defaults_file_env_secrets_and_validation() {
    if std::env::var_os("HOST23_CHILD").is_none() {
        let status = tokio::process::Command::new(std::env::current_exe().unwrap())
            .env("HOST23_CHILD", "yes")
            .env("HOST23_TEST_POOL__SIZE", "3")
            .arg("--exact")
            .arg("defaults_file_env_secrets_and_validation")
            .status()
            .await
            .unwrap();
        assert!(status.success());
        return;
    }
    let root = std::env::temp_dir().join(format!("hybrid-settings-{}", std::process::id()));
    tokio::fs::create_dir(&root).await.unwrap();
    let file = root.join("settings");
    let secrets = root.join("secrets");
    tokio::fs::write(&file, r#"{"pool":{"size":2},"key":"replaced"}"#)
        .await
        .unwrap();
    tokio::fs::write(&secrets, r#"{"key":"private"}"#)
        .await
        .unwrap();
    let sources = Sources::new()
        .file(&file)
        .env("HOST23_TEST_")
        .secrets(&secrets);
    let cfg: Settings = sources.load().await.unwrap();
    assert_eq!(cfg.key.expose(), "private");
    assert!(!format!("{cfg:?}").contains("private"));
    assert_eq!(cfg.capacity.get(), 8);
    assert_eq!(cfg.pool.size, 3);
    tokio::fs::write(&secrets, r#"{"pool":{"size":15},"key":""}"#)
        .await
        .unwrap();
    let errors = sources.load::<Settings>().await.unwrap_err().to_string();
    assert!(errors.contains("pool.size") && errors.contains("required"));
    tokio::fs::write(&secrets, r#"{"capacity":"private"}"#)
        .await
        .unwrap();
    let error = sources.load::<Settings>().await.unwrap_err().to_string();
    assert!(error.contains("capacity") && !error.contains("private"));
    tokio::fs::remove_dir_all(root).await.unwrap();
}

#[tokio::test]
async fn missing_nested_and_overridden_values() {
    use hybrid_host::config::{Diagnostic, Origin, Reason};
    let dir = std::env::temp_dir().join(format!("config-dx-{}", std::process::id()));
    tokio::fs::create_dir(&dir).await.unwrap();
    let file = dir.join("file");
    let secret = dir.join("secret");
    tokio::fs::write(&file, r#"{"pool":{},"key":"secret-text"}"#)
        .await
        .unwrap();
    let config = Sources::new().file(&file).env("APP24_");
    let err = config.load_detailed::<Settings>().await.unwrap_err();
    assert!(err.to_string().contains("APP24_POOL__SIZE"));
    assert!(
        matches!(err,Diagnostic::Setting(ref s) if s.path=="pool.size" && s.origin==Origin::Missing)
    );
    tokio::fs::write(&secret, r#"{"pool":{"size":"secret-text"}}"#)
        .await
        .unwrap();
    let err = config
        .secrets(&secret)
        .load_detailed::<Settings>()
        .await
        .unwrap_err();
    assert!(!format!("{err:?}").contains("secret-text"));
    assert!(
        matches!(err,Diagnostic::Setting(s) if s.origin==Origin::Secrets && matches!(s.reason,Reason::Invalid|Reason::Expected(_)))
    );
    tokio::fs::remove_dir_all(&dir).await.unwrap();
}

#[tokio::test]
async fn env_conflicts_are_rejected_without_leaking_values() {
    use hybrid_host::config::{Diagnostic, Origin, Reason};
    if std::env::var_os("HYBRID24_CHILD").is_none() {
        let status = tokio::process::Command::new(std::env::current_exe().unwrap())
            .env("HYBRID24_CHILD", "1")
            .env("TEST24_POOL", "secret")
            .env("TEST24_POOL__SIZE", "wrong")
            .arg("--exact")
            .arg("env_conflicts_are_rejected_without_leaking_values")
            .status()
            .await
            .unwrap();
        assert!(status.success());
        return;
    }
    let err = Sources::new()
        .env("TEST24_")
        .load_detailed::<Settings>()
        .await
        .unwrap_err();
    assert!(!format!("{err:?}").contains("secret"));
    assert!(
        matches!(err,Diagnostic::Setting(s) if s.origin==Origin::Environment && matches!(s.reason,Reason::Conflict))
    );
}
