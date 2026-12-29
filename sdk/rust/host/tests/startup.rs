use hybrid_host::{
    config::{Problems, Sources, Validate},
    Host, Result, Startup, StartupPhase, StartupTimeout,
};
use std::{future::pending, time::Duration};

#[tokio::test(start_paused = true)]
async fn timeout_identifies_active_step() {
    for expected in [
        StartupPhase::Configuration,
        StartupPhase::Bootstrap,
        StartupPhase::Workers,
    ] {
        let budget = Duration::from_secs(2);
        let failure = Host::new(move || async move {
            if expected == StartupPhase::Configuration {
                pending::<()>().await;
            }
            Ok(expected)
        })
        .bootstrap(async |app: &mut Startup, phase| {
            if phase == StartupPhase::Bootstrap {
                pending::<()>().await;
            }
            app.worker(async |ctx: hybrid_host::WorkerContext| {
                ctx.stopping().await;
                Ok(())
            });
            Ok(())
        })
        .startup_timeout(budget)
        .run_until(pending())
        .await
        .unwrap_err();
        let info = failure.downcast_ref::<StartupTimeout>().unwrap();
        assert_eq!(info.phase, expected);
        assert_eq!(info.budget, budget);
    }
}

#[tokio::test]
async fn sources_infer_settings_and_validate_before_setup() {
    #[derive(serde::Deserialize)]
    struct Settings {
        #[serde(default)]
        enabled: bool,
    }
    impl Validate for Settings {
        fn validate(&self, errors: &mut Problems) {
            errors.require(self.enabled, "enabled", "must be enabled");
        }
    }
    async fn bootstrap(_: &mut Startup, _: Settings) -> Result {
        panic!("unexpected bootstrap")
    }
    let failure = Host::from_sources(Sources::new(), bootstrap)
        .run_until(pending())
        .await
        .unwrap_err();
    assert!(failure.to_string().contains("must be enabled"));
}

#[cfg(feature = "confique")]
#[tokio::test]
async fn nested_schema() {
    use hybrid_host::config::{Diagnostic, EnvironmentError, EnvironmentIssue, Origin};
    if let Ok(case) = std::env::var("TEST26_CASE") {
        async fn bootstrap(_: &mut Startup, settings: Settings) -> Result {
            assert_eq!(settings.pool.limit, 4);
            assert_eq!(settings.name, "0012");
            Err("configured".into())
        }
        let failure = Host::from_env(bootstrap)
            .run_until(pending())
            .await
            .unwrap_err();
        assert!(failure.source().is_none());
        let shown = format!("{failure} {failure:?}");
        assert!(!shown.contains("secret26"));
        if case == "valid" {
            assert_eq!(failure.to_string(), "configured");
            return;
        }
        assert!(
            shown.contains("TEST26_LIMIT") && shown.contains("pool.limit"),
            "{shown}"
        );
        if case == "missing" {
            assert!(
                matches!(failure.downcast_ref::<Diagnostic>(),Some(Diagnostic::Setting(s)) if s.origin == Origin::Missing)
            );
        } else {
            let error = failure.downcast_ref::<EnvironmentError>().unwrap();
            assert_eq!(error.path, "pool.limit");
            assert_eq!(error.key, "TEST26_LIMIT");
            assert_eq!(
                error.issue,
                if case == "constraint" {
                    EnvironmentIssue::Constraint
                } else {
                    EnvironmentIssue::Format
                }
            );
        }
        return;
    }
    for (case, value) in [
        ("valid", Some("4")),
        ("malformed", Some("secret26")),
        ("constraint", Some("33")),
        ("missing", None),
    ] {
        let mut test = tokio::process::Command::new(std::env::current_exe().unwrap());
        test.args(["--exact", "nested_schema"])
            .env("TEST26_CASE", case)
            .env_remove("TEST26_LIMIT")
            .env_remove("TEST26_NAME");
        if let Some(value) = value {
            test.env("TEST26_LIMIT", value);
        }
        if case == "valid" {
            test.env("TEST26_NAME", "0012");
        }
        let output = test.output().await.unwrap();
        assert!(
            output.status.success(),
            "{case}: {}",
            String::from_utf8_lossy(&output.stdout)
        );
    }
}

#[cfg(feature = "confique")]
#[derive(confique::Config)]
struct Settings {
    #[config(nested)]
    pool: Pool,
    #[config(env = "TEST26_NAME")]
    name: String,
}
#[cfg(feature = "confique")]
#[derive(confique::Config)]
struct Pool {
    #[config(env="TEST26_LIMIT",validate(*limit <= 32,"secret26"))]
    limit: u16,
}

#[test]
fn cleanup_is_never_mistaken_for_the_primary_error() {
    use hybrid_host::{CleanupFailure, Error, Failure, ShutdownFailure};
    let error: Error = ShutdownFailure {
        primary: None,
        cleanup: vec![CleanupFailure::Deadline],
    }
    .into();
    let view = Failure::inspect(&error);
    assert!(view.primary.is_none());
    assert!(view.find::<CleanupFailure>().is_none());
    assert!(matches!(view.cleanup, [CleanupFailure::Deadline]));
}
