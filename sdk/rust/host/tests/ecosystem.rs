use hybrid_host::{AskError, Host, Result, Startup, WorkerContext, WorkerExit};
use std::{error::Error, io, num::NonZeroUsize};

#[derive(Debug)]
struct Sku;
#[derive(Debug)]
struct Stock;
#[derive(Debug, thiserror::Error)]
#[error("missing")]
struct Missing;

#[tokio::test]
async fn inferred_replies_and_source_chains() -> Result {
    async fn lookup(_: Sku) -> Result<Stock> {
        Err(Missing.into())
    }
    async fn typed(_: Sku) -> std::result::Result<Stock, Missing> {
        Err(Missing)
    }
    async fn client(app: &mut Startup) -> Result {
        let warehouse = app.requests(NonZeroUsize::MIN, lookup)?;
        let _stock = warehouse.ask(Sku).await?;
        Ok(())
    }
    let _ = client;
    Host::using(
        |app| {
            Ok((
                app.requests(NonZeroUsize::MIN, lookup)?,
                app.requests(NonZeroUsize::MIN, typed)?,
                app.respond(NonZeroUsize::MIN, async |_: Sku| Stock)?,
                app.readiness(),
            ))
        },
        async |(boxed, domain, plain, readiness)| {
            let _: Stock = plain.ask(Sku).await?;
            // Host::using hands out queue handles before the last worker signals ready.
            tokio::time::timeout(std::time::Duration::from_secs(2), async {
                while !readiness.ready().await {
                    tokio::task::yield_now().await;
                }
            })
            .await?;
            let failure = boxed.ask(Sku).await.unwrap_err();
            assert!(failure.source().unwrap().source().unwrap().is::<Missing>());
            let typed = domain.try_ask(Sku).await.unwrap_err();
            assert!(matches!(typed, AskError::Handler(Missing)));
            assert!(typed.source().unwrap().is::<Missing>());
            Ok(())
        },
    )
    .await
}
#[tokio::test]
async fn typed_loader_and_worker() {
    async fn load() -> io::Result<Sku> {
        Ok(Sku)
    }
    async fn worker(_: WorkerContext) -> io::Result<()> {
        Err(io::Error::other("stopped"))
    }
    async fn bootstrap(app: &mut Startup, _: Sku) -> Result {
        app.try_worker(worker);
        Ok(())
    }
    let failure = Host::try_load(load)
        .bootstrap(bootstrap)
        .run_until(std::future::pending())
        .await
        .unwrap_err();
    assert!(failure
        .downcast_ref::<WorkerExit>()
        .unwrap()
        .cause
        .is::<io::Error>());
}

#[cfg(feature = "confique")]
#[tokio::test]
async fn schema_env() {
    use hybrid_host::config::from_env;
    #[derive(confique::Config)]
    struct Settings {
        #[config(env = "TEST25_CODE")]
        code: String,
        #[config(env="TEST25_WORKERS",validate(workers.get() <= 32,"maximum 32"))]
        workers: NonZeroUsize,
    }
    if let Ok(code) = std::env::var("TEST25_CODE") {
        if code == "invalid" {
            let Err(error) = from_env::<Settings>().await else {
                panic!("invalid configuration accepted")
            };
            assert!(!format!("{error:?} {error}").contains("secret25"));
        } else {
            let settings = from_env::<Settings>().await.unwrap();
            assert_eq!(settings.code, code);
            assert_eq!(settings.workers.get(), 4);
        }
        return;
    }
    for code in [
        "alpha", "a.b", "", "123", "true", "false", "null", "0012", r#""123""#, "invalid",
    ] {
        for workers in if code == "invalid" {
            &["0", "33", "secret25"][..]
        } else {
            &["4"][..]
        } {
            let result = tokio::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "schema_env"])
                .env("TEST25_CODE", code)
                .env("TEST25_WORKERS", workers)
                .output()
                .await
                .unwrap();
            assert!(
                result.status.success(),
                "{}",
                String::from_utf8_lossy(&result.stdout)
            );
        }
    }
}
