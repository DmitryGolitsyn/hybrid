#![cfg(feature = "recovery")]
use hybrid_host::{recovery::*, Result};
use std::time::Duration;
use tokio_postgres::{Client, NoTls};

async fn connect() -> Result<Client> {
    let mut config = std::env::var("HYBRID_TEST_DSN")?.parse::<tokio_postgres::Config>()?;
    config.password(std::env::var("PGPASSWORD")?);
    let (client, connection) = config.connect(NoTls).await?;
    tokio::spawn(connection);
    let path: String = client.query_one("SHOW data_directory", &[]).await?.get(0);
    let root = std::env::var("HYBRID_LAB")?;
    assert!(root.starts_with("/tmp/hybrid-pg.") && path == format!("{root}/db"));
    Ok(client)
}
#[tokio::test]
#[ignore = "run via sh tools/release/test-postgres.sh on a disposable database"]
async fn paid_work_survives_reconnect_and_concurrent_redelivery() -> Result {
    let mut first = connect().await?;
    let mut second = connect().await?;
    first.batch_execute(SCHEMA).await?;
    #[cfg(feature = "pooled")]
    single_slot_pool_releases_before_effect().await?;
    let id = RunId::new("tenant:agent-v2:123")?;
    let budget = Budget::new(5)?;
    let step = Step::new(
        StepId::new("classify")?,
        &("model-v1", "request-1"),
        Cost::new(3)?,
    )?;
    let mut one = Checkpoint::resume(&mut first, id.clone(), budget).await?;
    let mut two = Checkpoint::resume(&mut second, id.clone(), budget).await?;
    let sent = tokio::sync::Notify::new();
    let lost = one.execute(&step, || async {
        sent.notify_one();
        std::future::pending::<Result<String>>().await
    });
    let race = async {
        sent.notified().await;
        assert!(matches!(
            two.execute(&step, unreachable_effect).await,
            Err(Failure::Uncertain)
        ));
    };
    tokio::select! {_=lost=>panic!("cannot finish"),_=race=>(),_=tokio::time::sleep(Duration::from_secs(3))=>panic!("row held during effect")}
    drop(first);
    let mut third = connect().await?;
    assert!(matches!(
        Checkpoint::resume(&mut third, id.clone(), Budget::new(6)?).await,
        Err(Failure::Conflict)
    ));
    let mut recovered = Checkpoint::resume(&mut third, id, budget).await?;
    assert_eq!(recovered.remaining().await?, 2);
    let next = Step::new(StepId::new("publish")?, &"v2", Cost::new(2)?)?;
    assert!(matches!(
        recovered.execute(&next, unreachable_effect).await,
        Err(Failure::Uncertain)
    ));
    let mismatch = Step::new(StepId::new("classify")?, &"changed", Cost::new(3)?)?;
    assert!(matches!(
        recovered
            .reconcile(&mismatch, Receipt::new("wrong")?, &"ok")
            .await,
        Err(Failure::Conflict)
    ));
    recovered
        .reconcile(&step, Receipt::new("verified-42")?, &"approved")
        .await?;
    assert_eq!(
        recovered.execute(&step, unreachable_effect).await?,
        "approved"
    );
    assert_eq!(
        recovered
            .execute(&next, || async { Ok::<_, ()>("saved".to_string()) })
            .await?,
        "saved"
    );
    assert_eq!(two.execute(&next, unreachable_effect).await?, "saved");
    let over = Step::new(StepId::new("extra")?, &"v1", Cost::new(1)?)?;
    assert!(matches!(
        two.execute(&over, unreachable_effect).await,
        Err(Failure::Exhausted)
    ));
    assert_eq!(two.remaining().await?, 0);
    Ok(())
}
async fn unreachable_effect() -> Result<String> {
    panic!("duplicate effect")
}

#[cfg(feature = "pooled")]
async fn single_slot_pool_releases_before_effect() -> Result {
    use deadpool_postgres::{Manager, Pool};
    let mut config = std::env::var("HYBRID_TEST_DSN")?.parse::<tokio_postgres::Config>()?;
    config.password(std::env::var("PGPASSWORD")?);
    let pool = Pool::builder(Manager::new(config, NoTls))
        .max_size(1)
        .build()?;
    let run =
        PooledCheckpoint::resume(pool.clone(), RunId::new("one-slot")?, Budget::new(4)?).await?;
    let step = Step::new(StepId::new("infer")?, &"prompt", Cost::new(2)?)?;
    let output = tokio::time::timeout(
        Duration::from_secs(3),
        run.execute(&step, || async {
            let remaining = run.remaining().await?;
            assert_eq!(remaining, 2);
            assert!(matches!(
                run.execute(&step, unreachable_effect).await,
                Err(Failure::Uncertain)
            ));
            Result::Ok("yes".to_string())
        }),
    )
    .await??;
    assert_eq!(output, run.execute(&step, unreachable_effect).await?);
    assert_eq!(run.remaining().await?, 2);
    let job = Step::new(StepId::new("broker")?, &"message", Cost::new(1)?)?;
    let first = run
        .deliver(
            &job,
            || async { Result::Ok(String::from("persisted")) },
            || async { Err("ack lost".into()) },
        )
        .await;
    assert!(matches!(first, Err(DeliveryFailure::Acknowledge(_))));
    assert_eq!(
        run.deliver(&job, unreachable_effect, || async { Ok(()) })
            .await?,
        "persisted"
    );
    assert_eq!(run.remaining().await?, 1);
    let unknown = Step::new(StepId::new("lost")?, &"second", Cost::new(1)?)?;
    let result = run
        .deliver(
            &unknown,
            || async { Err::<String, _>("lost") },
            || async { panic!("premature ack") },
        )
        .await;
    assert!(matches!(
        result,
        Err(DeliveryFailure::Step(Failure::Uncertain))
    ));
    assert!(matches!(
        run.deliver(&unknown, unreachable_effect, || async {
            panic!("premature ack")
        })
        .await,
        Err(DeliveryFailure::Step(Failure::Uncertain))
    ));
    Ok(())
}
