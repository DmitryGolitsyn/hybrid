#[path = "../examples/lab/mod.rs"]
mod lab;
use hybrid_postgres::{
    memory::{Language, Preference},
    runtime::{
        memory::{self, Memory, Review, ReviewerId, TicketId},
        Recipient, Runtime, RuntimeError, Scope, Worker,
    },
    Access, Authority, Command, Error, OperationId, Owner, Phase, Receipt, Reply, Result,
    SubjectId, TenantId, Version,
};
use std::sync::Arc;
use std::time::{Duration, SystemTime};
use tokio::sync::Notify;

type Change = Command<Preference>;
fn command(tenant: &str) -> Change {
    Change {
        owner: Owner {
            tenant: TenantId::new(tenant).unwrap(),
            subject: SubjectId::new("one").unwrap(),
        },
        id: OperationId::new("item").unwrap(),
        change: Preference {
            language: Language::Rust,
        },
        expected: Version::INITIAL,
        expires_at: SystemTime::now() + Duration::from_secs(60),
    }
}
fn scope() -> Scope {
    Runtime::serial().scope(Duration::from_secs(5))
}
fn auth(cmd: &Change) -> Authority {
    Authority::new(cmd.owner.clone(), || Access::Write)
}
async fn worker(cmd: &Change) -> Result<Worker<Preference, Memory>> {
    memory::execution(lab::connect().await, lab::connect().await, auth(cmd)).await
}
async fn setup() -> tokio_postgres::Client {
    let mut db = lab::connect().await;
    memory::install(&mut db).await.unwrap();
    db
}

#[tokio::test]
#[ignore = "uses the disposable database"]
async fn dependency_survives_reopen_and_unguarded_resume() -> Result<()> {
    let _db = setup().await;
    let cmd = command("guard");
    let mut next = cmd.clone();
    next.expected = Version::INITIAL.next()?;
    next.id = OperationId::new("next")?;
    let limit = scope();
    let mut driver = worker(&cmd).await?;
    let mut run = driver.within(&limit);
    run.propose(&cmd).await?;
    run.approve(&cmd).await?;
    run.propose_after(&next, &cmd.id).await?;
    run.approve(&next).await?;
    assert_eq!(run.propose_after(&next, &cmd.id).await?, Phase::Ready);
    drop(driver);
    let mut reopened = worker(&cmd).await?;
    let mut retry = reopened.within(&limit);
    assert!(matches!(retry.resume(&next.id).await, Err(Error::Blocked)));
    assert_eq!(retry.phase(&next.id).await?, Phase::Ready);
    assert_eq!(retry.resume(&cmd.id).await?, Phase::Applied);
    assert_eq!(retry.resume(&next.id).await?, Phase::Applied);
    Ok(())
}
#[tokio::test]
#[ignore = "uses the disposable database"]
async fn locked_claim_expires_without_a_late_send() -> Result<()> {
    let mut db = setup().await;
    let cmd = command("lock");
    let mut driver = worker(&cmd).await?;
    let normal = scope();
    let mut run = driver.within(&normal);
    run.propose(&cmd).await?;
    run.approve(&cmd).await?;
    let tx = db.transaction().await?;
    tx.query_one(
        "SELECT phase FROM hybrid_v1.operations WHERE tenant='lock' FOR UPDATE",
        &[],
    )
    .await?;
    let short = Runtime::serial().scope(Duration::from_millis(100));
    let outcome = driver.within(&short).resume(&cmd.id).await;
    match outcome {
        Err(Error::Runtime(RuntimeError::Deadline)) => (),
        Err(Error::Database(e))
            if e.code() == Some(&tokio_postgres::error::SqlState::QUERY_CANCELED) => {}
        _ => panic!("busy claim was not interrupted"),
    }
    tx.commit().await?;
    let mut retry = driver.within(&normal);
    assert_eq!(retry.phase(&cmd.id).await?, Phase::Ready);
    assert_eq!(retry.resume(&cmd.id).await?, Phase::Applied);
    Ok(())
}
struct Uncertain {
    target: Memory,
    commit: bool,
    entered: Arc<Notify>,
}
impl Recipient<Preference> for Uncertain {
    async fn lookup(&mut self, _: &Change) -> Result<Option<Receipt<Preference>>> {
        Ok(None)
    }
    async fn send(&mut self, cmd: &Change, scope: &Scope) -> Result<Reply<Receipt<Preference>>> {
        if self.commit {
            self.target.send(cmd, scope).await?;
        }
        self.entered.notify_one();
        std::future::pending().await
    }
}
async fn interrupt(cmd: &Change, commit: bool) -> Result<()> {
    let entered = Arc::new(Notify::new());
    let recipient = Uncertain {
        target: Memory::new(lab::connect().await, auth(cmd)).await?,
        commit,
        entered: entered.clone(),
    };
    let mut driver = Worker::new(lab::connect().await, auth(cmd), recipient).await?;
    let limit = scope();
    let mut run = driver.within(&limit);
    run.propose(cmd).await?;
    run.approve(cmd).await?;
    let (result, _) = tokio::join!(run.resume(&cmd.id), async {
        tokio::time::timeout(Duration::from_secs(4), entered.notified())
            .await
            .unwrap();
        limit.cancel();
    });
    assert!(matches!(
        result,
        Err(Error::Runtime(RuntimeError::Cancelled))
    ));
    assert_eq!(
        driver.within(&scope()).resume(&cmd.id).await?,
        Phase::Review
    );
    Ok(())
}
#[tokio::test]
#[ignore = "uses the disposable database"]
async fn audited_refusal_fences_late_writes_and_never_overrides_an_effect() -> Result<()> {
    let db = setup().await;
    let review = Review {
        reviewer: ReviewerId::new("operator-7")?,
        ticket: TicketId::new("case-17")?,
    };
    for (tenant, committed, expected) in [
        ("before", false, Phase::Denied),
        ("after", true, Phase::Applied),
    ] {
        let cmd = command(tenant);
        interrupt(&cmd, committed).await?;
        let mut driver = worker(&cmd).await?;
        let limit = scope();
        let mut run = driver.within(&limit);
        assert_eq!(run.pending_review(&cmd.id).await?, Some(cmd.clone()));
        assert!(matches!(
            run.refuse_unconfirmed(&cmd.id, &review, |_, _| false).await,
            Err(Error::Access)
        ));
        assert_eq!(
            run.refuse_unconfirmed(&cmd.id, &review, |ticket, command| ticket.reviewer.as_str()
                == "operator-7"
                && command == &cmd)
                .await?,
            expected
        );
        assert_eq!(run.pending_review(&cmd.id).await?, None);
        let mut late = Memory::new(lab::connect().await, auth(&cmd)).await?;
        let Reply::Confirmed(evidence) = late.send(&cmd, &limit).await? else {
            panic!("no evidence")
        };
        assert_eq!(evidence.outcome(), expected);
        assert_eq!(run.resume(&cmd.id).await?, expected);
        let row = db
            .query_one(
                "SELECT (SELECT count(*) FROM memory_v1.review_log WHERE tenant=$1),
        (SELECT coalesce(sum(version),0)::bigint FROM memory_v1.preference WHERE tenant=$1)",
                &[&tenant],
            )
            .await?;
        assert_eq!(row.get::<_, i64>(0), i64::from(!committed));
        assert_eq!(row.get::<_, i64>(1), i64::from(committed));
    }
    Ok(())
}

#[tokio::test]
#[ignore = "run via sh tools/release/test-postgres.sh on a disposable database"]
async fn ordered_handoff() -> Result<()> {
    let _db = setup().await;
    let mut first = command("handoff");
    first.owner.subject = SubjectId::new("alex")?;
    let mut next = first.clone();
    next.expected = Version::INITIAL.next()?;
    next.id = OperationId::new("next")?;
    let scope = scope();
    let mut driver = worker(&first).await?;
    let mut run = driver.within(&scope);
    run.propose(&first).await?;
    run.approve(&first).await?;
    run.propose_after(&next, &first.id).await?;
    run.approve(&next).await?;
    Ok(())
}

#[cfg(feature = "pool")]
#[tokio::test]
#[ignore = "uses the disposable database"]
async fn lease_wait_obeys_deadline_and_returns_capacity() -> Result<()> {
    let _db = setup().await;
    let mut config = std::env::var("HYBRID_TEST_DSN")
        .unwrap()
        .parse::<tokio_postgres::Config>()?;
    config.password(std::env::var("PGPASSWORD").unwrap());
    let pool = hybrid_postgres::runtime::MemoryPool::new(
        config,
        tokio_postgres::NoTls,
        std::num::NonZeroUsize::MIN,
    )?;
    let cmd = command("checkout");
    let held = pool.worker(&scope(), auth(&cmd)).await?;
    let short = Runtime::serial().scope(Duration::from_millis(50));
    assert!(matches!(
        pool.worker(&short, auth(&cmd)).await,
        Err(Error::Runtime(RuntimeError::Deadline))
    ));
    drop(held);
    pool.check(&scope()).await?;
    pool.close();
    assert!(matches!(pool.check(&scope()).await, Err(Error::Pool(_))));
    Ok(())
}

#[cfg(feature = "billing")]
#[tokio::test]
#[ignore = "uses the disposable database"]
async fn paid_phase_survives_abandoned_dispatch_and_cannot_spend_twice() -> Result<()> {
    use hybrid::{
        model::{Budget, MicroUsd, Response, Tariff, Tokens},
        Limits, Outcome, Proposal, Run,
    };
    use hybrid_postgres::runtime::{MemoryPool, ModelSpend};
    use hybrid_runtime::Decision;
    let db = setup().await;
    let mut config = std::env::var("HYBRID_TEST_DSN")
        .unwrap()
        .parse::<tokio_postgres::Config>()?;
    config.password(std::env::var("PGPASSWORD").unwrap());
    let pool = MemoryPool::new(
        config.clone(),
        tokio_postgres::NoTls,
        std::num::NonZeroUsize::MIN,
    )?;
    pool.install_ledger(&scope()).await?;
    db.batch_execute("INSERT INTO hybrid_v1.model_credit VALUES('credits','one',20)")
        .await?;
    let cmd = command("credits");
    let ledger = pool.ledger(auth(&cmd));
    let budget = Budget {
        ceiling: MicroUsd(10),
        tariff: Tariff {
            input: MicroUsd(1000),
            output: MicroUsd(1000),
        },
        limit: Tokens {
            input: 8,
            output: 2,
        },
        timeout: Duration::from_secs(2),
    };
    // Explicitly drop the future after dispatch starts, exactly as with a lost request.
    let entered = Notify::new();
    let limit = scope();
    let dispatch = ledger.execute(&limit, &cmd.id, budget, |_| async {
        entered.notify_one();
        std::future::pending::<std::result::Result<Decision<(), (), ()>, RuntimeError>>().await
    });
    tokio::select! {_=dispatch=>panic!("cannot finish"),_=entered.notified()=>()}
    pool.close();
    let pool = MemoryPool::new(config, tokio_postgres::NoTls, std::num::NonZeroUsize::MIN)?;
    let ledger = pool.ledger(auth(&cmd));
    let held = Some(ModelSpend::Held(MicroUsd(10)));
    assert_eq!(ledger.spend(&limit, &cmd.id).await?, held);
    async fn forbidden(_: Budget) -> std::result::Result<Decision<(), (), ()>, RuntimeError> {
        panic!("duplicate or overdraw sent a request")
    }
    assert!(matches!(
        ledger.execute(&limit, &cmd.id, budget, forbidden).await,
        Err(Error::Stale)
    ));
    let second = OperationId::new("second")?;
    let request = &limit;
    let decision = ledger
        .execute(&limit, &second, budget, |funds| async move {
            let mut run: Run<(), (), ()> = Run::new(
                Limits {
                    decisions: 1,
                    reads: 1,
                    models: 1,
                },
                [()],
                |_, _| true,
            );
            let turns = request
                .consult_io(
                    &mut run,
                    funds,
                    |_, _, _| async {
                        Response::Answer {
                            proposal: Proposal::Finish(()),
                            usage: Some(Tokens {
                                input: 2,
                                output: 1,
                            }),
                        }
                    },
                    |_| async { panic!("unexpected read") },
                )
                .await?;
            Ok(Decision {
                turns,
                outcome: run.outcome().clone(),
            })
        })
        .await?;
    assert_eq!(decision.outcome, Outcome::Finished(()));
    assert_eq!(
        ledger.spend(&limit, &second).await?,
        Some(ModelSpend::Settled(MicroUsd(3)))
    );
    let third = OperationId::new("third")?;
    assert!(matches!(
        ledger.execute(&limit, &third, budget, forbidden).await,
        Err(Error::Access)
    ));
    assert_eq!(ledger.spend(&limit, &third).await?, None);
    let balance: i64 = db
        .query_one(
            "SELECT available FROM hybrid_v1.model_credit WHERE tenant='credits'",
            &[],
        )
        .await?
        .get(0);
    assert_eq!(balance, 7);
    Ok(())
}

#[tokio::test]
#[ignore = "uses the disposable database"]
async fn cached_candidates_are_never_dispatch_rights() -> Result<()> {
    let db = setup().await;
    let limit = scope();
    for (tenant, stop_at) in [
        ("cancel-before", Phase::Proposed),
        ("cancel-after", Phase::Ready),
        ("other-commit", Phase::Applied),
    ] {
        let cmd = command(tenant);
        let mut a = worker(&cmd).await?;
        let mut b = worker(&cmd).await?;
        let mut local = a.within(&limit);
        let mut concurrent = b.within(&limit);
        local.propose(&cmd).await?;
        if stop_at == Phase::Proposed {
            concurrent.cancel(&cmd.id).await?;
            assert_eq!(local.approve(&cmd).await?, Phase::Cancelled);
        } else {
            local.approve(&cmd).await?;
            if stop_at == Phase::Applied {
                assert_eq!(concurrent.resume(&cmd.id).await?, Phase::Applied);
            } else {
                concurrent.cancel(&cmd.id).await?;
            }
        }
        let applied = stop_at == Phase::Applied;
        assert_eq!(
            local.resume(&cmd.id).await?,
            if applied {
                Phase::Applied
            } else {
                Phase::Cancelled
            }
        );
        let row = db
            .query_one(
                "SELECT count(*) FROM hybrid_v1.history WHERE tenant=$1 AND event=2",
                &[&tenant],
            )
            .await?;
        assert_eq!(row.get::<_, i64>(0), i64::from(applied));
    }
    Ok(())
}

#[cfg(feature = "pool")]
#[tokio::test]
#[ignore = "uses the disposable database"]
async fn journal_stays_single_connection_until_delivery() -> Result<()> {
    use hybrid_postgres::runtime::MemoryPool;
    let admin = setup().await;
    let mut config = std::env::var("HYBRID_TEST_DSN")
        .unwrap()
        .parse::<tokio_postgres::Config>()?;
    config
        .password(std::env::var("PGPASSWORD").unwrap())
        .application_name("journal-only-test");
    let pool = MemoryPool::new(config, tokio_postgres::NoTls, std::num::NonZeroUsize::MIN)?;
    let cmd = command("journal-only");
    let account = pool.bind(auth(&cmd));
    let sessions = || async {
        admin
            .query_one(
                "SELECT count(*) FROM pg_stat_activity WHERE application_name='journal-only-test'",
                &[],
            )
            .await
            .unwrap()
            .get::<_, i64>(0)
    };
    assert_eq!(account.propose(&scope(), &cmd).await?, Phase::Proposed);
    assert_eq!(account.approve(&scope(), &cmd).await?, Phase::Ready);
    assert_eq!(account.phase(&scope(), &cmd.id).await?, Phase::Ready);
    assert_eq!(account.pending_review(&scope(), &cmd.id).await?, None);
    assert_eq!(sessions().await, 1);
    assert_eq!(account.resume(&scope(), &cmd.id).await?, Phase::Applied);
    assert_eq!(sessions().await, 2);
    pool.close();
    Ok(())
}

#[cfg(feature = "pool")]
#[tokio::test]
#[ignore = "uses the disposable database"]
async fn pooled_approval_requires_the_whole_durable_proposal() -> Result<()> {
    use hybrid_postgres::runtime::MemoryPool;
    let admin = setup().await;
    let mut config = std::env::var("HYBRID_TEST_DSN")
        .unwrap()
        .parse::<tokio_postgres::Config>()?;
    config.password(std::env::var("PGPASSWORD").unwrap());
    let pool = MemoryPool::new(config, tokio_postgres::NoTls, 2.try_into().unwrap())?;
    let cmd = command("pooled-cas");
    let account = pool.bind(auth(&cmd));
    let limit = scope();
    assert!(matches!(
        account.approve(&limit, &cmd).await,
        Err(Error::Missing)
    ));
    account.propose(&limit, &cmd).await?;
    let mut wrong = cmd.clone();
    wrong.change.language = Language::Python;
    assert!(matches!(
        account.approve(&limit, &wrong).await,
        Err(Error::Mismatch)
    ));
    wrong = cmd.clone();
    wrong.expires_at += Duration::from_secs(1);
    assert!(matches!(
        account.approve(&limit, &wrong).await,
        Err(Error::Mismatch)
    ));
    wrong = cmd.clone();
    wrong.owner.subject = SubjectId::new("other")?;
    assert!(matches!(
        account.approve(&limit, &wrong).await,
        Err(Error::Access)
    ));
    assert_eq!(account.phase(&limit, &cmd.id).await?, Phase::Proposed);
    let second = scope();
    let (a, b) = tokio::join!(
        account.approve(&limit, &cmd),
        account.approve(&second, &cmd)
    );
    assert_eq!((a?, b?), (Phase::Ready, Phase::Ready));
    let count: i64 = admin
        .query_one(
            "SELECT count(*) FROM hybrid_v1.history WHERE tenant='pooled-cas' AND event=1",
            &[],
        )
        .await?
        .get(0);
    assert_eq!(count, 1);
    account.cancel(&limit, &cmd.id).await?;
    assert_eq!(account.approve(&limit, &cmd).await?, Phase::Cancelled);
    assert_eq!(account.resume(&limit, &cmd.id).await?, Phase::Cancelled);
    pool.close();
    Ok(())
}

#[tokio::test]
#[ignore = "uses the disposable database"]
async fn receipt_reservation_serializes_first_and_subsequent_writers() -> Result<()> {
    let db = setup().await;
    let mut cmd = command("contended");
    let mut a = Memory::new(lab::connect().await, auth(&cmd)).await?;
    let mut b = Memory::new(lab::connect().await, auth(&cmd)).await?;
    let limit = scope();
    for round in 0..8 {
        cmd.id = OperationId::new(format!("left-{round}"))?;
        let mut other = cmd.clone();
        other.id = OperationId::new(format!("right-{round}"))?;
        let (first, second) = tokio::join!(a.send(&cmd, &limit), b.send(&other, &limit));
        let (Reply::Confirmed(one), Reply::Confirmed(two)) = (first?, second?) else {
            panic!("missing receipts")
        };
        assert!(matches!(
            (one.outcome(), two.outcome()),
            (Phase::Applied, Phase::Conflict) | (Phase::Conflict, Phase::Applied)
        ));
        // A duplicate must use the original receipt even after the version has changed.
        let Reply::Confirmed(replayed) = b.send(&cmd, &limit).await? else {
            panic!("duplicate lost")
        };
        assert_eq!(replayed, one);
        cmd.expected = cmd.expected.next()?;
    }
    let row = db.query_one("SELECT version, (SELECT count(*) FROM memory_v1.receipt WHERE tenant='contended') FROM memory_v1.preference WHERE tenant='contended'", &[]).await?;
    assert_eq!((row.get::<_, i64>(0), row.get::<_, i64>(1)), (8, 16));
    Ok(())
}

#[tokio::test]
#[ignore = "uses the disposable database"]
async fn existing_preference_only_commits_the_winning_receipt() -> Result<()> {
    let db = setup().await;
    let mut cmd = command("winner");
    let mut left = Memory::new(lab::connect().await, auth(&cmd)).await?;
    let mut right = Memory::new(lab::connect().await, auth(&cmd)).await?;
    let limit = scope();
    left.send(&cmd, &limit).await?;
    cmd.id = OperationId::new("next")?;
    cmd.expected = cmd.expected.next()?;
    cmd.change.language = Language::Go;
    let (a, b) = tokio::join!(left.send(&cmd, &limit), right.send(&cmd, &limit));
    let (Reply::Confirmed(one), Reply::Confirmed(two)) = (a?, b?) else {
        panic!("both callers must receive the same receipt")
    };
    assert_eq!(one, two);
    assert_eq!(one.outcome(), Phase::Applied);
    assert_eq!(one.version().value(), 2);
    cmd.change.language = Language::Python;
    assert!(matches!(
        right.send(&cmd, &limit).await,
        Err(Error::Mismatch)
    ));
    cmd.id = OperationId::new("overflow")?;
    cmd.expected = Version::try_from(i64::MAX)?;
    let Reply::Confirmed(conflict) = left.send(&cmd, &limit).await? else {
        panic!("missing conflict")
    };
    assert_eq!(conflict.outcome(), Phase::Conflict);
    cmd.id = OperationId::new("expired")?;
    cmd.expected = one.version();
    cmd.expires_at = SystemTime::UNIX_EPOCH + Duration::from_secs(1);
    let Reply::Confirmed(denied) = right.send(&cmd, &limit).await? else {
        panic!("missing denial")
    };
    assert_eq!(denied.outcome(), Phase::Denied);
    let row = db.query_one("SELECT version, language, (SELECT count(*) FROM memory_v1.receipt WHERE tenant='winner') FROM memory_v1.preference WHERE tenant='winner'", &[]).await?;
    assert_eq!(
        (
            row.get::<_, i64>(0),
            row.get::<_, &str>(1),
            row.get::<_, i64>(2)
        ),
        (2, "GO", 4)
    );
    Ok(())
}

#[tokio::test]
#[ignore = "uses the disposable database"]
async fn revoke_while_waiting_for_row_lock_rolls_back_receipt_and_effect() -> Result<()> {
    use std::sync::atomic::{AtomicBool, Ordering};
    let mut db = setup().await;
    let mut cmd = command("revoke-locked");
    let allowed = Arc::new(AtomicBool::new(true));
    let permission = allowed.clone();
    let access = Authority::new(cmd.owner.clone(), move || {
        if permission.load(Ordering::SeqCst) {
            Access::Write
        } else {
            Access::Read
        }
    });
    let client = lab::connect().await;
    let pid: i32 = client
        .query_one("SELECT pg_backend_pid()", &[])
        .await?
        .get(0);
    let mut recipient = Memory::new(client, access).await?;
    recipient.send(&cmd, &scope()).await?;
    cmd.id = OperationId::new("pending")?;
    cmd.expected = cmd.expected.next()?;
    cmd.change.language = Language::Go;
    let tx = db.transaction().await?;
    tx.query_one(
        "SELECT version FROM memory_v1.preference WHERE tenant='revoke-locked' FOR UPDATE",
        &[],
    )
    .await?;
    let limit = scope();
    let release = async {
        loop {
            let row = tx
                .query_one(
                    "SELECT pg_backend_pid() = ANY(pg_blocking_pids($1))",
                    &[&pid],
                )
                .await
                .unwrap();
            if row.get::<_, bool>(0) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        allowed.store(false, Ordering::SeqCst);
        tx.commit().await.unwrap();
    };
    let (result, observed) = tokio::join!(
        recipient.send(&cmd, &limit),
        tokio::time::timeout(Duration::from_secs(3), release)
    );
    observed.expect("did not observe the lock wait");
    assert!(matches!(result, Err(Error::Access)));
    assert!(recipient.lookup(&cmd).await?.is_none());
    let row = db
        .query_one(
            "SELECT version, language FROM memory_v1.preference WHERE tenant='revoke-locked'",
            &[],
        )
        .await?;
    assert_eq!((row.get::<_, i64>(0), row.get::<_, &str>(1)), (1, "RUST"));
    Ok(())
}
