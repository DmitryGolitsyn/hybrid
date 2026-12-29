#[path = "../examples/support/mod.rs"]
mod support;
use hybrid::delivery::Recipient;
use hybrid_postgres::{
    memory::{Language, Memory, Preference},
    Access, Authority, Command, Error, OperationId, Owner, Phase, Reply, Result, SubjectId,
    TenantId, Version,
};
use std::{
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Barrier,
    },
    thread,
    time::{Duration, SystemTime},
};

fn command(tenant: &str) -> Command<Preference> {
    Command {
        id: OperationId::new("stable").unwrap(),
        owner: Owner {
            tenant: TenantId::new(tenant).unwrap(),
            subject: SubjectId::new("alex").unwrap(),
        },
        expected: Version::INITIAL,
        change: Preference {
            language: Language::Rust,
        },
        expires_at: SystemTime::now() + Duration::from_secs(300),
    }
}
#[test]
fn validate_at_the_boundary() {
    for invalid in ["", " space", "trailing ", "nul\0id"] {
        assert!(OperationId::new(invalid).is_err());
        assert!(SubjectId::new(invalid).is_err());
        assert!(TenantId::new(invalid).is_err());
    }
    assert!(Version::try_from(-1).is_err());
    assert!(Version::try_from(i64::MAX).unwrap().next().is_err());
    let json = serde_json::to_string(&command("one")).unwrap();
    assert!(serde_json::from_str::<Command<Preference>>(&json.replace("stable", " ")).is_err());
}
#[test]
#[ignore = "uses the disposable database"]
fn revocation_and_cancellation() -> Result<()> {
    let mut cmd = command("access");
    let can_write = Arc::new(AtomicBool::new(true));
    let granted = can_write.clone();
    let auth = Authority::new(cmd.owner.clone(), move || {
        if granted.load(Ordering::SeqCst) {
            Access::Write
        } else {
            Access::Read
        }
    });
    let mut driver = support::worker(auth);
    assert_eq!(driver.propose(&cmd)?, Phase::Proposed);
    let mut other = cmd.clone();
    other.change.language = Language::Python;
    assert!(matches!(driver.approve(&other), Err(Error::Mismatch)));
    assert!(matches!(driver.propose(&other), Err(Error::Mismatch)));
    driver.approve(&cmd)?;
    can_write.store(false, Ordering::SeqCst);
    assert_eq!(driver.resume(&cmd.id)?, Phase::Denied);
    can_write.store(true, Ordering::SeqCst);
    cmd.id = OperationId::new("cancelled")?;
    driver.propose(&cmd)?;
    driver.approve(&cmd)?;
    assert_eq!(driver.cancel(&cmd.id)?, Phase::Cancelled);
    assert_eq!(driver.resume(&cmd.id)?, Phase::Cancelled);
    assert_eq!(driver.next_due()?, None);
    let mut stranger = cmd.owner.clone();
    stranger.subject = SubjectId::new("other")?;
    let mut reader = support::worker(Authority::new(stranger, || Access::Read));
    assert!(matches!(reader.resume(&cmd.id), Err(Error::Access)));
    cmd.id = OperationId::new("expired")?;
    cmd.expires_at = SystemTime::UNIX_EPOCH;
    assert!(matches!(driver.propose(&cmd), Err(Error::Access)));
    Ok(())
}
#[test]
#[ignore = "uses the disposable database"]
fn concurrent_workers_and_duplicate_receipts() -> Result<()> {
    let mut cmd = command("concurrent");
    let auth = Authority::new(cmd.owner.clone(), || Access::Write);
    let mut driver = support::worker(auth.clone());
    driver.propose(&cmd)?;
    driver.approve(&cmd)?;
    let gate = Barrier::new(8);
    thread::scope(|scope| {
        for _ in 0..8 {
            scope.spawn(|| {
                let mut runner = support::worker(auth.clone());
                gate.wait();
                match runner.resume(&cmd.id) {
                    Ok(Phase::Applied | Phase::Review | Phase::Unknown | Phase::Sending)
                    | Err(Error::Stale) => (),
                    result => panic!("unexpected competing result: {result:?}"),
                }
            });
        }
    });
    assert_eq!(driver.resume(&cmd.id)?, Phase::Applied);
    let mut db = support::connect();
    let count: i64 = db
        .query_one(
            "SELECT count(*) FROM hybrid_v1.history WHERE tenant='concurrent' AND event=2",
            &[],
        )?
        .try_get(0)?;
    assert_eq!(count, 1);
    let mut target = Memory::new(support::connect(), auth)?;
    for _ in 0..8 {
        let Reply::Confirmed(previous) = target.send(&cmd)? else {
            panic!("missing receipt")
        };
        assert_eq!(previous.version(), Version::INITIAL.next()?);
    }
    cmd.id = OperationId::new("stale")?;
    driver.propose(&cmd)?;
    driver.approve(&cmd)?;
    assert_eq!(driver.resume(&cmd.id)?, Phase::Conflict);
    Ok(())
}

#[test]
#[ignore = "uses the disposable database"]
fn failed_history_is_atomic() -> Result<()> {
    let cmd = command("rollback");
    let auth = Authority::new(cmd.owner.clone(), || Access::Write);
    let mut driver = support::worker(auth);
    driver.propose(&cmd)?;
    driver.approve(&cmd)?;
    let mut admin = support::connect();
    admin.batch_execute("ALTER TABLE hybrid_v1.history ADD CONSTRAINT no_claim CHECK (tenant<>'rollback' OR event<>2)")?;
    assert!(matches!(driver.resume(&cmd.id), Err(Error::Database(_))));
    assert_eq!(driver.phase(&cmd.id)?, Phase::Ready);
    admin.batch_execute("ALTER TABLE hybrid_v1.history DROP CONSTRAINT no_claim")?;
    assert_eq!(driver.resume(&cmd.id)?, Phase::Applied);
    Ok(())
}

/// The recipient has committed, but its receipt is temporarily invisible.
struct DelayedReceipt(Memory);
impl Recipient<Command<Preference>, hybrid_postgres::Receipt<Preference>, Error>
    for DelayedReceipt
{
    fn send(
        &mut self,
        cmd: &Command<Preference>,
    ) -> Result<Reply<hybrid_postgres::Receipt<Preference>>> {
        self.0.send(cmd)?;
        Ok(Reply::Lost)
    }
    fn lookup(
        &mut self,
        _: &Command<Preference>,
    ) -> Result<Option<hybrid_postgres::Receipt<Preference>>> {
        Ok(None)
    }
}

#[test]
#[ignore = "uses the disposable database"]
fn ordered_resume_preserves_dependents_until_a_receipt_is_visible() -> Result<()> {
    use hybrid_postgres::{Execution, SequenceStep};
    let mut cmd = command("ordered");
    let auth = Authority::new(cmd.owner.clone(), || Access::Write);
    let mut pending = Execution::new(
        support::connect(),
        auth.clone(),
        DelayedReceipt(Memory::new(support::connect(), auth.clone())?),
    )?;
    let mut sequence = Vec::new();
    for index in 0..30 {
        cmd.id = OperationId::new(format!("op-{index}"))?;
        cmd.expected = Version::try_from(index)?;
        pending.propose(&cmd)?;
        pending.approve(&cmd)?;
        sequence.push(cmd.id.clone());
    }
    assert_eq!(pending.resume(&sequence[0])?, Phase::Unknown);
    assert_eq!(pending.resume(&sequence[0])?, Phase::Review);
    drop(pending);
    let mut restarted = support::worker(auth);
    for pair in sequence.windows(2) {
        assert!(matches!(
            restarted.resume_after(&pair[1], &pair[0])?,
            SequenceStep::Blocked {
                predecessor: Phase::Review | Phase::Ready
            }
        ));
        assert_eq!(restarted.phase(&pair[1])?, Phase::Ready);
    }
    assert_eq!(restarted.resume(&sequence[0])?, Phase::Applied);
    assert!(matches!(
        restarted.resume_after(&sequence[2], &sequence[0]),
        Err(Error::Mismatch)
    ));
    for pair in sequence.windows(2) {
        assert_eq!(
            restarted.resume_after(&pair[1], &pair[0])?,
            SequenceStep::Resumed(Phase::Applied)
        );
    }
    let mut db = support::connect();
    let stats = db.query_one(
        "SELECT version,(SELECT count(*) FROM hybrid_v1.history WHERE tenant='ordered' AND event=2)
        FROM memory_v1.preference WHERE tenant='ordered'",
        &[],
    )?;
    assert_eq!((stats.get::<_, i64>(0), stats.get::<_, i64>(1)), (30, 30));
    Ok(())
}
