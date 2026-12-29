//! Grant consent explicitly and resume from a separate connection.
mod support;
use hybrid_postgres::{
    memory::{self, Language, Preference},
    Access, Authority, Command, OperationId, Owner, Phase, Result, SubjectId, TenantId, Version,
};
use std::time::{Duration, SystemTime};
fn main() -> Result<()> {
    let mut migration = support::connect();
    hybrid_postgres::install(&mut migration)?;
    memory::install(&mut migration)?;
    let owner = Owner {
        tenant: TenantId::new("demo")?,
        subject: SubjectId::new("alex")?,
    };
    let auth = Authority::new(owner.clone(), || Access::Write);
    let command = Command {
        id: OperationId::new("language-1")?,
        owner,
        expected: Version::INITIAL,
        change: Preference {
            language: Language::Rust,
        },
        expires_at: SystemTime::now() + Duration::from_secs(60),
    };
    let mut execution = memory::execution(support::connect(), support::connect(), auth.clone())?;
    execution.propose(&command)?;
    // Only after consent for this exact command.
    execution.approve(&command)?;
    drop(execution);
    let mut worker = support::worker(auth);
    let id = worker.next_due()?.expect("approved operation");
    assert_eq!(worker.resume(&id)?, Phase::Applied);
    assert_eq!(worker.resume(&id)?, Phase::Applied);
    assert!(worker.next_due()?.is_none());
    println!("Preference applied once after restart");
    Ok(())
}
