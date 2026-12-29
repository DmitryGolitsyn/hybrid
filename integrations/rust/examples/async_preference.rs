//! Run via sh tools/release/postgres.sh cargo run -p hybrid-postgres --example async_preference
mod lab;
use hybrid_postgres::{
    memory::{Language, Preference},
    runtime::{memory, Runtime},
    Access, Authority, Command, OperationId, Owner, Phase, Result, SubjectId, TenantId, Version,
};
use std::time::{Duration, SystemTime};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let mut admin = lab::connect().await;
    memory::install(&mut admin).await?;
    let owner = Owner {
        tenant: TenantId::new("demo-async")?,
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
    let scope = Runtime::serial().scope(Duration::from_secs(5));
    {
        let mut writer =
            memory::execution(lab::connect().await, lab::connect().await, auth.clone()).await?;
        let mut session = writer.within(&scope);
        session.propose(&command).await?;
        // В приложении это действие выполняется после согласия на конкретное изменение.
        assert_eq!(session.approve(&command).await?, Phase::Ready);
    }
    let mut worker = memory::execution(lab::connect().await, lab::connect().await, auth).await?;
    let mut retry = worker.within(&scope);
    assert_eq!(retry.resume(&command.id).await?, Phase::Applied);
    assert_eq!(retry.resume(&command.id).await?, Phase::Applied);
    let row = admin
        .query_one(
            "SELECT version, (SELECT count(*) FROM memory_v1.receipt WHERE tenant=$1)
         FROM memory_v1.preference WHERE tenant=$1 AND subject=$2",
            &[
                &command.owner.tenant.as_str(),
                &command.owner.subject.as_str(),
            ],
        )
        .await?;
    assert_eq!(row.get::<_, i64>(0), 1);
    assert_eq!(row.get::<_, i64>(1), 1);
    println!("Preference applied once after reconnect");
    Ok(())
}
