use std::env;
use tokio_postgres::{Client, Config, NoTls};
pub async fn connect() -> Client {
    assert!(
        env::var_os("HYBRID_LAB").is_some(),
        "run via sh tools/release/postgres.sh"
    );
    let mut config = env::var("HYBRID_TEST_DSN")
        .unwrap()
        .parse::<Config>()
        .unwrap();
    config.password(env::var("PGPASSWORD").unwrap());
    let (db, connection) = config.connect(NoTls).await.unwrap();
    tokio::spawn(async move {
        let _ = connection.await;
    });
    db.batch_execute("SET statement_timeout='5s'")
        .await
        .unwrap();
    db
}
