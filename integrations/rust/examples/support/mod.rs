use hybrid_postgres::{
    memory::{Memory, Preference},
    Authority, Execution,
};
use postgres::{Client, Config, NoTls};
use std::env;

pub fn connect() -> Client {
    assert!(
        env::var_os("HYBRID_LAB").is_some(),
        "run via sh tools/release/postgres.sh"
    );
    let mut config = env::var("HYBRID_TEST_DSN")
        .unwrap()
        .parse::<Config>()
        .unwrap();
    config.password(env::var("PGPASSWORD").unwrap());
    let mut db = config.connect(NoTls).unwrap();
    db.batch_execute("SET statement_timeout='5s'").unwrap();
    db
}
pub fn worker(auth: Authority) -> Execution<Preference, Memory> {
    let recipient = Memory::new(connect(), auth.clone()).unwrap();
    Execution::new(connect(), auth, recipient).unwrap()
}
