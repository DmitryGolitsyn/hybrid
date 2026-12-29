#![cfg(feature = "tokio")]
use hybrid_runtime::{Component, Error, Runtime, RuntimeError, Team};
use std::{
    convert::Infallible,
    sync::{
        atomic::{AtomicUsize, Ordering::SeqCst},
        Arc,
    },
    time::Duration,
};

#[tokio::test]
async fn parallel_is_bounded_and_votes_are_stable() {
    let active = Arc::new(AtomicUsize::new(0));
    let peak = Arc::new(AtomicUsize::new(0));
    let mut team = Team::new().parallel(2.try_into().unwrap());
    for id in 0..6 {
        let (live, max) = (active.clone(), peak.clone());
        team = team.member(Component::new(move |()| {
            let (live, max) = (live.clone(), max.clone());
            async move {
                max.fetch_max(live.fetch_add(1, SeqCst) + 1, SeqCst);
                tokio::time::sleep(Duration::from_millis(if id == 0 { 30 } else { 1 })).await;
                live.fetch_sub(1, SeqCst);
                Ok::<_, Infallible>(id)
            }
        }));
    }
    let team = team.judge(async |(), votes| {
        assert_eq!(votes, vec![0, 1, 2, 3, 4, 5]);
        Ok::<_, Infallible>(votes[0])
    });
    assert_eq!(team.run(()).await.unwrap(), 0);
    assert_eq!(peak.load(SeqCst), 2);
    assert_eq!(active.load(SeqCst), 0);
}
#[tokio::test]
async fn sibling_failure_and_parent_deadline_cancel_pending_work() {
    let waiting = Component::new(|()| std::future::pending::<Result<(), Infallible>>());
    let fail = Component::new(async |()| Err::<(), _>(std::io::Error::other("fail")));
    let app = Team::new()
        .parallel(2.try_into().unwrap())
        .member(waiting.clone())
        .member(fail)
        .judge(async |(), _| -> Result<(), Infallible> { panic!() });
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(2), app.run(()))
            .await
            .unwrap(),
        Err(Error::Handler(_))
    ));
    let scope = Runtime::serial().scope(Duration::from_millis(10));
    let app = Team::new()
        .parallel(2.try_into().unwrap())
        .member(waiting.clone())
        .member(waiting)
        .judge(async |(), _| -> Result<(), Infallible> { panic!() });
    assert!(matches!(
        app.within(&scope, ()).await,
        Err(Error::Runtime(RuntimeError::Deadline))
    ));
}
