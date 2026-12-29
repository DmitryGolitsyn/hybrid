#![cfg(feature = "tokio")]
use hybrid_runtime::{prelude::*, Limit, Runtime, RuntimeError};
use std::{
    convert::Infallible,
    future::pending,
    io,
    num::NonZeroUsize,
    sync::{Arc, Mutex},
    time::Duration,
};

fn serial() -> Policy {
    Policy::new(NonZeroUsize::MIN, Duration::from_secs(2))
}

#[tokio::test]
async fn one_capacity_across_team_projection_and_pipeline() {
    let policy = serial();
    let double = Component::pure(|n: u32| n * 2).policy(policy.clone());
    let positive = double.clone().validate(|_, answer| *answer > 0);
    let committee = Team::new()
        .policy(policy.clone())
        .member(double)
        .member(positive)
        .judge(|_, votes| async move { Ok::<_, Infallible>(votes.into_iter().sum::<u32>()) });
    let flow = committee.then(Component::pure(|n: u32| n.to_string()).policy(policy.clone()));
    assert_eq!(flow.within(&policy.scope(), 2).await.unwrap(), "8");
    assert!(matches!(flow.run(0).await, Err(Error::Rejected)));
    let no_votes = Team::<(), ()>::new().judge(|_, _| async { Ok::<_, Infallible>(()) });
    assert!(matches!(no_votes.run(()).await, Err(Error::EmptyTeam)));
}

#[tokio::test]
async fn busy_nested_component_never_queues_or_leaks_a_permit() {
    let policy = serial();
    let outer = serial();
    let member = Component::pure(|n: u32| n).policy(policy.clone());
    let pipeline = Component::pure(|n: u32| n)
        .policy(outer.clone())
        .then(member);
    let busy = policy.scope();
    busy.run(async {
        assert!(matches!(
            pipeline.run(5).await,
            Err(Error::Runtime(RuntimeError::Busy))
        ));
        assert_eq!(outer.scope().run(async { 1 }).await.unwrap(), 1);
    })
    .await
    .unwrap();
    assert_eq!(pipeline.run(5).await.unwrap(), 5);
}

#[tokio::test(start_paused = true)]
async fn deadlines_span_all_steps_and_parent_cancellation_stops_io() {
    let pause = Component::new(|value: u32| async move {
        tokio::time::sleep(Duration::from_millis(6)).await;
        Ok::<_, Infallible>(value)
    });
    let parent = Runtime::serial().scope(Duration::from_millis(10));
    assert!(matches!(
        pause.clone().then(pause).within(&parent, 1).await,
        Err(Error::Runtime(RuntimeError::Deadline))
    ));
    let policy = serial();
    let operation = Component::new(|()| pending::<io::Result<()>>()).policy(policy.clone());
    let scope = policy.scope();
    let (answer, _) = tokio::join!(operation.within(&scope, ()), async {
        tokio::task::yield_now().await;
        scope.cancel()
    });
    assert!(matches!(
        answer,
        Err(Error::Runtime(RuntimeError::Cancelled))
    ));
    assert!(policy.scope().run(async {}).await.is_ok());
}

#[tokio::test]
async fn handlers_propagate_causes_without_printing_private_data() {
    let task = Component::new(|()| async { Err::<(), _>(io::Error::other("sensitive")) });
    let error = task.run(()).await.unwrap_err();
    assert!(!error.to_string().contains("sensitive"));
    assert!(matches!(error,Error::Handler(e) if e.is::<io::Error>()));
}
#[derive(Clone)]
struct Start;
#[derive(Clone)]
struct Done;
#[tokio::test]
async fn events_have_fifo_fanout_and_report_missing_or_cyclic_routes() {
    let log = Arc::new(Mutex::new(Vec::new()));
    let mut app = App::new();
    assert!(matches!(app.emit(Start).await, Err(Error::NoSubscriber)));
    for index in 1..=2 {
        let record = log.clone();
        app.on::<Start>(move |_| {
            record.lock().unwrap().push(index);
            async { Ok::<_, Infallible>(Flow::emit(Done)) }
        });
    }
    let record = log.clone();
    app.on::<Done>(move |_| {
        record.lock().unwrap().push(3);
        async { Ok::<_, Infallible>(Flow::done()) }
    });
    app.emit(Start).await.unwrap();
    assert_eq!(*log.lock().unwrap(), [1, 2, 3, 3]);
    let mut cycle = App::new().policy(serial().deliveries(3.try_into().unwrap()));
    cycle.on::<Start>(|_| async { Ok::<_, Infallible>(Flow::emit(Start)) });
    assert!(matches!(
        cycle.emit(Start).await,
        Err(Error::Limit(Limit::Events))
    ));
}
