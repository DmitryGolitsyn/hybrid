use hybrid_host::{
    AskError, CleanupFailure, Host, Requests, Restart, Result, ShutdownFailure, Startup,
    WorkerContext, WorkerExit,
};
use hybrid_runtime::{Runtime, RuntimeError};
use std::{
    future::pending,
    num::NonZeroUsize,
    sync::{
        atomic::{AtomicUsize, Ordering::SeqCst},
        Arc,
    },
    time::Duration,
};
use tokio::sync::Notify;

#[tokio::test]
async fn request_contract_and_lifetime() -> Result {
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = calls.clone();
    let queue = Host::using(
        move |app| {
            app.requests(1.try_into()?, move |n: u32| {
                let counter = counter.clone();
                async move {
                    counter.fetch_add(1, SeqCst);
                    if n == 0 {
                        Err(std::io::Error::other("missing"))
                    } else {
                        Ok(n + 1)
                    }
                }
            })
        },
        async |queue: Requests<u32, u32, std::io::Error>| {
            let (a, b) = tokio::join!(queue.ask(1), queue.ask(2));
            assert_eq!((a?, b?), (2, 3));
            assert!(matches!(queue.ask(0).await, Err(AskError::Handler(_))));
            let cancelled = Runtime::serial().scope(Duration::from_secs(5));
            cancelled.cancel();
            assert!(matches!(
                queue.ask_within(&cancelled, 9).await,
                Err(AskError::NotSent(RuntimeError::Cancelled))
            ));
            Ok(queue)
        },
    )
    .await?;
    assert_eq!(calls.load(SeqCst), 3);
    assert!(matches!(queue.ask(1).await, Err(AskError::Closed)));
    Ok(())
}
#[tokio::test]
async fn accepted_cancel_and_full_queue() -> Result {
    let start = Arc::new(Notify::new());
    let ready = start.clone();
    Host::using(
        move |app| {
            app.requests(NonZeroUsize::MIN, move |n| {
                let ready = ready.clone();
                async move {
                    if n == 1 {
                        ready.notify_one();
                        pending::<()>().await;
                    }
                    Ok(n)
                }
            })
        },
        async move |queue: Requests<u8, u8>| {
            let scope = Runtime::serial().scope(Duration::from_secs(3));
            let active = queue.ask_within(&scope, 1);
            let control = async {
                start.notified().await;
                let queued = queue.ask(2);
                tokio::pin!(queued);
                tokio::select! {biased;
                _=&mut queued=>panic!("busy"),
                _=tokio::task::yield_now()=>()
                }
                assert!(matches!(queue.try_ask(3).await, Err(AskError::Full)));
                let short = Runtime::serial().scope(Duration::from_millis(5));
                assert!(matches!(
                    queue.ask_within(&short, 4).await,
                    Err(AskError::NotSent(RuntimeError::Deadline))
                ));
                scope.cancel();
                assert_eq!(queued.await.unwrap(), 2);
            };
            let (response, ()) = tokio::join!(active, control);
            assert!(matches!(
                response,
                Err(AskError::Interrupted(RuntimeError::Cancelled))
            ));
            Ok(())
        },
    )
    .await
}
#[tokio::test]
async fn expiry_drops_running_handler_and_does_not_retry() -> Result {
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    Host::using(
        move |app| {
            app.requests(NonZeroUsize::MIN, move |()| {
                count.fetch_add(1, SeqCst);
                pending()
            })
        },
        async |queue: Requests<(), ()>| {
            let scope = Runtime::serial().scope(Duration::from_millis(50));
            assert!(matches!(
                queue.ask_within(&scope, ()).await,
                Err(AskError::Interrupted(RuntimeError::Deadline))
            ));
            Ok(())
        },
    )
    .await?;
    assert_eq!(calls.load(SeqCst), 1);
    Ok(())
}
#[tokio::test]
async fn worker_and_resource_errors_survive_together() {
    let err = Host::new(|| async { Ok(()) })
        .bootstrap(async |app: &mut Startup, ()| {
            app.worker(async |_: WorkerContext| Err(std::io::Error::other("primary").into()))
                .named("index")
                .restart(Restart::bounded(
                    NonZeroUsize::MIN,
                    Duration::from_secs(2),
                    Duration::from_millis(1),
                )?);
            app.on_shutdown_named("db", || async {
                Err(std::io::Error::other("secondary").into())
            });
            Ok(())
        })
        .run_until(pending())
        .await
        .unwrap_err();
    let view = hybrid_host::Failure::inspect(&err);
    assert_eq!(view.find::<WorkerExit>().unwrap().attempts, 2);
    assert_eq!(
        view.find::<std::io::Error>().unwrap().to_string(),
        "primary"
    );
    assert_eq!(view.cleanup.len(), 1);
    let report = err.downcast_ref::<ShutdownFailure>().unwrap();
    let failure = report
        .primary
        .as_ref()
        .unwrap()
        .downcast_ref::<WorkerExit>()
        .unwrap();
    assert_eq!((failure.name, failure.attempts), ("index", 2));
    assert_eq!(failure.cause.to_string(), "primary");
    assert!(
        matches!(&report.cleanup[..],[CleanupFailure::Resource{name:"db",cause}] if cause.to_string()=="secondary")
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn saturated_requests_keep_correlation() -> Result {
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    Host::using(
        move |app| {
            app.requests(8.try_into()?, move |number| {
                count.fetch_add(1, SeqCst);
                std::future::ready(Ok(number))
            })
        },
        async |queue: Requests<usize, usize>| {
            let mut tasks = tokio::task::JoinSet::new();
            for client in 0..32 {
                let handle = queue.clone();
                tasks.spawn(async move {
                    for offset in 0..320 {
                        let id = 320 * client + offset;
                        assert_eq!(handle.ask(id).await.unwrap(), id);
                    }
                });
            }
            while let Some(done) = tasks.join_next().await {
                done?;
            }
            Ok(())
        },
    )
    .await?;
    assert_eq!(calls.load(SeqCst), 10240);
    Ok(())
}

#[tokio::test]
async fn scoped_calls_share_deadlines_and_distinguish_unknown_delivery() -> Result {
    use hybrid_host::Delivery;
    let entered = Arc::new(Notify::new());
    let signal = entered.clone();
    Host::using(
        move |app| {
            app.respond(NonZeroUsize::MIN, move |()| {
                signal.notify_one();
                pending::<()>()
            })
        },
        async move |queue| {
            let scope = Runtime::serial().scope(Duration::from_secs(3));
            let warehouse = queue.within(&scope);
            let interrupt = async {
                entered.notified().await;
                scope.cancel();
            };
            let (response, ()) = tokio::join!(warehouse.try_ask(()), interrupt);
            assert_eq!(response.unwrap_err().delivery(), Delivery::OutcomeUnknown);
            assert_eq!(
                warehouse.ask(()).await.unwrap_err().delivery(),
                Delivery::NotSubmitted
            );
            assert_eq!(
                warehouse.try_ask(()).await.unwrap_err().delivery(),
                Delivery::NotSubmitted
            );
            Ok(())
        },
    )
    .await
}

#[tokio::test]
async fn raw_application_rejections_keep_their_type() -> Result {
    use hybrid_host::Delivery;
    #[derive(Debug, PartialEq)]
    enum Rejection {
        SoldOut,
    }
    Host::using(
        |app| {
            app.requests_raw(NonZeroUsize::MIN, async |()| {
                Err::<(), _>(Rejection::SoldOut)
            })
        },
        async |queue| {
            let refusal = queue.ask(()).await.unwrap_err();
            assert_eq!(refusal.delivery(), Delivery::HandlerFailed);
            assert!(matches!(refusal, AskError::Handler(Rejection::SoldOut)));
            Ok(())
        },
    )
    .await
}
