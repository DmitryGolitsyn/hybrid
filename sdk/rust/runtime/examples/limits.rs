//! A bad subscription cannot produce an infinite run.
use hybrid_runtime::{prelude::*, Limit, RuntimeError};
use std::{io, num::NonZeroU32, time::Duration};
#[derive(Clone)]
struct Refresh;
async fn repeat(_: Refresh) -> io::Result<Flow> {
    Ok(Flow::emit(Refresh))
}
#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Error> {
    let policy = Policy::new(4.try_into().unwrap(), Duration::from_secs(2))
        .deliveries(NonZeroU32::new(3).unwrap());
    let mut app = App::new().policy(policy.clone());
    app.on::<Refresh>(repeat);
    assert!(matches!(
        app.emit(Refresh).await,
        Err(Error::Limit(Limit::Events))
    ));
    let scope = policy.scope();
    scope.cancel();
    assert!(matches!(
        app.within(&scope, Refresh).await,
        Err(Error::Runtime(RuntimeError::Cancelled))
    ));
    Ok(())
}
