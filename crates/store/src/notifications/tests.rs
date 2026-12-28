use std::{
    future::Future,
    pin::pin,
    task::{Context, Waker},
};

use super::*;

#[test]
fn postgres_notifications_coalesce_and_route_run_wakes() {
    let wakeups = RunWakeups::default();
    let run = RunId(Uuid::from_u128(1));
    let mut first = wakeups.subscribe(run);
    let mut second = wakeups.subscribe(run);
    let mut other = wakeups.subscribe(RunId(Uuid::from_u128(2)));
    let mut context = Context::from_waker(Waker::noop());

    wakeups.wake(run);
    wakeups.wake(run);
    assert!(pin!(first.changed()).poll(&mut context).is_ready());
    assert!(pin!(first.changed()).poll(&mut context).is_pending());
    assert!(pin!(second.changed()).poll(&mut context).is_ready());
    assert!(pin!(other.changed()).poll(&mut context).is_pending());

    wakeups.wake_all();
    assert!(pin!(first.changed()).poll(&mut context).is_ready());
    assert!(pin!(second.changed()).poll(&mut context).is_ready());
    assert!(pin!(other.changed()).poll(&mut context).is_ready());
}
