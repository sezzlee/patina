use std::{
    collections::HashMap,
    env,
    sync::{Arc, Mutex},
    time::Duration,
};

use patina_contracts::RunId;
use sqlx::postgres::PgListener;
use thiserror::Error;
use tokio::sync::watch;
use uuid::Uuid;

pub const BOX_CAPACITY: &str = "patina_box_capacity";
pub const WORKFLOW: &str = "patina_workflow";
pub const DISPATCH: &str = "patina_dispatch";
pub const RUN_CANCEL: &str = "patina_run_cancel";
pub const RUN_EVENT: &str = "patina_run_event";

#[derive(Debug, Error)]
#[error("invalid {0} setting")]
pub struct ListenConfigError(&'static str);

pub fn listen_url(database_url: &str) -> Result<Option<String>, ListenConfigError> {
    match env::var("DATABASE_LISTEN").as_deref() {
        Ok("off") => return Ok(None),
        Ok("on") | Err(env::VarError::NotPresent) => {}
        _ => return Err(ListenConfigError("DATABASE_LISTEN")),
    }
    match env::var("DATABASE_LISTEN_URL") {
        Ok(url) if !url.is_empty() => Ok(Some(url)),
        Err(env::VarError::NotPresent) => Ok(Some(database_url.to_owned())),
        _ => Err(ListenConfigError("DATABASE_LISTEN_URL")),
    }
}

pub enum Notification {
    Connected,
    BoxCapacity,
    Workflow(Option<RunId>),
    Dispatch,
    RunCancel(RunId),
    RunEvent(RunId),
}

pub async fn listen(url: &str, channels: &[&str], mut handle: impl FnMut(Notification)) {
    loop {
        if receive(url, channels, &mut handle).await.is_err() {
            tracing::warn!("PostgreSQL notification listener disconnected or unavailable");
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

async fn receive(
    url: &str,
    channels: &[&str],
    handle: &mut impl FnMut(Notification),
) -> Result<(), sqlx::Error> {
    let mut listener = PgListener::connect(url).await?;
    listener.eager_reconnect(false);
    listener.listen_all(channels.iter().copied()).await?;
    handle(Notification::Connected);
    while let Some(notification) = listener.try_recv().await? {
        let signal = match notification.channel() {
            DISPATCH => Notification::Dispatch,
            BOX_CAPACITY => Notification::BoxCapacity,
            WORKFLOW if notification.payload().is_empty() => Notification::Workflow(None),
            RUN_CANCEL | RUN_EVENT | WORKFLOW => {
                let Ok(id) = Uuid::parse_str(notification.payload()) else {
                    continue;
                };
                if notification.channel() == WORKFLOW {
                    Notification::Workflow(Some(RunId(id)))
                } else if notification.channel() == RUN_CANCEL {
                    Notification::RunCancel(RunId(id))
                } else {
                    Notification::RunEvent(RunId(id))
                }
            }
            _ => continue,
        };
        handle(signal);
    }
    Ok(())
}

#[derive(Clone, Default)]
pub struct RunWakeups(Arc<Mutex<HashMap<RunId, watch::Sender<()>>>>);

impl RunWakeups {
    pub fn subscribe(&self, run_id: RunId) -> RunWake {
        let mut runs = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let receiver = runs
            .entry(run_id)
            .or_insert_with(|| watch::channel(()).0)
            .subscribe();
        RunWake {
            wakeups: self.clone(),
            run_id,
            receiver: Some(receiver),
        }
    }

    pub fn wake(&self, run_id: RunId) {
        let runs = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(sender) = runs.get(&run_id) {
            sender.send_replace(());
        }
    }

    pub fn wake_all(&self) {
        let runs = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for sender in runs.values() {
            sender.send_replace(());
        }
    }
}

pub struct RunWake {
    wakeups: RunWakeups,
    run_id: RunId,
    receiver: Option<watch::Receiver<()>>,
}

impl RunWake {
    pub async fn changed(&mut self) {
        if let Some(receiver) = &mut self.receiver {
            let _ = receiver.changed().await;
        }
    }
}

impl Drop for RunWake {
    fn drop(&mut self) {
        let mut runs = self
            .wakeups
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        drop(self.receiver.take());
        if runs
            .get(&self.run_id)
            .is_some_and(|sender| sender.receiver_count() == 0)
        {
            runs.remove(&self.run_id);
        }
    }
}

#[cfg(test)]
mod tests {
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
}
