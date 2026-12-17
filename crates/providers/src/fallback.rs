//! Keep adapter retries inside the worker's authorization boundary without
//! putting worker state into a provider or its serialized configuration.
use std::sync::Arc;
use tokio::sync::Notify;

#[derive(Default)]
struct Gate {
    requested: Notify,
    granted: Notify,
}

tokio::task_local! {
    static GATE: Arc<Gate>;
}

/// The adapter is suspended at each retry. A refusal drops the suspended
/// future and returns the caller's original error without sending again.
pub async fn guard<T, S, E, F>(
    request: impl Future<Output = T>,
    mut state: S,
    mut authorize: impl FnMut(S) -> F,
) -> Result<(S, T), E>
where
    F: Future<Output = Result<S, E>>,
{
    let gate = Arc::new(Gate::default());
    let request = GATE.scope(Arc::clone(&gate), request);
    tokio::pin!(request);
    loop {
        tokio::select! {
            result=&mut request=>return Ok((state,result)),
            ()=gate.requested.notified()=>{
                state=authorize(state).await?;
                gate.granted.notify_one();
            }
        }
    }
}

pub(crate) async fn before_retry() {
    if let Ok(gate) = GATE.try_with(Arc::clone) {
        gate.requested.notify_one();
        gate.granted.notified().await;
    }
}
