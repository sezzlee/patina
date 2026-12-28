use patina_contracts::ApplicationId;
use uuid::Uuid;

pub(crate) enum ModelCall {
    CancelRequested,
    FenceLost,
    DeadlineExceeded,
}

#[derive(Clone, Copy)]
pub struct ModelCallId {
    pub(crate) application_id: ApplicationId,
    pub(crate) id: Uuid,
    pub previous_prefix_bytes: Option<i64>,
}
