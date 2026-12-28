use patina_contracts::RunStatus;

#[derive(Clone, Copy, sqlx::Type)]
#[sqlx(type_name = "run_status", rename_all = "snake_case")]
pub(crate) enum DbRunStatus {
    Queued,
    Running,
    #[sqlx(rename = "waiting_mcp_task")]
    Waiting,
    NeedsAttention,
    Succeeded,
    Failed,
    Cancelled,
}

impl From<DbRunStatus> for RunStatus {
    fn from(status: DbRunStatus) -> Self {
        match status {
            DbRunStatus::Queued => Self::Queued,
            DbRunStatus::Running => Self::Running,
            DbRunStatus::Waiting => Self::Waiting,
            DbRunStatus::NeedsAttention => Self::NeedsAttention,
            DbRunStatus::Succeeded => Self::Succeeded,
            DbRunStatus::Failed => Self::Failed,
            DbRunStatus::Cancelled => Self::Cancelled,
        }
    }
}

impl From<RunStatus> for DbRunStatus {
    fn from(status: RunStatus) -> Self {
        match status {
            RunStatus::Queued => Self::Queued,
            RunStatus::Running => Self::Running,
            RunStatus::Waiting => Self::Waiting,
            RunStatus::NeedsAttention => Self::NeedsAttention,
            RunStatus::Succeeded => Self::Succeeded,
            RunStatus::Failed => Self::Failed,
            RunStatus::Cancelled => Self::Cancelled,
        }
    }
}
