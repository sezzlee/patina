use uuid::Uuid;

use super::LEASE_SLICE_MS;
use crate::run::{claim::ClaimedRun, fence::RunFence};

/// A reservation for the next fence. The run remains queued or parked until claim.
#[derive(Clone)]
pub struct BoxCandidate {
    pub identity: RunFence,
    pub preparation_id: Uuid,
    pub deadline_ms: Option<i32>,
    pub execution_deadline_at: Option<chrono::DateTime<chrono::Utc>>,
    pub network_hosts: Vec<String>,
    pub session_box: Option<Box<crate::session::session_boxes::Reservation>>,
}

/// What the worker's launcher can host right now.
#[derive(Clone, Copy, Debug)]
pub struct BoxHosting {
    pub max_lifetime_ms: i64,
    pub named_network: bool,
}

pub(crate) enum BoxDispatch {
    Unavailable,
    Available(BoxHosting),
    AvailableWithSession(BoxHosting, crate::session::session_boxes::SessionBoxHost),
    Ready(BoxCandidate),
}

impl BoxDispatch {
    pub(crate) fn max_lifetime_ms(&self) -> Option<i64> {
        match self {
            Self::Unavailable => None,
            Self::Available(hosting) | Self::AvailableWithSession(hosting, _) => {
                Some(hosting.max_lifetime_ms)
            }
            // The box was leased until this deadline, so the run fits whatever time is left.
            Self::Ready(candidate) if candidate.execution_deadline_at.is_some() => Some(i64::MAX),
            Self::Ready(candidate) => {
                Some(i64::from(candidate.deadline_ms.unwrap_or(LEASE_SLICE_MS)))
            }
        }
    }

    pub(crate) fn named_network(&self) -> bool {
        match self {
            Self::Unavailable => false,
            Self::Available(hosting) | Self::AvailableWithSession(hosting, _) => {
                hosting.named_network
            }
            Self::Ready(candidate) => !candidate.network_hosts.is_empty(),
        }
    }

    /// A ready box already carries the run's hosts, so it accepts exactly those.
    pub(crate) fn hosts_allowed(&self, hosts: &[String]) -> bool {
        match self {
            Self::Unavailable => false,
            Self::Available(hosting) | Self::AvailableWithSession(hosting, _) => {
                hosting.named_network || hosts.is_empty()
            }
            Self::Ready(candidate) => candidate.network_hosts == hosts,
        }
    }

    pub(crate) fn ready(&self) -> Option<&BoxCandidate> {
        match self {
            Self::Ready(candidate) => Some(candidate),
            _ => None,
        }
    }

    pub(crate) fn session_host(&self) -> Option<&crate::session::session_boxes::SessionBoxHost> {
        match self {
            Self::AvailableWithSession(_, host) => Some(host),
            _ => None,
        }
    }
}

pub enum Dispatch {
    Idle,
    Claimed(Box<ClaimedRun>),
    PrepareBox(BoxCandidate),
}
