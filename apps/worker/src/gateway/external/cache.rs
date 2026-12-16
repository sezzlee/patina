use std::{
    collections::VecDeque,
    sync::{Arc, Mutex, PoisonError},
    time::Duration,
};

use patina_contracts::ApplicationId;
use patina_store::gateway::external::{LiveExternalServer, SelectedServer};
use patina_tools::mcp::{GatewayError, ToolList};
use serde_json::Value;
use sha2::{Digest, Sha256};
use tokio::{sync::Mutex as AsyncMutex, time::Instant};
use uuid::Uuid;

use super::{Credential, connection};

const CAPACITY: usize = 128;
const MAX_AGE: Duration = Duration::from_secs(300);

#[derive(PartialEq, Eq)]
pub(super) struct Key {
    application: ApplicationId,
    tenant: String,
    actor: String,
    server: Uuid,
    name: String,
    url: String,
    connection: Option<Uuid>,
    grant: Option<i32>,
    generation: Option<i32>,
    fingerprint: [u8; 32],
}

impl Key {
    pub(super) fn new(
        application: ApplicationId,
        selected: &SelectedServer,
        server: &LiveExternalServer,
        credential: &Credential,
    ) -> Self {
        Self {
            application,
            tenant: selected.tenant_id.clone(),
            actor: selected.actor_id.clone(),
            server: server.server_id,
            name: server.name.clone(),
            url: server.url.clone(),
            connection: connection(server),
            grant: server.grant_generation,
            generation: credential.token_generation,
            fingerprint: Sha256::digest(credential.token.as_bytes()).into(),
        }
    }
}

#[derive(Clone)]
pub(super) struct Listing {
    pub tools: Vec<(String, Value)>,
    pub resources: bool,
}

type Slot = Arc<AsyncMutex<Option<(Instant, Listing)>>>;

#[derive(Default)]
pub(crate) struct ToolLists(Mutex<VecDeque<(Key, Slot)>>);

impl ToolLists {
    fn slot(&self, key: Key) -> Slot {
        let mut entries = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let slot = entries
            .iter()
            .position(|(k, _)| k == &key)
            .and_then(|index| entries.remove(index))
            .map(|(_, slot)| slot)
            .unwrap_or_default();
        entries.push_front((key, Arc::clone(&slot)));
        entries.truncate(CAPACITY);
        slot
    }

    pub(in crate::gateway) fn watch(
        self: &Arc<Self>,
        session: &patina_tools::mcp::Session,
        application: ApplicationId,
        server: Uuid,
    ) {
        let lists = Arc::clone(self);
        session.on_tools_changed(move || lists.invalidate(application, server));
    }

    pub(super) fn invalidate(&self, application: ApplicationId, server: Uuid) {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .retain(|(key, _)| key.application != application || key.server != server);
    }

    pub(super) async fn get(
        &self,
        key: Key,
        fetch: impl Future<Output = Result<(ToolList, bool), GatewayError>>,
    ) -> Result<Listing, GatewayError> {
        let slot = self.slot(key);
        let mut cached = slot.lock().await;
        let now = Instant::now();
        if let Some((until, list)) = &*cached
            && *until > now
        {
            return Ok(list.clone());
        }
        *cached = None;
        let (list, resources) = fetch.await?;
        let until = now + list.ttl.unwrap_or(MAX_AGE).min(MAX_AGE);
        let listing = Listing {
            tools: list.tools,
            resources,
        };
        if until > Instant::now() {
            *cached = Some((until, listing.clone()));
        }
        Ok(listing)
    }
}
