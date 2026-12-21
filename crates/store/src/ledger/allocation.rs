use std::collections::{BTreeMap, BTreeSet};

use patina_contracts::v1::AgentSelector;
use patina_runtime::authority::Restrictions;
use sqlx::{PgConnection, query_as};
use uuid::Uuid;

use super::{Amounts, Outcome, Root};
use crate::StoreError;
impl Root {
    pub(super) async fn replay(
        self,
        conn: &mut PgConnection,
        parent: Uuid,
        children: &[(&str, &[u8])],
    ) -> Result<Option<Outcome<Vec<Uuid>>>, StoreError> {
        let keys: BTreeSet<_> = children.iter().map(|c| c.0).collect();
        if keys.len() != children.len() {
            return Ok(Some(Outcome::Conflict));
        }
        let found = query_as::<_, (String, Uuid, Vec<u8>)>(
            "SELECT admission_key,id,request_digest FROM execution_node
            WHERE (application_id,root_id,parent_id)=($1,$2,$3) AND admission_key=ANY($4)",
        )
        .bind(self.app)
        .bind(self.id)
        .bind(parent)
        .bind(keys.into_iter().collect::<Vec<_>>())
        .fetch_all(conn)
        .await?;
        if found.is_empty() {
            return Ok(None);
        }
        let receipts: BTreeMap<_, _> = found
            .into_iter()
            .map(|(key, id, digest)| (key, (id, digest)))
            .collect();
        let mut ids = Vec::with_capacity(children.len());
        for &(key, expected) in children {
            let Some((id, digest)) = receipts.get(key) else {
                return Ok(Some(Outcome::Conflict));
            };
            if digest != expected {
                return Ok(Some(Outcome::Conflict));
            }
            ids.push(*id);
        }
        Ok(Some(Outcome::Replayed(ids)))
    }
}
pub struct Call<'a> {
    pub key: &'a str,
    pub target: &'a AgentSelector,
    pub input: &'a serde_json::Value,
    pub restrictions: Restrictions,
    pub shares: Amounts,
}
