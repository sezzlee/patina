use super::{
    Assignments, Reply, RunFence, Sender, SessionId, StoreError, Uuid, Value, invalid_message,
    json, query, query_scalar,
};
use crate::ledger::{Outcome, Spawn, SpawnLimits, SpawnParent, Work, spawn_batch};
use patina_runtime::authority::Restrictions;
use sqlx::{Postgres, Transaction};

fn refusal(reason: &Outcome<Vec<Uuid>>) -> Result<&'static str, StoreError> {
    Ok(match reason {
        Outcome::Conflict => "Idempotency key already used.",
        Outcome::CallCycle => "This turn would repeat an ancestor team member.",
        Outcome::DepthExceeded => "Team turn depth limit reached.",
        Outcome::AuthorityExceeded => "Team turn exceeds the sender's permissions.",
        Outcome::AllocationExceeded(_) | Outcome::AllowanceExhausted => {
            "Team execution limit reached."
        }
        Outcome::Busy => "Member busy or parallel limit reached.",
        Outcome::Applied(_) | Outcome::Replayed(_) => return Err(StoreError::LedgerInvariant),
        _ => "Team turn unavailable.",
    })
}

pub(super) async fn assign(
    tx: &mut Transaction<'_, Postgres>,
    run: RunFence,
    s: &Sender,
    calls: &[(&str, &Value)],
) -> Result<Assignments, StoreError> {
    // Coalesce identical calls before charging the batch. Keep the original
    // positions so every tool call receives the corresponding durable id.
    let mut items = Vec::new();
    let mut positions = Vec::with_capacity(calls.len());
    let mut keys = std::collections::HashMap::new();
    for &(call, input) in calls {
        let (Some(name), Some(text)) = (input["member"].as_str(), input["text"].as_str()) else {
            return Ok(Assignments::Refused("Member and text are required."));
        };
        let key = input["key"].as_str().unwrap_or(call);
        if invalid_message(name, text, key) {
            return Ok(Assignments::Refused("Invalid text or key."));
        }
        if let Some(&(index, prior_name, prior_text)) = keys.get(key) {
            if (name, text) != (prior_name, prior_text) {
                return Ok(Assignments::Refused("Idempotency key already used."));
            }
            positions.push(index);
            continue;
        }
        let Some(session) = query_scalar(
            "SELECT session_id FROM team_member
            WHERE (application_id,team_id,name)=($1,$2,$3) AND NOT revoked",
        )
        .bind(run.application_id.0)
        .bind(s.team_id)
        .bind(name)
        .fetch_optional(&mut **tx)
        .await?
        else {
            return Ok(Assignments::Refused("Member unavailable."));
        };
        keys.insert(key, (items.len(), name, text));
        positions.push(items.len());
        let prompt = format!("Task assigned by team member {}: {}", s.name, text);
        items.push((
            format!("team-assign:{key}"),
            SessionId(session),
            json!({"kind":"text","text":prompt}),
        ));
    }
    let restrictions = Restrictions::default();
    let requests: Vec<_> = items
        .iter()
        .map(|(key, to, input)| Spawn {
            key,
            work: Work::TeamAssignment(*to),
            input,
            restrictions: &restrictions,
            limits: SpawnLimits::default(),
        })
        .collect();
    match spawn_batch(
        tx,
        s.scope(run.application_id),
        s.root_id,
        SpawnParent::Run(run),
        &requests,
    )
    .await?
    {
        Outcome::Applied(ids) | Outcome::Replayed(ids) => Ok(Assignments::Accepted(
            positions
                .into_iter()
                .map(|i| json!({"id":ids[i]}))
                .collect(),
        )),
        reason => Ok(Assignments::Refused(refusal(&reason)?)),
    }
}

pub(super) fn delivered(id: Uuid, wake: Option<Uuid>) -> Reply {
    Reply::Data(match wake {
        Some(run) => json!({"id":id,"delivery":"wake","runId":run}),
        None => json!({"id":id,"delivery":"inbox"}),
    })
}

pub(super) async fn wake(
    tx: &mut Transaction<'_, Postgres>,
    run: RunFence,
    s: &Sender,
    to: SessionId,
    key: &str,
    message: Uuid,
) -> Result<Reply, StoreError> {
    let request = Spawn {
        key: &format!("team-wake:{key}"),
        work: Work::TeamWake(to),
        input: &json!({"kind":"text","text":s.wake_notice()}),
        restrictions: &Restrictions::default(),
        limits: SpawnLimits::default(),
    };
    // The message receipt was checked before insertion. A matching node
    // without that receipt is not a valid replay.
    match spawn_batch(
        tx,
        s.scope(run.application_id),
        s.root_id,
        SpawnParent::Run(run),
        &[request],
    )
    .await?
    {
        Outcome::Applied(ids) => {
            let [child] = ids.as_slice() else {
                return Err(StoreError::LedgerInvariant);
            };
            query("UPDATE team_message SET wake_run_id=$3 WHERE (application_id,id)=($1,$2)")
                .bind(run.application_id.0)
                .bind(message)
                .bind(child)
                .execute(&mut **tx)
                .await?;
            Ok(delivered(message, Some(*child)))
        }
        Outcome::Replayed(_) => Err(StoreError::LedgerInvariant),
        Outcome::CallCycle => Ok(Reply::Refused(
            "Wake would repeat an ancestor team member. Message not sent.",
        )),
        Outcome::AuthorityExceeded => Ok(Reply::Refused(
            "Wake exceeds the sender's permissions. Message not sent.",
        )),
        _ => Ok(Reply::Refused("Wake refused. Message not sent.")),
    }
}
