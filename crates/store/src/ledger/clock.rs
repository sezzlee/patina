use chrono::{DateTime, TimeDelta, Utc};
use sqlx::{FromRow, PgConnection, query, query_as};

use super::{Node, Root, StoreError};

pub(super) type Time = DateTime<Utc>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Deadline {
    pub at: Time,
    pub remaining_ms: i64,
}

#[derive(FromRow)]
pub(super) struct Clock {
    pub now: Time,
    pub wall: Time,
    pub execution_limit: i64,
    pub used: i64,
    pub human_limit: Option<i64>,
    human: i64,
    running_since: Option<Time>,
    human_since: Option<Time>,
    unblock: Option<Time>,
    stopped: bool,
    shared: bool,
}

fn elapsed(from: Time, to: Time) -> i64 {
    (to - from).num_microseconds().unwrap_or(i64::MAX).max(0)
}

impl Clock {
    fn remaining(&self, path: &[Node], ended: Option<Time>) -> (i64, i64) {
        let mut execution = (self.execution_limit - self.used).max(0);
        let mut wall = elapsed(ended.unwrap_or(self.now), self.wall);
        for node in path {
            if let Some(limit) = node.execution_limit_us {
                execution = execution.min(
                    (limit
                        - (self.used - node.execution_start_offset_us.unwrap_or(self.used)).max(0))
                    .max(0),
                );
            }
            if let Some(end) = node.wall_deadline_at {
                wall = wall.min(elapsed(ended.unwrap_or(self.now), end));
            }
        }
        (execution, wall)
    }
    pub fn view(&self, path: &[Node], ended: Option<Time>) -> patina_contracts::v1::ResourceTime {
        let (execution, wall) = self.remaining(path, ended);
        patina_contracts::v1::ResourceTime {
            execution_remaining_ms: execution / 1000,
            wall_remaining_ms: wall / 1000,
            human_wait_remaining_ms: self
                .human_limit
                .map(|limit| (limit - self.human).max(0) / 1000),
            paused_for_human: self.human_since.is_some()
                && self.unblock.is_none_or(|v| v > self.now),
        }
    }

    fn accrue(&mut self) {
        let end = self.now.min(self.wall);
        if let Some(start) = self.running_since {
            self.used = self.used.saturating_add(elapsed(start, end));
        } else if let Some(start) = self.human_since {
            // A delayed input reaper cannot extend a pause beyond the first
            // branch that would have become runnable without an answer.
            let resume = self.unblock.unwrap_or(end).clamp(start, end.max(start));
            self.human = self.human.saturating_add(elapsed(start, resume));
            self.used = self.used.saturating_add(elapsed(resume, end));
        }
    }

    pub fn reason(&self) -> Option<&'static str> {
        if self.now >= self.wall {
            Some("wall")
        } else if self.used >= self.execution_limit {
            Some("execution")
        } else if self.human_since.is_some()
            && self.human_limit.is_some_and(|limit| self.human >= limit)
        {
            Some("human_wait")
        } else {
            None
        }
    }

    pub fn deadline(&self, path: &[Node]) -> Option<Deadline> {
        if self.stopped || self.reason().is_some() || path.is_empty() || super::blocked(path) {
            return None;
        }
        let (execution, wall) = self.remaining(path, None);
        let remaining = execution.min(wall);
        if remaining <= 0 {
            return None;
        }
        Some(Deadline {
            at: self
                .now
                .checked_add_signed(TimeDelta::microseconds(remaining))?,
            remaining_ms: remaining / 1000,
        })
    }
}

impl Root {
    pub(super) async fn sample(self, conn: &mut PgConnection) -> Result<Clock, StoreError> {
        let mut clock: Clock = query_as(
            "SELECT ledger_format=2 AS shared,greatest(clock_timestamp(),admitted_at,running_since,human_since) AS now, wall_deadline_at AS wall,
                execution_limit_us AS execution_limit, execution_used_us AS used,
                human_wait_limit_us AS human_limit,human_wait_used_us AS human,
                running_since,human_since,
                state <> 'open' OR cancel_requested_at IS NOT NULL OR stop_reason IS NOT NULL AS stopped,
                (SELECT min(retry_at) FROM execution_node
                  WHERE (application_id,root_id)=($1,$2) AND wait_kind='human'
                    AND completed_at IS NULL AND cancel_requested_at IS NULL) AS unblock
             FROM execution_root WHERE (application_id,id)=($1,$2)")
            .bind(self.app).bind(self.id).fetch_one(conn).await?;
        clock.accrue();
        Ok(clock)
    }

    pub(super) async fn tick(
        self,
        conn: &mut PgConnection,
        clock: &Clock,
        start: bool,
    ) -> Result<(), StoreError> {
        let started = start || clock.running_since.is_some() || clock.human_since.is_some();
        // A driver waiting solely on unfinished children inherits their
        // readiness. With no remaining child the driver itself can progress.
        query(
            "WITH unfinished AS MATERIALIZED (
                SELECT id,parent_id,wait_kind,retry_at FROM execution_node
                WHERE (application_id,root_id)=($1,$2) AND completed_at IS NULL AND cancel_requested_at IS NULL
                  AND (NOT $8 OR delegation_id IS NULL)
             ), leaves AS (
                SELECT coalesce(wait_kind='human' AND (retry_at IS NULL OR retry_at>$3),false) AS human,
                       coalesce(wait_kind IN ('limit','limit_queue'),false) AS limited
                FROM unfinished n WHERE wait_kind IS DISTINCT FROM 'children'
                OR NOT EXISTS (SELECT FROM unfinished c WHERE c.parent_id=n.id)
             ), phase AS (
                SELECT bool_and(human OR ($8 AND limited)) AND bool_or(human) AS paused,
                       bool_and(limited) AS limited FROM leaves
             )
             UPDATE execution_root SET execution_used_us=$4,human_wait_used_us=$5,
               running_since=CASE WHEN $6 AND state='open' AND $7::text IS NULL AND NOT phase.paused AND NOT phase.limited
                 AND (execution_spend_limit($1,$2) IS NULL OR EXISTS (SELECT FROM execution_charge
                       WHERE (application_id,root_id)=($1,$2) AND state='dispatched')) THEN $3 END,
               human_since=CASE WHEN $6 AND state='open' AND $7 IS NULL AND phase.paused AND execution_spend_limit($1,$2) IS NULL THEN $3 END,
               state=CASE WHEN state='open' AND $7 IS NOT NULL THEN 'cancelling' ELSE state END,
               stop_reason=coalesce(stop_reason,$7),
               cancel_requested_at=coalesce(cancel_requested_at,CASE WHEN $7 IS NOT NULL THEN $3 END)
             FROM phase WHERE (application_id,id)=($1,$2)")
            .bind(self.app).bind(self.id).bind(clock.now).bind(clock.used).bind(clock.human)
            .bind(started).bind(clock.reason()).bind(clock.shared).execute(conn).await?;
        Ok(())
    }
}
