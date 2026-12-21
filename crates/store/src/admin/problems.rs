use chrono::{DateTime, Utc};
use patina_contracts::{
    ApplicationId, ProfileId, RunId,
    admin::{AdminProblem, ListAdminProblemsQuery},
    v1::ProblemCategory,
};
use sqlx::{FromRow, PgPool, types::Json};
use uuid::Uuid;

use crate::StoreError;

#[derive(FromRow)]
pub struct Problem {
    pub report_id: Uuid,
    pub last_seen: DateTime<Utc>,
    first_seen: DateTime<Utc>,
    application_id: Uuid,
    application_name: String,
    profile_id: Option<String>,
    category: Json<ProblemCategory>,
    message: String,
    count: i64,
    recent_run_ids: Vec<Uuid>,
}

impl From<Problem> for AdminProblem {
    fn from(row: Problem) -> Self {
        Self {
            application_id: ApplicationId(row.application_id),
            application_name: row.application_name,
            profile_id: row.profile_id.map(ProfileId),
            category: row.category.0,
            message: row.message,
            count: row.count,
            first_seen: row.first_seen,
            last_seen: row.last_seen,
            recent_run_ids: row.recent_run_ids.into_iter().map(RunId).collect(),
        }
    }
}

pub async fn list(
    pool: &PgPool,
    filters: ListAdminProblemsQuery,
) -> Result<Vec<Problem>, StoreError> {
    // Reduce to one sample per run first. The second window can then take
    // three distinct links without building an unbounded array of repeats.
    // Apply the cursor only after aggregation so a group never straddles pages.
    Ok(sqlx::query_as(
        "WITH reports AS (
            SELECT c.application_id,c.run_id,c.report_id,c.reported_at,c.category,
                   c.normalized_digest,c.message,s.profile_id,
                count(*) OVER per_run AS occurrences,
                min(reported_at) OVER per_run AS first_at,
                row_number() OVER (per_run ORDER BY reported_at DESC,report_id DESC) AS sample
            FROM run_problem_call c
            JOIN run r ON (r.application_id,r.id)=(c.application_id,c.run_id)
            JOIN session s ON (s.application_id,s.id)=(r.application_id,r.session_id)
            WHERE c.reported_at IS NOT NULL AND r.events_purged_at IS NULL
              AND s.deletion_requested_at IS NULL
              AND ($1::uuid IS NULL OR c.application_id=$1)
              AND ($2::jsonb IS NULL OR c.category=($2 #>> '{}'))
              AND ($3::timestamptz IS NULL OR c.reported_at >= $3)
              AND ($4::timestamptz IS NULL OR c.reported_at < $4)
            WINDOW per_run AS (PARTITION BY c.application_id,c.category,c.normalized_digest,c.run_id)
        ), merged AS (
            SELECT application_id,profile_id,category,message,report_id,reported_at AS last_seen,
                sum(occurrences) OVER problem AS count,
                min(first_at) OVER problem AS first_seen,
                row_number() OVER recent AS position,
                array_agg(run_id) OVER (recent ROWS BETWEEN CURRENT ROW AND 2 FOLLOWING) AS recent_run_ids
            FROM reports WHERE sample=1
            WINDOW problem AS (PARTITION BY application_id,profile_id,category,normalized_digest),
                   recent AS (problem ORDER BY reported_at DESC,report_id DESC)
        )
        SELECT m.application_id,a.name AS application_name,m.profile_id,to_jsonb(m.category) AS category,
               m.report_id,m.message,m.count::bigint,m.first_seen,m.last_seen,m.recent_run_ids
        FROM merged m JOIN application a ON a.id=m.application_id
        WHERE m.position=1 AND ($5::timestamptz IS NULL OR (m.last_seen,m.report_id)<($5,$6::uuid))
        ORDER BY m.last_seen DESC,m.report_id DESC LIMIT $7"
    )
    .bind(filters.application_id.map(|id| id.0))
    .bind(filters.category.map(Json))
    .bind(filters.created_from)
    .bind(filters.created_to)
    .bind(filters.before.map(|(at,_)| at))
    .bind(filters.before.map(|(_,id)| id))
    .bind(i32::from(filters.limit)+1)
    .fetch_all(pool).await?)
}
