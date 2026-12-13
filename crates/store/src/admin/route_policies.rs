use chrono::{DateTime, Utc};
use patina_contracts::{
    ApplicationId,
    admin::{
        ConfigureDeploymentRequest, PublishRoutePolicyRequest, RouteCapability,
        RouteEvidenceCorpus, RouteEvidenceEndpoint, RouteEvidenceIsolation, RouteQualification,
        RouteServiceClass, valid_codex_route_settings,
    },
};
use serde_json::Value;
use sqlx::{FromRow, PgPool, query, query_as, query_scalar, types::Json};

use crate::{
    StoreError,
    sessions::{AdmissionLock, lock_application_for_admission},
};

pub enum PublishRoutePolicy {
    Published(i32),
    MissingApplicationOrApprovedDeployment,
}

pub async fn publish_route_policy(
    pool: &PgPool,
    application_id: ApplicationId,
    policy: &PublishRoutePolicyRequest,
) -> Result<PublishRoutePolicy, StoreError> {
    let (profiles, revisions): (Vec<&str>, Vec<i32>) = policy
        .deployments
        .iter()
        .map(|member| (member.profile_id.0.as_str(), member.profile_revision))
        .unzip();
    let requires: Vec<&str> = policy
        .requires
        .iter()
        .map(RouteCapability::as_str)
        .collect();
    let mut tx = pool.begin().await?;
    query("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
        .execute(&mut *tx)
        .await?;
    lock_application_for_admission(&mut tx, application_id, AdmissionLock::Exclusive).await?;
    let approved = query_scalar::<_, bool>(
        "SELECT EXISTS (SELECT FROM application WHERE id = $1)
            AND NOT EXISTS (
                SELECT FROM unnest($2::text[], $3::int[]) AS member(profile_id, revision)
                WHERE NOT EXISTS (
                    SELECT FROM dispatch_profile d
                    JOIN application_profile ap ON ap.profile_id = d.profile_id
                    WHERE ap.application_id = $1
                      AND (d.profile_id, d.revision) = (member.profile_id, member.revision)
                )
            )",
    )
    .bind(application_id.0)
    .bind(&profiles)
    .bind(&revisions)
    .fetch_one(&mut *tx)
    .await?;
    if !approved {
        return Ok(PublishRoutePolicy::MissingApplicationOrApprovedDeployment);
    }

    let revision = query_scalar(
        "WITH latest AS (
             SELECT revision, service_class FROM route_policy
             WHERE (application_id, tenant_id, route_id) = ($1, $2, $3)
             ORDER BY revision DESC LIMIT 1
         )
         INSERT INTO route_policy
             (application_id, tenant_id, route_id, revision, data_policy, requires, service_class)
         VALUES ($1, $2, $3, COALESCE((SELECT revision FROM latest), 0) + 1,
                 $4, $5, COALESCE($6, (SELECT service_class FROM latest)))
         RETURNING revision",
    )
    .bind(application_id.0)
    .bind(&policy.tenant_id)
    .bind(&policy.route_id)
    .bind(&policy.data_policy)
    .bind(&requires)
    .bind(policy.service_class.as_ref().map(RouteServiceClass::as_str))
    .fetch_one(&mut *tx)
    .await?;

    if !profiles.is_empty() {
        let result = query(
            "INSERT INTO route_policy_member
                 (application_id, tenant_id, route_id, policy_revision, profile_id,
                  profile_revision, \"position\")
             SELECT $1, $2, $3, $4, profile_id, profile_revision, (ordinality - 1)::int
             FROM unnest($5::text[], $6::int[]) WITH ORDINALITY
                  AS member(profile_id, profile_revision, ordinality)",
        )
        .bind(application_id.0)
        .bind(&policy.tenant_id)
        .bind(&policy.route_id)
        .bind(revision)
        .bind(&profiles)
        .bind(&revisions)
        .execute(&mut *tx)
        .await;
        match result {
            Err(sqlx::Error::Database(error))
                if error.constraint() == Some("route_policy_member_deployment_fkey") =>
            {
                return Ok(PublishRoutePolicy::MissingApplicationOrApprovedDeployment);
            }
            other => {
                other?;
            }
        }
    }
    tx.commit().await?;
    Ok(PublishRoutePolicy::Published(revision))
}

#[derive(PartialEq, Eq)]
pub enum ConfigureRouteDeployment {
    Configured,
    InvalidDeploymentOrQualification,
}

#[derive(FromRow)]
struct DeploymentProfile {
    adapter: String,
    adapter_kind: String,
    settings: Value,
    capabilities: Value,
    credential_ref: Option<String>,
    max_output_tokens: i32,
    qualification: Option<Value>,
    qualification_until: Option<DateTime<Utc>>,
}

pub async fn configure_route_deployment(
    pool: &PgPool,
    input: ConfigureDeploymentRequest,
) -> Result<ConfigureRouteDeployment, StoreError> {
    use ConfigureRouteDeployment::{Configured, InvalidDeploymentOrQualification};

    let mut tx = pool.begin().await?;
    let profile = query_as::<_, DeploymentProfile>(
        "SELECT p.adapter, p.adapter_kind::text, p.settings, p.capabilities, p.credential_ref,
                p.max_output_tokens, d.qualification, d.qualification_until
         FROM profile_revision p
         JOIN dispatch_profile d ON (d.profile_id, d.revision) = (p.profile_id, p.revision)
         WHERE (d.profile_id, d.revision) = ($1, $2)
         FOR NO KEY UPDATE OF d",
    )
    .bind(&input.profile_id.0)
    .bind(input.profile_revision)
    .fetch_optional(&mut *tx)
    .await?;
    if !profile.is_some_and(|profile| profile.accepts(&input, Utc::now())) {
        return Ok(InvalidDeploymentOrQualification);
    }

    let data_policies: Vec<String> = input
        .data_policies
        .into_iter()
        .map(|policy| policy.0)
        .collect();
    let (evidence, until) = input.qualification.map_or((None, None), |qualification| {
        (
            Some(Json(qualification.evidence)),
            Some(qualification.valid_until.at_millisecond_precision()),
        )
    });
    let result = query(
        "UPDATE dispatch_profile
         SET route_enabled = $3, route_transport = $4, route_data_policies = $5,
             route_evidence_ref = $6, route_eligibility_ref = $7,
             qualification = COALESCE($8, qualification),
             qualification_until = COALESCE($9, qualification_until)
         WHERE (profile_id, revision) = ($1, $2) AND (route_transport IS NULL OR route_transport = $4)",
    )
    .bind(&input.profile_id.0)
    .bind(input.profile_revision)
    .bind(input.enabled)
    .bind(input.transport.as_str())
    .bind(data_policies)
    .bind(input.evidence_ref)
    .bind(input.eligibility_ref)
    .bind(evidence)
    .bind(until)
    .execute(&mut *tx)
    .await;
    match result {
        Ok(result) if result.rows_affected() == 1 => {}
        Ok(_) => return Ok(InvalidDeploymentOrQualification),
        Err(error) if invalid_deployment_write(&error) => {
            return Ok(InvalidDeploymentOrQualification);
        }
        Err(error) => return Err(error.into()),
    }
    match tx.commit().await {
        Ok(()) => Ok(Configured),
        Err(error) if invalid_deployment_write(&error) => Ok(InvalidDeploymentOrQualification),
        Err(error) => Err(error.into()),
    }
}

fn invalid_deployment_write(error: &sqlx::Error) -> bool {
    error
        .as_database_error()
        .and_then(sqlx::error::DatabaseError::code)
        .is_some_and(|code| code.starts_with("23") || code.starts_with("22") || code == "P0001")
}

impl DeploymentProfile {
    fn accepts(&self, input: &ConfigureDeploymentRequest, now: DateTime<Utc>) -> bool {
        let direct = self.adapter == "openai-responses";
        if direct && !self.valid_direct() {
            return false;
        }
        let supported = direct
            || (self.adapter == "codex"
                && self.adapter_kind == "agent"
                && valid_codex_route_settings(&self.settings));
        if input.enabled && !supported {
            return false;
        }
        match &input.qualification {
            Some(qualification) => self.matches_qualification(qualification, direct, now),
            None => {
                !input.enabled
                    || (self.qualification.is_some()
                        && self
                            .qualification_until
                            .is_some_and(|until| until.timestamp_millis() > now.timestamp_millis()))
            }
        }
    }

    fn valid_direct(&self) -> bool {
        self.adapter_kind == "model"
            && self.credential_ref.is_some()
            && self.max_output_tokens >= 16
            && self.settings.as_object().is_some_and(|settings| {
                settings.len() == 1
                    && settings
                        .get("model")
                        .and_then(Value::as_str)
                        .is_some_and(dated_direct_model)
            })
            && [
                ("textStreaming", false),
                ("imageInput", false),
                ("tools", false),
                ("approvals", false),
                ("structuredOutput", true),
                ("nativeResume", false),
                ("artifacts", false),
            ]
            .into_iter()
            .all(|(key, expected)| {
                self.capabilities.get(key).and_then(Value::as_bool) == Some(expected)
            })
    }

    fn matches_qualification(
        &self,
        qualification: &RouteQualification,
        direct: bool,
        now: DateTime<Utc>,
    ) -> bool {
        let evidence = &qualification.evidence;
        let (endpoint, isolation, corpus) = if direct {
            (
                RouteEvidenceEndpoint::OpenAiResponses,
                RouteEvidenceIsolation::Stateless,
                RouteEvidenceCorpus::OpenAiResponses,
            )
        } else {
            (
                RouteEvidenceEndpoint::OpenAi,
                RouteEvidenceIsolation::PosixProcessGroup,
                RouteEvidenceCorpus::Codex,
            )
        };
        let now = now.timestamp_millis();
        evidence
            .observed_at
            .at_millisecond_precision()
            .timestamp_millis()
            <= now
            && qualification
                .valid_until
                .at_millisecond_precision()
                .timestamp_millis()
                > now
            && evidence.endpoint == endpoint
            && evidence.isolation == isolation
            && evidence.corpus_revision == corpus
            && self.settings.get("model").and_then(Value::as_str) == Some(evidence.model.as_str())
    }
}

fn dated_direct_model(model: &str) -> bool {
    let Some((name, suffix)) = model
        .len()
        .checked_sub(11)
        .and_then(|index| model.split_at_checked(index))
    else {
        return false;
    };
    let lower_alnum = |b: u8| b.is_ascii_lowercase() || b.is_ascii_digit();
    name.len() >= 2
        && name.as_bytes().first().is_some_and(|&b| lower_alnum(b))
        && name.bytes().all(|b| lower_alnum(b) || b".-".contains(&b))
        && suffix.bytes().enumerate().all(|(index, b)| {
            if [0, 5, 8].contains(&index) {
                b == b'-'
            } else {
                b.is_ascii_digit()
            }
        })
}
