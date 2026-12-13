use std::{collections::HashSet, hash::Hash};

use chrono::{DateTime, TimeDelta, Utc};
use serde::{Deserialize, Deserializer, Serialize, de::Error as _};

use crate::{
    ProfileId,
    v1::{js_whitespace, present, timestamp},
};

use super::valid_name;

#[derive(Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PublishRoutePolicyRequest {
    #[serde(deserialize_with = "tenant_id")]
    #[cfg_attr(
        feature = "openapi",
        schema(pattern = "^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")
    )]
    pub tenant_id: String,
    #[serde(deserialize_with = "route_label")]
    #[cfg_attr(feature = "openapi", schema(pattern = "^[a-z0-9][a-z0-9._-]{0,95}$"))]
    pub route_id: String,
    #[serde(deserialize_with = "route_label")]
    #[cfg_attr(feature = "openapi", schema(pattern = "^[a-z0-9][a-z0-9._-]{0,95}$"))]
    pub data_policy: String,
    #[serde(default, deserialize_with = "present")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub service_class: Option<RouteServiceClass>,
    #[cfg_attr(feature = "openapi", schema(max_items = 7))]
    pub requires: Vec<RouteCapability>,
    #[cfg_attr(feature = "openapi", schema(max_items = 25))]
    pub deployments: Vec<RouteDeployment>,
}

impl PublishRoutePolicyRequest {
    pub fn validate(&self) -> Result<(), &'static str> {
        if self.requires.len() > 7 || !unique(self.requires.iter()) {
            return Err("requires");
        }
        if self.deployments.len() > 25
            || !unique(
                self.deployments
                    .iter()
                    .map(|deployment| (&deployment.profile_id.0, deployment.profile_revision)),
            )
        {
            return Err("deployments");
        }
        Ok(())
    }
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct RoutePolicyRevision {
    pub tenant_id: String,
    pub route_id: String,
    pub policy_revision: i32,
}

#[derive(Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum RouteServiceClass {
    Interactive,
    Background,
}

impl RouteServiceClass {
    #[must_use]
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Interactive => "interactive",
            Self::Background => "background",
        }
    }
}

#[derive(Deserialize, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub enum RouteCapability {
    TextStreaming,
    ImageInput,
    Tools,
    Approvals,
    StructuredOutput,
    NativeResume,
    Artifacts,
}

impl RouteCapability {
    #[must_use]
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::TextStreaming => "textStreaming",
            Self::ImageInput => "imageInput",
            Self::Tools => "tools",
            Self::Approvals => "approvals",
            Self::StructuredOutput => "structuredOutput",
            Self::NativeResume => "nativeResume",
            Self::Artifacts => "artifacts",
        }
    }
}

#[derive(Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RouteDeployment {
    #[serde(deserialize_with = "profile_id")]
    pub profile_id: ProfileId,
    #[serde(deserialize_with = "super::applications::count")]
    #[cfg_attr(feature = "openapi", schema(minimum = 1))]
    pub profile_revision: i32,
}

#[derive(Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ConfigureDeploymentRequest {
    #[serde(deserialize_with = "profile_id")]
    pub profile_id: ProfileId,
    #[serde(deserialize_with = "super::applications::count")]
    #[cfg_attr(feature = "openapi", schema(minimum = 1))]
    pub profile_revision: i32,
    pub enabled: bool,
    pub transport: RouteTransport,
    #[cfg_attr(feature = "openapi", schema(min_items = 1, max_items = 25))]
    pub data_policies: Vec<RouteDataPolicy>,
    #[serde(deserialize_with = "nullable_reference")]
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub evidence_ref: Option<String>,
    #[serde(deserialize_with = "nullable_reference")]
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub eligibility_ref: Option<String>,
    #[serde(default, deserialize_with = "present")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub qualification: Option<RouteQualification>,
}

impl ConfigureDeploymentRequest {
    pub fn validate(&self) -> Result<(), &'static str> {
        if !(1..=25).contains(&self.data_policies.len()) || !unique(self.data_policies.iter()) {
            return Err("dataPolicies");
        }
        let has_evidence = self.transport == RouteTransport::ApiKey && self.evidence_ref.is_some();
        if (self.enabled && (!has_evidence || self.eligibility_ref.is_none()))
            || (self.qualification.is_some() && !has_evidence)
        {
            return Err("request");
        }
        Ok(())
    }
}

#[derive(Deserialize, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[cfg_attr(feature = "openapi", schema(pattern = "^[a-z0-9][a-z0-9._-]{0,95}$"))]
#[serde(transparent)]
pub struct RouteDataPolicy(#[serde(deserialize_with = "route_label")] pub String);

#[derive(Deserialize, PartialEq, Eq)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum RouteTransport {
    ApiKey,
    Subscription,
}

impl RouteTransport {
    #[must_use]
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::ApiKey => "api_key",
            Self::Subscription => "subscription",
        }
    }
}

#[derive(Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RouteQualification {
    pub evidence: LiveRouteEvidence,
    pub valid_until: RouteDatetime,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct LiveRouteEvidence {
    pub kind: RouteEvidenceKind,
    #[serde(deserialize_with = "evidence_text")]
    pub model: String,
    pub endpoint: RouteEvidenceEndpoint,
    pub auth_transport: RouteEvidenceAuthTransport,
    #[serde(deserialize_with = "evidence_text")]
    pub adapter_build: String,
    #[serde(deserialize_with = "image_digest")]
    #[cfg_attr(feature = "openapi", schema(pattern = "^sha256:[a-f0-9]{64}$"))]
    pub image: String,
    pub isolation: RouteEvidenceIsolation,
    pub corpus_revision: RouteEvidenceCorpus,
    pub observed_at: RouteDatetime,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "lowercase")]
pub enum RouteEvidenceKind {
    Live,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub enum RouteEvidenceAuthTransport {
    #[serde(rename = "api-key-header")]
    ApiKeyHeader,
}

#[derive(Deserialize, PartialEq, Eq, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub enum RouteEvidenceEndpoint {
    #[serde(rename = "https://api.openai.com/v1")]
    OpenAi,
    #[serde(rename = "https://api.openai.com/v1/responses")]
    OpenAiResponses,
}

#[derive(Deserialize, PartialEq, Eq, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub enum RouteEvidenceIsolation {
    #[serde(rename = "posix-process-group/native-none")]
    PosixProcessGroup,
    #[serde(rename = "stateless/no-tools")]
    Stateless,
}

#[derive(Deserialize, PartialEq, Eq, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub enum RouteEvidenceCorpus {
    #[serde(rename = "codex-api-key/v1")]
    Codex,
    #[serde(rename = "openai-responses-api-key/v1")]
    OpenAiResponses,
}

#[derive(Serialize)]
#[serde(transparent)]
pub struct RouteDatetime {
    original: String,
    #[serde(skip)]
    parsed: DateTime<Utc>,
}

#[cfg(feature = "openapi")]
impl utoipa::PartialSchema for RouteDatetime {
    fn schema() -> utoipa::openapi::RefOr<utoipa::openapi::Schema> {
        use utoipa::openapi::{
            ObjectBuilder,
            schema::{KnownFormat, SchemaFormat, Type},
        };

        ObjectBuilder::new()
            .schema_type(Type::String)
            .format(Some(SchemaFormat::KnownFormat(KnownFormat::DateTime)))
            .description(Some("RFC 3339 UTC timestamp."))
            .into()
    }
}

#[cfg(feature = "openapi")]
impl utoipa::ToSchema for RouteDatetime {}

impl RouteDatetime {
    #[must_use]
    pub fn at_millisecond_precision(&self) -> DateTime<Utc> {
        self.parsed
            - TimeDelta::nanoseconds(i64::from(self.parsed.timestamp_subsec_nanos() % 1_000_000))
    }
}

impl<'de> Deserialize<'de> for RouteDatetime {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let original = timestamp(d)?;
        let parsed = DateTime::parse_from_rfc3339(&original)
            .map_err(D::Error::custom)?
            .to_utc();
        Ok(Self { original, parsed })
    }
}

fn profile_id<'de, D: Deserializer<'de>>(d: D) -> Result<ProfileId, D::Error> {
    let id = String::deserialize(d)?;
    if !valid_name(&id) {
        return Err(D::Error::custom("invalid profile ID"));
    }
    Ok(ProfileId(id))
}

fn tenant_id<'de, D: Deserializer<'de>>(d: D) -> Result<String, D::Error> {
    let id = String::deserialize(d)?;
    if id.len() > 128
        || !id.as_bytes().first().is_some_and(u8::is_ascii_alphanumeric)
        || !id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._:-".contains(&b))
    {
        return Err(D::Error::custom("invalid tenant ID"));
    }
    Ok(id)
}

fn route_label<'de, D: Deserializer<'de>>(d: D) -> Result<String, D::Error> {
    let label = String::deserialize(d)?;
    let lower_alnum = |b: u8| b.is_ascii_lowercase() || b.is_ascii_digit();
    if label.len() > 96
        || !label.as_bytes().first().is_some_and(|&b| lower_alnum(b))
        || !label.bytes().all(|b| lower_alnum(b) || b"._-".contains(&b))
    {
        return Err(D::Error::custom("invalid route label"));
    }
    Ok(label)
}

fn nullable_reference<'de, D: Deserializer<'de>>(d: D) -> Result<Option<String>, D::Error> {
    Option::<String>::deserialize(d)?
        .map(|value| {
            let trimmed = value.trim_matches(js_whitespace);
            if trimmed.is_empty() || trimmed.encode_utf16().count() > 256 {
                return Err(D::Error::custom("invalid reference length"));
            }
            Ok(trimmed.to_owned())
        })
        .transpose()
}

fn evidence_text<'de, D: Deserializer<'de>>(d: D) -> Result<String, D::Error> {
    let value = String::deserialize(d)?;
    if value.is_empty() || value.encode_utf16().count() > 128 {
        return Err(D::Error::custom("invalid evidence text length"));
    }
    Ok(value)
}

fn image_digest<'de, D: Deserializer<'de>>(d: D) -> Result<String, D::Error> {
    let value = String::deserialize(d)?;
    if !value.strip_prefix("sha256:").is_some_and(|digest| {
        digest.len() == 64
            && digest
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    }) {
        return Err(D::Error::custom("invalid image digest"));
    }
    Ok(value)
}

fn unique<T: Eq + Hash>(items: impl ExactSizeIterator<Item = T>) -> bool {
    let count = items.len();
    items.collect::<HashSet<_>>().len() == count
}
