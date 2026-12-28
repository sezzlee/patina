use patina_contracts::v1::{GatewayEffect, GatewayTarget};
use patina_runtime::workflow::output_validator;
use serde_json::Value;
use sqlx::query_as;

use super::{Compiler, Refusal, Refused, Result, canonical_digest};

pub(super) struct GatewayPolicy {
    generation: i64,
    ceiling: Value,
    rules: crate::gateway::user_catalog::CatalogRules,
}

impl Compiler<'_> {
    pub(super) async fn gateway_policy(&mut self) -> Result<&GatewayPolicy> {
        if let Some(ref policy) = self.gateway_policy {
            return Ok(policy);
        }
        let (generation, ceiling, rules): (i64, Value, Value) = query_as(self.lookup(
            "SELECT s.registration_generation,s.tool_ceiling,to_jsonb(s)->'user_catalog_rules'
             FROM mcp_server_policy s JOIN application a ON a.id=s.application_id
             AND a.gateway_registration_generation=s.registration_generation
             WHERE s.application_id=$1 AND s.enabled AND a.tool_gateway_url IS NOT NULL
               AND to_jsonb(s)->>'user_catalog_rules' IS NOT NULL",
            " OF s",
        ))
        .bind(self.app)
        .fetch_optional(&mut *self.tx)
        .await?
        .ok_or(Refused(Refusal::AuthorityExceeded))?;
        let rules = crate::gateway::user_catalog::CatalogRules::parse(rules)
            .ok_or(Refused(Refusal::AuthorityExceeded))?;
        Ok(self.gateway_policy.insert(GatewayPolicy {
            generation,
            ceiling,
            rules,
        }))
    }

    pub(super) async fn gateway(
        &mut self,
        contract: &mut GatewayTarget,
        path: &str,
    ) -> Result<i64> {
        let policy = self.gateway_policy().await?;
        let generation = policy.generation;
        if !crate::gateway::policy_allows(Some(&policy.ceiling), &contract.name)
            || !policy
                .rules
                .allows(&contract.name, contract.effect == GatewayEffect::Write)
        {
            return Err(Refused(Refusal::AuthorityExceeded));
        }
        if output_validator(&contract.input_schema).is_err() {
            return Err(Refused(Refusal::Unsupported));
        }
        let digest = canonical_digest("patina/gateway/v1", &contract.input_schema)?;
        if contract
            .schema_digest
            .as_ref()
            .is_some_and(|s| s != &digest)
        {
            self.issue(
                &format!("{path}/schemaDigest"),
                Refusal::Unsupported,
                "Assertion differs from the input schema.",
            )?;
        }
        contract.schema_digest = Some(digest);
        Ok(generation)
    }
}
