import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import {
  buildGatewayCatalog,
  hasFatal,
  readConfig,
} from '@sezzlee/openapi-mcp';

const expected = {
  operator: {
    get_execution_readiness: 'getExecutionReadiness',
    list_applications: 'listApplications',
    get_application: 'getApplication',
    update_application: 'updateApplication',
    list_catalog_entries: 'listCatalogEntries',
    get_catalog_entry: 'getCatalogEntry',
    get_execution_tree: 'getAdminExecutionTree',
    resume_execution: 'resumeAdminExecution',
    get_gateway_policy: 'getApplicationGateway',
    list_mcp_servers: 'listApplicationMcpServers',
    get_mcp_server: 'getApplicationMcpServer',
    grant_profile_access: 'allowApplicationProfile',
    revoke_profile_access: 'revokeApplicationProfileAccess',
    list_enabled_shared_skills: 'listAdminEnabledSharedSkills',
    enable_shared_skill: 'enableAdminSharedSkill',
    list_application_skills: 'listAdminApplicationSkills',
    set_application_skill_default: 'setAdminApplicationSkillDefault',
    get_application_skill_usage: 'getAdminApplicationSkillUsage',
    list_application_skill_versions: 'listAdminApplicationSkillVersions',
    get_budgets: 'getCostBudgets',
    list_model_prices: 'listModelPrices',
    get_cost_report: 'getCostReport',
    get_run_costs: 'getRunCostReport',
    list_subscription_fees: 'listSubscriptionFees',
    get_top_cost_runs: 'getTopCostRuns',
    get_live_capacity: 'getAdminLive',
    get_live_board: 'getLiveBoard',
    list_models: 'listAdminModels',
    list_profiles: 'listAdminProfiles',
    list_profile_revisions: 'listProfileRevisions',
    publish_profile_revision: 'publishProfileRevision',
    list_provider_capacity: 'listProviderCapacity',
    check_provider_key: 'checkProviderKey',
    list_runs: 'listAdminRuns',
    cancel_run: 'cancelAdminRun',
    resume_run: 'resumeAdminRun',
    list_shared_skills: 'listAdminSharedSkills',
    set_shared_skill_default: 'setAdminSharedSkillDefault',
    get_shared_skill_usage: 'getAdminSharedSkillUsage',
    list_shared_skill_versions: 'listAdminSharedSkillVersions',
    list_subscription_statuses: 'listSubscriptionStatuses',
    refresh_subscription: 'refreshSubscriptionAccount',
  },
  developer: {
    list_profiles: 'listProfiles',
    get_run: 'getRun',
    get_run_accounting: 'getRunAccounting',
    cancel_run: 'cancelRun',
    submit_run: 'submitRun',
    get_run_by_idempotency_key: 'getRunByIdempotencyKey',
  },
};

for (const [name, tools] of Object.entries(expected)) {
  const file = new URL(`./${name}.json`, import.meta.url);
  const raw = JSON.parse(await readFile(file, 'utf8'));
  const operator = name === 'operator';
  const variable = operator ? 'ADMIN_MCP_API_KEY' : 'PATINA_APPLICATION_KEY';
  const parsed = readConfig(raw, (key) =>
    key === variable ? 'test-only' : undefined,
  );
  if (parsed.kind !== 'ok') throw new Error(parsed.reason);
  const { config, credentials } = parsed;
  assert.equal(config.transport.kind, 'stdio');
  assert.equal(config.selection.default, 'exclude');
  assert.equal(
    config.source,
    operator ? '../../openapi.admin.json' : '../../openapi.json',
  );
  const source = new URL(config.source, file);
  const gateway = await buildGatewayCatalog(
    await readFile(source, 'utf8'),
    config,
    credentials,
    config.allowHosts,
    source.href,
  );
  assert.equal(hasFatal(gateway), false, `${name} catalog failed to load`);
  const entries = gateway.catalog.entries;
  assert.deepEqual(
    Object.fromEntries(
      entries.map(({ tool, descriptor }) => [
        tool.name,
        descriptor.operationId,
      ]),
    ),
    tools,
  );
  assert.deepEqual(
    entries.map((entry) => entry.endpoint.key).sort(),
    Object.keys(config.operations).sort(),
  );
  for (const { tool, template } of entries) {
    assert.notEqual(template.method, 'DELETE');
    if (operator) {
      assert.ok(tool.description, tool.name);
      assert.ok(!('toolGateway' in tool.inputSchema.properties));
    } else if (tool.name !== 'list_profiles') {
      if (tool.name === 'submit_run') {
        for (const field of ['mcpServers', 'toolGateway']) {
          assert.ok(!(field in tool.inputSchema.properties));
        }
      }
      for (const header of ['Patina-Tenant', 'Patina-Actor']) {
        const parameter = template.parameters.find(
          (p) => p.name === header && p.location === 'header',
        );
        assert.equal(parameter?.fill?.kind, 'constant');
        assert.ok(!(header in tool.inputSchema.properties));
      }
    }
  }
  console.log(`${name} catalog matches all ${entries.length} expected tools`);
}
