-- One MVCC snapshot. Authorize the root first, then repeat its scope on
-- every branch, including those reached via asynchronous links.
WITH root AS (
    SELECT r.id, s.tenant_id,s.actor_id,r.execution_policy_version,r.experiment_variant_id
    FROM run r JOIN session s ON (s.application_id,s.id)=($1,r.session_id)
    WHERE (r.application_id,r.id)=($1,$2) AND r.workflow_id IS NULL
      AND coalesce(r.execution_root_id,prior_run_root($1,r.id))=r.id
    UNION ALL
    SELECT w.id,w.tenant_id,w.actor_id,w.execution_policy_version,w.experiment_variant_id
    FROM workflow w WHERE (w.application_id,w.id)=($1,$2) AND w.rust_owned
      AND coalesce(w.execution_root_id,w.id)=w.id
      AND NOT EXISTS (SELECT FROM workflow_call c WHERE (c.application_id,c.child_workflow_id)=($1,w.id))
), authorized AS MATERIALIZED (
    SELECT * FROM root WHERE ($3::text IS NULL OR (tenant_id,actor_id)=($3,$4))
), flows AS MATERIALIZED (
    SELECT w.id,w.status,w.execution_policy_version,w.snapshot_id,coalesce(w.execution_parent_run_id,c.parent_run_id) AS parent_run_id,c.tool_call_id
    FROM authorized a JOIN workflow w ON w.application_id=$1 AND (w.tenant_id,w.actor_id)=(a.tenant_id,a.actor_id)
    LEFT JOIN workflow_call c ON (c.application_id,c.child_workflow_id)=($1,w.id)
    WHERE w.execution_root_id=$2 OR (w.execution_root_id IS NULL AND coalesce(prior_run_root($1,c.parent_run_id),w.id)=$2)
), runs AS MATERIALIZED (
    SELECT r.id,r.status,r.execution_policy_version,r.snapshot_id,r.workflow_id,r.failure_reason,r.input_tokens,r.output_tokens,
           t.root_id AS team_root,coalesce(r.execution_parent_run_id,t.sender_run_id) AS sender_run_id, coalesce(r.workflow_step_ordinal,i.ordinal) AS ordinal,
           coalesce(r.workflow_step_attempt,i.attempts) AS attempts
    FROM authorized a JOIN session s ON s.application_id=$1 AND (s.tenant_id,s.actor_id)=(a.tenant_id,a.actor_id)
    JOIN run r ON (r.application_id,r.session_id)=($1,s.id)
    LEFT JOIN team_turn t ON (t.application_id,t.run_id)=($1,r.id)
    LEFT JOIN workflow_invocation i ON (i.application_id,i.workflow_id,i.run_id)=($1,r.workflow_id,r.id)
    WHERE r.execution_root_id=$2 OR (r.execution_root_id IS NULL AND prior_run_root($1,r.id)=$2)
), calls AS MATERIALIZED (
    SELECT c.*, row_number() OVER sequence AS ordinal,
           row_number() OVER (PARTITION BY c.run_id, c.generation_id ORDER BY c.started_at,c.id) AS generation_attempt,
           lag(c.prefix_sha256) OVER sequence AS prior_prefix,
           lag(c.prefix_bytes) OVER sequence AS prior_bytes,
           lag(c.tools_sha256) OVER sequence AS prior_tools,
           lag(c.settings_sha256) OVER sequence AS prior_settings,
           lag(c.purpose) OVER sequence AS prior_purpose,
           lag(c.provider) OVER sequence AS prior_provider,
           lag(c.model) OVER sequence AS prior_model,
           lag(c.credential_id) OVER sequence AS prior_credential,
           lag(c.execution_policy_version) OVER sequence AS prior_version,
           CASE WHEN c.input_tokens IS NULL THEN c.recovery_estimated_input_tokens END AS estimated_input,
           CASE WHEN c.output_tokens IS NULL THEN c.recovery_estimated_output_tokens END AS estimated_output,
           CASE WHEN c.credential_kind='api_key' AND c.input_tokens IS NULL
                     AND (c.finished_at IS NULL OR c.abandoned OR c.stop_reason='interrupted')
                THEN c.recovery_estimated_cost_usd END AS estimate
    FROM operator_model_call c
    WHERE c.application_id=$1 AND c.run_id IN (SELECT id FROM runs)
    WINDOW sequence AS (PARTITION BY c.run_id ORDER BY c.started_at,c.id)
), totals AS (
    SELECT credential_kind, jsonb_build_object(
        'credentialKind', credential_kind, 'modelCalls', count(*),
        'generations', CASE WHEN count(generation_id)=count(*) THEN count(DISTINCT generation_id) END,
        'incompleteCalls', count(*) FILTER (WHERE input_tokens IS NULL OR output_tokens IS NULL),
        'inputTokens', sum(input_tokens), 'outputTokens', sum(output_tokens),
        'cacheReadTokens', sum(cache_read_tokens), 'cacheWriteTokens', sum(cache_write_tokens),
        'reasoningTokens', sum(reasoning_tokens),
        'estimatedInputTokens', sum(estimated_input), 'estimatedOutputTokens', sum(estimated_output),
        'webSearchRequests', sum(web_search_requests), 'groundedPrompts', sum(grounded_prompts),
        'costUsd', CASE WHEN credential_kind='api_key' THEN trim_scale(sum(coalesce(cost_usd,web_search_cost_usd)))::text END,
        'webSearchCostUsd', CASE WHEN credential_kind='api_key' THEN trim_scale(sum(web_search_cost_usd))::text END,
        'estimatedCostUsd', trim_scale(sum(estimate))::text,
        'unpricedCalls', count(*) FILTER (WHERE credential_kind='api_key' AND cost_usd IS NULL)
    ) AS subtotal FROM calls GROUP BY credential_kind
), tools AS (
    SELECT e.*, row_number() OVER (PARTITION BY e.run_id,e.delegation_id,e.name,e.argument_sha256,e.outcome_sha256,e.status
                                  ORDER BY e.started_at,e.id) AS occurrence
    FROM runs r JOIN run_tool_evidence e ON (e.application_id,e.run_id)=($1,r.id)
), spans(id,parent,name,attributes) AS (
    SELECT f.id,f.parent_run_id,'workflow',jsonb_build_object(
        'patina.status',f.status,'patina.snapshot.id',f.snapshot_id,'patina.tool.id',f.tool_call_id,
        'patina.execution_policy_version',f.execution_policy_version)
    FROM flows f
    UNION ALL
    SELECT r.id,coalesce(r.workflow_id,r.sender_run_id),
        CASE WHEN r.workflow_id IS NOT NULL THEN 'workflow_step' WHEN r.team_root IS NOT NULL THEN 'team_turn' ELSE 'run' END,
        jsonb_build_object('patina.status',r.status,'patina.execution_policy_version',r.execution_policy_version,
          'patina.failure.reason',r.failure_reason,'patina.snapshot.id',r.snapshot_id,'patina.team.root_id',r.team_root,
          'patina.workflow.ordinal',r.ordinal,'patina.workflow.attempts',r.attempts,
          'patina.usage.input_tokens',r.input_tokens,'patina.usage.output_tokens',r.output_tokens,
          'patina.interventions',coalesce((SELECT jsonb_object_agg(kind,occurrences) FROM run_intervention
                                         WHERE (application_id,run_id)=($1,r.id)),'{}'))
    FROM runs r
    UNION ALL
    SELECT a.id,r.id,'attempt',jsonb_build_object(
        'patina.attempt.fence',a.fence,'patina.started_at',a.started_at,'patina.finished_at',a.ended_at)
    FROM runs r JOIN attempt a ON a.run_id=r.id
    UNION ALL
    SELECT c.id,coalesce(c.delegation_id,c.attempt_id),'chat',jsonb_build_object(
        'gen_ai.operation.name','chat','gen_ai.provider.name',c.provider,'gen_ai.request.model',c.model,
        'gen_ai.response.finish_reasons',c.finish_reasons,
        'gen_ai.usage.input_tokens',c.input_tokens,'gen_ai.usage.output_tokens',c.output_tokens,
        'gen_ai.usage.cache_read.input_tokens',c.cache_read_tokens,
        'gen_ai.usage.cache_write.input_tokens',c.cache_write_tokens,
        'patina.usage.reasoning_tokens',c.reasoning_tokens,
        'patina.usage.uncached_input_tokens',CASE WHEN c.input_tokens>=c.cache_read_tokens+coalesce(c.cache_write_tokens,0)
            AND (c.cache_write_tokens IS NOT NULL OR c.provider IN ('openai','openai_compatible','google','gemini','chatgpt','antigravity'))
            THEN c.input_tokens-c.cache_read_tokens-coalesce(c.cache_write_tokens,0) END,
        'patina.usage.complete',c.input_tokens IS NOT NULL AND c.output_tokens IS NOT NULL,
        'patina.usage.estimated_input_tokens',c.estimated_input,
        'patina.usage.estimated_output_tokens',c.estimated_output,
        'patina.generation.id',c.generation_id,'patina.transport.retries',c.transport_retries,
        'patina.generation.attempt',CASE WHEN c.generation_id IS NOT NULL THEN c.generation_attempt END,
        'patina.credential.kind',c.credential_kind,'patina.run.id',c.run_id,
        'patina.attempt.id',c.attempt_id,'patina.request.ordinal',c.ordinal,'patina.request.purpose',c.purpose,
        'patina.execution_policy_version',c.execution_policy_version,'patina.root.id',coalesce(c.execution_root_id,$2),
        'patina.started_at',c.started_at,'patina.finished_at',c.finished_at,
        'patina.stop_reason',coalesce(c.stop_reason,CASE WHEN c.abandoned THEN 'abandoned' WHEN c.finished_at IS NOT NULL AND c.purpose IS NOT NULL THEN 'request_error' END),
        'patina.truncated',c.truncated,'patina.prefix.sha256',c.prefix_sha256,'patina.prefix.bytes',c.prefix_bytes,
        'patina.prefix.change',CASE
            WHEN c.ordinal=1 THEN 'first'
            WHEN c.provider<>c.prior_provider OR c.model<>c.prior_model THEN 'model'
            WHEN c.execution_policy_version<>c.prior_version THEN 'version'
            WHEN c.credential_id IS DISTINCT FROM c.prior_credential THEN 'credential'
            WHEN c.prefix_sha256 IS NULL OR c.prior_prefix IS NULL OR c.prior_tools IS NULL OR c.tools_sha256 IS NULL THEN 'unknown'
            WHEN c.tools_sha256<>c.prior_tools THEN 'tools'
            WHEN c.settings_sha256<>c.prior_settings THEN 'settings'
            WHEN c.prefix_sha256=c.prior_prefix THEN 'unchanged'
            WHEN c.prefix_bytes>c.prior_bytes AND c.prior_length_sha256=c.prior_prefix THEN 'extended'
            WHEN c.context_compacted OR c.prior_purpose='compaction' THEN 'compaction'
            ELSE 'content' END,
        'patina.web_search.requests',c.web_search_requests,
        'patina.web_search.grounded_prompts',c.grounded_prompts,
        'patina.cost.estimated_usd',trim_scale(c.estimate)::text,
        'patina.web_search.cost_usd',CASE WHEN c.credential_kind='api_key' THEN trim_scale(c.web_search_cost_usd)::text END,
        'patina.cost.usd',trim_scale(coalesce(c.cost_usd,c.estimate))::text,
        'patina.cost.status',CASE WHEN c.credential_kind='subscription' THEN 'not_applicable'
          WHEN c.cost_usd IS NOT NULL THEN 'exact' WHEN c.estimate IS NOT NULL THEN 'estimated' ELSE 'missing' END,
        'patina.cost.source',CASE WHEN c.cost_usd IS NULL AND c.estimate IS NOT NULL THEN 'recovery_input_estimate'
          WHEN c.price_revision_id IS NOT NULL THEN 'operator' WHEN c.catalog_prices IS NOT NULL THEN 'catalog' END)
    FROM calls c
    UNION ALL
    SELECT e.id,coalesce(e.delegation_id,e.attempt_id),'execute_tool',jsonb_build_object(
        'gen_ai.operation.name','execute_tool','gen_ai.tool.name',e.name,'gen_ai.tool.call.id',e.id,
        'patina.root.id',e.execution_root_id,'patina.run.id',e.run_id,'patina.attempt.id',e.attempt_id,
        'patina.execution_policy_version',e.execution_policy_version,
        'patina.model_call.id',e.model_call_id,'patina.operation',e.operation,
        'patina.file.path_sha256',e.path_sha256,
        'patina.tool.arguments.sha256',e.argument_sha256,'patina.tool.arguments.bytes',e.argument_bytes,
        'patina.tool.outcome.sha256',e.outcome_sha256,'patina.tool.outcome.bytes',e.outcome_bytes,
        'patina.tool.status',coalesce(e.status,'unknown'),'patina.tool.repeat',e.occurrence>1 AND e.outcome_sha256 IS NOT NULL,
        'patina.started_at',e.started_at,'patina.finished_at',e.finished_at)
    FROM tools e
)
SELECT jsonb_build_object('formatVersion',1,'rootId',a.id,'executionPolicyVersion',a.execution_policy_version,
    'totals',coalesce((SELECT jsonb_agg(subtotal ORDER BY credential_kind) FROM totals),'[]'),
    'experimentVariantId',a.experiment_variant_id,'spans',(SELECT jsonb_agg(jsonb_build_object(
        'id',id,'parentId',parent,'name',name,'attributes',attributes) ORDER BY id) FROM spans))
FROM authorized a
