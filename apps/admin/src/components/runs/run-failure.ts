import type { WorkflowFailureCode } from '@sezzlee/patina-contracts/admin';
import type {
  FailureCode,
  WorkflowInvocationFailureCode,
} from '@sezzlee/patina-contracts/v1';
import { z } from 'zod';
import { m } from '@/paraglide/messages';

// AdminRun.failureCode is open-ended. Check coverage against both contracts
// and keep displaying codes introduced by a newer service.
const guidance: Readonly<Partial<Record<string, () => string>>> = {
  resource_exhausted: m.ledger_exhausted,
  execution_stopped: m.ledger_stopped,
  image_url_unsupported: m.runs_failure_image_url_unsupported,
  provider_timeout: m.runs_failure_provider_timeout,
  provider_rate_limited: m.runs_failure_provider_rate_limited,
  provider_auth_expired: m.runs_failure_provider_auth_expired,
  unpriced_model: m.runs_failure_unpriced_model,
  provider_unavailable: m.runs_failure_provider_unavailable,
  provider_error: m.runs_failure_provider_error,
  deadline_exceeded: m.runs_failure_deadline_exceeded,
  queue_timeout: m.runs_failure_queue_timeout,
  interrupted: m.runs_failure_interrupted,
  limit_wait_expired: m.runs_limit_expired,
  attention_expired: m.runs_failure_attention_expired,
  unsupported_capability: m.runs_failure_unsupported_capability,
  tool_gateway_unavailable: m.runs_failure_tool_gateway_unavailable,
  tool_contract_changed: m.runs_failure_tool_contract_changed,
  invalid_tool_output: m.runs_failure_invalid_tool_output,
  anomaly_detected: m.runs_failure_anomaly_detected,
  model_call_limit_exceeded: m.runs_failure_model_call_limit_exceeded,
  internal: m.runs_failure_internal,
  invocation_failed: m.runs_failure_invocation_failed,
  invalid_workflow_output: m.runs_failure_invalid_workflow_output,
  call_depth_exceeded: m.runs_failure_call_depth_exceeded,
  budget_exhausted: m.runs_failure_budget_exhausted,
  evaluation_error: m.runs_failure_evaluation_error,
  invocation_limit: m.runs_failure_invocation_limit,
  item_limit: m.runs_failure_item_limit,
  output_invalid: m.runs_failure_output_invalid,
  tool_outcome_uncertain: m.runs_failure_tool_outcome_uncertain,
  refused: m.runs_failure_refused,
  cancelled: m.runs_failure_cancelled,
} satisfies Record<
  FailureCode | WorkflowFailureCode | WorkflowInvocationFailureCode,
  () => string
>;

export const failureEventSchema = z.object({
  failure: z.object({ code: z.string(), reason: z.string().optional() }),
});

export function failureGuidance(code: string | null, reason?: string) {
  if (code === 'provider_error' && reason === 'output_schema_mismatch')
    return m.runs_failure_output_schema_mismatch();
  return code && Object.hasOwn(guidance, code)
    ? (guidance[code]?.() ?? m.runs_failure_unknown())
    : m.runs_failure_unknown();
}
