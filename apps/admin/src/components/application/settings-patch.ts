import type { UpdateApplicationRequest } from '@sezzlee/patina-contracts/admin';

type Settings = Pick<
  UpdateApplicationRequest,
  'executionPolicyVersion' | 'rootDefaults'
> & {
  [
    K in 'limits' | 'retention' | 'envelope' | 'attentionTimeoutHours'
  ]: NonNullable<UpdateApplicationRequest[K]>;
};

export function settingsPatch(
  initial: Settings,
  current: Settings,
): UpdateApplicationRequest {
  const changed = (before: unknown, after: unknown) =>
    JSON.stringify(before) !== JSON.stringify(after);
  const update: UpdateApplicationRequest = {};
  if (
    initial.executionPolicyVersion !== current.executionPolicyVersion &&
    current.executionPolicyVersion !== undefined
  )
    update.executionPolicyVersion = current.executionPolicyVersion;
  if (
    current.rootDefaults &&
    changed(initial.rootDefaults, current.rootDefaults)
  )
    update.rootDefaults = current.rootDefaults;
  if (changed(initial.retention, current.retention))
    update.retention = current.retention;
  if (changed(initial.envelope, current.envelope))
    update.envelope = current.envelope;
  if (initial.attentionTimeoutHours !== current.attentionTimeoutHours)
    update.attentionTimeoutHours = current.attentionTimeoutHours;
  const { limits } = current;
  if (changed(initial.limits, limits)) {
    // maxActiveRuns, maxActiveRunsPerTenant and runQuota are required together.
    const patch = { ...limits };
    for (const key of [
      'maxQueuedRuns',
      'maxQueuedRunsPerTenant',
      'maxActiveWorkflowRuns',
      'maxInputWaitMs',
      'maxRunMcpServers',
      'weight',
      'workflowCreditLimit',
    ] as const) {
      if (patch[key] === initial.limits[key]) delete patch[key];
    }
    update.limits = patch;
  }
  return update;
}
