// Mirrors `patina_contracts::v1::BUILTIN_TOOLS`. builtin-tools.json is checked
// against the Rust list and this file against the JSON, so neither can drift.

export type BuiltinToolDeclaration = 'always' | 'gated';

export type BuiltinToolGate =
  | 'rootLedger'
  | 'sandbox'
  | 'delegate'
  | 'children'
  | 'teamMember'
  | 'askUser'
  | 'workflowOrBackground'
  | 'planning'
  | 'liveWebSearch';

export type BuiltinToolEffect =
  'none' | 'box' | 'runs' | 'input' | 'record' | 'network' | 'gateway';

export interface BuiltinTool {
  readonly name: string;
  readonly declared: BuiltinToolDeclaration;
  readonly gate?: BuiltinToolGate;
  readonly effect: BuiltinToolEffect;
  /** 'target': tool.requested carries the resolved mcp_ or workflow_ name. */
  readonly eventName: 'own' | 'target';
}

export const builtinTools = [
  {
    name: 'search_tools',
    declared: 'always',
    effect: 'none',
    eventName: 'own',
  },
  {
    name: 'call_tool',
    declared: 'always',
    effect: 'gateway',
    eventName: 'target',
  },
  { name: 'skill', declared: 'always', effect: 'none', eventName: 'own' },
  {
    name: 'resources',
    declared: 'gated',
    gate: 'rootLedger',
    effect: 'none',
    eventName: 'own',
  },
  {
    name: 'read',
    declared: 'gated',
    gate: 'sandbox',
    effect: 'none',
    eventName: 'own',
  },
  {
    name: 'grep',
    declared: 'gated',
    gate: 'sandbox',
    effect: 'none',
    eventName: 'own',
  },
  {
    name: 'glob',
    declared: 'gated',
    gate: 'sandbox',
    effect: 'none',
    eventName: 'own',
  },
  {
    name: 'bash',
    declared: 'gated',
    gate: 'sandbox',
    effect: 'box',
    eventName: 'own',
  },
  {
    name: 'job_status',
    declared: 'gated',
    gate: 'sandbox',
    effect: 'none',
    eventName: 'own',
  },
  {
    name: 'job_wait',
    declared: 'gated',
    gate: 'sandbox',
    effect: 'none',
    eventName: 'own',
  },
  {
    name: 'job_stop',
    declared: 'gated',
    gate: 'sandbox',
    effect: 'box',
    eventName: 'own',
  },
  {
    name: 'write',
    declared: 'gated',
    gate: 'sandbox',
    effect: 'box',
    eventName: 'own',
  },
  {
    name: 'edit',
    declared: 'gated',
    gate: 'sandbox',
    effect: 'box',
    eventName: 'own',
  },
  {
    name: 'delegate',
    declared: 'gated',
    gate: 'delegate',
    effect: 'runs',
    eventName: 'own',
  },
  {
    name: 'children',
    declared: 'gated',
    gate: 'children',
    effect: 'runs',
    eventName: 'own',
  },
  {
    name: 'team',
    declared: 'gated',
    gate: 'teamMember',
    effect: 'runs',
    eventName: 'own',
  },
  {
    name: 'ask_user',
    declared: 'gated',
    gate: 'askUser',
    effect: 'input',
    eventName: 'own',
  },
  {
    name: 'report_problem',
    declared: 'gated',
    gate: 'workflowOrBackground',
    effect: 'record',
    eventName: 'own',
  },
  {
    name: 'plan_read',
    declared: 'gated',
    gate: 'planning',
    effect: 'none',
    eventName: 'own',
  },
  {
    name: 'plan_amend',
    declared: 'gated',
    gate: 'planning',
    effect: 'record',
    eventName: 'own',
  },
  {
    name: 'plan_start',
    declared: 'gated',
    gate: 'planning',
    effect: 'runs',
    eventName: 'own',
  },
  {
    name: 'web_fetch',
    declared: 'gated',
    gate: 'liveWebSearch',
    effect: 'network',
    eventName: 'own',
  },
] as const satisfies readonly BuiltinTool[];

export type BuiltinToolName = (typeof builtinTools)[number]['name'];

const byName: ReadonlyMap<string, BuiltinTool> = new Map(
  builtinTools.map((tool) => [tool.name, tool]),
);

export function builtinTool(name: string): BuiltinTool | undefined {
  return byName.get(name);
}

export function isBuiltinToolName(name: string): name is BuiltinToolName {
  return byName.has(name);
}
