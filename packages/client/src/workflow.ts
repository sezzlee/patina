import type {
  AgentSelector,
  CatalogDefinition,
  CatalogVersion,
  WorkflowDefinition,
  WorkflowExpression as Expr,
  WorkflowComparison,
  WorkflowNode as Node,
  WorkflowPathSegment as Segment,
  WorkflowSelector,
  WorkflowTemplatePart,
} from '@sezzlee/patina-contracts/v1';

type NodeOf<K extends Node['kind']> = Extract<Node, { kind: K }>;
type Fields<K extends Node['kind']> = Omit<NodeOf<K>, 'kind'>;

// The marker exists only in the type system. Handles serialize as ordinary nodes.
declare const output: unique symbol;
export type StepHandle<T> = { readonly id: string; readonly [output]?: T };
type Path<T, Depth extends 0[] = []> =
  | []
  | (Depth['length'] extends 16
      ? never
      : T extends readonly (infer E)[]
        ? number extends T['length']
          ? [number, ...Path<E, [...Depth, 0]>]
          : {
              [
                K in keyof T & `${number}`
              ]: K extends `${infer I extends number}`
                ? [I, ...Path<T[K], [...Depth, 0]>]
                : never;
            }[keyof T & `${number}`]
        : T extends object
          ? {
              [K in keyof T & string]: [K, ...Path<T[K], [...Depth, 0]>];
            }[keyof T & string]
          : never);

export function ref<T>(handle: StepHandle<T>, ...path: Path<NoInfer<T>>): Expr;
export function ref(handle: { id: string }, ...path: Segment[]): Expr {
  return { kind: 'step', id: handle.id, path };
}

export function workflow(
  definition: Omit<WorkflowDefinition, 'formatVersion'>,
): Extract<CatalogDefinition, { kind: 'workflow' }> {
  return { kind: 'workflow', definition: { formatVersion: 1, ...definition } };
}

export function agent<T = unknown>(
  options: Fields<'agent'>,
): NodeOf<'agent'> & StepHandle<T> {
  return { ...options, kind: 'agent' };
}
export function tool<T = unknown>(
  options: Fields<'tool'>,
): NodeOf<'tool'> & StepHandle<T> {
  return { ...options, kind: 'tool' };
}
export function gatewayTool<T = unknown>(
  target: Omit<Fields<'tool'>['target'], 'source'>,
  args: Expr,
  options: Omit<Fields<'tool'>, 'target' | 'arguments'>,
): NodeOf<'tool'> & StepHandle<T> {
  return tool<T>({
    ...options,
    arguments: args,
    target: { ...target, source: 'gateway' },
  });
}
export function value<T = unknown>(
  id: string,
  expression: Expr,
): NodeOf<'value'> & StepHandle<T> {
  return { kind: 'value', id, value: expression };
}
export function sequence<T = unknown>(
  id: string,
  steps: Node[],
): NodeOf<'sequence'> & StepHandle<T> {
  return { kind: 'sequence', id, steps };
}
export function parallel<T = unknown>(
  id: string,
  branches: Node[],
): NodeOf<'parallel'> & StepHandle<T> {
  return { kind: 'parallel', id, branches };
}
export function map<T = unknown>(
  options: Fields<'map'>,
): NodeOf<'map'> & StepHandle<T> {
  return { ...options, kind: 'map' };
}
export function repeat<T = unknown>(
  options: Fields<'repeat'>,
): NodeOf<'repeat'> & StepHandle<T> {
  return { ...options, kind: 'repeat' };
}
export function ifElse<T = unknown>(
  options: Fields<'if'>,
): NodeOf<'if'> & StepHandle<T> {
  return { ...options, kind: 'if' };
}

export function literal(value: unknown): Expr {
  return { kind: 'literal', value };
}
export function input(...path: Segment[]): Expr {
  return { kind: 'input', path };
}
export function item(...path: Segment[]): Expr {
  return { kind: 'item', path };
}
export function index(): Expr {
  return { kind: 'index' };
}
export function round(): Expr {
  return { kind: 'round' };
}
export function previous(...path: Segment[]): Expr {
  return { kind: 'previous', path };
}
export function compare(op: WorkflowComparison, left: Expr, right: Expr): Expr {
  return { kind: 'compare', op, left, right };
}
export function all(...of: Expr[]): Expr {
  return { kind: 'all', of };
}
export function any(...of: Expr[]): Expr {
  return { kind: 'any', of };
}
export function concat(...of: Expr[]): Expr {
  return { kind: 'concat', of };
}
export function failure(...path: Segment[]): Expr {
  return { kind: 'failure', path };
}
export function stringConcat(...of: Expr[]): Expr {
  return { kind: 'string_concat', of };
}
export function coalesce(...of: Expr[]): Expr {
  return { kind: 'coalesce', of };
}
export function add(left: Expr, right: Expr): Expr {
  return { kind: 'add', left, right };
}
export function subtract(left: Expr, right: Expr): Expr {
  return { kind: 'subtract', left, right };
}
export function multiply(left: Expr, right: Expr): Expr {
  return { kind: 'multiply', left, right };
}
export function divide(left: Expr, right: Expr): Expr {
  return { kind: 'divide', left, right };
}
export function not(of: Expr): Expr {
  return { kind: 'not', of };
}
export function length(of: Expr): Expr {
  return { kind: 'length', of };
}
export function isNull(of: Expr): Expr {
  return { kind: 'is_null', of };
}
export function compact(of: Expr): Expr {
  return { kind: 'compact', of };
}
export function object(fields: Record<string, Expr>): Expr {
  return { kind: 'object', fields };
}
export function array(...items: Expr[]): Expr {
  return { kind: 'array', items };
}

export function prompt(
  strings: TemplateStringsArray,
  ...expressions: Expr[]
): WorkflowTemplatePart[] {
  const parts: WorkflowTemplatePart[] = [];
  for (const [i, text] of strings.entries()) {
    if (text) parts.push(text);
    const expression = expressions[i];
    if (expression) parts.push(expression);
  }
  return parts;
}

export function agentSelector(
  publication: CatalogVersion,
): Extract<AgentSelector, { type: 'catalog' }> {
  if (publication.body.kind !== 'agent')
    throw new TypeError('Expected an agent publication');
  return {
    type: 'catalog',
    id: publication.entryId,
    version: publication.version,
  };
}
export function workflowSelector(
  publication: CatalogVersion,
): Extract<WorkflowSelector, { type: 'catalog' }> {
  if (publication.body.kind !== 'workflow')
    throw new TypeError('Expected a workflow publication');
  return {
    type: 'catalog',
    id: publication.entryId,
    version: publication.version,
  };
}
