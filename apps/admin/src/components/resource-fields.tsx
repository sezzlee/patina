import type {
  ResourceLimits,
  RootDefaults,
} from '@sezzlee/patina-contracts/admin';
import { m } from '@/paraglide/messages';
import { Input } from '@/components/ui/input';

function Numbers<T extends object>({
  fields,
  value,
  onChange,
}: {
  fields: ReadonlyArray<readonly [keyof T, string, number]>;
  value: T;
  onChange: (value: T) => void;
}) {
  return (
    <div className="grid gap-3 sm:grid-cols-2">
      {fields.map(([key, label, min]) => {
        const current = value[key];
        return (
          <label className="space-y-1 text-sm" key={String(key)}>
            {label}
            <Input
              type="number"
              min={min}
              step={1}
              value={typeof current === 'number' ? current : ''}
              onChange={(event) => {
                const next = { ...value };
                if (event.target.value === '') delete next[key];
                else Object.assign(next, { [key]: event.target.valueAsNumber });
                onChange(next);
              }}
            />
          </label>
        );
      })}
    </div>
  );
}

export function ResourceFields(props: {
  value: ResourceLimits;
  onChange: (value: ResourceLimits) => void;
}) {
  return (
    <Numbers<ResourceLimits>
      {...props}
      fields={[
        ['credit', m.ledger_credit(), 1],
        ['executionMs', m.ledger_execution(), 1],
        ['wallMs', m.ledger_wall(), 1],
        ['humanWaitMs', m.ledger_human(), 0],
        ['maxModelAttempts', m.ledger_attempts(), 1],
        ['maxModelTurns', m.ledger_turns(), 1],
        ['maxDepth', m.ledger_depth(), 0],
        ['maxParallel', m.ledger_parallel(), 1],
      ]}
    />
  );
}

export function ServiceFields(props: {
  value: RootDefaults;
  onChange: (value: RootDefaults) => void;
}) {
  return (
    <Numbers<RootDefaults>
      {...props}
      fields={[
        ['serviceLimit', m.ledger_service(), 1],
        ['serviceInputTokenRate', m.ledger_input(), 0],
        ['serviceOutputTokenRate', m.ledger_output(), 0],
        ['maxChildren', m.ledger_children(), 0],
        ['maxDescendants', m.ledger_descendants(), 0],
        ['maxWorkflowCalls', m.ledger_workflow_calls(), 0],
        ['maxInvocations', m.ledger_invocations(), 0],
        ['maxInvocationAttempts', m.ledger_invocation_attempts(), 0],
        ['maxTasks', m.ledger_tasks(), 0],
        ['maxMessages', m.ledger_messages(), 0],
      ]}
    />
  );
}
