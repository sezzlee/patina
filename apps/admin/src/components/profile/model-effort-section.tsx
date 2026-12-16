import { m } from '@/paraglide/messages';
import type {
  AdminModel,
  ReasoningEffort,
} from '@sezzlee/patina-contracts/admin';
import { CircleAlertIcon } from 'lucide-react';
import { memo, useCallback, useMemo } from 'react';
import {
  REASONING_EFFORTS,
  effortLabel,
  parseReasoningEfforts,
  sortReasoningEfforts,
  type UnsupportedEffortViolation,
} from '@/components/profile/model-catalog';
import { ManualModelBadge } from '@/components/profile/manual-model-badge';
import { Alert, AlertDescription, AlertTitle } from '@/components/ui/alert';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Checkbox } from '@/components/ui/checkbox';
import { Field, FieldDescription, FieldLabel } from '@/components/ui/field';
import { Spinner } from '@/components/ui/spinner';
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from '@/components/ui/table';
import { ToggleGroup, ToggleGroupItem } from '@/components/ui/toggle-group';
import {
  Tooltip,
  TooltipContent,
  TooltipTrigger,
} from '@/components/ui/tooltip';
import { cn } from '@/lib/utils';

export { effortLabel };

export function ModelEffortSection({
  defaultModel,
  selectedModels,
  catalogById,
  catalogLoading,
  isManualModel,
  allowedReasoningEfforts,
  reasoningEffortsByModel,
  unsupportedViolations,
  onAllowedReasoningEffortsChange,
  onReasoningEffortsByModelChange,
}: {
  defaultModel: string;
  selectedModels: readonly string[];
  catalogById: ReadonlyMap<string, AdminModel>;
  catalogLoading: boolean;
  isManualModel?: ((modelId: string) => boolean) | undefined;
  allowedReasoningEfforts: readonly ReasoningEffort[];
  reasoningEffortsByModel: Readonly<Record<string, ReasoningEffort[]>>;
  unsupportedViolations: readonly UnsupportedEffortViolation[];
  onAllowedReasoningEffortsChange: (next: ReasoningEffort[]) => void;
  onReasoningEffortsByModelChange: (
    updater: (
      prev: Record<string, ReasoningEffort[]>,
    ) => Record<string, ReasoningEffort[]>,
  ) => void;
}) {
  const globalSet = useMemo(
    () => new Set<ReasoningEffort>(allowedReasoningEfforts),
    [allowedReasoningEfforts],
  );

  // Only efforts some selected model accepts are offered. When any model's
  // support is unknown nothing can be ruled out, so every effort stays.
  const offered = useMemo(() => {
    const supported = new Set<ReasoningEffort>();
    let unknown = selectedModels.length === 0;
    for (const modelId of selectedModels) {
      const efforts = catalogById.get(modelId)?.reasoningEfforts;
      if (efforts === undefined) {
        unknown = true;
        break;
      }
      for (const effort of efforts) supported.add(effort);
    }
    const options = unknown
      ? REASONING_EFFORTS
      : REASONING_EFFORTS.filter(
          (effort) => supported.has(effort) || globalSet.has(effort),
        );
    return { options, unknown, supported };
  }, [selectedModels, catalogById, globalSet]);

  const overrideCount = useMemo(
    () =>
      selectedModels.reduce(
        (count, modelId) =>
          reasoningEffortsByModel[modelId] === undefined ? count : count + 1,
        0,
      ),
    [selectedModels, reasoningEffortsByModel],
  );

  const setModelOverride = useCallback(
    (modelId: string, efforts: ReasoningEffort[]) => {
      onReasoningEffortsByModelChange((prev) => ({
        ...prev,
        [modelId]: sortReasoningEfforts(efforts),
      }));
    },
    [onReasoningEffortsByModelChange],
  );

  const clearModelOverride = useCallback(
    (modelId: string) => {
      onReasoningEffortsByModelChange((prev) => {
        if (prev[modelId] === undefined) return prev;
        const next: Record<string, ReasoningEffort[]> = {};
        for (const [key, value] of Object.entries(prev)) {
          if (key !== modelId) {
            next[key] = value;
          }
        }
        return next;
      });
    },
    [onReasoningEffortsByModelChange],
  );

  return (
    <div className="flex flex-col gap-4">
      <Field>
        <div className="flex flex-wrap items-center justify-between gap-2">
          <FieldLabel>{m.profiles_general_efforts()}</FieldLabel>
          {allowedReasoningEfforts.length === 0 ? (
            <span className="text-xs text-muted-foreground">
              {m.profiles_no_selection()}
            </span>
          ) : (
            <Badge variant="secondary" className="font-normal tabular-nums">
              {m.profiles_levels({ count: allowedReasoningEfforts.length })}
            </Badge>
          )}
        </div>
        <ToggleGroup
          type="multiple"
          variant="outline"
          size="sm"
          spacing={1}
          value={[...allowedReasoningEfforts]}
          onValueChange={(next) =>
            onAllowedReasoningEffortsChange(parseReasoningEfforts(next))
          }
          aria-label={m.profiles_general_efforts()}
          className="flex-wrap justify-start"
        >
          {offered.options.map((effort) => (
            <ToggleGroupItem
              key={effort}
              value={effort}
              className={cn(
                'data-[state=on]:border-primary data-[state=on]:bg-primary data-[state=on]:text-primary-foreground',
                !offered.unknown &&
                  !offered.supported.has(effort) &&
                  'line-through data-[state=on]:border-destructive data-[state=on]:bg-destructive',
              )}
            >
              {effortLabel(effort)}
            </ToggleGroupItem>
          ))}
        </ToggleGroup>
        {!catalogLoading && !offered.unknown && offered.supported.size === 0 ? (
          <FieldDescription>{m.profiles_no_reasoning()}</FieldDescription>
        ) : null}
        <FieldDescription>
          {offered.unknown && selectedModels.length > 0
            ? m.profiles_efforts_unknown()
            : m.profiles_general_hint()}
        </FieldDescription>
      </Field>

      <div className="flex flex-col gap-2">
        <div className="flex flex-wrap items-center justify-between gap-2">
          <div className="flex flex-wrap items-center gap-2 text-xs">
            <span className="font-medium text-foreground">
              {m.profiles_matrix()}
            </span>
            {selectedModels.length > 0 ? (
              <span className="text-muted-foreground tabular-nums">
                {m.profiles_model_count({ count: selectedModels.length })}
                {overrideCount > 0
                  ? m.profiles_override_count({ count: overrideCount })
                  : ''}
              </span>
            ) : null}
          </div>
          {catalogLoading ? (
            <span className="inline-flex items-center gap-1.5 text-xs text-muted-foreground">
              <Spinner className="size-3" />
              {m.profiles_catalog_loading()}
            </span>
          ) : null}
        </div>

        {selectedModels.length === 0 ? (
          <p className="rounded-lg border border-dashed bg-muted/20 px-3 py-3 text-xs text-muted-foreground">
            {m.profiles_pick_first()}
          </p>
        ) : (
          <div className="overflow-hidden rounded-lg border bg-card [&_[data-slot=table-container]]:max-h-72 [&_[data-slot=table-container]]:overflow-y-auto">
            <Table>
              <TableHeader className="sticky top-0 z-10 bg-muted/95 backdrop-blur-xs">
                <TableRow className="hover:bg-transparent">
                  <TableHead className="min-w-44 bg-muted/95 text-xs">
                    {m.common_model()}
                  </TableHead>
                  {REASONING_EFFORTS.map((effort) => (
                    <TableHead
                      key={effort}
                      className="w-16 bg-muted/95 px-1.5 text-center text-xs"
                    >
                      {effortLabel(effort)}
                    </TableHead>
                  ))}
                  <TableHead className="bg-muted/95 text-right text-xs">
                    {m.common_action()}
                  </TableHead>
                </TableRow>
              </TableHeader>
              <TableBody>
                {selectedModels.map((modelId) => (
                  <ModelEffortRow
                    key={modelId}
                    modelId={modelId}
                    isDefault={modelId === defaultModel}
                    isManual={isManualModel?.(modelId) ?? false}
                    catalogModel={catalogById.get(modelId)}
                    override={reasoningEffortsByModel[modelId]}
                    globalEfforts={allowedReasoningEfforts}
                    globalSet={globalSet}
                    onSetOverride={setModelOverride}
                    onClearOverride={clearModelOverride}
                  />
                ))}
              </TableBody>
            </Table>
          </div>
        )}
      </div>

      {unsupportedViolations.length > 0 ? (
        <Alert variant="destructive">
          <CircleAlertIcon />
          <AlertTitle>{m.profiles_unsupported()}</AlertTitle>
          <AlertDescription>
            <ul className="flex flex-col gap-1">
              {unsupportedViolations.map(
                ({ model, efforts, defaultEffort }) => (
                  <li key={model}>
                    <span className="font-mono-literal text-xs">{model}</span>
                    {efforts.length > 0
                      ? m.profiles_unsupported_levels({
                          levels: efforts.map(effortLabel).join(', '),
                        })
                      : null}
                    {defaultEffort !== undefined
                      ? m.profiles_unsupported_default({
                          level: effortLabel(defaultEffort),
                        })
                      : null}
                  </li>
                ),
              )}
            </ul>
          </AlertDescription>
        </Alert>
      ) : null}
    </div>
  );
}

const ModelEffortRow = memo(function ModelEffortRow({
  modelId,
  isDefault,
  isManual,
  catalogModel,
  override,
  globalEfforts,
  globalSet,
  onSetOverride,
  onClearOverride,
}: {
  modelId: string;
  isDefault: boolean;
  isManual: boolean;
  catalogModel: AdminModel | undefined;
  override: readonly ReasoningEffort[] | undefined;
  globalEfforts: readonly ReasoningEffort[];
  globalSet: ReadonlySet<ReasoningEffort>;
  onSetOverride: (modelId: string, efforts: ReasoningEffort[]) => void;
  onClearOverride: (modelId: string) => void;
}) {
  const isOverridden = override !== undefined;
  const supportedList = catalogModel?.reasoningEfforts;
  const supportedSet = useMemo(
    () =>
      supportedList === undefined
        ? undefined
        : new Set<ReasoningEffort>(supportedList),
    [supportedList],
  );
  const overrideSet = useMemo(
    () => (override === undefined ? undefined : new Set(override)),
    [override],
  );

  const allSupported =
    supportedList === undefined
      ? [...REASONING_EFFORTS]
      : sortReasoningEfforts(supportedList);

  function handleToggle(effort: ReasoningEffort) {
    const effective = override ?? globalEfforts;
    const next = effective.includes(effort)
      ? effective.filter((item) => item !== effort)
      : [...effective, effort];
    onSetOverride(modelId, next);
  }

  return (
    <TableRow className={cn(!isOverridden && 'bg-muted/15')}>
      <TableCell className="align-middle">
        <div className="flex flex-col gap-0.5">
          <div className="flex flex-wrap items-center gap-1.5">
            <span className="max-w-44 truncate font-mono-literal text-xs font-medium">
              {modelId}
            </span>
            {isDefault ? (
              <Badge
                variant="secondary"
                className="h-4 px-1 text-[10px] font-normal"
              >
                {m.effort_default()}
              </Badge>
            ) : null}
            {isManual ? <ManualModelBadge compact /> : null}
          </div>
          <span
            className={cn(
              'text-[11px]',
              isOverridden
                ? 'font-medium text-foreground'
                : 'text-muted-foreground',
            )}
          >
            {isOverridden
              ? override.length === 0
                ? m.profiles_custom_none()
                : m.profiles_custom({ count: String(override.length) })
              : m.profiles_general()}
            {supportedList !== undefined && supportedList.length === 0
              ? m.profiles_no_level()
              : ''}
          </span>
        </div>
      </TableCell>

      {REASONING_EFFORTS.map((effort) => {
        const supported =
          supportedSet === undefined || supportedSet.has(effort);
        const isChecked = (overrideSet ?? globalSet).has(effort);
        const unsupportedAndChecked = !supported && isChecked;
        const label = `${modelId} — ${effortLabel(effort)}`;

        if (!supported && !unsupportedAndChecked) {
          return (
            <TableCell
              key={effort}
              className="px-1.5 text-center [&:has([role=checkbox])]:pr-1.5"
            >
              <Tooltip>
                <TooltipTrigger asChild>
                  <span className="inline-flex cursor-not-allowed items-center justify-center p-1">
                    <Checkbox
                      checked={false}
                      disabled
                      aria-label={m.profiles_unsupported_label({ label })}
                    />
                  </span>
                </TooltipTrigger>
                <TooltipContent>
                  {m.profiles_model_unsupported()}
                </TooltipContent>
              </Tooltip>
            </TableCell>
          );
        }

        const checkbox = (
          <Checkbox
            checked={isChecked}
            onCheckedChange={() => handleToggle(effort)}
            aria-label={label}
            aria-invalid={unsupportedAndChecked || undefined}
            className={cn(!isOverridden && 'opacity-45 hover:opacity-80')}
          />
        );

        return (
          <TableCell
            key={effort}
            className="px-1.5 text-center [&:has([role=checkbox])]:pr-1.5"
          >
            {unsupportedAndChecked ? (
              <Tooltip>
                <TooltipTrigger asChild>
                  <span className="inline-flex items-center justify-center p-1">
                    {checkbox}
                  </span>
                </TooltipTrigger>
                <TooltipContent>
                  {m.profiles_remove_unsupported()}
                </TooltipContent>
              </Tooltip>
            ) : (
              <div className="inline-flex items-center justify-center p-1">
                {checkbox}
              </div>
            )}
          </TableCell>
        );
      })}

      <TableCell className="text-right">
        <div className="inline-flex items-center justify-end gap-0.5">
          <Button
            type="button"
            variant="ghost"
            size="xs"
            disabled={allSupported.length === 0}
            onClick={() => onSetOverride(modelId, allSupported)}
          >
            {m.profiles_select_all()}
          </Button>
          <Button
            type="button"
            variant="ghost"
            size="xs"
            onClick={() => onSetOverride(modelId, [])}
          >
            {m.common_none()}
          </Button>
          <Button
            type="button"
            variant="ghost"
            size="xs"
            disabled={!isOverridden}
            onClick={() => onClearOverride(modelId)}
          >
            {m.profiles_reset()}
          </Button>
        </div>
      </TableCell>
    </TableRow>
  );
});
