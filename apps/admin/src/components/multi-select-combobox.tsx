import { m } from '@/paraglide/messages';
import { BanIcon, ChevronsUpDownIcon, PlusIcon, XIcon } from 'lucide-react';
import { useId, useMemo, useState, type ReactNode } from 'react';
import type {
  ComboboxCustomAction,
  ComboboxOption,
} from '@/components/combobox';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import {
  Command,
  CommandEmpty,
  CommandGroup,
  CommandInput,
  CommandItem,
  CommandList,
  CommandSeparator,
} from '@/components/ui/command';
import {
  Popover,
  PopoverContent,
  PopoverTrigger,
} from '@/components/ui/popover';
import { normalizeAsciiDashes } from '@/lib/identifiers';
import { cn } from '@/lib/utils';

export function MultiSelectCombobox({
  id,
  values,
  onValuesChange,
  options,
  placeholder = m.combo_options(),
  searchPlaceholder = m.combo_search(),
  emptyText = m.combo_no_results(),
  maxSelected,
  resolveCustom,
  normalizeCustom = normalizeAsciiDashes,
  isCustomChip,
  renderChipExtra,
  disabled = false,
  mono = false,
  ariaLabel,
}: {
  id?: string | undefined;
  values: readonly string[];
  onValuesChange: (values: string[]) => void;
  options: readonly ComboboxOption[];
  placeholder?: string | undefined;
  searchPlaceholder?: string | undefined;
  emptyText?: string | undefined;
  maxSelected?: number | undefined;
  resolveCustom?:
    ((query: string) => ComboboxCustomAction | undefined) | undefined;
  normalizeCustom?: ((value: string) => string) | undefined;
  isCustomChip?:
    | ((value: string, option: ComboboxOption | undefined) => boolean)
    | undefined;
  renderChipExtra?:
    | ((value: string, option: ComboboxOption | undefined) => ReactNode)
    | undefined;
  disabled?: boolean | undefined;
  mono?: boolean | undefined;
  ariaLabel?: string | undefined;
}) {
  const [open, setOpen] = useState(false);
  const [search, setSearch] = useState('');
  const listId = useId();

  const selectedSet = useMemo(() => new Set(values), [values]);
  const optionByValue = useMemo(
    () => new Map(options.map((option) => [option.value, option])),
    [options],
  );

  const grouped = useMemo(() => {
    const groups = new Map<string, ComboboxOption[]>();
    for (const option of options) {
      const key = option.group ?? '';
      const bucket = groups.get(key);
      if (bucket === undefined) {
        groups.set(key, [option]);
      } else {
        bucket.push(option);
      }
    }
    return Array.from(groups.entries());
  }, [options]);

  const atLimit = maxSelected !== undefined && values.length >= maxSelected;
  const normalizedQuery = normalizeCustom(search).trim();
  const rawCustomAction =
    resolveCustom === undefined ||
    normalizedQuery.length === 0 ||
    optionByValue.has(normalizedQuery) ||
    selectedSet.has(normalizedQuery)
      ? undefined
      : resolveCustom(normalizedQuery);
  const customAction: ComboboxCustomAction | undefined =
    rawCustomAction === undefined
      ? undefined
      : rawCustomAction.kind === 'allow' && atLimit
        ? {
            kind: 'disabled',
            label: rawCustomAction.label,
            reason: m.combo_limit({ count: String(maxSelected) }),
          }
        : rawCustomAction;

  function toggleValue(target: string) {
    if (selectedSet.has(target)) {
      onValuesChange(values.filter((item) => item !== target));
      return;
    }
    if (atLimit) return;
    onValuesChange([...values, target]);
  }

  function addCustomValue(target: string) {
    if (selectedSet.has(target) || atLimit) return;
    onValuesChange([...values, target]);
    setSearch('');
  }

  return (
    <div className="flex flex-col gap-2">
      <div className="flex items-center gap-2">
        <Popover
          open={open}
          onOpenChange={(nextOpen) => {
            setOpen(nextOpen);
            if (!nextOpen) setSearch('');
          }}
        >
          <PopoverTrigger asChild>
            <Button
              id={id}
              type="button"
              variant="outline"
              // oxlint-disable-next-line jsx-a11y/prefer-tag-over-role -- Popover + Command multi-select combobox trigger follows WAI-ARIA combobox pattern
              role="combobox"
              aria-expanded={open}
              aria-controls={listId}
              aria-label={ariaLabel}
              disabled={
                disabled ||
                (options.length === 0 && resolveCustom === undefined)
              }
              className="h-8 flex-1 justify-between gap-2 bg-background px-2.5 font-normal shadow-none hover:bg-background dark:bg-input/30 dark:hover:bg-input/40"
            >
              <span className="truncate text-left text-muted-foreground">
                {values.length === 0
                  ? placeholder
                  : m.combo_selected({ count: String(values.length) })}
              </span>
              <span className="flex shrink-0 items-center gap-1.5">
                <Badge
                  variant={values.length > 0 ? 'secondary' : 'outline'}
                  className="h-5 px-1.5 font-mono-literal text-[11px] tabular-nums"
                >
                  {maxSelected === undefined
                    ? values.length
                    : `${String(values.length)}/${String(maxSelected)}`}
                </Badge>
                <ChevronsUpDownIcon
                  aria-hidden="true"
                  className="size-3.5 text-muted-foreground"
                />
              </span>
            </Button>
          </PopoverTrigger>
          <PopoverContent
            align="start"
            className="w-(--radix-popover-trigger-width) min-w-72 p-0"
          >
            <Command>
              <CommandInput
                value={search}
                onValueChange={setSearch}
                placeholder={searchPlaceholder}
                autoCorrect="off"
                autoCapitalize="off"
                spellCheck={false}
              />
              <CommandList id={listId}>
                {customAction === undefined ? (
                  <CommandEmpty>
                    <span className="text-xs text-muted-foreground">
                      {emptyText}
                    </span>
                  </CommandEmpty>
                ) : null}
                {grouped.map(([groupName, items]) => (
                  <CommandGroup
                    key={groupName || '__default__'}
                    heading={groupName || undefined}
                  >
                    {items.map((option) => {
                      const isSelected = selectedSet.has(option.value);
                      const isDisabled = !isSelected && atLimit;
                      const searchValue = [
                        option.label,
                        option.value,
                        ...(option.keywords ?? []),
                      ].join(' ');
                      return (
                        <CommandItem
                          key={option.value}
                          value={searchValue}
                          disabled={isDisabled}
                          data-checked={isSelected ? 'true' : undefined}
                          onSelect={() => toggleValue(option.value)}
                          className="items-center gap-2 py-1.5"
                        >
                          {option.leading === undefined ? null : (
                            <span className="shrink-0">{option.leading}</span>
                          )}
                          <span className="flex min-w-0 flex-1 flex-col">
                            <span
                              className={cn(
                                'truncate',
                                (mono || option.mono) &&
                                  'font-mono-literal text-xs',
                              )}
                            >
                              {option.label}
                            </span>
                            {option.description ===
                            undefined ? null : typeof option.description ===
                              'string' ? (
                              <span className="truncate text-[11px] text-muted-foreground">
                                {option.description}
                              </span>
                            ) : (
                              <span className="flex flex-wrap items-center gap-x-2 gap-y-0.5 text-[11px] text-muted-foreground">
                                {option.description}
                              </span>
                            )}
                          </span>
                          {option.trailing === undefined ? null : (
                            <span className="shrink-0">{option.trailing}</span>
                          )}
                        </CommandItem>
                      );
                    })}
                  </CommandGroup>
                ))}
                {customAction === undefined ? null : (
                  <>
                    {options.length > 0 ? <CommandSeparator /> : null}
                    <CommandGroup>
                      {customAction.kind === 'allow' ? (
                        <CommandItem
                          value={`__custom__ ${search} ${normalizedQuery}`}
                          onSelect={() => addCustomValue(normalizedQuery)}
                          className="items-center gap-2 py-1.5"
                        >
                          <PlusIcon
                            aria-hidden="true"
                            className="size-3.5 shrink-0 text-status-warn"
                          />
                          <span className="truncate font-mono-literal text-xs">
                            {customAction.label}
                          </span>
                        </CommandItem>
                      ) : (
                        <CommandItem
                          value={`__custom__ ${search} ${normalizedQuery}`}
                          disabled
                          className="items-start gap-2 py-2"
                        >
                          <BanIcon
                            aria-hidden="true"
                            className="mt-0.5 size-3.5 shrink-0 text-foreground/80"
                          />
                          <span className="flex min-w-0 flex-1 flex-col gap-0.5">
                            <span className="truncate font-mono-literal text-xs">
                              {customAction.label}
                            </span>
                            <span className="text-[11px] text-foreground/85">
                              {customAction.reason}
                            </span>
                          </span>
                        </CommandItem>
                      )}
                    </CommandGroup>
                  </>
                )}
              </CommandList>
            </Command>
          </PopoverContent>
        </Popover>
        {values.length > 0 ? (
          <Button
            type="button"
            variant="ghost"
            size="sm"
            onClick={() => onValuesChange([])}
            className="h-8 shrink-0 px-2 text-xs text-muted-foreground"
          >
            {m.common_clear()}
          </Button>
        ) : null}
      </div>

      {values.length === 0 ? null : (
        <ul
          aria-label={m.combo_selected_items()}
          className="flex flex-wrap gap-1.5 rounded-lg border bg-muted/25 p-2"
        >
          {values.map((item) => {
            const meta = optionByValue.get(item);
            const isCustom = isCustomChip?.(item, meta) ?? false;
            const extra = renderChipExtra?.(item, meta);
            const removeButton = (
              <button
                type="button"
                onClick={() => toggleValue(item)}
                aria-label={m.combo_remove({ item: meta?.label ?? item })}
                className="rounded-xs p-0.5 text-muted-foreground transition-colors hover:bg-foreground/10 hover:text-foreground focus-visible:ring-2 focus-visible:ring-ring focus-visible:outline-none"
              >
                <XIcon aria-hidden="true" className="size-3" />
              </button>
            );
            if (isCustom) {
              return (
                <li key={item}>
                  <span
                    className={cn(
                      'inline-flex max-w-full items-center gap-1.5 rounded-full border border-status-warn/35 bg-status-warn/5 py-0.5 pr-1 pl-2 text-xs',
                      mono && 'font-mono-literal',
                    )}
                  >
                    <span className="truncate">{meta?.label ?? item}</span>
                    {extra}
                    {removeButton}
                  </span>
                </li>
              );
            }
            return (
              <li key={item}>
                <Badge
                  variant="secondary"
                  className={cn(
                    'max-w-full gap-1 pr-1 font-normal',
                    mono && 'font-mono-literal text-xs',
                  )}
                >
                  <span className="truncate">{meta?.label ?? item}</span>
                  {meta?.chipMeta === undefined ? null : (
                    <span className="shrink-0 text-[10px] text-muted-foreground tabular-nums">
                      {meta.chipMeta}
                    </span>
                  )}
                  {extra}
                  {removeButton}
                </Badge>
              </li>
            );
          })}
        </ul>
      )}
    </div>
  );
}
