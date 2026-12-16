import { m } from '@/paraglide/messages';
import { BanIcon, ChevronsUpDownIcon, PlusIcon, XIcon } from 'lucide-react';
import { useId, useMemo, useState, type ReactNode } from 'react';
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

export interface ComboboxOption {
  value: string;
  label: string;
  description?: ReactNode;
  chipMeta?: ReactNode;
  keywords?: readonly string[];
  group?: string | undefined;
  leading?: ReactNode;
  trailing?: ReactNode;
  mono?: boolean;
}

export type ComboboxCustomAction =
  | { kind: 'allow'; label: string }
  | { kind: 'disabled'; label: string; reason: string };

export function Combobox({
  id,
  value,
  onValueChange,
  onBlur,
  options,
  placeholder = m.combo_choose(),
  searchPlaceholder = m.combo_search(),
  emptyText = m.combo_no_results(),
  clearLabel,
  allowCustom = false,
  customActionLabel = (query) => m.combo_custom({ value: query }),
  resolveCustom,
  normalizeCustom = normalizeAsciiDashes,
  disabled = false,
  invalid = false,
  mono = false,
  className,
  contentClassName,
  ariaLabel,
  renderValue,
}: {
  id?: string | undefined;
  value: string;
  onValueChange: (value: string) => void;
  onBlur?: (() => void) | undefined;
  options: readonly ComboboxOption[];
  placeholder?: string | undefined;
  searchPlaceholder?: string | undefined;
  emptyText?: string | undefined;
  clearLabel?: string | undefined;
  allowCustom?: boolean | undefined;
  customActionLabel?: ((query: string) => string) | undefined;
  resolveCustom?:
    ((query: string) => ComboboxCustomAction | undefined) | undefined;
  normalizeCustom?: ((value: string) => string) | undefined;
  disabled?: boolean | undefined;
  invalid?: boolean | undefined;
  mono?: boolean | undefined;
  className?: string | undefined;
  contentClassName?: string | undefined;
  ariaLabel?: string | undefined;
  renderValue?: ((option: ComboboxOption | undefined) => ReactNode) | undefined;
}) {
  const [open, setOpen] = useState(false);
  const [search, setSearch] = useState('');
  const listId = useId();

  const optionByValue = useMemo(
    () => new Map(options.map((option) => [option.value, option])),
    [options],
  );
  const selected = value === '' ? undefined : optionByValue.get(value);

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

  const normalizedQuery = normalizeCustom(search).trim();
  const customAction: ComboboxCustomAction | undefined =
    normalizedQuery.length === 0 || optionByValue.has(normalizedQuery)
      ? undefined
      : resolveCustom !== undefined
        ? resolveCustom(normalizedQuery)
        : allowCustom
          ? { kind: 'allow', label: customActionLabel(normalizedQuery) }
          : undefined;

  function selectValue(next: string) {
    onValueChange(next);
    setOpen(false);
    setSearch('');
  }

  return (
    <Popover
      open={open}
      onOpenChange={(nextOpen) => {
        setOpen(nextOpen);
        if (!nextOpen) {
          setSearch('');
          onBlur?.();
        }
      }}
    >
      <PopoverTrigger asChild>
        <Button
          id={id}
          type="button"
          variant="outline"
          // oxlint-disable-next-line jsx-a11y/prefer-tag-over-role -- Popover + Command combobox trigger follows WAI-ARIA combobox pattern
          role="combobox"
          aria-expanded={open}
          aria-controls={listId}
          aria-label={ariaLabel}
          aria-invalid={invalid || undefined}
          disabled={disabled}
          className={cn(
            'h-8 w-full justify-between gap-2 bg-background px-2.5 font-normal shadow-none hover:bg-background focus-visible:border-ring focus-visible:ring-1 focus-visible:ring-ring dark:bg-input/30 dark:hover:bg-input/40',
            invalid &&
              'border-destructive ring-3 ring-destructive/20 dark:border-destructive/50 dark:ring-destructive/40',
            className,
          )}
        >
          <span className="flex min-w-0 flex-1 items-center gap-2 truncate text-left">
            {renderValue !== undefined ? (
              renderValue(selected)
            ) : selected !== undefined ? (
              <>
                {selected.leading === undefined ? null : (
                  <span className="shrink-0">{selected.leading}</span>
                )}
                <span
                  className={cn(
                    'truncate',
                    (mono || selected.mono) && 'font-mono-literal text-xs',
                  )}
                >
                  {selected.label}
                </span>
              </>
            ) : value !== '' ? (
              <span
                className={cn('truncate', mono && 'font-mono-literal text-xs')}
              >
                {value}
              </span>
            ) : (
              <span className="truncate text-muted-foreground">
                {placeholder}
              </span>
            )}
          </span>
          <ChevronsUpDownIcon
            aria-hidden="true"
            className="size-3.5 shrink-0 text-muted-foreground"
          />
        </Button>
      </PopoverTrigger>
      <PopoverContent
        align="start"
        className={cn(
          'w-(--radix-popover-trigger-width) min-w-64 p-0',
          contentClassName,
        )}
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
            {clearLabel !== undefined && value !== '' ? (
              <CommandGroup>
                <CommandItem
                  value={`__clear__ ${clearLabel}`}
                  onSelect={() => selectValue('')}
                  className="text-muted-foreground"
                >
                  <XIcon aria-hidden="true" className="size-3.5" />
                  <span>{clearLabel}</span>
                </CommandItem>
              </CommandGroup>
            ) : null}
            {grouped.map(([groupName, items]) => (
              <CommandGroup
                key={groupName || '__default__'}
                heading={groupName || undefined}
              >
                {items.map((option) => {
                  const isSelected = option.value === value;
                  const searchValue = [
                    option.label,
                    option.value,
                    ...(option.keywords ?? []),
                  ].join(' ');
                  return (
                    <CommandItem
                      key={option.value}
                      value={searchValue}
                      data-checked={isSelected ? 'true' : undefined}
                      onSelect={() => selectValue(option.value)}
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
                        <span className="ml-auto shrink-0">
                          {option.trailing}
                        </span>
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
                      onSelect={() => selectValue(normalizedQuery)}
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
  );
}
