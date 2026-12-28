import { m } from '@/paraglide/messages';
import type { AdminModel } from '@sezzlee/patina-contracts/admin';
import { ImageIcon } from 'lucide-react';
import type { ReactNode } from 'react';
import { formatNumber } from '@/lib/format';
import { formatCompactTokenCount, formatModelPricePair } from './model-catalog';

export function renderCatalogMetadata(
  model: AdminModel,
  exact = false,
): ReactNode {
  const count = exact ? formatNumber : formatCompactTokenCount;
  const parts: ReactNode[] = [];
  if (model.inputTokenLimit !== undefined) {
    parts.push(
      <span key="input">
        {m.profiles_input_limit({
          count: count(model.inputTokenLimit),
        })}
      </span>,
    );
  }
  if (
    model.contextSource !== 'estimate' &&
    model.contextWindow !== undefined &&
    model.contextWindow > 0
  ) {
    parts.push(
      <span key="context" className="tabular-nums">
        {m.profiles_context({
          count: count(model.contextWindow),
        })}
      </span>,
    );
  }
  if (model.maxOutputTokens !== undefined && model.maxOutputTokens > 0) {
    parts.push(
      <span key="output" className="tabular-nums">
        {m.profiles_output({
          count: count(model.maxOutputTokens),
        })}
      </span>,
    );
  }
  if (model.imageInput === true) {
    parts.push(
      <span
        key="image"
        title={m.profiles_image_input()}
        className="inline-flex items-center"
      >
        <ImageIcon aria-hidden="true" className="size-3 shrink-0" />
        <span className="sr-only">{m.profiles_image_input()}</span>
      </span>,
    );
  }
  if (model.pricing !== undefined) {
    const sourceHint =
      model.pricing.source === 'operator'
        ? m.profiles_operator_price()
        : m.profiles_catalog_price();
    parts.push(
      <span key="pricing" title={sourceHint} className="tabular-nums">
        {formatModelPricePair(model.pricing)} / 1M
      </span>,
    );
  }

  if (parts.length === 0) {
    return exact ? null : (thinkingLabel(model) ?? m.profiles_no_info());
  }
  return parts;
}

export function thinkingLabel(model: AdminModel) {
  switch (model.thinkingMode) {
    case 'disabled':
      return m.profiles_thinking_disabled();
    case 'budget':
      return m.profiles_thinking_budget();
    case 'adaptive':
      return m.profiles_thinking_adaptive();
    case 'always_on_adaptive':
      return m.profiles_thinking_always();
    case 'level':
      return m.profiles_thinking_level();
    case 'variant':
      return m.profiles_thinking_variant();
    default:
      return model.thinkingSupported
        ? m.profiles_thinking_supported()
        : undefined;
  }
}
