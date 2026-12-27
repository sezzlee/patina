import type { ApiErrorCode } from '@sezzlee/patina-contracts/admin';
import { m } from '@/paraglide/messages';

const titles: Partial<Record<ApiErrorCode, () => string>> = {
  conflict: m.rejection_conflict,
  gateway_catalog_drain_required: m.gateway_drain_required,
  invalid_request: m.rejection_invalid,
  not_found: m.shell_missing,
};

export function rejectionTitle(code: ApiErrorCode): string {
  return titles[code]?.() ?? m.rejection_rejected();
}
