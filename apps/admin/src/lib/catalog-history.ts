import {
  safeJsonNumber,
  zCatalogRollbackResult,
  zCatalogVersions,
} from '@sezzlee/patina-contracts/admin';
import { z } from 'zod';

// History is displayed as text. Keep large literals verbatim until stringify,
// while editable drafts still go through the SDK's safe integer check.
const catalogText = z.string().transform((text): unknown =>
  JSON.parse(
    text,
    (key: string, value: unknown, context?: { source?: string }) => {
      if (
        typeof value === 'number' &&
        Number.isInteger(value) &&
        !Number.isSafeInteger(value) &&
        context?.source &&
        'rawJSON' in JSON &&
        typeof JSON.rawJSON === 'function'
      ) {
        return JSON.rawJSON(context.source);
      }
      return safeJsonNumber(key, value);
    },
  ),
);

export const catalogHistory = catalogText
  .pipe(zCatalogVersions)
  .transform(({ versions }) =>
    versions.map(({ body, ...metadata }) => ({
      ...metadata,
      json: JSON.stringify(body, null, 2),
    })),
  );

export const rollbackReceipt = catalogText
  .pipe(zCatalogRollbackResult)
  .transform(({ receipt }) => receipt);
