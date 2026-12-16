import '@tanstack/react-start/server-only';
import type { PatinaAdminClientOptions } from '@sezzlee/patina-client/admin';
import * as sdk from '@sezzlee/patina-client/admin/generated';
import {
  UnsafeJsonNumberError,
  safeJsonNumber,
  zCatalogEntries,
  zValidateCatalogDefinition,
  type ValidateCatalogDefinition,
  type CatalogIssue,
  zCatalogValidation,
  zCatalogVersions,
  zCatalogVersion,
  zCreateCatalogEntry,
  zPublishCatalogVersion,
  type CreateCatalogEntry,
  type PublishCatalogVersion,
  type ApplicationId,
} from '@sezzlee/patina-contracts/admin';
import { z } from 'zod';
import { readResult } from './gateway.server';

export function createCatalogAdminClient({
  baseUrl,
  adminKey,
  fetch: fetchImpl = fetch,
}: PatinaAdminClientOptions) {
  const base = { baseUrl, auth: adminKey, fetch: fetchImpl };
  return {
    async catalog(application_id: ApplicationId) {
      return (
        await readResult(
          sdk.listCatalogEntries({ ...base, path: { application_id } }),
          zCatalogEntries,
        )
      ).entries;
    },
    async history(application_id: ApplicationId, id: string) {
      const { versions } = await readResult(
        sdk.listCatalogVersions({ ...base, path: { application_id, id } }),
        zCatalogVersions,
      );
      return versions.map(({ body, ...metadata }) => ({
        ...metadata,
        json: JSON.stringify(body, null, 2),
      }));
    },
    async validateCatalogDefinition(
      application_id: ApplicationId,
      json: string,
    ) {
      let body: unknown;
      try {
        body = { body: JSON.parse(json, safeJsonNumber) };
      } catch (error) {
        return [
          {
            code: 'invalid_request',
            path: '',
            message:
              error instanceof UnsafeJsonNumberError
                ? error.message
                : 'Invalid JSON.',
          },
        ] satisfies CatalogIssue[];
      }
      const invalid: CatalogIssue[] = [];
      // Keep the original JSON so the API can check unknown fields too.
      function valid(value: unknown): value is ValidateCatalogDefinition {
        const checked = zValidateCatalogDefinition.safeParse(value);
        if (checked.success) return true;
        for (const { path, message } of checked.error.issues) {
          invalid.push({
            code: 'invalid_request',
            path: path
              .slice(1)
              .map(
                (part) =>
                  '/' +
                  String(part).replaceAll('~', '~0').replaceAll('/', '~1'),
              )
              .join(''),
            message,
          });
        }
        return false;
      }
      if (!valid(body)) return invalid;
      const { issues } = await readResult(
        sdk.validateCatalogDefinition({
          ...base,
          path: { application_id },
          body,
        }),
        zCatalogValidation,
      );
      return issues;
    },
    async publish(
      application_id: ApplicationId,
      id: string | null,
      key: string,
      json: string,
    ) {
      const headers = { 'Idempotency-Key': key };
      const body: unknown = JSON.parse(json, safeJsonNumber);
      // The generator types recursive lazy fields as optional. Validate, then forward
      // the original object so Rust can still reject unknown fields.
      function validCreate(value: unknown): value is CreateCatalogEntry {
        return zCreateCatalogEntry.safeParse(value).success;
      }
      function validVersion(value: unknown): value is PublishCatalogVersion {
        return zPublishCatalogVersion.safeParse(value).success;
      }
      if (id === null && validCreate(body)) {
        return (
          await readResult(
            sdk.createCatalogEntry({
              ...base,
              path: { application_id },
              headers,
              body,
            }),
            zCatalogVersion,
          )
        ).entryId;
      }
      if (id === null || !validVersion(body))
        throw new Error('Invalid definition');
      const version = await readResult(
        sdk.publishCatalogVersion({
          ...base,
          path: { application_id, id },
          headers,
          body,
        }),
        zCatalogVersion,
      );
      return version.entryId;
    },
    async archive(application_id: ApplicationId, id: string) {
      await readResult(
        sdk.archiveCatalogEntry({ ...base, path: { application_id, id } }),
        z.unknown(),
      );
    },
  };
}
