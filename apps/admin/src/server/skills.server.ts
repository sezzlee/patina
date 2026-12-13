import '@tanstack/react-start/server-only';
import type { PatinaAdminClientOptions } from '@sezzlee/patina-client/admin';
import * as sdk from '@sezzlee/patina-client/admin/generated';
import {
  zSkillList,
  zSkillLockImportResponse,
  zSkillUploadResponse,
  zSkillUsage,
  zSkillVersionList,
  type ApplicationId,
  type ImportSkillLockRequest,
} from '@sezzlee/patina-contracts/admin';
import { z } from 'zod';
import { readResult } from './gateway.server';

/** `null` is the operator's shared catalog; an id is that application's own skills. */
export type SkillOwner = ApplicationId | null;

const done = z.unknown();

export function createSkillsAdminClient({
  baseUrl,
  adminKey,
  fetch: fetchImpl = fetch,
}: PatinaAdminClientOptions) {
  const base = { baseUrl, auth: adminKey, fetch: fetchImpl };

  return {
    async listSkills(owner: SkillOwner) {
      const { skills } = await readResult(
        owner === null
          ? sdk.listAdminSharedSkills(base)
          : sdk.listAdminApplicationSkills({
              ...base,
              path: { application_id: owner },
            }),
        zSkillList,
      );
      return skills;
    },
    async listSkillVersions(owner: SkillOwner, skillId: string) {
      const { versions } = await readResult(
        owner === null
          ? sdk.listAdminSharedSkillVersions({
              ...base,
              path: { skill_id: skillId },
            })
          : sdk.listAdminApplicationSkillVersions({
              ...base,
              path: { application_id: owner, skill_id: skillId },
            }),
        zSkillVersionList,
      );
      return versions;
    },
    async getSkillUsage(owner: SkillOwner, skillId: string) {
      return readResult(
        owner === null
          ? sdk.getAdminSharedSkillUsage({
              ...base,
              path: { skill_id: skillId },
            })
          : sdk.getAdminApplicationSkillUsage({
              ...base,
              path: { application_id: owner, skill_id: skillId },
            }),
        zSkillUsage,
      );
    },
    async uploadSkill(owner: SkillOwner, body: Blob, makeDefault: boolean) {
      return readResult(
        owner === null
          ? sdk.uploadAdminSharedSkill({ ...base, body })
          : sdk.uploadAdminApplicationSkill({
              ...base,
              path: { application_id: owner },
              query: { makeDefault },
              body,
            }),
        zSkillUploadResponse,
      );
    },
    async importSkill(owner: SkillOwner, source: string, makeDefault: boolean) {
      return readResult(
        owner === null
          ? sdk.importAdminSharedSkill({ ...base, body: { source } })
          : sdk.importAdminApplicationSkill({
              ...base,
              path: { application_id: owner },
              body: { source, makeDefault },
            }),
        zSkillUploadResponse,
      );
    },
    async importSkillLock(
      owner: SkillOwner,
      body: ImportSkillLockRequest,
      lockJson: string,
    ) {
      // Reserializing a parsed object can reorder valid numeric skill names.
      const bodySerializer = () =>
        `{"lock":${lockJson},"makeDefault":${body.makeDefault ?? false}}`;
      return readResult(
        owner === null
          ? sdk.importAdminSharedSkillLock({ ...base, body, bodySerializer })
          : sdk.importAdminApplicationSkillLock({
              ...base,
              path: { application_id: owner },
              body,
              bodySerializer,
            }),
        zSkillLockImportResponse,
      );
    },
    async syncSkill(owner: SkillOwner, skillId: string, makeDefault: boolean) {
      return readResult(
        owner === null
          ? sdk.syncAdminSharedSkill({
              ...base,
              path: { skill_id: skillId },
              body: {},
            })
          : sdk.syncAdminApplicationSkill({
              ...base,
              path: { application_id: owner, skill_id: skillId },
              body: { makeDefault },
            }),
        zSkillUploadResponse,
      );
    },
    async setSkillDefault(
      owner: SkillOwner,
      skillId: string,
      version: number | null,
    ) {
      await readResult(
        owner === null
          ? sdk.setAdminSharedSkillDefault({
              ...base,
              path: { skill_id: skillId },
              body: { version },
            })
          : sdk.setAdminApplicationSkillDefault({
              ...base,
              path: { application_id: owner, skill_id: skillId },
              body: { version },
            }),
        done,
      );
    },
    async deleteSkill(owner: SkillOwner, skillId: string) {
      await readResult(
        owner === null
          ? sdk.deleteAdminSharedSkill({ ...base, path: { skill_id: skillId } })
          : sdk.deleteAdminApplicationSkill({
              ...base,
              path: { application_id: owner, skill_id: skillId },
            }),
        done,
      );
    },
    async listEnabledSharedSkills(applicationId: ApplicationId) {
      const { skills } = await readResult(
        sdk.listAdminEnabledSharedSkills({
          ...base,
          path: { application_id: applicationId },
        }),
        zSkillList,
      );
      return skills;
    },
    async setSharedSkillEnabled(
      applicationId: ApplicationId,
      skillId: string,
      enabled: boolean,
    ) {
      const request = {
        ...base,
        path: { application_id: applicationId, skill_id: skillId },
      };
      await readResult(
        enabled
          ? sdk.enableAdminSharedSkill(request)
          : sdk.disableAdminSharedSkill(request),
        done,
      );
    },
  };
}
