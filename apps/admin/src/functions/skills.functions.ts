import { m } from '@/paraglide/messages';
import {
  applicationIdSchema,
  zImportSkillLockRequest,
  zSetSkillDefaultRequest,
} from '@sezzlee/patina-contracts/admin';
import { createServerFn } from '@tanstack/react-start';
import { z } from 'zod';

export const SKILL_ZIP_MAX_BYTES = 8 * 1024 * 1024;
export const SKILL_LOCK_MAX_BYTES = 256 * 1024;

const ownerRef = z.strictObject({ owner: applicationIdSchema.nullable() });
const skillRef = ownerRef.extend({ skillId: z.uuid() });
const applicationRef = z.strictObject({ applicationId: applicationIdSchema });

export const listSkills = createServerFn()
  .validator(ownerRef)
  .handler(async ({ data }) => {
    const { readAdmin } = await import('../server/admin.server');
    return readAdmin((admin) => admin.listSkills(data.owner));
  });

export const listSkillVersions = createServerFn()
  .validator(skillRef)
  .handler(async ({ data }) => {
    const { readAdmin } = await import('../server/admin.server');
    return readAdmin((admin) =>
      admin.listSkillVersions(data.owner, data.skillId),
    );
  });

export const getSkillUsage = createServerFn()
  .validator(skillRef)
  .handler(async ({ data }) => {
    const { readAdmin } = await import('../server/admin.server');
    return readAdmin((admin) => admin.getSkillUsage(data.owner, data.skillId));
  });

export const uploadSkill = createServerFn({ method: 'POST' })
  .validator((input: unknown) => {
    if (!(input instanceof FormData)) {
      throw new Error(m.skills_form());
    }
    const file = input.get('package');
    if (!(file instanceof File) || file.size === 0) {
      throw new Error(m.skills_zip());
    }
    if (file.size > SKILL_ZIP_MAX_BYTES) {
      throw new Error(m.skills_too_large());
    }
    const owner = input.get('owner');
    return {
      owner: applicationIdSchema
        .nullable()
        .parse(owner === null || owner === '' ? null : owner),
      makeDefault: input.get('makeDefault') === 'true',
      file,
    };
  })
  .handler(async ({ data: { owner, makeDefault, file } }) => {
    const { changeAdmin } = await import('../server/admin.server');
    return changeAdmin((admin) => admin.uploadSkill(owner, file, makeDefault));
  });

export const importSkill = createServerFn({ method: 'POST' })
  .validator(
    ownerRef.extend({
      source: z.string().trim().min(1).max(2048),
      makeDefault: z.boolean(),
    }),
  )
  .handler(async ({ data }) => {
    const { changeAdmin } = await import('../server/admin.server');
    return changeAdmin((admin) =>
      admin.importSkill(data.owner, data.source, data.makeDefault),
    );
  });

export const importSkillLock = createServerFn({ method: 'POST' })
  .validator(
    ownerRef.extend({
      makeDefault: zImportSkillLockRequest.shape.makeDefault,
      lockJson: z.string().transform((raw, ctx) => {
        if (new TextEncoder().encode(raw).byteLength > SKILL_LOCK_MAX_BYTES) {
          ctx.addIssue({
            code: 'custom',
            message: m.skills_lock_size(),
          });
          return z.NEVER;
        }
        try {
          const parsed = zImportSkillLockRequest.shape.lock.safeParse(
            JSON.parse(raw),
          );
          if (parsed.success) return { raw, object: parsed.data };
        } catch {
          // Invalid JSON and non-object JSON use the same file error.
        }
        ctx.addIssue({
          code: 'custom',
          message: m.skills_lock_invalid(),
        });
        return z.NEVER;
      }),
    }),
  )
  .handler(async ({ data: { owner, lockJson, makeDefault } }) => {
    const { changeAdmin } = await import('../server/admin.server');
    return changeAdmin((admin) =>
      admin.importSkillLock(
        owner,
        { lock: lockJson.object, makeDefault },
        lockJson.raw,
      ),
    );
  });

export const syncSkill = createServerFn({ method: 'POST' })
  .validator(skillRef.extend({ makeDefault: z.boolean() }))
  .handler(async ({ data }) => {
    const { changeAdmin } = await import('../server/admin.server');
    return changeAdmin((admin) =>
      admin.syncSkill(data.owner, data.skillId, data.makeDefault),
    );
  });

export const setSkillDefault = createServerFn({ method: 'POST' })
  .validator(skillRef.extend(zSetSkillDefaultRequest.shape))
  .handler(async ({ data }) => {
    const { changeAdmin } = await import('../server/admin.server');
    return changeAdmin((admin) =>
      admin.setSkillDefault(data.owner, data.skillId, data.version),
    );
  });

export const deleteSkill = createServerFn({ method: 'POST' })
  .validator(skillRef)
  .handler(async ({ data }) => {
    const { changeAdmin } = await import('../server/admin.server');
    return changeAdmin((admin) => admin.deleteSkill(data.owner, data.skillId));
  });

export const listEnabledSharedSkills = createServerFn()
  .validator(applicationRef)
  .handler(async ({ data }) => {
    const { readAdmin } = await import('../server/admin.server');
    return readAdmin((admin) =>
      admin.listEnabledSharedSkills(data.applicationId),
    );
  });

export const setSharedSkillEnabled = createServerFn({ method: 'POST' })
  .validator(applicationRef.extend({ skillId: z.uuid(), enabled: z.boolean() }))
  .handler(async ({ data }) => {
    const { changeAdmin } = await import('../server/admin.server');
    return changeAdmin((admin) =>
      admin.setSharedSkillEnabled(
        data.applicationId,
        data.skillId,
        data.enabled,
      ),
    );
  });
