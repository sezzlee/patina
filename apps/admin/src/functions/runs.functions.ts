import {
  runIdSchema,
  zListAdminProblemsQuery,
  zGetAdminExecutionTreePath,
  zListAdminExecutionPlansPath,
  zListAdminExecutionPlansQuery,
  zGetAdminExecutionPlanPath,
  zGetAdminPlanPublicationPath,
  zPreviewAdminPlanPublicationPath,
  zPreviewPlanPublication,
  zRunStatus,
  zPendingInput,
  zQuestionAnswer,
  zResumeRunRequest,
} from '@sezzlee/patina-contracts/admin';
import { createServerFn } from '@tanstack/react-start';
import { z } from 'zod';
import { listAdminRunsQuerySchema } from '@/lib/form-contracts';

const listRunEventsInputSchema = z.strictObject({
  runId: runIdSchema,
  after: z.int().min(0).max(999_999_999).optional(),
  limit: z.int().min(1).max(100).optional(),
});

export const listProblems = createServerFn()
  .validator(zListAdminProblemsQuery)
  .handler(async ({ data }) => {
    const { readAdmin } = await import('../server/admin.server');
    return readAdmin((admin) => admin.listProblems(data));
  });

export const listRuns = createServerFn()
  .validator(listAdminRunsQuerySchema)
  .handler(async ({ data }) => {
    const { readAdmin } = await import('../server/admin.server');
    return readAdmin((admin) => admin.listRuns(data));
  });

export const getRunDetail = createServerFn()
  .validator(z.strictObject({ runId: runIdSchema }))
  .handler(async ({ data }) => {
    const { readRunDetail } = await import('../server/runs.server');
    return readRunDetail(data.runId);
  });

export const getWorkflowTree = createServerFn()
  .validator(zGetAdminExecutionTreePath)
  .handler(async ({ data }) => {
    const { readAdmin } = await import('../server/admin.server');
    return readAdmin(async (admin) => {
      const tree = await admin.getExecutionTree(
        data.application_id,
        data.root_id,
      );
      return tree.spans
        .filter(
          (span) => span.name === 'workflow' || span.name === 'workflow_step',
        )
        .map(({ id, name, parentId, attributes }) => {
          const status = attributes['patina.status'];
          const ordinal = attributes['patina.workflow.ordinal'];
          return {
            id,
            name,
            parentId,
            ordinal: typeof ordinal === 'number' ? ordinal : null,
            status: zRunStatus.safeParse(
              status === 'waiting_mcp_task' ? 'waiting' : status,
            ).data,
          };
        });
    });
  });

const runInputSchema = z.strictObject({
  runId: runIdSchema,
  inputId: zPendingInput.shape.inputId,
});

export const getQuestion = createServerFn({ method: 'POST' })
  .validator(runInputSchema)
  .handler(async ({ data }) => {
    const { readRunQuestion } = await import('../server/runs.server');
    return readRunQuestion(data.runId, data.inputId);
  });

export const answerQuestion = createServerFn({ method: 'POST' })
  .validator(runInputSchema.extend({ value: zQuestionAnswer }))
  .handler(async ({ data }) => {
    const { answerRunQuestion } = await import('../server/runs.server');
    return answerRunQuestion(data.runId, data.inputId, data.value);
  });

export const listRunEvents = createServerFn()
  .validator(listRunEventsInputSchema)
  .handler(async ({ data }) => {
    const { readRunEventsPage } = await import('../server/runs.server');
    return readRunEventsPage(data);
  });

export const resumeRun = createServerFn({ method: 'POST' })
  .validator(
    z.strictObject({
      runId: runIdSchema,
      execution: z
        .strictObject({ applicationId: z.uuid(), rootId: z.uuid() })
        .optional(),
      body: zResumeRunRequest,
      idempotencyKey: z.uuid(),
    }),
  )
  .handler(async ({ data }) => {
    const { changeAdmin } = await import('../server/admin.server');
    const root = data.execution;
    if (root)
      return changeAdmin((admin) =>
        admin.resumeExecution(root.applicationId, root.rootId, data.body, {
          idempotencyKey: data.idempotencyKey,
        }),
      );
    return changeAdmin((admin) =>
      admin.resumeRun(data.runId, data.body, {
        idempotencyKey: data.idempotencyKey,
      }),
    );
  });

export const cancelRun = createServerFn({ method: 'POST' })
  .validator(z.strictObject({ runId: runIdSchema }))
  .handler(async ({ data }) => {
    const { changeAdmin } = await import('../server/admin.server');
    return changeAdmin((admin) => admin.cancelRun(data.runId));
  });

export const listExecutionPlans = createServerFn()
  .validator(
    zListAdminExecutionPlansPath.extend(zListAdminExecutionPlansQuery.shape),
  )
  .handler(async ({ data }) => {
    const { readAdmin } = await import('../server/admin.server');
    const { application_id, root_id, ...query } = data;
    return readAdmin((admin) =>
      admin.listExecutionPlans(application_id, root_id, query),
    );
  });

export const getExecutionPlan = createServerFn()
  .validator(zGetAdminExecutionPlanPath)
  .handler(async ({ data }) => {
    const { readAdmin } = await import('../server/admin.server');
    return readAdmin((admin) =>
      admin.getExecutionPlan(data.application_id, data.root_id, data.plan_id),
    );
  });

export const getPlanPublication = createServerFn()
  .validator(zGetAdminPlanPublicationPath)
  .handler(async ({ data }) => {
    const { readAdmin } = await import('../server/admin.server');
    return readAdmin((admin) =>
      admin.getPlanPublication(
        data.application_id,
        data.root_id,
        data.plan_id,
        data.receipt_id,
      ),
    );
  });

export const previewPlanPublication = createServerFn({ method: 'POST' })
  .validator(
    zPreviewAdminPlanPublicationPath.extend({ body: zPreviewPlanPublication }),
  )
  .handler(async ({ data }) => {
    const { readAdmin } = await import('../server/admin.server');
    return readAdmin(async (admin) => {
      const { outputSchema, resolved, ...review } =
        await admin.previewPlanPublication(
          data.application_id,
          data.root_id,
          data.plan_id,
          data.body,
        );
      return {
        ...review,
        outputSchema: JSON.stringify(outputSchema, null, 2),
        resolved: resolved ? JSON.stringify(resolved, null, 2) : null,
      };
    });
  });
