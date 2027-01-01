import * as wire from '@sezzlee/patina-contracts/admin';
import type {
  CostReportQuery,
  CreateApiKeyRequest,
  CreateApplicationRequest,
  CreateModelPriceRevisionRequest,
  CreateProviderKeyRequest,
  CreateSubscriptionAccountRequest,
  CreateSubscriptionFeeRevisionRequest,
  ListAdminProblemsQuery,
  ListAdminRunsQuery,
  ListModelPricesData,
  ListSubscriptionFeesData,
  ProviderKeySecret,
  PublishProfileRevisionRequest,
  SubmitSubscriptionLoginCallbackRequest,
  UpdateApplicationRequest,
} from '@sezzlee/patina-contracts/admin';
import { createClient } from './generated/admin/client/index.js';
import * as sdk from './generated/admin/sdk.gen.js';
import { PatinaProtocolError } from './errors.js';
import { readServerSentData } from './server-sent-events.js';
import {
  discardResult,
  readProjection,
  readResult,
  requestOptions,
  type RequestOptions,
} from './response.js';

/** Checks one `data` field of `GET /admin/v1/live/stream` against its schema. */
export function parseLiveStreamEvent(data: string): wire.LiveStreamEvent {
  let raw: unknown;
  try {
    raw = JSON.parse(data, wire.safeJsonNumber);
  } catch {
    throw new PatinaProtocolError(200, 'A live event is not valid JSON.');
  }
  const event = wire.zLiveStreamEvent.safeParse(raw);
  if (!event.success)
    throw new PatinaProtocolError(
      200,
      'A live event does not match the protocol.',
    );
  return event.data;
}

/** Reads the validated events of an open live stream response. */
export async function* readLiveStreamEvents(
  response: Response,
): AsyncGenerator<wire.LiveStreamEvent, void, void> {
  for await (const data of readServerSentData(response))
    yield parseLiveStreamEvent(data);
}

export interface PatinaAdminClientOptions {
  baseUrl: string;
  adminKey: string;
  fetch?: typeof fetch;
}

/** Creates the operator client for server-side use. */
export function createPatinaAdminClient({
  baseUrl,
  adminKey,
  fetch: fetchImpl = fetch,
}: PatinaAdminClientOptions) {
  const client = createClient({ baseUrl, auth: adminKey, fetch: fetchImpl });
  const opts = (options?: RequestOptions) => ({
    client,
    ...requestOptions(options),
  });
  const applicationPath = (id: string) => ({
    application_id: wire.zApplicationId.parse(id),
  });
  const providerPath = (name: string) => ({
    name: wire.providerKeyNameSchema.parse(name),
  });
  const subscriptionPath = (name: string) => ({
    name: wire.subscriptionAccountNameSchema.parse(name),
  });

  return {
    async listApplications(options?: RequestOptions) {
      return (
        await readResult(
          sdk.listApplications(opts(options)),
          wire.zListApplicationsResponse,
        )
      ).applications;
    },
    createApplication(
      body: CreateApplicationRequest,
      options?: RequestOptions,
    ) {
      return readResult(
        sdk.createApplication({ ...opts(options), body }),
        wire.zCreateApplicationResponse,
      );
    },
    getApplication(id: string, options?: RequestOptions) {
      return readResult(
        sdk.getApplication({ ...opts(options), path: applicationPath(id) }),
        wire.zApplicationDetail,
      );
    },
    updateApplication(
      id: string,
      body: UpdateApplicationRequest,
      options?: RequestOptions,
    ) {
      return readResult(
        sdk.updateApplication({
          ...opts(options),
          path: applicationPath(id),
          body,
        }),
        wire.zApplication,
      );
    },
    issueApiKey(
      id: string,
      body: CreateApiKeyRequest,
      options?: RequestOptions,
    ) {
      return readResult(
        sdk.issueApplicationKey({
          ...opts(options),
          path: applicationPath(id),
          body,
        }),
        wire.zIssuedApiKey,
      );
    },
    revokeApiKey(id: string, key: string, options?: RequestOptions) {
      const path = {
        ...applicationPath(id),
        key_id: wire.apiKeyIdSchema.parse(key),
      };
      return readResult(
        sdk.revokeApplicationKey({ ...opts(options), path }),
        wire.zApiKey,
      );
    },
    allowProfile(id: string, profile: string, options?: RequestOptions) {
      const path = {
        ...applicationPath(id),
        profile_id: wire.zProfileId.parse(profile),
      };
      return discardResult(
        sdk.allowApplicationProfile({ ...opts(options), path }),
      );
    },
    disallowProfile(id: string, profile: string, options?: RequestOptions) {
      const path = {
        ...applicationPath(id),
        profile_id: wire.zProfileId.parse(profile),
      };
      return discardResult(
        sdk.disallowApplicationProfile({ ...opts(options), path }),
      );
    },
    async listProfiles(options?: RequestOptions) {
      return (
        await readResult(
          sdk.listAdminProfiles(opts(options)),
          wire.zListAdminProfilesResponse,
        )
      ).profiles;
    },
    async listProfileRevisions(profileId: string, options?: RequestOptions) {
      return (
        await readResult(
          sdk.listProfileRevisions({
            ...opts(options),
            path: { profile_id: wire.zProfileId.parse(profileId) },
          }),
          wire.zListProfileRevisionsResponse,
        )
      ).revisions;
    },
    publishProfileRevision(
      id: string,
      body: PublishProfileRevisionRequest,
      options?: RequestOptions,
    ) {
      const path = { profile_id: wire.zProfileId.parse(id) };
      return readResult(
        sdk.publishProfileRevision({ ...opts(options), path, body }),
        wire.zAdminProfile,
      );
    },
    async listSubscriptions(options?: RequestOptions) {
      return (
        await readResult(
          sdk.listSubscriptionAccounts(opts(options)),
          wire.zListSubscriptionAccountsResponse,
        )
      ).accounts;
    },
    addSubscription(
      body: CreateSubscriptionAccountRequest,
      options?: RequestOptions,
    ) {
      return readResult(
        sdk.createSubscriptionAccount({
          ...opts(options),
          body: wire.zCreateSubscriptionAccountRequest.parse(body),
        }),
        wire.zSubscriptionAccount,
      );
    },
    loginSubscription(name: string, options?: RequestOptions) {
      return readResult(
        sdk.requestSubscriptionLogin({
          ...opts(options),
          path: subscriptionPath(name),
        }),
        wire.zSubscriptionAccount,
      );
    },
    submitSubscriptionLoginCallback(
      name: string,
      body: SubmitSubscriptionLoginCallbackRequest,
      options?: RequestOptions,
    ) {
      return discardResult(
        sdk.submitSubscriptionLoginCallback({
          ...opts(options),
          path: subscriptionPath(name),
          body: wire.zSubmitSubscriptionLoginCallbackRequest.parse(body),
        }),
      );
    },
    revokeSubscription(name: string, options?: RequestOptions) {
      return discardResult(
        sdk.revokeSubscriptionAccount({
          ...opts(options),
          path: subscriptionPath(name),
        }),
      );
    },
    refreshSubscription(name: string, options?: RequestOptions) {
      return discardResult(
        sdk.refreshSubscriptionAccount({
          ...opts(options),
          path: subscriptionPath(name),
        }),
      );
    },
    async listProviderKeys(options?: RequestOptions) {
      return (
        await readResult(
          sdk.listProviderKeys(opts(options)),
          wire.zListProviderKeysResponse,
        )
      ).keys;
    },
    addProviderKey(body: CreateProviderKeyRequest, options?: RequestOptions) {
      return readResult(
        sdk.createProviderKey({ ...opts(options), body }),
        wire.zProviderKey,
      );
    },
    replaceProviderKeySecret(
      name: string,
      secret: ProviderKeySecret,
      options?: RequestOptions,
    ) {
      return readResult(
        sdk.replaceProviderKeySecret({
          ...opts(options),
          path: providerPath(name),
          body: { secret },
        }),
        wire.zProviderKey,
      );
    },
    setProviderKeyContextWindows(
      name: string,
      contextWindows: wire.SetProviderKeyContextWindowsRequest['contextWindows'],
      options?: RequestOptions,
    ) {
      return readResult(
        sdk.setProviderKeyContextWindows({
          ...opts(options),
          path: providerPath(name),
          body: wire.zSetProviderKeyContextWindowsRequest.parse({
            contextWindows,
          }),
        }),
        wire.zProviderKey,
      );
    },
    setProviderCredentialCapacity(
      credential: wire.CapacityCredentialRef,
      body: wire.SetCredentialCapacityRequest,
      options?: RequestOptions,
    ) {
      return discardResult(
        sdk.setProviderCredentialCapacity({
          ...opts(options),
          path: wire.zCapacityCredentialRef.parse(credential),
          body: wire.zSetCredentialCapacityRequest.parse(body),
        }),
      );
    },
    checkProviderKey(name: string, options?: RequestOptions) {
      return discardResult(
        sdk.checkProviderKey({ ...opts(options), path: providerPath(name) }),
      );
    },
    revokeProviderKey(name: string, options?: RequestOptions) {
      return discardResult(
        sdk.revokeProviderKey({ ...opts(options), path: providerPath(name) }),
      );
    },
    listExecutionPlans(
      applicationId: string,
      rootId: string,
      query: NonNullable<wire.ListAdminExecutionPlansData['query']> = {},
      options?: RequestOptions,
    ) {
      return readProjection(
        sdk.listAdminExecutionPlans({
          ...opts(options),
          path: wire.zListAdminExecutionPlansPath.parse({
            application_id: applicationId,
            root_id: rootId,
          }),
          query: wire.zListAdminExecutionPlansQuery.parse(query),
        }),
        wire.zExecutionPlans,
      );
    },
    getExecutionPlan(
      applicationId: string,
      rootId: string,
      planId: string,
      options?: RequestOptions,
    ) {
      return readProjection(
        sdk.getAdminExecutionPlan({
          ...opts(options),
          path: wire.zGetAdminExecutionPlanPath.parse({
            application_id: applicationId,
            root_id: rootId,
            plan_id: planId,
          }),
        }),
        wire.zAdminExecutionPlan,
      );
    },
    getPlanPublication(
      applicationId: string,
      rootId: string,
      planId: string,
      receiptId: string,
      options?: RequestOptions,
    ) {
      return readProjection(
        sdk.getAdminPlanPublication({
          ...opts(options),
          path: wire.zGetAdminPlanPublicationPath.parse({
            application_id: applicationId,
            root_id: rootId,
            plan_id: planId,
            receipt_id: receiptId,
          }),
        }),
        wire.zPlanPublicationReceipt,
      );
    },
    previewPlanPublication(
      applicationId: string,
      rootId: string,
      planId: string,
      body: wire.PreviewPlanPublication,
      options?: RequestOptions,
    ) {
      return readProjection(
        sdk.previewAdminPlanPublication({
          ...opts(options),
          path: wire.zPreviewAdminPlanPublicationPath.parse({
            application_id: applicationId,
            root_id: rootId,
            plan_id: planId,
          }),
          body,
        }),
        wire.zPlanPublicationPreview.omit({ previewToken: true }),
      );
    },
    getExecutionTree(
      applicationId: string,
      id: string,
      options?: RequestOptions,
    ) {
      return readResult(
        sdk.getAdminExecutionTree({
          ...opts(options),
          path: {
            application_id: wire.zApplicationId.parse(applicationId),
            root_id: wire.zRunId.parse(id),
          },
        }),
        wire.zExecutionTree,
      );
    },
    listProblems(query: ListAdminProblemsQuery = {}, options?: RequestOptions) {
      return readResult(
        sdk.listAdminProblems({ ...opts(options), query }),
        wire.zListAdminProblemsResponse,
      );
    },
    listRuns(query: ListAdminRunsQuery = {}, options?: RequestOptions) {
      return readResult(
        sdk.listAdminRuns({ ...opts(options), query }),
        wire.zListAdminRunsResponse,
      );
    },
    /** Resume any limit wait. A provider retry probes the credential. Resume itself leaves shared exhaustion unchanged. */
    resumeRun(
      id: string,
      body: wire.ResumeRunRequest,
      options: RequestOptions & { idempotencyKey: string },
    ) {
      return readResult(
        sdk.resumeAdminRun({
          ...opts(options),
          path: { run_id: wire.zRunId.parse(id) },
          body: wire.zResumeRunRequest.parse(body),
          headers: { 'Idempotency-Key': options.idempotencyKey },
        }),
        wire.zResumeRunReceipt,
      );
    },
    resumeExecution(
      applicationId: string,
      id: string,
      body: wire.ResumeRunRequest,
      options: RequestOptions & { idempotencyKey: string },
    ) {
      return readResult(
        sdk.resumeAdminExecution({
          ...opts(options),
          path: {
            application_id: wire.zApplicationId.parse(applicationId),
            root_id: wire.zRunId.parse(id),
          },
          body: wire.zResumeRunRequest.parse(body),
          headers: { 'Idempotency-Key': options.idempotencyKey },
        }),
        wire.zResumeExecutionReceipt,
      );
    },
    cancelRun(id: string, options?: RequestOptions) {
      const path = { run_id: wire.zRunId.parse(id) };
      return readResult(
        sdk.cancelAdminRun({ ...opts(options), path }),
        wire.zAdminRun,
      );
    },
    getCostBudgets(options?: RequestOptions) {
      return readResult(sdk.getCostBudgets(opts(options)), wire.zCostBudgets);
    },
    getCostReport(query: CostReportQuery, options?: RequestOptions) {
      return readResult(
        sdk.getCostReport({ ...opts(options), query }),
        wire.zCostReport,
      );
    },
    getTopCostRuns(query: CostReportQuery, options?: RequestOptions) {
      return readResult(
        sdk.getTopCostRuns({ ...opts(options), query }),
        wire.zTopCostRuns,
      );
    },
    getLiveBoard(options?: RequestOptions) {
      return readResult(
        sdk.getLiveBoard({ ...opts(options) }),
        wire.zLiveBoard,
      );
    },
    getRunCostReport(id: string, options?: RequestOptions) {
      const path = { run_id: wire.zRunId.parse(id) };
      return readResult(
        sdk.getRunCostReport({ ...opts(options), path }),
        wire.zRunCostReport,
      );
    },
    async listModelPriceRevisions(
      query: NonNullable<ListModelPricesData['query']> = {},
      options?: RequestOptions,
    ) {
      return (
        await readResult(
          sdk.listModelPrices({ ...opts(options), query }),
          wire.zModelPriceList,
        )
      ).revisions;
    },
    createModelPriceRevision(
      body: CreateModelPriceRevisionRequest,
      options?: RequestOptions,
    ) {
      return readResult(
        sdk.createModelPriceRevision({ ...opts(options), body }),
        wire.zModelPriceRevision,
      );
    },
    async listSubscriptionFeeRevisions(
      query: NonNullable<ListSubscriptionFeesData['query']> = {},
      options?: RequestOptions,
    ) {
      return (
        await readResult(
          sdk.listSubscriptionFees({ ...opts(options), query }),
          wire.zSubscriptionFeeList,
        )
      ).revisions;
    },
    createSubscriptionFeeRevision(
      body: CreateSubscriptionFeeRevisionRequest,
      options?: RequestOptions,
    ) {
      return readResult(
        sdk.createSubscriptionFeeRevision({ ...opts(options), body }),
        wire.zSubscriptionFeeRevision,
      );
    },
  };
}

export type PatinaAdminClient = ReturnType<typeof createPatinaAdminClient>;
export { PatinaApiError, PatinaProtocolError } from './errors.js';
export type { RequestOptions } from './response.js';
