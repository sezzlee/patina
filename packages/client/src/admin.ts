import * as wire from '@sezzlee/patina-contracts/admin';
import type {
  ConfigureDeploymentRequest,
  CostReportQuery,
  CreateApiKeyRequest,
  CreateApplicationRequest,
  CreateModelPriceRevisionRequest,
  CreateProviderKeyRequest,
  CreateSubscriptionAccountRequest,
  CreateSubscriptionFeeRevisionRequest,
  ListAdminRunsQuery,
  ListModelPricesData,
  ListSubscriptionFeesData,
  ProviderKeySecret,
  PublishProfileRevisionRequest,
  PublishRoutePolicyRequest,
  SubmitSubscriptionLoginCallbackRequest,
  UpdateApplicationRequest,
} from '@sezzlee/patina-contracts/admin';
import { createClient } from './generated/admin/client/index.js';
import * as sdk from './generated/admin/sdk.gen.js';
import {
  discardResult,
  readResult,
  requestOptions,
  type RequestOptions,
} from './response.js';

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
    configureDeployment(
      body: ConfigureDeploymentRequest,
      options?: RequestOptions,
    ) {
      return discardResult(
        sdk.configureRouteDeployment({ ...opts(options), body }),
      );
    },
    publishRoutePolicy(
      id: string,
      body: PublishRoutePolicyRequest,
      options?: RequestOptions,
    ) {
      return readResult(
        sdk.publishRoutePolicy({
          ...opts(options),
          path: applicationPath(id),
          body,
        }),
        wire.zRoutePolicyRevision,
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
    revokeProviderKey(name: string, options?: RequestOptions) {
      return discardResult(
        sdk.revokeProviderKey({ ...opts(options), path: providerPath(name) }),
      );
    },
    listRuns(query: ListAdminRunsQuery = {}, options?: RequestOptions) {
      return readResult(
        sdk.listAdminRuns({ ...opts(options), query }),
        wire.zListAdminRunsResponse,
      );
    },
    cancelRun(id: string, options?: RequestOptions) {
      const path = { run_id: wire.zRunId.parse(id) };
      return readResult(
        sdk.cancelAdminRun({ ...opts(options), path }),
        wire.zAdminRun,
      );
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
