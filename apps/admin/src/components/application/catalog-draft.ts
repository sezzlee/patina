import {
  safeJsonNumber,
  type CatalogEntry,
  type CatalogVersion,
} from '@sezzlee/patina-contracts/admin';

type HistoryItem = Pick<CatalogVersion, 'version'> & { json: string };

export function parseCatalogDraft(json: string): unknown {
  return JSON.parse(json, safeJsonNumber);
}

// Only an explicit "copy" can start a draft with a different historical body.
export function draftFromHistory(
  history: readonly HistoryItem[],
  copy?: HistoryItem,
) {
  const head = history[0];
  if (!head) return undefined;
  return { json: (copy ?? head).json, expectedLatestVersion: head.version };
}

export function canPublishDraft(
  draft: ReturnType<typeof draftFromHistory>,
  history: readonly HistoryItem[],
  entry: Pick<CatalogEntry, 'latestVersion'>,
) {
  return (
    draft?.expectedLatestVersion === entry.latestVersion &&
    draft.expectedLatestVersion === history[0]?.version
  );
}
