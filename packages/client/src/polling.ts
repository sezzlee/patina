export const MAX_STREAM_FAILURES = 5;
export const RECONNECT_DELAY_MS = 500;
// A root workflow admits at most 1,000 invocations, including called steps.
// Allow a page per invocation plus one per workflow, even with tiny pages.
export const MAX_WORKFLOW_PAGES_PER_POLL = 2_001;

export function delay(ms: number) {
  return new Promise<void>((resolve) => setTimeout(resolve, ms));
}
