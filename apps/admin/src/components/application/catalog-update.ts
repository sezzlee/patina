import {
  type CatalogMatcher,
  type GatewayCatalogSettings,
  zUpdateCatalogPolicy,
} from '@sezzlee/patina-contracts/admin';

export interface CatalogDraft {
  base: GatewayCatalogSettings;
  perUser: boolean;
  fields: Record<string, string>;
}

export function catalogEditor(
  catalog: GatewayCatalogSettings,
  draft: CatalogDraft | null,
) {
  const current: CatalogDraft = draft ?? {
    base: catalog,
    perUser: catalog.policy.mode === 'perUser',
    fields: {},
  };
  return { current, conflict: current.base.revision !== catalog.revision };
}

function matchers(form: FormData, group: string): CatalogMatcher[] {
  function lines(kind: string) {
    const value = form.get(group + '-' + kind);
    return typeof value === 'string'
      ? value.split(/\r?\n/).filter(Boolean)
      : [];
  }
  return [
    ...lines('exact').map((exact) => ({ exact })),
    ...lines('prefix').map((prefix) => ({ prefix })),
  ];
}

export function catalogUpdate(
  form: FormData,
  perUser: boolean,
  expectedRevision: string,
) {
  const policy = perUser
    ? {
        mode: 'perUser',
        rules: {
          deny: matchers(form, 'deny'),
          read: matchers(form, 'read'),
          write: matchers(form, 'write'),
          maxTools: Number(form.get('maxTools')),
          maxBytes: Number(form.get('maxBytes')),
          maxDiscoveryMs: Number(form.get('maxDiscoveryMs')),
        },
      }
    : { mode: 'static' };
  return zUpdateCatalogPolicy.parse({ expectedRevision, policy });
}
