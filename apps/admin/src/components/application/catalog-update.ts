import {
  type CatalogMatcher,
  zUpdateCatalogPolicy,
} from '@sezzlee/patina-contracts/admin';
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
