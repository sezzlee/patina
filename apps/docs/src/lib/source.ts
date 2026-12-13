import { loader } from 'fumadocs-core/source';
import { apiPages, indexes, openapi } from '@/reference/source';
import { docs } from './collections';
import { docsBase, i18n } from './i18n';

export const source = loader(
  { docs: docs.toFumadocsSource(), openapi: apiPages, reference: indexes },
  {
    baseUrl: docsBase,
    i18n,
    plugins: [openapi.loaderPlugin()],
    pageTree: {
      transformers: [{ root: (tree) => ({ ...tree, name: 'Patina' }) }],
    },
  },
);
