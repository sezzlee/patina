import type { MetaData, PageData, StaticSource } from 'fumadocs-core/source';
import type { OperationItem, OperationObject } from 'fumadocs-openapi';
import { createOpenAPI } from 'fumadocs-openapi/server';
import { i18n, type Language } from '../lib/i18n.ts';
import { translateDescriptions } from './descriptions.ts';
import { addSchemaExamples, examples, parameters } from './examples.ts';
import { groups, keys } from './operations.ts';

export const openapi = createOpenAPI({
  input: { en: '../../openapi.json', tr: '../../openapi.json' },
});

const documents = await openapi.getSchemas();
for (const lang of i18n.languages) {
  const document = documents[lang];
  if (!document) throw new Error(`Missing OpenAPI document: ${lang}`);
  const { bundled } = document;
  addSchemaExamples(bundled);
  if (lang === 'tr') translateDescriptions(bundled);
  for (const [name, copy] of Object.entries(keys)) {
    const scheme = bundled.components?.securitySchemes?.[name];
    if (scheme) scheme.description = copy[lang].description;
  }
}

function slugOf(id: string) {
  return id.replace(/[A-Z]/g, (letter) => `-${letter.toLowerCase()}`);
}

interface Endpoint {
  id: string;
  item: OperationItem;
  operation: OperationObject;
  samples: ReturnType<typeof examples>;
}

const endpoints = new Map<string, Endpoint>();

export function endpoint(path: string, lang: string) {
  const match = endpoints.get(`${lang}:${path}`);
  if (!match) throw new Error(`Unknown API page: ${lang}:${path}`);
  return match;
}

export const apiPages = await openapi.staticSource({
  baseDir: 'api',
  per: 'custom',
  toPages(builder) {
    const lang = builder.id;
    if (lang !== 'en' && lang !== 'tr')
      throw new Error(`Unknown locale: ${lang}`);
    const operations = new Map<
      string,
      { item: OperationItem; operation: OperationObject }
    >();
    const paths = documents[lang]?.bundled.paths;
    for (const item of builder.extract().operations) {
      const operation = paths?.[item.path]?.[item.method];
      const id = operation?.operationId;
      if (!operation || !id || operations.has(id)) {
        throw new Error(
          `Invalid operationId: ${id} (${item.method} ${item.path})`,
        );
      }
      operations.set(id, { item, operation });
    }
    const ids = groups.flatMap((group) => Object.keys(group.operations));
    const missing = [...operations.keys()].filter((id) => !ids.includes(id));
    const extra = ids.filter((id) => !operations.has(id));
    const repeated = ids.filter((id, index) => ids.indexOf(id) !== index);
    const errors = [
      missing.length && `unmapped operationId: ${missing.join(', ')}`,
      extra.length &&
        `operationId absent from openapi.json: ${extra.join(', ')}`,
      repeated.length && `duplicate operationId: ${repeated.join(', ')}`,
    ].filter(Boolean);
    if (errors.length) throw new Error(`API reference: ${errors.join('; ')}`);

    for (const group of groups) {
      for (const [id, copy] of Object.entries(group.operations)) {
        const info = copy[lang];
        if (!info?.title?.trim() || !info.description?.trim()) {
          throw new Error(
            `API reference: missing ${lang} title or description for ${id}`,
          );
        }
        const entry = operations.get(id);
        if (!entry) throw new Error(`Missing operation: ${id}`);
        const { operation, item } = entry;
        for (const parameter of operation.parameters ?? []) {
          if ('name' in parameter)
            parameter.example =
              id === 'listExecutionPlans' && parameter.name === 'after'
                ? parameters.plan_id
                : id === 'listPlanRevisions' && parameter.name === 'after'
                  ? 1
                  : (id === 'listExecutionRoots' ||
                        id === 'getExecutionResources') &&
                      parameter.name === 'after'
                    ? parameters.root_id
                    : parameters[parameter.name];
        }
        const path = `${group.slug}/${slugOf(id)}.mdx`;
        endpoints.set(`${lang}:api/${path}`, {
          item,
          operation,
          id,
          samples: examples(item, operation, lang),
        });
        builder.create({ type: 'operation', schemaId: lang, path, info, item });
      }
    }
  },
});

for (const file of apiPages.files) {
  if (file.type !== 'page') continue;
  file.locale = file.data.getSchema().id;
  const { id, item } = endpoint(file.path, file.locale);
  file.slugs = ['reference', 'api', slugOf(id)];
  file.data.structuredData = {
    headings: [],
    contents: [
      id,
      `${item.method.toUpperCase()} ${item.path}`,
      ...item.path.split(/\W+/),
    ]
      .filter(Boolean)
      .map((content) => ({ heading: undefined, content })),
  };
}

interface IndexData extends PageData {
  title: string;
  description: string;
  links: { title: string; slug: string; operation?: OperationItem }[];
}

export const indexes: StaticSource<{
  pageData: IndexData;
  metaData: MetaData;
}> = { files: [] };

function addIndex(
  locale: Language,
  folder: string,
  title: string,
  description: string,
  links: IndexData['links'],
) {
  indexes.files.push(
    {
      type: 'meta',
      locale,
      path: `${folder}/meta.json`,
      data: { title, pages: ['index', ...links.map((link) => link.slug)] },
    },
    {
      type: 'page',
      locale,
      path: `${folder}/index.mdx`,
      slugs: ['reference', ...folder.split('/')],
      data: {
        title,
        links,
        description,
        structuredData: {
          headings: [],
          contents: links.map((link) => ({
            heading: undefined,
            content: link.title,
          })),
        },
      },
    },
  );
}

for (const lang of i18n.languages) {
  const turkish = lang === 'tr';
  addIndex(
    lang,
    'api',
    turkish ? 'API referansı' : 'API reference',
    turkish
      ? 'Patina HTTP API adresi, anahtar türleri ve işlemleri.'
      : 'Base URL, key types and operations for the Patina HTTP API.',
    groups.map(({ title, slug }) => ({ title: title[lang], slug })),
  );
  for (const group of groups) {
    const folder = `api/${group.slug}`;
    const links = Object.entries(group.operations).map(([id, copy]) => {
      const slug = slugOf(id);
      return {
        title: copy[lang].title,
        slug,
        operation: endpoint(`${folder}/${slug}.mdx`, lang).item,
      };
    });
    addIndex(
      lang,
      folder,
      group.title[lang],
      links.map((link) => link.title).join(' · '),
      links,
    );
  }
}
