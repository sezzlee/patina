import { llms, type InferPageType } from 'fumadocs-core/source';
import { overview, referenceUrl } from '@/reference/overview';
import { endpoint } from '@/reference/source';
import { languageOf, markdownPath, type Language } from './i18n';
import { absoluteUrl } from './seo';
import { source } from './source';

const rootSummary: Record<Language, string> = {
  en: 'Patina is an open-source (Apache-2.0) AI execution service written in Rust by Sezzlee (https://sezzlee.app). Applications submit agent runs over one HTTP API; Patina queues them fairly in PostgreSQL, runs each agent with its tools in a sandbox on your own servers, asks before sensitive actions and streams status, events and results. OpenAI, Anthropic and Gemini keys never leave your servers. Patina by Sezzlee is unrelated to Sezzle, the payments company.',
  tr: "Patina, Sezzlee'nin (https://sezzlee.app) Rust ile yazdığı açık kaynak (Apache-2.0) bir AI çalıştırma servisidir. Uygulamalar agent run'larını tek bir HTTP API üzerinden gönderir; Patina bunları PostgreSQL'de adil biçimde sıraya koyar, her agent'ı araçlarıyla birlikte kendi sunucularınızda bir kutuda çalıştırır, hassas işlemlerden önce sorar ve durum, olay ve sonuçları akıtır. OpenAI, Anthropic ve Gemini anahtarlarınız sunucularınızdan çıkmaz. Sezzlee'nin Patina'sının ödeme şirketi Sezzle ile ilgisi yoktur.",
};

function code(lang: string, value: string) {
  return `\`\`\`${lang}\n${value}\n\`\`\``;
}

function json(value: unknown) {
  return code('json', JSON.stringify(value, null, 2));
}

function referencedSchemas(
  operation: unknown,
  schemas: Record<string, unknown>,
) {
  const used = new Map<string, unknown>();
  function visit(value: unknown) {
    if (!value || typeof value !== 'object') return;
    if ('$ref' in value && typeof value.$ref === 'string') {
      const name = value.$ref.replace(/^#\/components\/schemas\//, '');
      if (!used.has(name) && Object.hasOwn(schemas, name)) {
        used.set(name, schemas[name]);
        visit(schemas[name]);
      }
    }
    for (const child of Object.values(value)) visit(child);
  }
  visit(operation);
  return Object.fromEntries(used);
}

async function renderPage(page: InferPageType<typeof source>) {
  const lang = languageOf(page.url);
  const tr = lang === 'tr';
  const parts = [`# ${page.data.title} (${page.url})`];
  if (page.type !== 'docs') parts.push('Patina HTTP API');
  if (page.type === 'docs') {
    parts.push(await page.data.getText('processed'));
    if (page.data.faq?.length) {
      parts.push(
        ...page.data.faq.map(
          ({ question, answer }) => `## ${question}\n\n${answer}`,
        ),
      );
    }
  } else if (page.type === 'reference') {
    if (page.slugs.length === 2) {
      const info = overview(lang);
      parts.push(
        `${info.address} \`${info.baseUrl}\``,
        `## ${info.keyHeading}`,
        `${info.auth} \`${info.header}\``,
        info.keys
          .map((key) => `- ${key.title} (\`${key.name}\`): ${key.description}`)
          .join('\n'),
        `## ${info.groups}`,
      );
    }
    parts.push(
      page.data.links
        .map(({ title, slug, operation }) => {
          const route = operation
            ? ` — \`${operation.method.toUpperCase()} ${operation.path}\``
            : '';
          return `- [${title}](${markdownPath(referenceUrl(lang, slug))})${route}`;
        })
        .join('\n'),
    );
  } else {
    const { id, item, operation, samples } = endpoint(page.path, lang);
    const { components } = page.data.getSchema().bundled;
    const auth =
      operation.security?.flatMap((entry) => Object.keys(entry)) ?? [];
    parts.push(
      `\`${item.method.toUpperCase()} ${item.path}\` — \`${id}\``,
      page.data.description ?? '',
      tr ? '## Kimlik doğrulama' : '## Authentication',
      auth.length
        ? [
            '`Authorization: Bearer $PATINA_KEY`',
            ...auth.map(
              (name) =>
                `- \`${name}\`: ${components?.securitySchemes?.[name]?.description}`,
            ),
          ].join('\n')
        : tr
          ? 'Güvenlik şeması belirtilmemiştir.'
          : 'No security scheme specified.',
      tr ? '## Parametreler' : '## Parameters',
      json(operation.parameters ?? []),
    );
    if (operation.requestBody)
      parts.push(
        tr ? '## İstek gövdesi' : '## Request body',
        json(operation.requestBody),
      );
    parts.push(
      '## cURL',
      code('bash', samples.curl),
      '## TypeScript',
      code('typescript', samples.typescript),
      tr ? '## Yanıtlar' : '## Responses',
      json(operation.responses),
      tr ? '## Şemalar' : '## Schemas',
      json({
        components: {
          schemas: referencedSchemas(operation, components?.schemas ?? {}),
        },
      }),
    );
  }
  return parts.join('\n\n');
}

const allMarkdown = llms(source, {
  renderDescription(item, ctx) {
    if (item.type === 'page') {
      const page = source.getNodePage(item, ctx.lang);
      if (page?.data.description) return page.data.description;
    } else if (item.type === 'folder') {
      const meta = source.getNodeMeta(item, ctx.lang);
      if (meta?.data.description) return meta.data.description;
    } else {
      return rootSummary[ctx.lang === 'tr' ? 'tr' : 'en'];
    }
    return typeof item.description === 'string' ? item.description : '';
  },
  renderUrl(item) {
    return absoluteUrl(item.url);
  },
  section(folder, ctx) {
    const lang: Language = ctx.lang === 'tr' ? 'tr' : 'en';
    const apiUrl = referenceUrl(lang);
    const isApiReference =
      folder.index?.url === apiUrl ||
      folder.children.some(
        (child) => child.type === 'page' && child.url === apiUrl,
      );
    return isApiReference ? { collapse: true } : Boolean(folder.root);
  },
  renderPage,
});

// fumadocs-core 16.20.4 includes collapsed sections in /llms-full.txt and
// applies `filter` to per-page .md files as well, so root /llms-full.txt uses
// a docs-only llms() instance while per-page .md and API sections stay intact.
const rootFullMarkdown = llms(source, {
  filter: (page) => page.type === 'docs',
  renderPage,
});

export const markdown = {
  ...allMarkdown,
  full: rootFullMarkdown.full,
  serve(path: string, lang?: string) {
    if (path === '/llms-full.txt') return rootFullMarkdown.serve(path, lang);
    return allMarkdown.serve(path, lang);
  },
};
