import { llms } from 'fumadocs-core/source';
import { overview, referenceUrl } from '@/reference/overview';
import { endpoint } from '@/reference/source';
import { languageOf, markdownPath } from './i18n';
import { source } from './source';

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

export const markdown = llms(source, {
  async renderPage(page) {
    const lang = languageOf(page.url);
    const tr = lang === 'tr';
    const parts = [`# ${page.data.title} (${page.url})`];
    if (page.type !== 'docs') parts.push('Patina HTTP API');
    if (page.type === 'docs') {
      parts.push(await page.data.getText('processed'));
    } else if (page.type === 'reference') {
      if (page.slugs.length === 2) {
        const info = overview(lang);
        parts.push(
          `${info.address} \`${info.baseUrl}\``,
          `## ${info.keyHeading}`,
          `${info.auth} \`${info.header}\``,
          info.keys
            .map(
              (key) => `- ${key.title} (\`${key.name}\`): ${key.description}`,
            )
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
  },
});
