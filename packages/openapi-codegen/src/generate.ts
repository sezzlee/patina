import {
  cp,
  mkdir,
  mkdtemp,
  readFile,
  readdir,
  rm,
  writeFile,
} from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { fromRef, ref } from '@hey-api/codegen-core';
import { createClient } from '@hey-api/openapi-ts';
import type { UserConfig } from '@hey-api/openapi-ts';
import ts from 'typescript';

const root = resolve(import.meta.dirname, '../../..');
const targets = [
  { name: 'v1', spec: 'openapi.json' },
  { name: 'admin', spec: 'openapi.admin.json' },
] as const;

const plugins = [
  '@hey-api/typescript',
  { name: '@hey-api/client-fetch', bundle: true },
  { name: '@hey-api/sdk', validator: false },
  {
    name: 'zod',
    compatibilityVersion: 4,
    dates: { offset: true },
    definitions: true,
    requests: true,
    responses: true,
    $resolvers: {
      object(ctx) {
        const {
          $,
          schema,
          symbols: { z },
        } = ctx;
        const path = fromRef(ctx.path);
        const parameterGroup =
          path[0] === 'paths' &&
          path.length === 4 &&
          (path[3] === 'query' || path[3] === 'headers' || path[3] === 'path');

        // The 3.1 parser turns additionalProperties: false into an IR never schema.
        const extra = schema.additionalProperties;
        if (extra === false || extra?.type === 'never' || parameterGroup) {
          return $(z).attr('strictObject').call(ctx.nodes.shape(ctx));
        }

        if (extra && Object.keys(schema.properties ?? {}).length > 0) {
          // A profile's adapter settings are a mix of known fields and an open map.
          const additional = ctx.walk(extra, {
            path: ref([...path, 'additionalProperties']),
            plugin: ctx.plugin,
          });
          ctx._childResults.push(additional);
          return $(z)
            .attr('object')
            .call(ctx.nodes.shape(ctx))
            .attr('catchall')
            .call(ctx.applyModifiers(additional, {}).chain);
        }
      },
    },
  },
] satisfies NonNullable<UserConfig['plugins']>;

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function normalizeJsonIntegers(value: unknown): void {
  if (Array.isArray(value)) {
    for (const item of value) normalizeJsonIntegers(item);
    return;
  }
  if (!isRecord(value)) return;

  // These formats describe JSON numbers in the Rust specs. Removing just the
  // format keeps their integer and range constraints in both generated layers.
  const type = value.type;
  const numeric =
    type === 'integer' ||
    type === 'number' ||
    (Array.isArray(type) &&
      (type.includes('integer') || type.includes('number')));
  if (numeric && (value.format === 'int64' || value.format === 'uint64')) {
    if (value.format === 'uint64' && value.minimum === undefined)
      value.minimum = 0;
    delete value.format;
  }
  for (const item of Object.values(value)) normalizeJsonIntegers(item);
}

async function fileNames(dir: string, prefix = ''): Promise<string[]> {
  let entries;
  try {
    entries = await readdir(dir, { withFileTypes: true });
  } catch (error) {
    if (isRecord(error) && error.code === 'ENOENT') return [];
    throw error;
  }
  const paths: string[] = [];
  for (const entry of entries) {
    const relative = join(prefix, entry.name);
    if (entry.isDirectory()) {
      paths.push(...(await fileNames(join(dir, entry.name), relative)));
    } else if (entry.isFile()) {
      paths.push(relative);
    } else {
      throw new Error(
        'Unsupported generated output entry ' + join(dir, entry.name),
      );
    }
  }
  return paths.sort();
}

async function changedFiles(
  staged: string,
  destination: string,
): Promise<string[]> {
  const stagedNames = new Set(await fileNames(staged));
  const currentNames = new Set(await fileNames(destination));
  const changed: string[] = [];
  for (const file of [...new Set([...stagedNames, ...currentNames])].sort()) {
    if (!stagedNames.has(file) || !currentNames.has(file)) {
      changed.push(file);
      continue;
    }
    const [next, current] = await Promise.all([
      readFile(join(staged, file)),
      readFile(join(destination, file)),
    ]);
    if (!next.equals(current)) changed.push(file);
  }
  return changed;
}

// Hey API 0.99.0's bundled Fetch runtime uses explicit undefined values in these
// places. Keep the generated runtime compatible with exactOptionalPropertyTypes.
async function fixFetchRuntime(root: string) {
  const changes = {
    'client/types.gen.ts': [
      ['serializedBody?: string;', 'serializedBody?: string | undefined;'],
      [
        'path?: Record<string, unknown>;',
        'path?: Record<string, unknown> | undefined;',
      ],
      [
        'query?: Record<string, unknown>;',
        'query?: Record<string, unknown> | undefined;',
      ],
    ],
    // Enforce the same integer range in the raw bindings, SDK and editor.
    'core/bodySerializer.gen.ts': [
      [
        'import type { ArrayStyle',
        "import { safeJsonNumber } from '@sezzlee/patina-contracts';\nimport type { ArrayStyle",
      ],
      [
        "typeof value === 'bigint' ? value.toString() : value",
        "typeof value === 'bigint' ? value.toString() : safeJsonNumber(_key, value)",
      ],
    ],
    'client/client.gen.ts': [
      [
        'import { createSseClient }',
        "import { safeJsonNumber } from '@sezzlee/patina-contracts';\nimport { createSseClient }",
      ],
      ['JSON.parse(text)', 'JSON.parse(text, safeJsonNumber)'],
      [
        'body: opts.body as BodyInit | null | undefined,',
        'body: (opts.body as BodyInit | null | undefined) ?? null,',
      ],
    ],
    'core/utils.gen.ts': [
      [
        'path?: Record<string, unknown>;',
        'path?: Record<string, unknown> | undefined;',
      ],
      [
        'query?: Record<string, unknown>;',
        'query?: Record<string, unknown> | undefined;',
      ],
    ],
    'core/params.gen.ts': [['map?: string;', 'map?: string | undefined;']],
    'core/pathSerializer.gen.ts': [
      ['allowReserved?: boolean;', 'allowReserved?: boolean | undefined;'],
    ],
    'core/serverSentEvents.gen.ts': [
      [
        'body: options.serializedBody,',
        'body: options.serializedBody ?? null,',
      ],
      ['event?: string;', 'event?: string | undefined;'],
      ['id?: string;', 'id?: string | undefined;'],
    ],
  } as const;
  for (const [file, replacements] of Object.entries(changes)) {
    const path = join(root, file);
    let source = await readFile(path, 'utf8');
    for (const [before, after] of replacements) {
      if (!source.includes(before))
        throw new Error('Fetch runtime changed in ' + file + ': ' + before);
      source = source.replaceAll(before, after);
    }
    await writeFile(path, source);
  }
}

async function splitOutput(
  source: string,
  temporary: string,
  surface: 'v1' | 'admin',
) {
  const contracts = join(temporary, 'contracts', surface);
  const client = join(temporary, 'client', surface);
  await Promise.all([
    mkdir(contracts, { recursive: true }),
    mkdir(client, { recursive: true }),
  ]);
  const types = await readFile(join(source, 'types.gen.ts'), 'utf8');
  await writeFile(
    join(contracts, 'types.gen.ts'),
    allowExplicitUndefined(types),
  );
  await cp(join(source, 'zod.gen.ts'), join(contracts, 'zod.gen.ts'));
  for (const entry of await readdir(source)) {
    if (['types.gen.ts', 'zod.gen.ts', 'index.ts'].includes(entry)) continue;
    await cp(join(source, entry), join(client, entry), { recursive: true });
  }
  await fixFetchRuntime(client);
  const banner = '// Generated by packages/openapi-codegen.\n';
  await writeFile(
    join(client, 'types.gen.ts'),
    banner +
      "export type * from '@sezzlee/patina-contracts/" +
      surface +
      "';\n",
  );
  await writeFile(
    join(client, 'index.ts'),
    banner +
      "export * from './sdk.gen.js';\nexport { client } from './client.gen.js';\n",
  );
}

// Zod optional properties allow explicit undefined. The JSON body and query
// serializers omit those properties when sending the generated types.
function allowExplicitUndefined(source: string): string {
  const file = ts.createSourceFile(
    'types.gen.ts',
    source,
    ts.ScriptTarget.Latest,
  );
  const ends: number[] = [];
  function visit(node: ts.Node): void {
    if (ts.isPropertySignature(node) && node.questionToken && node.type) {
      ends.push(node.type.end);
    }
    ts.forEachChild(node, visit);
  }
  visit(file);

  let result = source;
  for (const end of ends.sort((left, right) => right - left)) {
    result = result.slice(0, end) + ' | undefined' + result.slice(end);
  }
  return result;
}

async function main(): Promise<void> {
  const args = process.argv.slice(2);
  const check = args.length === 1 && args[0] === '--check';
  if (args.length > 0 && !check)
    throw new Error('Usage: generate.ts [--check]');

  const temporary = await mkdtemp(join(tmpdir(), 'patina-openapi-'));
  try {
    for (const target of targets) {
      const spec: unknown = JSON.parse(
        await readFile(join(root, target.spec), 'utf8'),
      );
      if (!isRecord(spec) || spec.openapi !== '3.1.0') {
        throw new Error('Expected an OpenAPI 3.1 document in ' + target.spec);
      }
      normalizeJsonIntegers(spec);
      const input = join(temporary, target.spec);
      const output = join(temporary, target.name);
      await writeFile(input, JSON.stringify(spec), 'utf8');
      await createClient({
        input,
        output: { path: output, importFileExtension: '.js', postProcess: [] },
        plugins,
      });
      await splitOutput(output, temporary, target.name);
    }

    const drift: string[] = [];
    for (const name of ['contracts', 'client']) {
      const staged = join(temporary, name);
      const relative = join('packages', name, 'src', 'generated');
      const destination = join(root, relative);
      const changed = await changedFiles(staged, destination);
      if (changed.length === 0) continue;
      if (check) {
        drift.push(...changed.map((file) => join(relative, file)));
      } else {
        await rm(destination, { recursive: true, force: true });
        await cp(staged, destination, { recursive: true });
      }
    }
    if (drift.length > 0) {
      throw new Error(
        'Run pnpm generate:openapi. Generated files differ:\n' +
          drift.join('\n'),
      );
    }
  } finally {
    await rm(temporary, { recursive: true, force: true });
  }
}

await main();
