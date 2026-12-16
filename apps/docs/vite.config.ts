import { globSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import tailwindcss from '@tailwindcss/vite';
import { tanstackStart } from '@tanstack/react-start/plugin/vite';
import viteReact from '@vitejs/plugin-react';
import { createGetUrl, getSlugs } from 'fumadocs-core/source';
import { fumadocsMdx } from 'fumadocs-mdx/vite';
import { defineConfig } from 'vite';
import { docsBase, i18n, markdownPath } from './src/lib/i18n.ts';
import { apiPages, indexes } from './src/reference/source.ts';

const getUrl = createGetUrl(docsBase, i18n);
const routes = new Map<string, Set<string>>();
function addPage(slugs: string[], locale: string) {
  const slug = slugs.join('/');
  const languages = routes.get(slug) ?? new Set<string>();
  if (languages.has(locale))
    throw new Error(`Duplicate ${locale} page: /${slug}`);
  languages.add(locale);
  routes.set(slug, languages);
}
for (const file of globSync('**/*.mdx', { cwd: 'content/docs' })) {
  addPage(
    getSlugs(file.replace(/\.tr\.mdx$/, '.mdx')),
    file.endsWith('.tr.mdx') ? 'tr' : 'en',
  );
}
for (const file of [...indexes.files, ...apiPages.files]) {
  if (file.type === 'page' && file.slugs && file.locale)
    addPage(file.slugs, file.locale);
}
const pages = [
  '/',
  '/tr',
  '/llms.txt',
  '/llms-full.txt',
  '/docs/reference/api/llms.txt',
  '/docs/reference/api/llms-full.txt',
  '/search.json',
  '/tr/search.json',
  '/sitemap.xml',
];
for (const [slug, languages] of routes) {
  for (const lang of i18n.languages) {
    if (!languages.has(lang)) throw new Error(`Missing ${lang} page: /${slug}`);
    const url = getUrl(slug.split('/'), lang);
    pages.push(url, markdownPath(url));
  }
}

export default defineConfig({
  plugins: [
    fumadocsMdx(),
    tailwindcss(),
    tanstackStart({
      pages: [
        ...pages.map((path) => ({ path })),
        { path: '/404', prerender: { outputPath: '/404.html' } },
      ],
      prerender: {
        enabled: true,
        autoStaticPathsDiscovery: false,
        crawlLinks: false,
        failOnError: true,
      },
    }),
    viteReact(),
  ],
  resolve: {
    alias: { '@': fileURLToPath(new URL('./src', import.meta.url)) },
  },
  server: { fs: { allow: ['.'] } },
});
