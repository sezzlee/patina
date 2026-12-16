import { createFileRoute } from '@tanstack/react-router';
import { absoluteUrl } from '@/lib/seo';
import { source } from '@/lib/source';

interface UrlPair {
  en: string;
  tr: string;
}

function escapeXml(value: string) {
  return value
    .replaceAll('&', '&amp;')
    .replaceAll('<', '&lt;')
    .replaceAll('>', '&gt;')
    .replaceAll('"', '&quot;')
    .replaceAll("'", '&apos;');
}

function urlEntry(loc: string, en: string, tr: string) {
  return [
    '  <url>',
    `    <loc>${escapeXml(loc)}</loc>`,
    `    <xhtml:link rel="alternate" hreflang="en" href="${escapeXml(en)}"/>`,
    `    <xhtml:link rel="alternate" hreflang="tr" href="${escapeXml(tr)}"/>`,
    `    <xhtml:link rel="alternate" hreflang="x-default" href="${escapeXml(en)}"/>`,
    '  </url>',
  ].join('\n');
}

function collectPairs(): UrlPair[] {
  const enPages = source.getPages('en');
  const trBySlug = new Map(
    source.getPages('tr').map((page) => [page.slugs.join('/'), page.url]),
  );
  if (enPages.length !== trBySlug.size) {
    throw new Error(
      `Sitemap locale mismatch: ${enPages.length} en pages vs ${trBySlug.size} tr pages`,
    );
  }
  const docPairs = enPages
    .map((page) => {
      const slug = page.slugs.join('/');
      const tr = trBySlug.get(slug);
      if (!tr) throw new Error(`Missing tr page in sitemap: /${slug}`);
      return { en: page.url, tr };
    })
    .toSorted((a, b) => a.en.localeCompare(b.en));
  return [{ en: '/', tr: '/tr' }, ...docPairs];
}

function buildSitemap() {
  const entries = collectPairs().flatMap(({ en, tr }) => {
    const enUrl = absoluteUrl(en);
    const trUrl = absoluteUrl(tr);
    return [urlEntry(enUrl, enUrl, trUrl), urlEntry(trUrl, enUrl, trUrl)];
  });
  return [
    '<?xml version="1.0" encoding="UTF-8"?>',
    '<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9" xmlns:xhtml="http://www.w3.org/1999/xhtml">',
    ...entries,
    '</urlset>',
    '',
  ].join('\n');
}

export const Route = createFileRoute('/sitemap.xml')({
  server: {
    handlers: {
      GET: () =>
        new Response(buildSitemap(), {
          headers: { 'Content-Type': 'application/xml; charset=utf-8' },
        }),
    },
  },
});
