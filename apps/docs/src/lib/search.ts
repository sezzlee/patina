import { createSearchAPI } from 'fumadocs-core/search/server';
import type { Language } from './i18n';
import { source } from './source';

export function search(lang: Language) {
  return createSearchAPI('advanced', {
    language: lang === 'tr' ? 'turkish' : 'english',
    indexes: () =>
      Promise.all(
        source.getPages(lang).map(async (page) => {
          const data =
            page.type === 'docs' ? await page.data.load() : page.data;
          if (!data.structuredData)
            throw new Error(`Missing search content: ${page.url}`);
          return {
            id: page.url,
            url: page.url,
            title: page.data.title,
            description: page.data.description ?? '',
            structuredData:
              typeof data.structuredData === 'function'
                ? await data.structuredData()
                : data.structuredData,
          };
        }),
      ),
  }).staticGET();
}
