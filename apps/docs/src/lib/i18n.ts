import { defineI18n } from 'fumadocs-core/i18n';

export const i18n = defineI18n({
  defaultLanguage: 'en',
  languages: ['en', 'tr'],
  hideLocale: 'default-locale',
  fallbackLanguage: null,
});

export type Language = (typeof i18n.languages)[number];

export const docsBase = '/docs';

export function docsUrl(lang: Language) {
  return lang === 'tr' ? `/tr${docsBase}` : docsBase;
}

export function languageOf(path: string): Language {
  return path === '/tr' || path.startsWith('/tr/') ? 'tr' : 'en';
}

export function markdownPath(url: string) {
  return `${url}.md`;
}
