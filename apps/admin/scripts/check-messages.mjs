import { readFileSync } from 'node:fs';
import settings from '../project.inlang/settings.json' with { type: 'json' };

const catalogs = settings.locales.map((locale) => ({
  locale,
  messages: JSON.parse(readFileSync(`messages/${locale}.json`, 'utf8')),
}));
const keys = new Set(catalogs.flatMap(({ messages }) => Object.keys(messages)));

for (const key of keys) {
  for (const { locale, messages } of catalogs) {
    const value = messages[key];
    if (typeof value !== 'string' || !value.trim()) {
      throw new Error(
        `messages/${locale}.json: missing or empty message "${key}"`,
      );
    }
  }
}
