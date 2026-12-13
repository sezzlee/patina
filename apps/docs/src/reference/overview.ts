import { docsUrl, type Language } from '../lib/i18n';
import { baseUrl, keys } from './operations';

export function overview(lang: Language) {
  const tr = lang === 'tr';
  return {
    address: tr
      ? 'Temel adres, kendi Patina kurulumunuzun adresidir. Örneklerde kullanılan adres:'
      : 'The base URL is the address of your own Patina installation. The examples use:',
    baseUrl: baseUrl[lang],
    keyHeading: tr ? 'Anahtar türleri' : 'Key types',
    auth: tr
      ? 'Anahtar gerektiren işlemlerde kullanılan istek başlığı:'
      : 'Operations that require a key use this request header:',
    header: 'Authorization: Bearer $PATINA_KEY',
    keys: Object.entries(keys).map(([name, copy]) => ({ name, ...copy[lang] })),
    groups: tr ? 'İşlem grupları' : 'Operation groups',
  };
}

export function referenceUrl(lang: Language, slug?: string) {
  return `${docsUrl(lang)}/reference/api${slug ? `/${slug}` : ''}`;
}
