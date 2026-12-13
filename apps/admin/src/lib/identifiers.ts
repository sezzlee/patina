const UNICODE_DASHES = /[\u2010-\u2015\u2212\uFE58\uFE63\uFF0D]/g;

const TURKISH_LETTERS: Record<string, string> = {
  ç: 'c',
  ğ: 'g',
  ı: 'i',
  ö: 'o',
  ş: 's',
  ü: 'u',
};

/**
 * Replaces typographic dashes (en/em dash, minus sign, non-breaking hyphen)
 * with an ASCII hyphen-minus so pasted or smart-substituted identifiers pass
 * strict ASCII schemas.
 */
export function normalizeAsciiDashes(value: string): string {
  return value.replace(UNICODE_DASHES, '-');
}

/**
 * Normalizes operator-entered slugs (profile IDs, connection names, app names)
 * into lowercase ASCII hyphenated identifiers without blocking mid-edit typing.
 */
export function normalizeSlugInput(value: string): string {
  return normalizeAsciiDashes(value)
    .toLocaleLowerCase('tr-TR')
    .replace(/[çğıöşü]/g, (letter) => TURKISH_LETTERS[letter] ?? letter)
    .replace(/[\s_]+/g, '-');
}
