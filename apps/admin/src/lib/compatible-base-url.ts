import { zCreateProviderKeyRequestWritable } from '@sezzlee/patina-contracts/admin';
import { z } from 'zod';

export const MAX_COMPATIBLE_BASE_URL_BYTES = 2048;

const encoder = new TextEncoder();

function hasControlChar(value: string): boolean {
  for (let index = 0; index < value.length; index += 1) {
    const code = value.charCodeAt(index);
    if (code <= 0x1f || code === 0x7f) {
      return true;
    }
  }
  return false;
}

export function isCompatibleBaseUrl(raw: string): boolean {
  if (raw.length === 0 || hasControlChar(raw)) {
    return false;
  }
  if (encoder.encode(raw).length > MAX_COMPATIBLE_BASE_URL_BYTES) {
    return false;
  }
  if (raw.includes('?') || raw.includes('#')) {
    return false;
  }
  if (/^https?:\/\/[^/]*@/i.test(raw)) {
    return false;
  }
  let url: URL;
  try {
    url = new URL(raw);
  } catch {
    return false;
  }
  if (url.protocol !== 'http:' && url.protocol !== 'https:') {
    return false;
  }
  if (url.hostname === '' || url.username !== '' || url.password !== '') {
    return false;
  }
  url.pathname = url.pathname.replace(/\/+$/, '');
  return encoder.encode(url.toString()).length <= MAX_COMPATIBLE_BASE_URL_BYTES;
}

export const compatibleBaseUrlSchema = z
  .string()
  .trim()
  .pipe(zCreateProviderKeyRequestWritable.shape.baseUrl.unwrap())
  .refine(isCompatibleBaseUrl);
