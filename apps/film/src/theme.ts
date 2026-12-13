import type { CSSProperties } from 'react';

export type Locale = { lang: 'en' | 'tr' };

export const color = {
  background: '#15191d',
  text: '#e4e7ea',
  muted: '#9aa3ab',
  card: '#191d21',
  raised: '#20252a',
  border: 'rgb(228 231 234 / 10%)',
  rust: '#f0814a',
  ink: '#1f0e06',
  copper: '#dea584',
  patina: '#5cc8b8',
  accent: 'rgb(240 129 74 / 12%)',
};

export const sans = '"IBM Plex Sans Variable"';
export const mono = {
  fontFamily: '"IBM Plex Mono"',
  fontWeight: 500,
  fontSize: 30,
};
export const border = `2px solid ${color.border}`;
export const panel = { background: color.card, border, borderRadius: 26 };
export const row: CSSProperties = {
  display: 'flex',
  alignItems: 'center',
  gap: 20,
};
export const clamp = {
  extrapolateLeft: 'clamp',
  extrapolateRight: 'clamp',
} as const;
