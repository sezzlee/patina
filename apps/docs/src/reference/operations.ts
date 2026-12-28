import type { Language } from '../lib/i18n.ts';
import { teams } from './team-operations.ts';
import { catalog, profile } from './catalog-operations.ts';
import { sessions, files } from './session-operations.ts';
import { runsAndStreaming } from './run-operations.ts';
import { workflows } from './workflow-operations.ts';
import { skills } from './skill-operations.ts';
import { applicationGateway, externalMcp } from './integration-operations.ts';
import { usageAndSettlement } from './usage-operations.ts';

export const baseUrl = {
  en: 'https://<your-router-host>',
  tr: 'https://<router-adresiniz>',
};

export const keys = {
  applicationKey: {
    en: { title: 'Application key', description: 'Application API key.' },
    tr: {
      title: 'Uygulama anahtarı',
      description: 'Uygulamanın API anahtarı.',
    },
  },
};

interface Group {
  slug: string;
  title: Record<Language, string>;
  operations: Record<
    string,
    Record<Language, { title: string; description: string }>
  >;
}

export const groups: Group[] = [
  teams,
  catalog,
  profile,
  sessions,
  runsAndStreaming,
  workflows,
  files,
  skills,
  applicationGateway,
  externalMcp,
  usageAndSettlement,
];
