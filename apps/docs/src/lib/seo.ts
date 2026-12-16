import type { FaqItem } from './collections';
import type { Language } from './i18n';

export const siteOrigin = 'https://patina.sezzlee.app';
export const sezzleeUrl = 'https://sezzlee.app';
export const githubRepo = 'https://github.com/sezzlee/patina';

const organizationId = `${sezzleeUrl}/#organization`;
const websiteId = `${siteOrigin}/#website`;
const softwareId = `${siteOrigin}/#software`;
const githubOrg = 'https://github.com/sezzlee';
const npmClient = 'https://www.npmjs.com/package/@sezzlee/patina-client';
const licenseUrl = 'https://www.apache.org/licenses/LICENSE-2.0';
const ogImageSize = { width: '1920', height: '1080' } as const;

export const landingMeta = {
  en: {
    headline: 'Run AI agents for all your apps on your own servers.',
    intro:
      'Patina runs each agent with its tools in a sandbox, asks before sensitive actions and resumes the run if a worker dies. Bring OpenAI, Anthropic or Gemini keys; they never leave your servers.',
  },
  tr: {
    headline: "Uygulamalarınızın agent'larını kendi sunucunuzda çalıştırın.",
    intro:
      "Patina her agent'ı araçlarıyla bir kutuda çalıştırır, hassas işlemlerden önce sorar, worker ölürse run'ı sürdürür. OpenAI, Anthropic ya da Gemini anahtarlarınız sunucunuzdan çıkmaz.",
  },
} as const satisfies Record<Language, { headline: string; intro: string }>;

export interface BreadcrumbItem {
  name: string;
  url: string;
}

export function absoluteUrl(path: string) {
  const normalized = path === '/' ? '/' : path.replace(/\/+$/, '');
  return `${siteOrigin}${normalized.startsWith('/') ? normalized : `/${normalized}`}`;
}

export function alternatePaths(path: string): Record<Language, string> {
  const normalized = path === '/' ? '/' : path.replace(/\/+$/, '');
  if (normalized === '/' || normalized === '/tr') {
    return { en: '/', tr: '/tr' };
  }
  if (normalized.startsWith('/tr/')) {
    return { en: normalized.slice(3), tr: normalized };
  }
  return { en: normalized, tr: `/tr${normalized}` };
}

function serializeJsonLd(data: Record<string, unknown>) {
  // Escape '<' so inline JSON cannot close the surrounding <script> tag.
  return JSON.stringify(data).replace(/</g, '\\u003c');
}

function pageHead(input: {
  lang: Language;
  path: string;
  title: string;
  description?: string | undefined;
  type: 'website' | 'article';
  jsonLd: Record<string, unknown>;
}) {
  const { lang, path, title, description, type, jsonLd } = input;
  const url = absoluteUrl(path);
  const alternates = alternatePaths(path);
  const enUrl = absoluteUrl(alternates.en);
  const trUrl = absoluteUrl(alternates.tr);
  const image = absoluteUrl(`/film/patina-${lang}.jpg`);
  const locale = lang === 'tr' ? 'tr_TR' : 'en_US';

  return {
    meta: [
      { title },
      ...(description ? [{ name: 'description', content: description }] : []),
      { property: 'og:type', content: type },
      { property: 'og:title', content: title },
      ...(description
        ? [{ property: 'og:description', content: description }]
        : []),
      { property: 'og:url', content: url },
      { property: 'og:site_name', content: 'Patina' },
      { property: 'og:locale', content: locale },
      { property: 'og:image', content: image },
      { property: 'og:image:width', content: ogImageSize.width },
      { property: 'og:image:height', content: ogImageSize.height },
      { name: 'twitter:card', content: 'summary_large_image' },
      { name: 'twitter:title', content: title },
      ...(description
        ? [{ name: 'twitter:description', content: description }]
        : []),
      { name: 'twitter:image', content: image },
    ],
    links: [
      { rel: 'canonical', href: url },
      { rel: 'alternate', hrefLang: 'en', href: enUrl },
      { rel: 'alternate', hrefLang: 'tr', href: trUrl },
      { rel: 'alternate', hrefLang: 'x-default', href: enUrl },
    ],
    scripts: [
      {
        type: 'application/ld+json',
        children: serializeJsonLd(jsonLd),
      },
    ],
  };
}

export function landingHead(lang: Language) {
  const path = lang === 'tr' ? '/tr' : '/';
  const { headline, intro } = landingMeta[lang];
  const url = absoluteUrl(path);

  return pageHead({
    lang,
    path,
    title: `Patina | ${headline}`,
    description: intro,
    type: 'website',
    jsonLd: {
      '@context': 'https://schema.org',
      '@graph': [
        {
          '@type': 'Organization',
          '@id': organizationId,
          name: 'Sezzlee',
          url: `${sezzleeUrl}/`,
          sameAs: [githubOrg],
        },
        {
          '@type': 'WebSite',
          '@id': websiteId,
          name: 'Patina',
          url,
          inLanguage: lang,
          publisher: { '@id': organizationId },
        },
        {
          '@type': 'SoftwareApplication',
          '@id': softwareId,
          name: 'Patina',
          applicationCategory: 'DeveloperApplication',
          operatingSystem: 'Linux',
          description: intro,
          url,
          offers: {
            '@type': 'Offer',
            price: '0',
            priceCurrency: 'USD',
          },
          publisher: { '@id': organizationId },
          sameAs: [githubRepo, npmClient],
        },
        {
          '@type': 'SoftwareSourceCode',
          name: 'Patina',
          codeRepository: githubRepo,
          programmingLanguage: ['Rust', 'TypeScript'],
          license: licenseUrl,
          targetProduct: { '@id': softwareId },
        },
      ],
    },
  });
}

export function docsHead(input: {
  lang: Language;
  path: string;
  title: string;
  description?: string | undefined;
  breadcrumbs: BreadcrumbItem[];
  faq?: readonly FaqItem[] | undefined;
}) {
  const { lang, path, title, description, breadcrumbs, faq } = input;
  const fullTitle = title.includes('Patina') ? title : `${title} | Patina`;
  const url = absoluteUrl(path);
  const graph: Record<string, unknown>[] = [
    {
      '@type': 'TechArticle',
      headline: title,
      ...(description ? { description } : {}),
      url,
      inLanguage: lang,
      isPartOf: { '@id': websiteId },
      publisher: { '@id': organizationId },
    },
    {
      '@type': 'BreadcrumbList',
      itemListElement: breadcrumbs.map((crumb, index) => ({
        '@type': 'ListItem',
        position: index + 1,
        name: crumb.name,
        item: absoluteUrl(crumb.url),
      })),
    },
  ];
  if (faq && faq.length > 0) {
    graph.push({
      '@type': 'FAQPage',
      mainEntity: faq.map((item) => ({
        '@type': 'Question',
        name: item.question,
        acceptedAnswer: {
          '@type': 'Answer',
          text: item.answer,
        },
      })),
    });
  }

  return pageHead({
    lang,
    path,
    title: fullTitle,
    description,
    type: 'article',
    jsonLd: {
      '@context': 'https://schema.org',
      '@graph': graph,
    },
  });
}
