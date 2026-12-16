import { createFileRoute, Link, notFound } from '@tanstack/react-router';
import { createServerFn } from '@tanstack/react-start';
import { staticFunctionMiddleware } from '@tanstack/start-static-server-functions';
import { getBreadcrumbItems } from 'fumadocs-core/breadcrumb';
import { useFumadocsLoader } from 'fumadocs-core/source/client';
import { DocsLayout } from 'fumadocs-ui/layouts/docs';
import {
  DocsBody,
  DocsDescription,
  DocsPage,
  DocsTitle,
} from 'fumadocs-ui/layouts/docs/page';
import defaultMdxComponents from 'fumadocs-ui/mdx';
import { Fragment, lazy, use } from 'react';
import { BuiltBySezzlee, navigation } from '@/components/brand';
import { PageActions } from '@/components/page-actions';
import { docsClient } from '@/lib/collections';
import { docsUrl, languageOf, type Language } from '@/lib/i18n';
import { markdown } from '@/lib/markdown';
import { docsHead, type BreadcrumbItem } from '@/lib/seo';
import { source } from '@/lib/source';
import { overview, referenceUrl } from '@/reference/overview';
import { endpoint } from '@/reference/source';

const ApiPage = lazy(() =>
  import('@/reference/api-page').then(({ ApiPage }) => ({ default: ApiPage })),
);

function faqHeadingId(question: string, index: number) {
  const slug = question
    .toLowerCase()
    .replaceAll('ı', 'i')
    .normalize('NFKD')
    .replace(/[\u0300-\u036f]/g, '')
    .replace(/[^a-z0-9]+/g, '-')
    .replace(/^-+|-+$/g, '');
  return slug ? `faq-${slug}` : `faq-${index + 1}`;
}

function breadcrumbsFor(
  url: string,
  lang: Language,
  title: string,
): BreadcrumbItem[] {
  // Google rejects a BreadcrumbList entry without `item` unless it is last, so
  // folders without their own page are left out of the trail.
  const trail = getBreadcrumbItems(url, source.getPageTree(lang)).flatMap(
    (item): BreadcrumbItem[] =>
      typeof item.name === 'string' && item.url
        ? [{ name: item.name, url: item.url }]
        : [],
  );
  const docs = docsUrl(lang);
  return [
    { name: 'Patina', url: lang === 'tr' ? '/tr' : '/' },
    ...(url === docs
      ? []
      : [{ name: lang === 'tr' ? 'Belgeler' : 'Docs', url: docs }]),
    ...trail,
    { name: title, url },
  ];
}

const loadTree = createServerFn({ method: 'GET' })
  .middleware([staticFunctionMiddleware])
  .validator((lang: Language) => lang)
  .handler(async ({ data: lang }) => ({
    pageTree: await source.serializePageTree(source.getPageTree(lang)),
  }));

const loadPage = createServerFn({ method: 'GET' })
  .middleware([staticFunctionMiddleware])
  .validator((path: string) => path)
  .handler(({ data: path }) => {
    const lang = languageOf(path);
    const page = source.getPageByUrl(path, lang);
    if (!page) throw notFound();
    const { type, url } = page;
    const title = page.data.title;
    const description = page.data.description;
    const breadcrumbs = breadcrumbsFor(url, lang, title);
    if (type === 'openapi') {
      const { id, samples } = endpoint(page.path, lang);
      return {
        type,
        title,
        url,
        id,
        samples,
        description,
        breadcrumbs,
        props: page.data.getOpenAPIPageProps(),
      };
    }
    if (type === 'reference') {
      return {
        type,
        title,
        url,
        description,
        breadcrumbs,
        slugs: page.slugs,
        links: page.data.links,
      };
    }
    return {
      type,
      title,
      url,
      description,
      breadcrumbs,
      path: page.path,
      faq: page.data.faq,
    };
  });

export const Route = createFileRoute('/$')({
  server: {
    handlers: {
      GET: async ({ request, next }) => {
        const { pathname } = new URL(request.url);
        if (
          pathname.endsWith('.md') ||
          pathname.endsWith('/llms.txt') ||
          pathname.endsWith('/llms-full.txt')
        ) {
          return (
            (await markdown.serve(pathname, languageOf(pathname))) ??
            new Response(null, { status: 404 })
          );
        }
        return next();
      },
    },
  },
  loader: async ({ location }) => {
    const path = location.pathname.replace(/\/$/, '');
    const [data, tree] = await Promise.all([
      loadPage({ data: path }),
      loadTree({ data: languageOf(path) }),
    ]);
    if (data.type === 'docs') await docsClient.getPage(data.path)?.preload();
    return { data, tree };
  },
  head: ({ loaderData }) => {
    if (!loaderData) return { meta: [{ title: 'Patina' }] };
    const { data } = loaderData;
    return docsHead({
      lang: languageOf(data.url),
      path: data.url,
      title: data.title,
      description: data.description,
      breadcrumbs: data.breadcrumbs,
      faq: data.type === 'docs' ? data.faq : undefined,
    });
  },
  component: Layout,
});

function Layout() {
  const { data, tree } = Route.useLoaderData();
  const { pageTree } = useFumadocsLoader(tree);
  const lang = languageOf(data.url);
  return (
    <DocsLayout
      nav={navigation(lang)}
      tree={pageTree}
      sidebar={{
        footer: (
          <BuiltBySezzlee
            lang={lang}
            className="mt-2 text-xs text-fd-muted-foreground hover:text-fd-foreground"
          />
        ),
      }}
    >
      <Page />
    </DocsLayout>
  );
}

function Page() {
  const { data } = Route.useLoaderData();
  const lang = languageOf(data.url);
  const page = data.type === 'docs' ? docsClient.getPage(data.path) : undefined;
  if (data.type === 'docs' && !page) throw notFound();
  const faq = data.type === 'docs' ? data.faq : undefined;
  const baseToc = page ? use(page.load()).toc : [];
  const toc =
    faq && faq.length > 0
      ? [
          ...baseToc,
          ...faq.map((item, index) => ({
            title: item.question,
            url: `#${faqHeadingId(item.question, index)}`,
            depth: 2,
          })),
        ]
      : baseToc;
  const MDX = page?.body;
  return (
    <DocsPage full={data.type === 'openapi'} toc={toc}>
      <DocsTitle>{data.title}</DocsTitle>
      {data.type === 'openapi' && (
        <DocsDescription>{data.description}</DocsDescription>
      )}
      <PageActions url={data.url} />
      <DocsBody
        className={data.type === 'openapi' ? 'api-reference' : undefined}
      >
        {MDX && <MDX components={defaultMdxComponents} />}
        {faq &&
          faq.length > 0 &&
          faq.map((item, index) => (
            <Fragment key={item.question}>
              <h2 id={faqHeadingId(item.question, index)}>{item.question}</h2>
              <p>{item.answer}</p>
            </Fragment>
          ))}
        {data.type === 'openapi' && (
          <>
            <p>
              <code>{data.id}</code>
            </p>
            <ApiPage
              {...data.props}
              samples={data.samples}
              showDescription={false}
            />
          </>
        )}
        {data.type === 'reference' && (
          <>
            {data.slugs.length === 2 && <Overview lang={lang} />}
            <ul>
              {data.links.map(({ title, slug, operation }) => (
                <li key={slug}>
                  <Link
                    to="/$"
                    params={{ _splat: referenceUrl(lang, slug).slice(1) }}
                  >
                    {title}
                  </Link>
                  {operation && (
                    <>
                      {' '}
                      <code>
                        {operation.method.toUpperCase()} {operation.path}
                      </code>
                    </>
                  )}
                </li>
              ))}
            </ul>
          </>
        )}
      </DocsBody>
    </DocsPage>
  );
}

function Overview({ lang }: { lang: Language }) {
  const info = overview(lang);
  return (
    <>
      <p>
        {info.address} <code>{info.baseUrl}</code>
      </p>
      <h2>{info.keyHeading}</h2>
      <p>
        {info.auth} <code>{info.header}</code>
      </p>
      <ul>
        {info.keys.map((key) => (
          <li key={key.name}>
            <strong>{key.title}</strong> (<code>{key.name}</code>):{' '}
            {key.description}
          </li>
        ))}
      </ul>
      <h2>{info.groups}</h2>
    </>
  );
}
