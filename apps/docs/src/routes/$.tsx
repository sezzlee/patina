import { createFileRoute, Link, notFound } from '@tanstack/react-router';
import { createServerFn } from '@tanstack/react-start';
import { staticFunctionMiddleware } from '@tanstack/start-static-server-functions';
import { useFumadocsLoader } from 'fumadocs-core/source/client';
import { DocsLayout } from 'fumadocs-ui/layouts/docs';
import {
  DocsBody,
  DocsDescription,
  DocsPage,
  DocsTitle,
} from 'fumadocs-ui/layouts/docs/page';
import defaultMdxComponents from 'fumadocs-ui/mdx';
import { lazy, use } from 'react';
import { navigation } from '@/components/brand';
import { PageActions } from '@/components/page-actions';
import { docsClient } from '@/lib/collections';
import { languageOf, type Language } from '@/lib/i18n';
import { markdown } from '@/lib/markdown';
import { source } from '@/lib/source';
import { overview, referenceUrl } from '@/reference/overview';
import { endpoint } from '@/reference/source';

const ApiPage = lazy(() =>
  import('@/reference/api-page').then(({ ApiPage }) => ({ default: ApiPage })),
);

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
    if (type === 'openapi') {
      const { id, samples } = endpoint(page.path, lang);
      return {
        type,
        title,
        url,
        id,
        samples,
        description: page.data.description,
        props: page.data.getOpenAPIPageProps(),
      };
    }
    if (type === 'reference')
      return { type, title, url, slugs: page.slugs, links: page.data.links };
    return { type, title, url, path: page.path };
  });

export const Route = createFileRoute('/$')({
  server: {
    handlers: {
      GET: async ({ request, next }) => {
        const { pathname } = new URL(request.url);
        if (
          pathname.endsWith('.md') ||
          pathname === '/llms.txt' ||
          pathname === '/llms-full.txt'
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
    const title = loaderData?.data.title ?? 'Patina';
    return {
      meta: [{ title: title.includes('Patina') ? title : `${title} | Patina` }],
    };
  },
  component: Layout,
});

function Layout() {
  const { data, tree } = Route.useLoaderData();
  const { pageTree } = useFumadocsLoader(tree);
  return (
    <DocsLayout nav={navigation(languageOf(data.url))} tree={pageTree}>
      <Page />
    </DocsLayout>
  );
}

function Page() {
  const { data } = Route.useLoaderData();
  const lang = languageOf(data.url);
  const page = data.type === 'docs' ? docsClient.getPage(data.path) : undefined;
  if (data.type === 'docs' && !page) throw notFound();
  const toc = page ? use(page.load()).toc : [];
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
