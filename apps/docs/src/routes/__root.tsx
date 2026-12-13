import { tr } from '@fumadocs/language/tr';
import {
  createRootRoute,
  HeadContent,
  Scripts,
  useRouterState,
} from '@tanstack/react-router';
import { openapiTranslations } from 'fumadocs-openapi/i18n';
import { i18nProvider, uiTranslations } from 'fumadocs-ui/i18n';
import { RootProvider } from 'fumadocs-ui/provider/tanstack';
import { lazy, type ReactNode } from 'react';
import { i18n, languageOf } from '@/lib/i18n';
import appCss from '@/styles.css?url';

const translations = i18n
  .translations()
  .extend(uiTranslations())
  .extend(openapiTranslations())
  .preset('tr', tr())
  .add({
    en: { 'Bearer <token>(security scheme)': 'Bearer $PATINA_KEY' },
    tr: {
      'Bearer <token>(security scheme)': 'Bearer $PATINA_KEY',
      'Header Parameters(operation page)': 'Başlık parametreleri',
      'Path Parameters(operation page)': 'Yol parametreleri',
      'Query Parameters(operation page)': 'Sorgu parametreleri',
      'Request Body(operation page)': 'İstek gövdesi',
      'Response Body(operation page)': 'Yanıt gövdesi',
      'Example Request(operation page)': 'Örnek istek',
      'Example Requests(operation page)': 'Örnek istekler',
      'Example Response(operation page)': 'Örnek yanıt',
      'Copy Markdown(page actions)': "Markdown'ı kopyala",
    },
  });
const SearchDialog = lazy(() =>
  import('@/components/search').then(({ StaticSearchDialog }) => ({
    default: StaticSearchDialog,
  })),
);

export const Route = createRootRoute({
  head: () => ({
    meta: [
      { charSet: 'utf-8' },
      { name: 'viewport', content: 'width=device-width, initial-scale=1' },
    ],
    links: [
      { rel: 'icon', type: 'image/svg+xml', href: '/favicon.svg' },
      { rel: 'stylesheet', href: appCss },
    ],
  }),
  shellComponent: Document,
});

function useLanguage() {
  return useRouterState({
    select: (state) => languageOf(state.location.pathname),
  });
}

function Document({ children }: { children: ReactNode }) {
  const lang = useLanguage();
  // Cloudflare serves the prerendered /404 page at any missing URL; hydrating
  // it there would re-route to that URL, so the page ships without scripts.
  const isStaticNotFound = useRouterState({
    select: (state) => state.location.pathname === '/404',
  });
  return (
    <html lang={lang} suppressHydrationWarning>
      <head>
        <HeadContent />
      </head>
      <body className="flex min-h-screen flex-col">
        <RootProvider
          i18n={i18nProvider(translations, lang)}
          search={{ SearchDialog, preload: false }}
        >
          {children}
        </RootProvider>
        {!isStaticNotFound && <Scripts />}
      </body>
    </html>
  );
}
