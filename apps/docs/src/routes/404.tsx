import { createFileRoute } from '@tanstack/react-router';
import { HomeLayout } from 'fumadocs-ui/layouts/home';
import { navigation } from '@/components/brand';
import { docsUrl, i18n } from '@/lib/i18n';

const copy = {
  en: { title: 'Page not found', docs: 'Go to the docs' },
  tr: { title: 'Sayfa bulunamadı', docs: 'Belgelere git' },
};

export const Route = createFileRoute('/404')({
  head: () => ({
    meta: [
      { title: `Patina | ${copy.en.title}` },
      { name: 'robots', content: 'noindex' },
    ],
  }),
  component: NotFound,
});

function NotFound() {
  return (
    <HomeLayout nav={navigation('en')}>
      <main className="mx-auto flex max-w-xl flex-1 flex-col justify-center gap-6 px-6 py-24">
        {i18n.languages.map((lang) => (
          <section key={lang} lang={lang} className="flex flex-col gap-2">
            <h1 className="text-2xl font-semibold">{copy[lang].title}</h1>
            <a className="text-fd-primary underline" href={docsUrl(lang)}>
              {copy[lang].docs}
            </a>
          </section>
        ))}
      </main>
    </HomeLayout>
  );
}
