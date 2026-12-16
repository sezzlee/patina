import { Link } from '@tanstack/react-router';
import { HomeLayout } from 'fumadocs-ui/layouts/home';
import { docsUrl, type Language } from '@/lib/i18n';
import { githubRepo, landingMeta } from '@/lib/seo';
import { referenceUrl } from '@/reference/overview';
import { BuiltBySezzlee, navigation } from './brand';
import { Features } from './features';
import { Film } from './film';
import { MakeItYours } from './make-it-yours';
import { Quickstart } from './quickstart';
import { RunCanvas } from './run-canvas';
import { Workflows } from './workflows';

const copy = {
  en: {
    github: 'View on GitHub',
    install: 'Install Patina',
    docs: 'Docs',
    api: 'API reference',
    open: 'Open source',
  },
  tr: {
    github: "GitHub'da inceleyin",
    install: 'Patina’yı kurun',
    docs: 'Belgeler',
    api: 'API referansı',
    open: 'Açık kaynak',
  },
};

export function Landing({ lang }: { lang: Language }) {
  const text = copy[lang];
  const meta = landingMeta[lang];
  const docs = docsUrl(lang);
  const install = `${docs}/self-hosting/install`;
  const links = [
    { text: text.docs, url: docs },
    { text: text.api, url: referenceUrl(lang) },
  ];
  return (
    <HomeLayout nav={navigation(lang)} links={links}>
      <div className="landing">
        <section className="pitch">
          <div>
            <h1>{meta.headline}</h1>
            <p>{meta.intro}</p>
            <div className="landing-actions">
              <Link to="/$" params={{ _splat: install.slice(1) }}>
                {text.install}
              </Link>
              <a href={githubRepo}>{text.github}</a>
            </div>
          </div>
          <RunCanvas lang={lang} />
        </section>
        <Film lang={lang} />
        <Features lang={lang} />
        <Workflows lang={lang} />
        <MakeItYours lang={lang} github={githubRepo} />
        <Quickstart lang={lang} install={install} />
        <footer>
          {links.map((link) => (
            <Link key={link.url} to="/$" params={{ _splat: link.url.slice(1) }}>
              {link.text}
            </Link>
          ))}
          <a href={githubRepo}>GitHub</a>
          <span>{text.open}</span>
          <BuiltBySezzlee lang={lang} />
        </footer>
      </div>
    </HomeLayout>
  );
}
