import { Link } from '@tanstack/react-router';
import { HomeLayout } from 'fumadocs-ui/layouts/home';
import { docsUrl, type Language } from '@/lib/i18n';
import { referenceUrl } from '@/reference/overview';
import { navigation } from './brand';
import { Features } from './features';
import { Film } from './film';
import { MakeItYours } from './make-it-yours';
import { Quickstart } from './quickstart';
import { RunCanvas } from './run-canvas';
import { Workflows } from './workflows';

const github = 'https://github.com/sezzlee/patina';

const copy = {
  en: {
    headline: 'Run AI agents for all your apps on your own servers.',
    intro:
      'Patina runs each agent with its tools in a sandbox, asks before sensitive actions and resumes the run if a worker dies. Bring OpenAI, Anthropic or Gemini keys; they never leave your servers.',
    github: 'View on GitHub',
    install: 'Install Patina',
    docs: 'Docs',
    api: 'API reference',
    open: 'Open source',
  },
  tr: {
    headline: "Uygulamalarınızın agent'larını kendi sunucunuzda çalıştırın.",
    intro:
      "Patina her agent'ı araçlarıyla bir kutuda çalıştırır, hassas işlemlerden önce sorar, worker ölürse run'ı sürdürür. OpenAI, Anthropic ya da Gemini anahtarlarınız sunucunuzdan çıkmaz.",
    github: "GitHub'da inceleyin",
    install: 'Patina’yı kurun',
    docs: 'Belgeler',
    api: 'API referansı',
    open: 'Açık kaynak',
  },
};

export function landingHead(lang: Language) {
  const { headline, intro } = copy[lang];
  return {
    meta: [
      { title: `Patina | ${headline}` },
      { name: 'description', content: intro },
    ],
  };
}

export function Landing({ lang }: { lang: Language }) {
  const text = copy[lang];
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
            <h1>{text.headline}</h1>
            <p>{text.intro}</p>
            <div className="landing-actions">
              <Link to="/$" params={{ _splat: install.slice(1) }}>
                {text.install}
              </Link>
              <a href={github}>{text.github}</a>
            </div>
          </div>
          <RunCanvas lang={lang} />
        </section>
        <Film lang={lang} />
        <Features lang={lang} />
        <Workflows lang={lang} />
        <MakeItYours lang={lang} github={github} />
        <Quickstart lang={lang} install={install} />
        <footer>
          {links.map((link) => (
            <Link key={link.url} to="/$" params={{ _splat: link.url.slice(1) }}>
              {link.text}
            </Link>
          ))}
          <a href={github}>GitHub</a>
          <span>{text.open}</span>
        </footer>
      </div>
    </HomeLayout>
  );
}
