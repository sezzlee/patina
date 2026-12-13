import type { Language } from '@/lib/i18n';

const paths = [
  'apps/worker',
  'crates/tools',
  'crates/providers',
  'apps/runner',
  'apps/api',
  'apps/admin',
] as const;

const copy = {
  en: {
    heading: 'Make it yours',
    lead: 'Patina is open source and written in Rust. Most changes need no fork; the rest live in small, separate crates.',
    noFork: 'Without changing the code',
    options: [
      'Connect any MCP server to an app.',
      'Expose your own API to agents through the app’s tool gateway.',
      'Import skills and pick the default version.',
      'Give each app its own provider keys, models and budget.',
    ],
    fork: 'Or change the code',
    notes: [
      'agent loop, approvals, durable runs',
      'built-in tools and the Dispatcher trait',
      'model providers, on Goose’s provider crates',
      'what runs inside the box',
      '/v1 for your apps, /admin/v1 for the panel',
      'admin panel, TanStack Start',
    ],
    source: 'Browse the source',
  },
  tr: {
    heading: 'Size göre uyarlayın',
    lead: "Patina açık kaynaktır ve Rust ile yazılmıştır. Çoğu değişiklik fork gerektirmez, gerisi küçük ve ayrı crate'lerde durur.",
    noFork: 'Koda dokunmadan',
    options: [
      'Bir uygulamaya istediğiniz MCP sunucusunu bağlayın.',
      "Kendi API'nizi uygulamanın gateway'i üzerinden agent'lara açın.",
      "Skill'leri içe aktarın, varsayılan sürümü seçin.",
      'Her uygulamaya kendi anahtarlarını, modellerini ve bütçesini verin.',
    ],
    fork: 'Ya da kodu değiştirin',
    notes: [
      "agent döngüsü, onaylar, dayanıklı run'lar",
      "hazır araçlar ve Dispatcher trait'i",
      "model sağlayıcıları, Goose'un crate'leri üzerinde",
      'kutunun içinde çalışan taraf',
      'uygulamalar için /v1, panel için /admin/v1',
      'yönetim paneli, TanStack Start',
    ],
    source: 'Kaynak kodu inceleyin',
  },
};

export function MakeItYours({
  lang,
  github,
}: {
  lang: Language;
  github: string;
}) {
  const text = copy[lang];
  return (
    <section className="make-it-yours">
      <h2>{text.heading}</h2>
      <p className="lead">{text.lead}</p>
      <div className="paths">
        <div>
          <h3>{text.noFork}</h3>
          <ul className="options">
            {text.options.map((option) => (
              <li key={option}>{option}</li>
            ))}
          </ul>
        </div>
        <div>
          <h3>{text.fork}</h3>
          <dl className="mini mini-tree">
            {paths.map((path, index) => (
              <div key={path}>
                <dt>{path}</dt>
                <dd>{text.notes[index]}</dd>
              </div>
            ))}
          </dl>
          <a className="source" href={github}>
            {text.source}
          </a>
        </div>
      </div>
    </section>
  );
}
