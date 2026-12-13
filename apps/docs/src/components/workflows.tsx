import type { Language } from '@/lib/i18n';

const copy = {
  en: {
    heading: 'Workflows and sub-agents',
    text: 'Define a workflow once, run it from your app or hand it to an agent as a tool. Steps fan out, branch on results and call other workflows or sub-agents.',
    promises: [
      'Every step is recorded. If a worker dies, finished steps are kept and the rest resumes.',
      'Workflows are versioned. A run keeps the version it started with.',
      'A sub-agent never gets more permissions or budget than its parent.',
      'Cancel the run and every branch stops.',
    ],
    review: 'Review each quote',
    quotes: ['Quote A', 'Quote B', 'Quote C'],
    child: 'sub-agent reads the scanned pages',
    missing: 'Shipping cost missing?',
    verify: 'verify-item · v1',
    table: 'Comparison table',
  },
  tr: {
    heading: "Workflow'lar ve sub-agent'lar",
    text: "Workflow'u bir kez tanımlayın, uygulamanızdan çalıştırın ya da agent'a araç olarak verin. Adımlar paralel dallanır, sonuca göre ilerler, başka workflow'ları ve sub-agent'ları çağırır.",
    promises: [
      'Her adım kaydedilir. Worker ölürse biten adımlar korunur, kalanı devam eder.',
      "Workflow'lar sürümlenir. Run başladığı sürümle kalır.",
      'Sub-agent ebeveyninden fazla yetki ya da bütçe alamaz.',
      'Run iptal edilince bütün dallar durur.',
    ],
    review: 'Her teklifi incele',
    quotes: ['Teklif A', 'Teklif B', 'Teklif C'],
    child: 'sub-agent taranmış sayfaları okur',
    missing: 'Nakliye tutarı eksik mi?',
    verify: 'verify-item · v1',
    table: 'Karşılaştırma tablosu',
  },
};

export function Workflows({ lang }: { lang: Language }) {
  const text = copy[lang];
  const [first, second, third] = text.quotes;
  return (
    <section className="workflows">
      <article className="feature">
        <div>
          <h2>{text.heading}</h2>
          <p>{text.text}</p>
          <ul className="promises">
            {text.promises.map((promise) => (
              <li key={promise}>{promise}</li>
            ))}
          </ul>
        </div>
        <div className="mini mini-flow">
          <header>
            <code>compare-quotes</code>
            <span>v3</span>
          </header>
          <ol>
            <li data-state="done">
              {text.review}
              <span className="fan">
                <span data-state="done">{first}</span>
                <span data-state="done">{second}</span>
                <span data-state="running">
                  {third}
                  <span className="child">{text.child}</span>
                </span>
              </span>
            </li>
            <li>
              {text.missing}
              <span className="child">{text.verify}</span>
            </li>
            <li>{text.table}</li>
          </ol>
        </div>
      </article>
    </section>
  );
}
