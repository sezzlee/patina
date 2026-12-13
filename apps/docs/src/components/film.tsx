import type { Language } from '@/lib/i18n';

const copy = {
  en: {
    heading: 'See a run end to end',
    description:
      'In this silent 50-second film, three apps share a fair queue. A worker uses isolated shell and file tools, connects to external tools and waits for approval before opening a ticket. A session keeps its files and skills. A second worker resumes a run at step six. Three agents review quotes in parallel and a fourth compares them. The film ends with the quickstart commands.',
  },
  tr: {
    heading: "Bir run'ı izleyin",
    description:
      "50 saniyelik sessiz filmde üç uygulama aynı kuyruğu paylaşır. Worker kutuda kabuk ve dosya araçlarını kullanır, dış araçlara bağlanır ve kayıt açmadan önce onay ister. Oturum dosyaları ve skill'leri saklar. Başka bir worker run'ı altıncı adımdan sürdürür. Üç agent teklifleri paralel inceler, dördüncüsü karşılaştırır. Film kurulum komutlarıyla biter.",
  },
};

export function Film({ lang }: { lang: Language }) {
  const text = copy[lang];
  const path = `/film/patina-${lang}`;
  return (
    <section className="film">
      <h2 id="film-heading">{text.heading}</h2>
      <p id="film-description" className="sr-only">
        {text.description}
      </p>
      <video
        key={lang}
        controls
        muted
        preload="none"
        playsInline
        poster={`${path}.jpg`}
        aria-labelledby="film-heading"
        aria-describedby="film-description"
      >
        <source src={`${path}.mp4`} type="video/mp4" />
      </video>
    </section>
  );
}
