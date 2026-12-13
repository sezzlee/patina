import { useState, type ReactNode } from 'react';
import type { Language } from '@/lib/i18n';

const copy = {
  en: {
    heading: 'What a run can do',
    lead: 'Every app gets its own keys, tools, budget and data. The servers are shared.',
    sandbox: {
      title: 'Shell and files in a sandbox',
      text: 'Bash, Read, Write, Edit, Grep and Glob run inside a Docker sandbox. The agent loop stays in the worker, so the sandbox has no route to any model provider and nothing in it can spend your keys.',
      blocked: 'blocked: no route from this box',
    },
    approval: {
      title: 'Ask before it acts',
      text: 'Mark a tool as sensitive and the run pauses with approval.requested. Your app shows the call, a person approves or denies it, and the run carries on.',
      waiting: 'Waiting for approval',
      approve: 'Approve',
      deny: 'Deny',
      approved: 'Approved. The run continues.',
      denied: 'Denied. The agent is told and carries on without it.',
      again: 'Show again',
      fields: { title: 'title', team: 'team', priority: 'priority' },
      values: { title: 'Q3 revenue summary', team: 'Finance' },
    },
    tools: {
      title: 'Your tools, not just ours',
      text: 'Connect MCP servers per app, expose your own API through the app’s tool gateway, and give runs provider web search and page reading.',
      rows: [
        ['linear', 'MCP server', '12 tools'],
        ['github', 'MCP server', '38 tools'],
        ['acme-billing', 'your gateway', '4 tools'],
        ['web_search', 'provider native', 'live'],
        ['web_fetch', 'Firecrawl', 'live'],
      ],
    },
    session: {
      title: 'Sessions that remember',
      text: 'A session keeps its conversation, files and skills between runs. The next run picks up where the last one stopped.',
      runs: [
        ['Summarize the Q3 report', 'succeeded'],
        ['Compare it with Q2', 'succeeded'],
        ['Draft the board email', 'running'],
      ],
      files: 'Files',
      skills: 'Skills',
    },
    durable: {
      title: 'Runs survive a crash',
      text: 'A run’s progress is kept in PostgreSQL. If a worker dies, its lease runs out and another worker resumes from the last committed step. A tool call with an unknown outcome is held for you, never replayed.',
      lost: 'connection lost',
      expired: 'lease expired',
      resumed: 'resumed from step 6',
    },
  },
  tr: {
    heading: 'Bir run neler yapabilir',
    lead: 'Her uygulamanın anahtarları, araçları, bütçesi ve verisi ayrıdır. Sunucular ortaktır.',
    sandbox: {
      title: 'Kabuk ve dosyalar kutuda',
      text: "Bash, Read, Write, Edit, Grep ve Glob bir Docker kutusunda çalışır. Agent döngüsü worker'da kalır; kutunun hiçbir model sağlayıcısına yolu yoktur, içindeki hiçbir şey anahtarınızı harcayamaz.",
      blocked: 'engellendi: bu kutudan yol yok',
    },
    approval: {
      title: 'Harekete geçmeden sorar',
      text: 'Bir aracı hassas olarak işaretleyin, run approval.requested ile durur. Uygulamanız çağrıyı gösterir, bir kişi onaylar ya da reddeder, run devam eder.',
      waiting: 'Onay bekliyor',
      approve: 'Onayla',
      deny: 'Reddet',
      approved: 'Onaylandı. Run devam ediyor.',
      denied: 'Reddedildi. Agent bunu öğrenir ve onsuz devam eder.',
      again: 'Tekrar göster',
      fields: { title: 'title', team: 'team', priority: 'priority' },
      values: { title: 'Q3 gelir özeti', team: 'Finans' },
    },
    tools: {
      title: 'Kendi araçlarınız',
      text: "Uygulama başına MCP sunucuları bağlayın, kendi API'nizi gateway üzerinden açın, run'lara web araması ve sayfa okuma verin.",
      rows: [
        ['linear', 'MCP sunucusu', '12 araç'],
        ['github', 'MCP sunucusu', '38 araç'],
        ['acme-billing', "gateway'iniz", '4 araç'],
        ['web_search', 'sağlayıcının kendi', 'açık'],
        ['web_fetch', 'Firecrawl', 'açık'],
      ],
    },
    session: {
      title: 'Hatırlayan oturumlar',
      text: "Oturum; konuşmasını, dosyalarını ve skill'lerini run'lar arasında saklar. Sonraki run kaldığı yerden başlar.",
      runs: [
        ['Q3 raporunu özetle', 'succeeded'],
        ['Q2 ile karşılaştır', 'succeeded'],
        ['Yönetim e-postasını yaz', 'running'],
      ],
      files: 'Dosyalar',
      skills: "Skill'ler",
    },
    durable: {
      title: "Çökmeye dayanıklı run'lar",
      text: "Run'ın ilerlemesi PostgreSQL'de tutulur. Worker ölürse lease'i biter, başka bir worker son kaydedilen adımdan devam eder. Sonucu belirsiz bir araç çağrısı tekrarlanmaz, size bırakılır.",
      lost: 'bağlantı koptu',
      expired: 'lease bitti',
      resumed: '6. adımdan devam etti',
    },
  },
};

type Text = (typeof copy)['en'];

function Feature({
  title,
  text,
  children,
}: {
  title: string;
  text: string;
  children: ReactNode;
}) {
  return (
    <article className="feature">
      <div>
        <h3>{title}</h3>
        <p>{text}</p>
      </div>
      <div className="mini">{children}</div>
    </article>
  );
}

function Terminal({ text }: { text: Text['sandbox'] }) {
  return (
    <pre className="mini-terminal">
      <span className="dim">box-7f3a ~/workspace</span>
      {'\n$ ls reports\n'}
      {'q3-2026.pdf  q3-notes.md\n'}
      {'$ grep -c "revenue" reports/q3-notes.md\n'}
      {'14\n'}
      {'$ curl https://api.openai.com/v1/models\n'}
      <span className="bad">curl: (7) {text.blocked}</span>
    </pre>
  );
}

type Decision = 'pending' | 'approved' | 'denied';

function ApprovalCard({ text }: { text: Text['approval'] }) {
  const [decision, setDecision] = useState<Decision>('pending');
  return (
    <div className="mini-approval" data-decision={decision}>
      <header>
        <span>linear</span>
        <code>create_issue</code>
      </header>
      <dl>
        <dt>{text.fields.title}</dt>
        <dd>{text.values.title}</dd>
        <dt>{text.fields.team}</dt>
        <dd>{text.values.team}</dd>
        <dt>{text.fields.priority}</dt>
        <dd>2</dd>
      </dl>
      {decision === 'pending' ? (
        <footer>
          <span className="status">{text.waiting}</span>
          <button type="button" onClick={() => setDecision('denied')}>
            {text.deny}
          </button>
          <button
            type="button"
            className="primary"
            onClick={() => setDecision('approved')}
          >
            {text.approve}
          </button>
        </footer>
      ) : (
        <footer>
          <output className="status">
            {decision === 'approved' ? text.approved : text.denied}
          </output>
          <button type="button" onClick={() => setDecision('pending')}>
            {text.again}
          </button>
        </footer>
      )}
    </div>
  );
}

function Connections({ text }: { text: Text['tools'] }) {
  return (
    <ul className="mini-connections">
      {text.rows.map(([name, kind, detail]) => (
        <li key={name}>
          <span className="dot" />
          <code>{name}</code>
          <span className="kind">{kind}</span>
          <span className="detail">{detail}</span>
        </li>
      ))}
    </ul>
  );
}

function Session({ text }: { text: Text['session'] }) {
  return (
    <div className="mini-session">
      <code className="dim">ses_01JQ7Z4M8K</code>
      <ol>
        {text.runs.map(([prompt, status]) => (
          <li key={prompt} data-status={status}>
            <span>{prompt}</span>
            <code>{status}</code>
          </li>
        ))}
      </ol>
      <div className="shelf">
        <span>{text.files}</span>
        <code>q3-2026.pdf</code>
        <code>summary.md</code>
        <code>q2-vs-q3.csv</code>
      </div>
      <div className="shelf">
        <span>{text.skills}</span>
        <code>finance-report</code>
        <code>brand-voice</code>
      </div>
    </div>
  );
}

function EventLog({ text }: { text: Text['durable'] }) {
  const rows = [
    ['12:04:11', 'worker-a', 'tool.completed bash', ''],
    ['12:04:13', 'worker-a', text.lost, 'bad'],
    ['12:04:43', '', text.expired, 'dim'],
    ['12:04:44', 'worker-b', text.resumed, 'good'],
    ['12:04:52', 'worker-b', 'run.succeeded', 'good'],
  ];
  return (
    <table className="mini-log">
      <tbody>
        {rows.map(([time, worker, event, tone]) => (
          <tr key={time} data-tone={tone}>
            <td>{time}</td>
            <td>{worker}</td>
            <td>{event}</td>
          </tr>
        ))}
      </tbody>
    </table>
  );
}

export function Features({ lang }: { lang: Language }) {
  const text = copy[lang];
  return (
    <section className="features">
      <h2>{text.heading}</h2>
      <p className="lead">{text.lead}</p>
      <Feature {...text.sandbox}>
        <Terminal text={text.sandbox} />
      </Feature>
      <Feature {...text.approval}>
        <ApprovalCard text={text.approval} />
      </Feature>
      <Feature {...text.tools}>
        <Connections text={text.tools} />
      </Feature>
      <Feature {...text.session}>
        <Session text={text.session} />
      </Feature>
      <Feature {...text.durable}>
        <EventLog text={text.durable} />
      </Feature>
    </section>
  );
}
