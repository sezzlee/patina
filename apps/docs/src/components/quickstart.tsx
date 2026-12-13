import { Link } from '@tanstack/react-router';
import { useState } from 'react';
import type { Language } from '@/lib/i18n';

const commands = `git clone https://github.com/sezzlee/patina
cd patina/deploy/quickstart
./setup.sh
docker compose up -d --build --wait`;

const copy = {
  en: {
    heading: 'Run it yourself',
    lead: 'One machine with Docker is enough to try it. The panel opens on localhost:3100, and setup.sh prints its password once.',
    copy: 'Copy',
    copied: 'Copied',
    guide: 'Read the install guide',
    note: 'Shell and file tools in sandboxes need a Linux host with Docker Sandboxes.',
  },
  tr: {
    heading: 'Kendi sunucunuzda çalıştırın',
    lead: 'Denemek için Docker kurulu tek bir makine yeter. Panel localhost:3100’de açılır, parolasını setup.sh bir kez yazar.',
    copy: 'Kopyala',
    copied: 'Kopyalandı',
    guide: 'Kurulum kılavuzunu okuyun',
    note: 'Kutudaki kabuk ve dosya araçları için Docker Sandboxes kurulu bir Linux sunucu gerekir.',
  },
};

export function Quickstart({
  lang,
  install,
}: {
  lang: Language;
  install: string;
}) {
  const text = copy[lang];
  const [copied, setCopied] = useState(false);
  const copyCommands = () => {
    void navigator.clipboard.writeText(commands).then(() => {
      setCopied(true);
      setTimeout(() => setCopied(false), 2000);
    });
  };
  return (
    <section className="hosting">
      <div>
        <h2>{text.heading}</h2>
        <p className="lead">{text.lead}</p>
        <p className="note">{text.note}</p>
        <Link to="/$" params={{ _splat: install.slice(1) }}>
          {text.guide}
        </Link>
      </div>
      <div className="mini mini-commands">
        <button type="button" onClick={copyCommands}>
          {copied ? text.copied : text.copy}
        </button>
        <pre>
          {commands.split('\n').map((line) => (
            <span key={line}>
              <span className="prompt" aria-hidden="true">
                ${' '}
              </span>
              {line}
              {'\n'}
            </span>
          ))}
        </pre>
      </div>
    </section>
  );
}
