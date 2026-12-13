import React from 'react';
import { color, type Locale, mono, panel, row } from '../theme';
import { Brand, Headline, Reveal, Scene } from '../ui';

const commands = [
  'git clone https://github.com/sezzlee/patina',
  'cd patina/deploy/quickstart',
  './setup.sh',
  'docker compose up -d --build --wait',
];

export function EndCard({ lang }: Locale) {
  return (
    <Scene>
      <div style={{ ...row, flexDirection: 'column', gap: 48 }}>
        <Brand size={68} />
        <div
          style={{
            textAlign: 'center',
            fontSize: 88,
            fontWeight: 590,
            letterSpacing: '-0.043em',
            lineHeight: 1.1,
          }}
        >
          <Headline lang={lang} />
        </div>
        <Reveal
          at={18}
          style={{
            ...panel,
            ...mono,
            fontSize: 38,
            padding: '34px 62px',
            lineHeight: 1.65,
          }}
        >
          {commands.map((command, index) => (
            <Reveal key={command} at={23 + index * 10}>
              <span style={{ color: color.rust }}>$ </span>
              {command}
            </Reveal>
          ))}
        </Reveal>
        <Reveal at={60} style={{ ...mono, color: color.patina, fontSize: 40 }}>
          patina.sezzlee.app
        </Reveal>
      </div>
    </Scene>
  );
}
