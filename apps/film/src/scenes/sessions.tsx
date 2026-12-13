import React from 'react';
import { FileText, FolderOpen, MessagesSquare, Puzzle } from 'lucide-react';
import { useCurrentFrame } from 'remotion';
import { border, color, type Locale, mono, panel, row } from '../theme';
import { Dot, Reveal, Scene } from '../ui';

export function Sessions({ lang }: Locale) {
  const frame = useCurrentFrame();
  const prompts =
    lang === 'en'
      ? [
          'Summarize the Q3 report',
          'Compare it with Q2',
          'Draft the board email',
        ]
      : ['Q3 raporunu özetle', 'Q2 ile karşılaştır', 'Yönetim e-postasını yaz'];
  return (
    <Scene
      chapter={5}
      title={lang === 'en' ? 'Sessions that remember' : 'Hatırlayan oturumlar'}
    >
      <Reveal
        at={12}
        style={{ ...panel, display: 'grid', gridTemplateColumns: '1fr 540px' }}
      >
        <div style={{ padding: '44px 50px' }}>
          <div style={{ ...row, marginBottom: 24 }}>
            <MessagesSquare size={40} color={color.copper} />
            {lang === 'en' ? 'Session' : 'Oturum'}
            <span style={{ ...mono, color: color.muted }}>finance-q3</span>
          </div>
          {prompts.map((prompt, index) => {
            const at = 25 + index * 43;
            const done = index < 2 && frame >= at + 35;
            const tone = done ? color.patina : color.rust;
            return (
              <Reveal
                key={prompt}
                at={at}
                style={{ ...row, height: 142, borderTop: border }}
              >
                <span
                  style={{
                    ...mono,
                    fontSize: 28,
                    color: color.muted,
                    width: 110,
                  }}
                >
                  run {index + 1}
                </span>
                {prompt}
                <span
                  style={{
                    ...row,
                    ...mono,
                    marginLeft: 'auto',
                    color: tone,
                    gap: 14,
                  }}
                >
                  <Dot tone={tone} />
                  {done ? 'succeeded' : 'running'}
                </span>
              </Reveal>
            );
          })}
        </div>
        <div style={{ padding: '44px 50px', borderLeft: border }}>
          <div style={row}>
            <FolderOpen size={40} color={color.copper} />
            {lang === 'en' ? 'Files' : 'Dosyalar'}
          </div>
          {['q3-2026.pdf', 'summary.md', 'q2-vs-q3.csv'].map((file, index) => (
            <Reveal
              key={file}
              at={16 + index * 42}
              style={{ ...row, ...mono, marginTop: 24 }}
            >
              <FileText color={color.muted} size={30} />
              {file}
            </Reveal>
          ))}
          <div
            style={{
              ...row,
              margin: '50px 0 24px',
              paddingTop: 32,
              borderTop: border,
            }}
          >
            <Puzzle size={40} color={color.copper} />
            {lang === 'en' ? 'Skills' : "Skill'ler"}
          </div>
          <div style={{ ...mono, lineHeight: 1.8 }}>
            finance-report
            <br />
            brand-voice
          </div>
        </div>
      </Reveal>
    </Scene>
  );
}
