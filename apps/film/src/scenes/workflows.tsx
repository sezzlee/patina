import React from 'react';
import { Bot, FileText, Table2 } from 'lucide-react';
import { interpolate, useCurrentFrame } from 'remotion';
import { border, clamp, color, type Locale, mono, panel, row } from '../theme';
import { Meter, Reveal, Scene } from '../ui';

const quotes = [
  { id: 'A', price: '$840', end: 104 },
  { id: 'B', price: '$760', end: 94 },
  { id: 'C', price: '$920', end: 116 },
];

export function Workflows({ lang }: Locale) {
  const frame = useCurrentFrame();
  const count = frame < 42 ? 0 : frame < 142 ? 3 : 4;
  const quote = lang === 'en' ? 'Quote' : 'Teklif';
  return (
    <Scene
      chapter={7}
      title={
        lang === 'en'
          ? 'Workflows and sub-agents'
          : "Workflow'lar ve sub-agent'lar"
      }
    >
      <Reveal at={12} style={{ ...row, ...mono, marginBottom: 46 }}>
        <span style={{ fontSize: 36 }}>compare-quotes</span>
        <span style={{ color: color.muted }}>v3</span>
        <span style={{ marginLeft: 'auto', color: color.copper }}>
          maxParallel 3
        </span>
        <div style={{ width: 354, marginLeft: 40 }}>
          <div
            style={{
              ...row,
              justifyContent: 'space-between',
              marginBottom: 10,
            }}
          >
            invocations <span>{count} / 4</span>
          </div>
          <Meter
            value={interpolate(
              frame,
              [42, 56, 142, 157],
              [0, 0.75, 0.75, 1],
              clamp,
            )}
          />
        </div>
      </Reveal>
      <div
        style={{
          display: 'grid',
          gridTemplateColumns: '376px 148px 440px 148px 536px',
          alignItems: 'center',
        }}
      >
        <Reveal at={20} style={{ ...panel, padding: '36px 30px' }}>
          <div
            style={{ ...row, ...mono, color: color.copper, marginBottom: 18 }}
          >
            <FileText size={34} />
            map
          </div>
          {lang === 'en' ? 'Review each quote' : 'Her teklifi incele'}
        </Reveal>
        <Branches at={30} />
        <div style={{ display: 'grid', gap: 24 }}>
          {quotes.map(({ id, end }) => (
            <Reveal key={id} at={42} style={{ ...panel, padding: '24px 30px' }}>
              <div style={{ ...row, marginBottom: 20 }}>
                <Bot size={40} color={color.patina} />
                {quote} {id}
                <span
                  style={{ ...mono, marginLeft: 'auto', color: color.muted }}
                >
                  agent
                </span>
              </div>
              <Meter value={interpolate(frame, [50, end], [0, 1], clamp)} />
            </Reveal>
          ))}
        </div>
        <Branches at={118} merge />
        <Reveal at={140} style={{ ...panel, padding: '36px 32px' }}>
          <div
            style={{ ...row, ...mono, color: color.patina, marginBottom: 14 }}
          >
            <Table2 size={36} />
            table agent
          </div>
          <div style={{ marginBottom: 30 }}>
            {lang === 'en' ? 'Comparison table' : 'Karşılaştırma tablosu'}
          </div>
          {quotes.map(({ id, price }, index) => (
            <Reveal
              key={id}
              at={151 + index * 9}
              style={{
                ...row,
                ...mono,
                borderTop: border,
                justifyContent: 'space-between',
                height: 72,
              }}
            >
              {quote} {id}
              <span>{price}</span>
            </Reveal>
          ))}
        </Reveal>
      </div>
    </Scene>
  );
}

function Branches({ at, merge = false }: { at: number; merge?: boolean }) {
  const frame = useCurrentFrame();
  return (
    <svg width={148} height={420} aria-hidden="true">
      {[-151, 0, 151].map((offset) => {
        const start = merge ? 210 + offset : 210;
        const end = merge ? 210 : 210 + offset;
        return (
          <path
            key={offset}
            d={`M0 ${start} C100 ${start} 48 ${end} 148 ${end}`}
            fill="none"
            stroke={merge ? color.patina : color.copper}
            strokeWidth={3}
            pathLength={1}
            strokeDasharray={1}
            strokeDashoffset={interpolate(frame, [at, at + 18], [1, 0], clamp)}
          />
        );
      })}
    </svg>
  );
}
