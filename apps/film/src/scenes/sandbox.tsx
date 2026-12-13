import React from 'react';
import { Box, Check, Cpu, Server, Unplug } from 'lucide-react';
import { interpolate, useCurrentFrame } from 'remotion';
import { clamp, color, type Locale, mono, panel, row } from '../theme';
import { Reveal, Scene } from '../ui';

const calls = [
  ['Bash', 'ls reports'],
  ['Read', 'q3-2026.pdf'],
  ['Edit', 'summary.md'],
];

export function Sandbox({ lang }: Locale) {
  const frame = useCurrentFrame();
  const cut = frame >= 109;
  return (
    <Scene
      chapter={2}
      title={
        lang === 'en'
          ? 'Shell and files in a sandbox'
          : 'Kabuk ve dosyalar kutuda'
      }
    >
      <Reveal
        at={12}
        style={{
          display: 'grid',
          gridTemplateColumns: '380px 240px 430px 228px 370px',
          alignItems: 'center',
        }}
      >
        <div style={{ ...panel, padding: 40 }}>
          <div style={{ ...row, marginBottom: 24, fontWeight: 550 }}>
            <Server color={color.copper} size={40} />
            Worker
          </div>
          {calls.map(([name], index) => (
            <Reveal
              key={name}
              at={24 + index * 18}
              style={{ ...row, ...mono, height: 84 }}
            >
              {name}
              {frame >= 55 + index * 18 && (
                <Check size={34} color={color.patina} />
              )}
            </Reveal>
          ))}
        </div>
        <div style={{ paddingTop: 69 }}>
          {calls.map(([name], index) => {
            const at = 30 + index * 18;
            return (
              <svg
                key={name}
                width={240}
                height={84}
                style={{ display: 'block' }}
                aria-hidden="true"
              >
                <path d="M0 42H240" stroke={color.border} strokeWidth={3} />
                <circle
                  cy={42}
                  r={10}
                  fill={frame < at + 13 ? color.rust : color.patina}
                  opacity={interpolate(
                    frame,
                    [at, at + 2, at + 23, at + 25],
                    [0, 1, 1, 0],
                    clamp,
                  )}
                  cx={interpolate(
                    frame,
                    [at, at + 11, at + 14, at + 25],
                    [10, 230, 230, 10],
                    clamp,
                  )}
                />
              </svg>
            );
          })}
        </div>
        <div style={{ ...panel, padding: 40 }}>
          <div style={{ ...row, marginBottom: 24, fontWeight: 550 }}>
            <Box color={color.patina} size={40} />
            {lang === 'en' ? 'Sandbox' : 'Kutu'}
          </div>
          {calls.map(([name, file], index) => (
            <Reveal
              key={name}
              at={40 + index * 18}
              style={{ ...row, ...mono, height: 84, color: color.patina }}
            >
              {file}
            </Reveal>
          ))}
        </div>
        <div style={{ position: 'relative', ...row, justifyContent: 'center' }}>
          <div
            style={{
              position: 'absolute',
              left: 0,
              width: `${interpolate(frame, [82, 105], [0, 100], clamp)}%`,
              borderTop: `4px dashed ${cut ? color.rust : color.muted}`,
            }}
          />
          {cut && (
            <Unplug
              size={56}
              color={color.rust}
              style={{
                position: 'absolute',
                background: color.background,
                padding: 14,
                boxSizing: 'content-box',
              }}
            />
          )}
        </div>
        <div
          style={{
            ...panel,
            ...row,
            padding: '42px 0',
            flexDirection: 'column',
          }}
        >
          <Cpu size={56} color={color.muted} />
          {lang === 'en' ? 'Model provider' : 'Model servisi'}
        </div>
      </Reveal>
      <Reveal
        at={109}
        style={{
          ...mono,
          fontSize: 36,
          color: color.rust,
          textAlign: 'center',
          marginTop: 60,
        }}
      >
        {lang === 'en'
          ? 'blocked: no route from this box'
          : 'engellendi: bu kutudan yol yok'}
      </Reveal>
    </Scene>
  );
}
