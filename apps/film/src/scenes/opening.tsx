import React from 'react';
import { Check, KeyRound, Layers3 } from 'lucide-react';
import { interpolate, useCurrentFrame } from 'remotion';
import { clamp, color, type Locale, mono, panel, row } from '../theme';
import { Headline, Reveal, Scene } from '../ui';

const support = {
  name: 'support-desk',
  key: '…7ac2',
  budget: '$80',
  tone: color.rust,
};
const billing = {
  name: 'billing',
  key: '…19ef',
  budget: '$40',
  tone: color.patina,
};
const research = {
  name: 'research',
  key: '…41bd',
  budget: '$60',
  tone: color.copper,
};
const apps = [support, billing, research];

export function Opening({ lang }: Locale) {
  const frame = useCurrentFrame();
  return (
    <Scene chapter={1} title={<Headline lang={lang} />}>
      <div
        style={{
          display: 'grid',
          gridTemplateColumns: 'repeat(3, 1fr)',
          gap: 32,
        }}
      >
        {apps.map((app, index) => (
          <Reveal key={app.name} at={10 + index * 5}>
            <div style={{ ...panel, padding: '28px 36px' }}>
              <div style={{ ...mono, fontSize: 36, color: app.tone }}>
                {app.name}
              </div>
              <div
                style={{
                  ...row,
                  ...mono,
                  margin: '16px 0 26px',
                  color: color.muted,
                }}
              >
                <KeyRound size={30} />
                {app.key}
                <span style={{ marginLeft: 'auto' }}>
                  {lang === 'en' ? 'Budget' : 'Bütçe'} {app.budget}
                </span>
              </div>
              <div style={{ ...mono, color: color.text }}>POST /v1/runs</div>
            </div>
            <div
              style={{
                height: 88,
                width: 3,
                margin: 'auto',
                background: color.border,
                position: 'relative',
              }}
            >
              {[32, 52].map((start) => {
                const at = start + index * 3;
                return (
                  <div
                    key={at}
                    style={{
                      position: 'absolute',
                      left: -8,
                      height: 20,
                      width: 20,
                      borderRadius: 6,
                      background: app.tone,
                      top: interpolate(frame, [at, at + 16], [0, 68], clamp),
                      opacity: interpolate(
                        frame,
                        [at, at + 3, at + 13, at + 16],
                        [0, 1, 1, 0],
                        clamp,
                      ),
                    }}
                  />
                );
              })}
            </div>
          </Reveal>
        ))}
      </div>
      <Reveal at={26} style={{ ...panel, padding: '26px 32px 32px' }}>
        <div style={{ ...row, marginBottom: 24, fontSize: 34 }}>
          <Layers3 color={color.patina} size={36} />
          {lang === 'en' ? 'Shared queue' : 'Ortak kuyruk'}
          <span style={{ marginLeft: 'auto', color: color.muted }}>
            {lang === 'en' ? 'Fair dispatch' : 'Adil dağıtım'}
          </span>
        </div>
        <div style={{ ...row, gap: 12 }}>
          {[...apps, ...apps].map((app, index) => {
            const taken = frame >= 79 + index * 10;
            return (
              <Reveal
                key={`${app.name}-${index}`}
                at={45 + index * 5}
                style={{
                  ...row,
                  ...mono,
                  fontSize: 28,
                  justifyContent: 'center',
                  gap: 9,
                  flex: 1,
                  height: 70,
                  background: color.raised,
                  borderRadius: 12,
                  color: app.tone,
                }}
              >
                <Check size={28} opacity={taken ? 1 : 0} />
                {app.name}
              </Reveal>
            );
          })}
        </div>
      </Reveal>
    </Scene>
  );
}
