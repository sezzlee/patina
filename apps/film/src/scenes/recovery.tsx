import React from 'react';
import { Check, Database } from 'lucide-react';
import { useCurrentFrame } from 'remotion';
import { border, color, type Locale, mono, panel, row } from '../theme';
import { Dot, Reveal, Scene } from '../ui';

export function Recovery({ lang }: Locale) {
  const frame = useCurrentFrame();
  const events = [
    {
      at: 16,
      time: '12:04:11',
      worker: 'worker-a',
      text: 'tool.completed bash',
      tone: color.text,
    },
    {
      at: 40,
      time: '12:04:13',
      worker: 'worker-a',
      text: lang === 'en' ? 'connection lost' : 'bağlantı koptu',
      tone: color.rust,
    },
    {
      at: 70,
      time: '12:04:43',
      worker: '',
      text: lang === 'en' ? 'lease expired' : 'lease bitti',
      tone: color.muted,
    },
    {
      at: 98,
      time: '12:04:44',
      worker: 'worker-b',
      text: lang === 'en' ? 'resumed from step 6' : '6. adımdan devam etti',
      tone: color.patina,
    },
    {
      at: 138,
      time: '12:04:52',
      worker: 'worker-b',
      text: 'run.succeeded',
      tone: color.patina,
    },
  ];
  return (
    <Scene
      chapter={6}
      title={
        lang === 'en' ? 'Runs survive a crash' : "Çökmeye dayanıklı run'lar"
      }
    >
      <Reveal at={12} style={{ ...panel, padding: '36px 56px' }}>
        <div
          style={{
            ...row,
            paddingBottom: 32,
            borderBottom: border,
            marginBottom: 20,
          }}
        >
          <Database color={color.copper} size={42} />
          {lang === 'en' ? 'Saved steps' : 'Kayıtlı adımlar'}
          <div style={{ ...row, marginLeft: 'auto', gap: 14 }}>
            {[1, 2, 3, 4, 5, 6, 7, 8].map((step) => {
              const active = step >= 6 && frame >= 98 + (step - 6) * 13;
              const done = step < 6 || frame >= 111 + (step - 6) * 13;
              return (
                <div
                  key={step}
                  style={{
                    ...row,
                    ...mono,
                    gap: 6,
                    justifyContent: 'center',
                    borderRadius: 12,
                    width: 108,
                    height: 62,
                    background: active && !done ? color.accent : color.raised,
                    color: done
                      ? color.patina
                      : active
                        ? color.rust
                        : color.muted,
                  }}
                >
                  {done && <Check size={26} />}
                  {step}
                </div>
              );
            })}
          </div>
        </div>
        {events.map((event) => (
          <Reveal
            key={event.time}
            at={event.at}
            style={{ ...row, ...mono, height: 84, fontSize: 34 }}
          >
            <span style={{ width: 300, color: color.muted }}>{event.time}</span>
            <span style={{ width: 310 }}>{event.worker}</span>
            <Dot tone={event.tone} />
            <span style={{ color: event.tone }}>{event.text}</span>
          </Reveal>
        ))}
      </Reveal>
    </Scene>
  );
}
