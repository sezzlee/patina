import React from 'react';
import { CircleCheck, CirclePause, MousePointer2 } from 'lucide-react';
import { interpolate, useCurrentFrame } from 'remotion';
import { border, clamp, color, type Locale, mono, panel, row } from '../theme';
import { Dot, Reveal, Scene } from '../ui';

export function Approval({ lang }: Locale) {
  const frame = useCurrentFrame();
  const resolved = frame >= 110;
  const fields = [
    ['title', lang === 'en' ? 'Q3 revenue summary' : 'Q3 gelir özeti'],
    ['team', lang === 'en' ? 'Finance' : 'Finans'],
    ['priority', '2'],
  ];
  return (
    <Scene
      chapter={4}
      title={lang === 'en' ? 'Ask before it acts' : 'Harekete geçmeden sorar'}
    >
      <div
        style={{
          display: 'grid',
          gridTemplateColumns: '1fr 870px',
          alignItems: 'center',
          gap: 52,
        }}
      >
        <div>
          <Reveal at={12} style={{ ...mono, fontSize: 38 }}>
            linear.create_issue
          </Reveal>
          <Reveal
            at={25}
            style={{ ...row, ...mono, color: color.copper, marginTop: 52 }}
          >
            <Dot tone={color.copper} />
            approval.requested
          </Reveal>
          <Reveal
            at={110}
            style={{ ...row, ...mono, color: color.patina, marginTop: 32 }}
          >
            <Dot />
            approval.resolved
          </Reveal>
        </div>
        <Reveal at={33} style={{ ...panel, padding: 48 }}>
          <div
            style={{
              ...row,
              fontWeight: 550,
              color: resolved ? color.patina : color.copper,
              height: 60,
            }}
          >
            {resolved ? (
              <>
                <CircleCheck size={42} />
                {lang === 'en'
                  ? 'Approved. The run continues.'
                  : 'Onaylandı. Run devam ediyor.'}
              </>
            ) : (
              <>
                <CirclePause size={42} />
                {lang === 'en' ? 'Waiting for approval' : 'Onay bekliyor'}
              </>
            )}
          </div>
          <div
            style={{ margin: '32px 0', borderBlock: border, paddingBlock: 16 }}
          >
            {fields.map(([name, value]) => (
              <div key={name} style={{ ...row, height: 72 }}>
                <span style={{ ...mono, color: color.muted, width: 205 }}>
                  {name}
                </span>
                {value}
              </div>
            ))}
          </div>
          {resolved ? (
            <Reveal
              at={110}
              style={{ ...row, ...mono, height: 80, color: color.patina }}
            >
              <CircleCheck size={36} />
              tool.completed
            </Reveal>
          ) : (
            <div style={{ ...row, justifyContent: 'flex-end', height: 80 }}>
              <div style={{ paddingInline: 32, color: color.muted }}>
                {lang === 'en' ? 'Deny' : 'Reddet'}
              </div>
              <div
                style={{
                  position: 'relative',
                  padding: '16px 38px',
                  borderRadius: 16,
                  background: color.rust,
                  color: color.ink,
                  fontWeight: 600,
                  scale: interpolate(
                    frame,
                    [99, 104, 109],
                    [1, 0.94, 1],
                    clamp,
                  ),
                }}
              >
                {lang === 'en' ? 'Approve' : 'Onayla'}
                <MousePointer2
                  size={54}
                  fill={color.text}
                  strokeWidth={1.5}
                  style={{
                    position: 'absolute',
                    right: -19,
                    bottom: -20,
                    opacity: interpolate(frame, [74, 81], [0, 1], clamp),
                    translate: `${interpolate(frame, [74, 98], [-260, 0], clamp)}px ${interpolate(frame, [74, 98], [76, 0], clamp)}px`,
                  }}
                />
              </div>
            </div>
          )}
        </Reveal>
      </div>
    </Scene>
  );
}
