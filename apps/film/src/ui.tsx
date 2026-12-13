import React, { type CSSProperties, type ReactNode } from 'react';
import { AbsoluteFill, interpolate, useCurrentFrame } from 'remotion';
import { clamp, color, type Locale, mono, row, sans } from './theme';

export function Brand({ size = 46 }: { size?: number }) {
  return (
    <div
      style={{
        ...row,
        gap: size * 0.28,
        fontSize: size,
        fontWeight: 620,
        letterSpacing: '-0.04em',
      }}
    >
      <svg width={size} height={size} viewBox="0 0 16 16" aria-hidden="true">
        <path fill={color.rust} d="M1 1h4v11l-4 3z" />
        <path fill={color.copper} d="M5 1h7l3 4H5z" />
        <path fill={color.patina} d="M11 5h4v3l-3 3H5V8h6z" />
      </svg>
      Patina
    </div>
  );
}

export function Headline({ lang }: Locale) {
  const lines =
    lang === 'en'
      ? ['Run AI agents for all your apps', 'on your own servers.']
      : ["Uygulamalarınızın agent'larını", 'kendi sunucunuzda çalıştırın.'];
  return (
    <>
      {lines[0]}
      <br />
      <span style={{ color: color.copper }}>{lines[1]}</span>
    </>
  );
}

export function Reveal({
  at,
  children,
  style,
}: {
  at: number;
  children: ReactNode;
  style?: CSSProperties;
}) {
  const frame = useCurrentFrame();
  return (
    <div
      style={{
        ...style,
        opacity: interpolate(frame, [at, at + 10], [0, 1], clamp),
        translate: `0 ${interpolate(frame, [at, at + 10], [12, 0], clamp)}px`,
      }}
    >
      {children}
    </div>
  );
}

export function Scene({
  chapter,
  title,
  children,
}: {
  chapter?: number;
  title?: ReactNode;
  children: ReactNode;
}) {
  return (
    <AbsoluteFill
      style={{
        background: color.background,
        color: color.text,
        fontFamily: sans,
        fontSize: 36,
        lineHeight: 1.25,
        padding: '82px 136px 100px',
      }}
    >
      {chapter && (
        <>
          <div style={{ ...row, justifyContent: 'space-between' }}>
            <Brand />
            <div style={{ ...row, ...mono, color: color.muted }}>
              <span style={{ color: color.copper }}>0{chapter}</span> / 07
            </div>
          </div>
          <div
            style={{
              fontSize: 86,
              fontWeight: 590,
              letterSpacing: '-0.043em',
              marginTop: 42,
              lineHeight: 1.1,
            }}
          >
            {title}
          </div>
        </>
      )}
      <div
        style={{
          flex: 1,
          display: 'flex',
          flexDirection: 'column',
          justifyContent: 'center',
        }}
      >
        {children}
      </div>
    </AbsoluteFill>
  );
}

export function Dot({ tone = color.patina }: { tone?: string }) {
  return (
    <span
      style={{
        display: 'inline-block',
        width: 16,
        height: 16,
        borderRadius: '50%',
        background: tone,
      }}
    />
  );
}

export function Meter({
  value,
  tone = color.patina,
}: {
  value: number;
  tone?: string;
}) {
  return (
    <div
      style={{
        height: 10,
        background: color.border,
        borderRadius: 10,
        overflow: 'hidden',
      }}
    >
      <div
        style={{ width: `${100 * value}%`, background: tone, height: '100%' }}
      />
    </div>
  );
}
