import React from 'react';
import { Blocks, CircleCheck, Globe, Plug, Search } from 'lucide-react';
import { interpolate, useCurrentFrame } from 'remotion';
import { border, clamp, color, type Locale, mono, panel, row } from '../theme';
import { Reveal, Scene } from '../ui';

export function Tools({ lang }: Locale) {
  const frame = useCurrentFrame();
  const server = lang === 'en' ? 'MCP server' : 'MCP sunucusu';
  const tools = lang === 'en' ? 'tools' : 'araç';
  const live = lang === 'en' ? 'live' : 'açık';
  const connections = [
    { name: 'linear', icon: Blocks, source: server, result: `12 ${tools}` },
    { name: 'github', icon: Blocks, source: server, result: `38 ${tools}` },
    {
      name: 'acme-billing',
      icon: Plug,
      source: lang === 'en' ? 'your gateway' : "gateway'iniz",
      result: `4 ${tools}`,
    },
    {
      name: 'web_search',
      icon: Search,
      source: lang === 'en' ? 'provider native' : 'sağlayıcının kendi',
      result: live,
    },
    { name: 'web_fetch', icon: Globe, source: 'Firecrawl', result: live },
  ];
  return (
    <Scene
      chapter={3}
      title={lang === 'en' ? 'Your tools, not just ours' : 'Kendi araçlarınız'}
    >
      <Reveal at={12} style={{ ...panel, padding: '6px 52px' }}>
        {connections.map(({ name, icon: Icon, source, result }, index) => {
          const at = 23 + index * 23;
          return (
            <div
              key={name}
              style={{
                ...row,
                height: 114,
                borderTop: index ? border : undefined,
              }}
            >
              <Icon
                size={40}
                color={frame >= at ? color.copper : color.muted}
              />
              <div
                style={{ ...mono, fontSize: 36, width: 355, marginLeft: 12 }}
              >
                {name}
              </div>
              <div style={{ width: 400, color: color.muted }}>{source}</div>
              <div style={{ flex: 1, background: color.border, height: 3 }}>
                <div
                  style={{
                    width: `${interpolate(frame, [at, at + 13], [0, 100], clamp)}%`,
                    height: 3,
                    background: color.patina,
                  }}
                />
              </div>
              <Reveal
                at={at + 11}
                style={{
                  ...row,
                  color: color.patina,
                  width: 210,
                  paddingLeft: 12,
                }}
              >
                <CircleCheck size={38} />
                {result}
              </Reveal>
            </div>
          );
        })}
      </Reveal>
    </Scene>
  );
}
