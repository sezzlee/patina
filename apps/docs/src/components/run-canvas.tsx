import { useEffect, useState } from 'react';
import type { Language } from '@/lib/i18n';

type Point = { x: number; y: number };
type Curve = readonly [Point, Point, Point, Point];
type Tone = 'rust' | 'patina' | 'steel';
type ToolId = 'box' | 'web' | 'mcp' | 'gateway';
type Pulse = { start: number; end: number; curve: Curve; tone: Tone };

const LOOP = 14;
const STILL = 10.8;

const app = { x: 24, y: 176, width: 168, height: 108 };
const worker = { x: 262, y: 112, width: 196, height: 236 };
const toolIds = ['box', 'web', 'mcp', 'gateway'] as const;
const toolTop: Record<ToolId, number> = {
  box: 34,
  web: 142,
  mcp: 250,
  gateway: 358,
};
const tool = { x: 532, width: 172, height: 72 };

const straight = (from: Point, to: Point): Curve => [
  from,
  { x: (from.x + to.x) / 2, y: from.y },
  { x: (from.x + to.x) / 2, y: to.y },
  to,
];
const reverse = ([a, b, c, d]: Curve): Curve => [d, c, b, a];

const request = straight(
  { x: app.x + app.width, y: 214 },
  { x: worker.x, y: 214 },
);
const events = straight(
  { x: worker.x, y: 252 },
  { x: app.x + app.width, y: 252 },
);
const toTool = (id: ToolId) =>
  straight(
    { x: worker.x + worker.width, y: 230 },
    { x: tool.x, y: toolTop[id] + tool.height / 2 },
  );

const pulses: readonly Pulse[] = [
  { start: 0.2, end: 1.2, curve: request, tone: 'steel' },
  { start: 3, end: 3.8, curve: toTool('web'), tone: 'rust' },
  { start: 4.8, end: 5.5, curve: reverse(toTool('web')), tone: 'steel' },
  { start: 5.7, end: 6.5, curve: toTool('box'), tone: 'rust' },
  { start: 7.6, end: 8.2, curve: reverse(toTool('box')), tone: 'steel' },
  { start: 8.4, end: 9.2, curve: toTool('mcp'), tone: 'rust' },
  { start: 10.9, end: 11.5, curve: reverse(toTool('mcp')), tone: 'patina' },
  { start: 11.7, end: 12.4, curve: events, tone: 'patina' },
  { start: 12, end: 12.7, curve: events, tone: 'patina' },
  { start: 12.3, end: 13, curve: events, tone: 'patina' },
];

const copy = {
  en: {
    title: 'Inside a Patina run',
    description:
      'Your application starts a run in a session. The agent loop runs in the worker and calls the model with provider keys that never leave it. It searches the web, runs bash inside a sandbox that has no route to any model provider, and calls an MCP tool that waits for a human approval. Events stream back to the application as they happen.',
    app: 'your app',
    prompt: ['“Summarize the Q3 report', 'and open a ticket.”'],
    worker: 'worker',
    loop: 'agent loop',
    keys: 'provider keys',
    model: 'model',
    succeeded: 'run succeeded',
    tools: {
      box: ['sandbox', 'bash · read · edit', 'no model route'],
      web: ['web', 'web_search · web_fetch', ''],
      mcp: ['MCP · linear', 'create_issue', ''],
      gateway: ['your app’s gateway', 'your own tools', ''],
    },
    approval: 'waiting for approval',
    approved: 'approved',
    captions: [
      'Your app starts a run in a session.',
      'The agent loop calls the model with your keys, inside the worker.',
      'It searches the web, then runs bash in a sandbox with no route to the model.',
      'A sensitive tool call waits for a person to approve it.',
      'Events stream back to your app as they happen.',
    ],
  },
  tr: {
    title: 'Bir Patina run’ının içi',
    description:
      "Uygulamanız bir oturumda run başlatır. Agent döngüsü worker'da çalışır ve modeli, worker'dan çıkmayan anahtarlarla çağırır. Web'de arar, modele yolu olmayan bir kutuda bash çalıştırır, onay bekleyen bir MCP aracını çağırır. Olaylar anında uygulamaya akar.",
    app: 'uygulamanız',
    prompt: ['“Q3 raporunu özetle', 've bir ticket aç.”'],
    worker: 'worker',
    loop: 'agent döngüsü',
    keys: 'API anahtarları',
    model: 'model',
    succeeded: 'run tamamlandı',
    tools: {
      box: ['kutu', 'bash · read · edit', 'model yolu yok'],
      web: ['web', 'web_search · web_fetch', ''],
      mcp: ['MCP · linear', 'create_issue', ''],
      gateway: ["gateway'iniz", 'kendi araçlarınız', ''],
    },
    approval: 'onay bekliyor',
    approved: 'onaylandı',
    captions: [
      'Uygulamanız oturumda bir run başlatır.',
      "Agent, modeli sizin anahtarlarınızla worker'da çağırır.",
      'Web’de arar, modele yolu olmayan kutuda bash çalıştırır.',
      'Hassas araç çağrısı onay bekler.',
      'Olaylar anında uygulamanıza akar.',
    ],
  },
};

const ease = (t: number) => (t < 0.5 ? 4 * t ** 3 : 1 - (-2 * t + 2) ** 3 / 2);

function pointOn([a, b, c, d]: Curve, t: number): Point {
  const u = 1 - t;
  const blend = (p: number, q: number, r: number, s: number) =>
    u ** 3 * p + 3 * u ** 2 * t * q + 3 * u * t ** 2 * r + t ** 3 * s;
  return { x: blend(a.x, b.x, c.x, d.x), y: blend(a.y, b.y, c.y, d.y) };
}

const pathOf = ([a, b, c, d]: Curve) =>
  `M${a.x} ${a.y}C${b.x} ${b.y} ${c.x} ${c.y} ${d.x} ${d.y}`;

function stateAt(time: number) {
  const between = (start: number, end: number) => time >= start && time < end;
  const active: Record<ToolId, boolean> = {
    box: between(6.5, 7.6),
    web: between(3.8, 4.8),
    mcp: between(9.2, 11),
    gateway: false,
  };
  return {
    caption:
      time < 1.4 ? 0 : time < 3 ? 1 : time < 8.4 ? 2 : time < 11.6 ? 3 : 4,
    model: between(1.3, 2.9) || between(5.5, 5.7) || between(11.5, 11.7),
    active,
    approval: between(9.2, 10.6)
      ? 'waiting'
      : between(10.6, 13.6)
        ? 'done'
        : '',
    succeeded: between(12.9, 13.9),
  };
}

function usePlayhead() {
  const [time, setTime] = useState(STILL);
  useEffect(() => {
    if (window.matchMedia('(prefers-reduced-motion: reduce)').matches) return;
    let frame = 0;
    let origin: number | undefined;
    const tick = (now: number) => {
      origin ??= now;
      setTime(((now - origin) / 1000) % LOOP);
      frame = requestAnimationFrame(tick);
    };
    frame = requestAnimationFrame(tick);
    return () => cancelAnimationFrame(frame);
  }, []);
  return time;
}

export function RunCanvas({ lang }: { lang: Language }) {
  const time = usePlayhead();
  const text = copy[lang];
  const state = stateAt(time);

  return (
    <figure className="run-canvas">
      <svg
        viewBox="0 0 720 460"
        // oxlint-disable-next-line jsx-a11y/prefer-tag-over-role -- an inline SVG drawing is exposed as one image through role="img"
        role="img"
        aria-labelledby="run-canvas-title run-canvas-desc"
      >
        <title id="run-canvas-title">{text.title}</title>
        <desc id="run-canvas-desc">{text.description}</desc>

        <g className="wires">
          <path d={pathOf(request)} />
          <path className="stream" d={pathOf(events)} />
          {toolIds.map((id) => (
            <path
              key={id}
              data-active={state.active[id]}
              d={pathOf(toTool(id))}
            />
          ))}
        </g>

        <g className="node app">
          <rect {...app} rx={12} />
          <text className="name" x={app.x + 16} y={app.y + 26}>
            {text.app}
          </text>
          {text.prompt.map((line, index) => (
            <text
              key={line}
              className="prompt"
              x={app.x + 16}
              y={app.y + 52 + index * 17}
            >
              {line}
            </text>
          ))}
          <text
            className="ok"
            data-on={state.succeeded}
            x={app.x + 16}
            y={app.y + app.height - 12}
          >
            ✓ {text.succeeded}
          </text>
        </g>

        <g className="node worker">
          <rect {...worker} rx={14} />
          <text className="name" x={worker.x + 18} y={worker.y + 30}>
            {text.worker}
          </text>
          <text className="sub" x={worker.x + 18} y={worker.y + 50}>
            {text.loop}
          </text>
          <g className="loop" data-on={state.model}>
            <circle cx={worker.x + 98} cy={worker.y + 118} r={40} />
            <circle
              className="orbit"
              cx={worker.x + 98}
              cy={worker.y + 118}
              r={40}
            />
            <text x={worker.x + 98} y={worker.y + 123} textAnchor="middle">
              {text.model}
            </text>
          </g>
          <g className="keys" data-on={state.model}>
            <rect
              x={worker.x + 18}
              y={worker.y + 184}
              width={worker.width - 36}
              height={30}
              rx={6}
            />
            <text x={worker.x + 32} y={worker.y + 204}>
              {text.keys}
            </text>
          </g>
        </g>

        {toolIds.map((id) => {
          const [title, detail, note] = text.tools[id];
          const top = toolTop[id];
          const approval = id === 'mcp' ? state.approval : '';
          return (
            <g
              key={id}
              className="node tool"
              data-tool={id}
              data-active={state.active[id]}
            >
              <rect
                x={tool.x}
                y={top}
                width={tool.width}
                height={tool.height}
                rx={10}
              />
              <text className="name" x={tool.x + 14} y={top + 24}>
                {title}
              </text>
              <text className="sub" x={tool.x + 14} y={top + 45}>
                {id === 'box' && state.active.box
                  ? '$ bash summarize.sh'
                  : detail}
              </text>
              {note ? (
                <text className="note" x={tool.x + 14} y={top + 62}>
                  {note}
                </text>
              ) : null}
              {approval ? (
                <text
                  className="approval"
                  data-state={approval}
                  x={tool.x + 14}
                  y={top + 62}
                >
                  {approval === 'waiting'
                    ? `● ${text.approval}`
                    : `✓ ${text.approved}`}
                </text>
              ) : null}
            </g>
          );
        })}

        {pulses.map((pulse) => {
          if (time < pulse.start || time > pulse.end + 0.15) return null;
          const progress = Math.min(
            1,
            (time - pulse.start) / (pulse.end - pulse.start),
          );
          const point = pointOn(pulse.curve, ease(progress));
          return (
            <circle
              key={pulse.start}
              className="pulse"
              data-tone={pulse.tone}
              cx={point.x}
              cy={point.y}
              r={5}
            />
          );
        })}
      </svg>
      <figcaption aria-hidden="true">{text.captions[state.caption]}</figcaption>
    </figure>
  );
}
