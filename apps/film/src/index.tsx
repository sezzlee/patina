import './fonts';
import React from 'react';
import { TransitionSeries, linearTiming } from '@remotion/transitions';
import { fade } from '@remotion/transitions/fade';
import { Composition, registerRoot } from 'remotion';
import { Approval } from './scenes/approval';
import { EndCard } from './scenes/end-card';
import { Opening } from './scenes/opening';
import { Recovery } from './scenes/recovery';
import { Sandbox } from './scenes/sandbox';
import { Sessions } from './scenes/sessions';
import { Tools } from './scenes/tools';
import { Workflows } from './scenes/workflows';
import type { Locale } from './theme';

const overlap = 10;
const dissolve = (
  <TransitionSeries.Transition
    presentation={fade()}
    timing={linearTiming({ durationInFrames: overlap })}
  />
);

function Film({ lang }: Locale) {
  return (
    <TransitionSeries>
      <TransitionSeries.Sequence
        name="Shared queue"
        durationInFrames={150 + overlap}
      >
        <Opening lang={lang} />
      </TransitionSeries.Sequence>
      {dissolve}
      <TransitionSeries.Sequence
        name="Sandbox"
        durationInFrames={180 + overlap}
      >
        <Sandbox lang={lang} />
      </TransitionSeries.Sequence>
      {dissolve}
      <TransitionSeries.Sequence name="Tools" durationInFrames={180 + overlap}>
        <Tools lang={lang} />
      </TransitionSeries.Sequence>
      {dissolve}
      <TransitionSeries.Sequence
        name="Approval"
        durationInFrames={180 + overlap}
      >
        <Approval lang={lang} />
      </TransitionSeries.Sequence>
      {dissolve}
      <TransitionSeries.Sequence
        name="Sessions"
        durationInFrames={180 + overlap}
      >
        <Sessions lang={lang} />
      </TransitionSeries.Sequence>
      {dissolve}
      <TransitionSeries.Sequence
        name="Recovery"
        durationInFrames={180 + overlap}
      >
        <Recovery lang={lang} />
      </TransitionSeries.Sequence>
      {dissolve}
      <TransitionSeries.Sequence
        name="Compare quotes"
        durationInFrames={240 + overlap}
      >
        <Workflows lang={lang} />
      </TransitionSeries.Sequence>
      {dissolve}
      <TransitionSeries.Sequence name="Quickstart" durationInFrames={210}>
        <EndCard lang={lang} />
      </TransitionSeries.Sequence>
    </TransitionSeries>
  );
}

function Root() {
  return (
    <>
      <Composition
        id="patina-en"
        component={Film}
        width={1920}
        height={1080}
        fps={30}
        durationInFrames={1500}
        defaultProps={{ lang: 'en' }}
      />
      <Composition
        id="patina-tr"
        component={Film}
        width={1920}
        height={1080}
        fps={30}
        durationInFrames={1500}
        defaultProps={{ lang: 'tr' }}
      />
    </>
  );
}

registerRoot(Root);
