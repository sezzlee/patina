import {
  cancelRender,
  continueRender,
  delayRender,
  staticFile,
} from 'remotion';

const latin =
  'U+0000-00FF,U+0131,U+0152-0153,U+02BB-02BC,U+02C6,U+02DA,U+02DC,U+0304,U+0308,U+0329,U+2000-206F,U+20AC,U+2122,U+2191,U+2193,U+2212,U+2215,U+FEFF,U+FFFD';
const latinExt =
  'U+0100-02BA,U+02BD-02C5,U+02C7-02CC,U+02CE-02D7,U+02DD-02FF,U+0304,U+0308,U+0329,U+1D00-1DBF,U+1E00-1E9F,U+1EF2-1EFF,U+2020,U+20A0-20AB,U+20AD-20C4,U+2113,U+2C60-2C7F,U+A720-A7FF';

// Copied from the fontsource packages: the bundle cannot serve files from the
// hoisted node_modules outside this package, so they live in public/fonts.
function face(family: string, file: string, weight: string, range: string) {
  return new FontFace(family, `url(${staticFile(`fonts/${file}`)})`, {
    weight,
    unicodeRange: range,
  });
}

const faces = [
  face(
    'IBM Plex Sans Variable',
    'ibm-plex-sans-latin-wght-normal.woff2',
    '100 700',
    latin,
  ),
  face(
    'IBM Plex Sans Variable',
    'ibm-plex-sans-latin-ext-wght-normal.woff2',
    '100 700',
    latinExt,
  ),
  face('IBM Plex Mono', 'ibm-plex-mono-latin-500-normal.woff2', '500', latin),
  face(
    'IBM Plex Mono',
    'ibm-plex-mono-latin-ext-500-normal.woff2',
    '500',
    latinExt,
  ),
];

const handle = delayRender('Load IBM Plex Latin and Latin Extended');

Promise.all(faces.map((font) => font.load()))
  .then((loaded) => {
    for (const font of loaded) document.fonts.add(font);
    continueRender(handle);
  })
  .catch(cancelRender);
