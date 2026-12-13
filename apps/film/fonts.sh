set -eu

mkdir -p public/fonts
for subset in latin latin-ext; do
  cp "node_modules/@fontsource-variable/ibm-plex-sans/files/ibm-plex-sans-$subset-wght-normal.woff2" public/fonts/
  cp "node_modules/@fontsource/ibm-plex-mono/files/ibm-plex-mono-$subset-500-normal.woff2" public/fonts/
done
