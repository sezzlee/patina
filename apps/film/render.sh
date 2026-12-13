set -eu

output=../docs/public/film
mkdir -p "$output"
for lang in en tr; do
  name="patina-$lang"
  remotion render src/index.tsx "$name" "$output/$name.mp4" --codec=h264 --pixel-format=yuv420p --crf=25 --muted
  remotion still src/index.tsx "$name" "$output/$name.jpg" --frame=1440 --jpeg-quality=94
done
