#!/bin/sh
# Prepare a standalone static Next.js project containing the recorded walkthrough.
set -eu
src=$(cd "$(dirname "$0")/../../dashboard" && pwd)
dest=${1:?provide a new output directory}
mkdir "$dest"
mkdir -p "$dest/app" "$dest/components" "$dest/lib"
cp "$src/package.json" "$src/package-lock.json" "$src/tsconfig.json" "$dest/"
cp "$src/app/layout.tsx" "$src/app/style.css" "$dest/app/"
cp -R "$src/app/demo" "$dest/app/"
cp "$src/components/icon.tsx" "$src/components/navigation.tsx" "$src/components/status.tsx" "$dest/components/"
cp "$src/lib/demo-navigation.ts" "$dest/lib/"
printf 'export default { output: "export" };\n' > "$dest/next.config.mjs"
cat > "$dest/vercel.json" <<'JSON'
{
  "framework": "nextjs",
  "redirects": [{ "source": "/", "destination": "/demo", "permanent": false }]
}
JSON
