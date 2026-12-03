import { build } from 'esbuild';
import { readdir, readFile, writeFile } from 'node:fs/promises';
import { gzipSync } from 'node:zlib';

const result = await build({
  entryPoints: ['report.jsx'],
  bundle: true,
  minify: true,
  write: false,
  metafile: true,
  target: 'es2020',
  legalComments: 'eof',
  define: { 'process.env.NODE_ENV': '"production"' },
});

const packages = new Set();
for (const input of Object.keys(result.metafile.inputs)) {
  const match = input.match(/^node_modules\/((?:@[^/]+\/)?[^/]+)/);
  if (match) packages.add(match[1]);
}
const notices = [];
for (const name of [...packages].sort()) {
  const path = `node_modules/${name}`;
  const files = (await readdir(path)).sort();
  for (const file of files.filter(file => /^(licen[cs]e|notice)([.-]|$)/i.test(file))) {
    notices.push(`${name}\n${await readFile(`${path}/${file}`, 'utf8')}`);
  }
}

const licenses = notices.join('\n\n').replaceAll('*/', '* /');
const script = `${result.outputFiles[0].text}\n/* Third-party licenses\n${licenses}\n*/\n`;
if (/<\/script|<!--/i.test(script)) throw new Error('Report bundle contains an HTML script delimiter');
await writeFile('report.js.gz', gzipSync(script, { level: 9 }));
