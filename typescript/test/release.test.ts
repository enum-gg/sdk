import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { mkdtempSync, readFileSync, readdirSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';

// The website hands out ../release/*.tgz, so it has to be this source.
test('the packed release is built from this source', () => {
  const root = join(import.meta.dirname, '..');
  const dir = mkdtempSync(join(tmpdir(), 'release-'));
  const { version } = JSON.parse(readFileSync(join(root, 'package.json'), 'utf8'));
  execFileSync('tar', ['-xzf', join(root, `../release/enum-gg-sdk-${version}.tgz`), '-C', dir]);
  execFileSync(join(root, 'node_modules/.bin/tsc'), ['-p', join(root, 'tsconfig.build.json'), '--outDir', join(dir, 'built')]);
  const packed = join(dir, 'package');
  assert.deepEqual(readdirSync(join(packed, 'dist')).sort(), readdirSync(join(dir, 'built')).sort());
  for (const f of readdirSync(join(dir, 'built'))) assert.equal(readFileSync(join(packed, 'dist', f), 'utf8'), readFileSync(join(dir, 'built', f), 'utf8'), `${f}: run npm run release`);
  for (const f of ['README.md', 'package.json']) assert.equal(readFileSync(join(packed, f), 'utf8'), readFileSync(join(root, f), 'utf8'), `${f}: run npm run release`);
});
