import assert from 'node:assert/strict';
import { type ChildProcess, spawn } from 'node:child_process';
import { copyFileSync, mkdirSync, mkdtempSync, readFileSync, symlinkSync, writeFileSync } from 'node:fs';
import { createServer } from 'node:http';
import type { AddressInfo } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test, { type TestContext } from 'node:test';
import { WebSocketServer, type WebSocket as Socket } from 'ws';

// Discord as the starter bot sees it. FAIL is the code a fetch fails with.
const DISCORD = `
const say = (what) => console.log(JSON.stringify(what));
const shown = (m) => ({ text: m.embeds.map((e) => e.text).join('\\n'), cards: m.embeds.map((e) => e.title), buttons: m.components.flatMap((r) => r.buttons) });
const message = (id) => ({ id, edit: async (m) => { say({ edited: id, ...shown(m) }); return message(id); } });
const channel = (at) => ({ id: at, isSendable: () => true, name: 'status' + at, messages: { fetch: async (id) => { if (process.env.FAIL) throw Object.assign(new DiscordAPIError('no'), { code: Number(process.env.FAIL) }); return message(id); } },
  send: async (m) => { say(typeof m === 'string' ? { alert: m, at } : { posted: true, at, ...shown(m) }); return message('new' + at); } });
export class DiscordAPIError extends Error {}
export class Client { channels = { fetch: async (id) => { if (id === 'closed') throw new Error('Missing Access'); return channel(id); } }; async login() {} isReady() { return true; } async destroy() {} }
const same = (...names) => Object.fromEntries(names.map((n) => [n, function () { return this; }]));
export class EmbedBuilder { text = ''; setTitle(t) { this.title = t; return this; } setDescription(t) { this.text = t; return this; } }
Object.assign(EmbedBuilder.prototype, same('setColor', 'setAuthor', 'setURL', 'setThumbnail', 'setImage', 'addFields', 'setFooter', 'setTimestamp'));
export class ButtonBuilder { setLabel(t) { this.label = t; return this; } setURL(u) { this.url = u; return this; } toJSON() { return this.label + ' ' + this.url; } }
Object.assign(ButtonBuilder.prototype, same('setStyle', 'setEmoji'));
export class ActionRowBuilder { addComponents(b) { this.buttons = b; return this; } }
export const ButtonStyle = {};
export const Events = {}, GatewayIntentBits = {}, RESTJSONErrorCodes = { UnknownMessage: 10008 };
export const escapeMarkdown = (t) => t;
`;

async function bot(t: TestContext, onSubscribe: (ws: Socket) => void, env: Record<string, string> = {}, setup: { servers?: { id: string; label?: string; name: string }[]; channels?: string } = {}) {
  const http = createServer((_, res) => {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ servers: (setup.servers ?? [{ id: 's', name: 'S' }]).map((s) => ({ label: null, status: 'online', players: { current: 1, max: 10 }, map: null, mode: null, password: null, country: null, game: null, imageUrl: null, lastOnlineAt: null, chartUrl: 'https://x/c.png', url: 'https://x', join: { url: 'https://x?launch=1', launchUrl: null, address: null }, lastCheckedAt: null, ...s })), nextCursor: null }));
  });
  const wss = new WebSocketServer({ server: http });
  wss.on('connection', (ws) => ws.once('message', () => onSubscribe(ws)));
  await new Promise<void>((resolve) => http.listen(0, '127.0.0.1', resolve));

  const dir = mkdtempSync(join(tmpdir(), 'starter-'));
  const install = (name: string, files: Record<string, string>) => {
    mkdirSync(join(dir, 'node_modules', name), { recursive: true });
    for (const [file, body] of Object.entries(files)) writeFileSync(join(dir, 'node_modules', name, file), body);
  };
  install('@enum-gg/sdk', { 'package.json': '{"type":"module","exports":"./src/index.ts"}' });
  symlinkSync(join(import.meta.dirname, '../src'), join(dir, 'node_modules/@enum-gg/sdk/src'));
  install('discord.js', { 'package.json': '{"type":"module","exports":"./index.js"}', 'index.js': DISCORD });
  writeFileSync(join(dir, 'package.json'), '{"type":"module"}');
  copyFileSync(join(import.meta.dirname, '../../examples/starter-bot/typescript/bot.ts'), join(dir, 'bot.ts'));
  mkdirSync(join(dir, 'data'));
  writeFileSync(join(dir, 'data/message-1.txt'), 'old');
  if (setup.channels) writeFileSync(join(dir, 'channels.json'), setup.channels);

  const child: ChildProcess = spawn(process.execPath, ['--no-warnings', 'bot.ts'], {
    cwd: dir,
    env: { ...process.env, ENUM_KEY: 'k', DISCORD_TOKEN: 't', CHANNEL_ID: '1', ENUM_URL: `http://127.0.0.1:${(http.address() as AddressInfo).port}`, ...env },
  });
  let out = '';
  for (const pipe of [child.stdout!, child.stderr!]) pipe.on('data', (d) => (out += d));
  const exited = new Promise<number | null>((resolve) => child.on('exit', resolve));
  t.after(() => {
    child.kill('SIGKILL');
    for (const ws of wss.clients) ws.terminate();
    http.close();
  });
  const says = async (what: RegExp) => {
    for (const end = Date.now() + 8000; !what.test(out); await new Promise((r) => setTimeout(r, 10))) assert.ok(Date.now() < end, `wanted ${what}, got:\n${out}`);
  };
  return { child, exited, says, dir, out: () => out };
}

const subscribed = JSON.stringify({ type: 'subscribed', cursor: 'evt_0000000000001' });

test('the starter bot keeps its board, says when things happened, and stops on Ctrl+C', async (t) => {
  const at = '2026-01-02T03:04:05Z';
  const b = await bot(t, (ws) => {
    ws.send(subscribed);
    ws.send(JSON.stringify({ type: 'event', event: { id: 'evt_0000000000002', type: 'server.offline', occurredAt: at, recordedAt: at, projectId: 'p', server: { id: 's', label: null, name: 'S' }, data: { reason: 'unreachable' } } }));
  });
  await b.says(/"edited":"old"/);
  assert.match(b.out(), /"buttons":\["Join https:\/\/x\?launch=1"\]/);
  await b.says(new RegExp(`went offline <t:${Date.parse(at) / 1000}:R>`));
  assert.doesNotMatch(b.out(), /"posted"/);
  await b.says(/Watching 1 servers in #status1/);
  b.child.kill('SIGINT');
  assert.equal(await b.exited, 0);
});

test('the starter bot posts a new board only when the old one was deleted', async (t) => {
  const busy = await bot(t, (ws) => ws.send(subscribed), { FAIL: '500' });
  await busy.says(/Board in #status1 not updated/);
  assert.doesNotMatch(busy.out(), /"posted"/);
  assert.equal(readFileSync(join(busy.dir, 'data/message-1.txt'), 'utf8'), 'old');
  const gone = await bot(t, (ws) => ws.send(subscribed), { FAIL: '10008' });
  await gone.says(/"posted"/);
});

test('the starter bot ends when its key is revoked', async (t) => {
  const b = await bot(t, (ws) => {
    ws.send(subscribed);
    setTimeout(() => ws.close(4001), 100);
  });
  assert.equal(await b.exited, 1);
  assert.match(b.out(), /revoked/);
});

const three = [{ id: 'a', label: 'EU 1', name: 'A' }, { id: 'b', label: 'US 1', name: 'B' }, { id: 'c', name: 'C' }];
const lines = (out: string) => out.split('\n').filter((l) => l.startsWith('{')).map((l) => JSON.parse(l));

test('the starter bot gives servers the channels in channels.json, and the rest go to CHANNEL_ID', async (t) => {
  const at = '2026-01-02T03:04:05Z';
  const b = await bot(t, (ws) => {
    ws.send(subscribed);
    for (const [i, id] of ['a', 'c'].entries()) {
      const { name, label = null } = three.find((s) => s.id === id)!;
      ws.send(JSON.stringify({ type: 'event', event: { id: `evt_000000000000${i + 2}`, type: 'server.offline', occurredAt: at, recordedAt: at, projectId: 'p', server: { id, label, name }, data: { reason: 'unreachable' } } }));
    }
  }, {}, { servers: three, channels: '{"2": ["eu 1", "b"], "3": ["b", "gone"]}' });
  await b.says(/C\*\* went offline/);
  await b.says(/"at":"3"/);
  await b.says(/"edited":"old"/);
  const said = lines(b.out());
  const board = (is: (l: Record<string, string>) => boolean) => said.find(is)!.cards;
  assert.deepEqual(board((l) => l.edited === 'old'), ['C']);
  assert.deepEqual(board((l) => !!l.posted && l.at === '2'), ['EU 1', 'US 1']);
  assert.deepEqual(board((l) => !!l.posted && l.at === '3'), ['US 1']);
  assert.deepEqual(said.filter((l) => l.alert).map((l) => [l.at, l.alert.match(/\*\*(.+)\*\*/)[1]]), [['2', 'EU 1'], ['1', 'C']]);
  assert.match(b.out(), /channels.json has "gone"/);
  assert.doesNotMatch(b.out(), /channels.json has "eu 1"/);
});

test('the starter bot lists as many servers as Discord allows', async (t) => {
  const b = await bot(t, (ws) => ws.send(subscribed), {}, { servers: Array.from({ length: 250 }, (_, i) => ({ id: `s${i}`, name: `Server number ${i}` })) });
  await b.says(/"edited"/);
  const { text } = lines(b.out()).find((l) => l.edited);
  assert.ok(text.length <= 4096, `${text.length}`);
  assert.equal(text.split('\n').length - 1 + Number(text.match(/and (\d+) more$/)![1]), 250);
});

test('the starter bot says what is wrong with channels.json', async (t) => {
  const b = await bot(t, () => {}, {}, { channels: '{"2": ["a",]}' });
  assert.equal(await b.exited, 1);
  assert.match(b.out(), /channels.json is not right/);
  const c = await bot(t, () => {}, {}, { channels: '{"closed": ["a"]}' });
  assert.equal(await c.exited, 1);
  assert.match(c.out(), /Can't open channel closed: Missing Access/);
});
