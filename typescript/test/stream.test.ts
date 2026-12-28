import assert from 'node:assert/strict';
import { mkdtempSync, readFileSync } from 'node:fs';
import { createServer, type Server as HttpServer } from 'node:http';
import type { AddressInfo } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test, { type TestContext } from 'node:test';
import { inspect } from 'node:util';
import { WebSocketServer, type WebSocket as Socket } from 'ws';
import { EnumClient, EnumError, fileCursor, type EventStream } from '../src/index.ts';
import { timing } from '../src/stream.ts';

const id = (n: number) => 'evt_' + n.toString(36).padStart(13, '0');
const event = (n: number) => ({
  type: 'event',
  event: { id: id(n), type: 'server.map_changed', occurredAt: '', recordedAt: '', projectId: 'p', server: { id: 's', label: null, name: 'S' }, data: { previous: null, current: `m${n}` } },
});

type Subscribe = { servers: string[] | null; after: string | null };

async function api(t: TestContext, onSubscribe: (socket: Socket, message: Subscribe, connection: number) => void, rest: { status: number; reads?: number; body: string | ((url: string) => string); mute?: boolean; retryAfter?: number } = { status: 200, body: '{}' }) {
  const http: HttpServer = createServer((req, res) => {
    if (rest.mute) return; // accepts the connection and never answers
    res.writeHead(rest.reads ?? rest.status, { 'Content-Type': 'application/json', 'Retry-After': String(rest.retryAfter ?? 60) });
    res.end(typeof rest.body === 'string' ? rest.body : rest.body(req.url ?? ''));
  });
  const seen: { auth: string | undefined }[] = [];
  const wss = new WebSocketServer({ noServer: true });
  http.on('upgrade', (req, socket, head) => {
    if (rest.mute) return;
    seen.push({ auth: req.headers.authorization });
    if (rest.status !== 200) return socket.end(`HTTP/1.1 ${rest.status} Refused\r\n\r\n`);
    const connection = seen.length;
    wss.handleUpgrade(req, socket, head, (ws) => ws.on('message', (raw) => onSubscribe(ws, JSON.parse(String(raw)) as Subscribe, connection)));
  });
  await new Promise<void>((resolve) => http.listen(0, '127.0.0.1', resolve));
  t.after(() => {
    for (const ws of wss.clients) ws.terminate();
    http.close();
    http.closeAllConnections();
  });
  const client = new EnumClient({ key: 'enum_test', baseUrl: `http://127.0.0.1:${(http.address() as AddressInfo).port}` });
  return { client, seen };
}

const send = (ws: Socket, ...messages: unknown[]) => messages.forEach((m) => ws.send(JSON.stringify(m)));

function until(check: () => boolean): Promise<void> {
  return new Promise((resolve, reject) => {
    const end = Date.now() + 8000;
    const poll = setInterval(() => {
      if (!check() && Date.now() < end) return;
      clearInterval(poll);
      check() ? resolve() : reject(new Error('timed out'));
    }, 5);
  });
}

async function closing(t: TestContext, stream: EventStream) {
  t.after(() => stream.close());
  await stream.connect();
}

test('resumes from the last finished event, across a drop and a restart', async (t) => {
  const asked: (string | null)[] = [];
  const { client, seen } = await api(t, (ws, m, connection) => {
    asked.push(m.after);
    send(ws, { type: 'subscribed', cursor: m.after ?? id(0) });
    if (connection === 1) {
      send(ws, event(1), event(2));
      ws.close(1001);
    } else if (connection === 2) send(ws, event(3));
  });
  const path = join(mkdtempSync(join(tmpdir(), 'enum-')), 'cursor.txt');
  const got: string[] = [];
  const stream = client.stream({ cursor: fileCursor(path) });
  // Slower than the drop: the reconnect must wait for it.
  stream.on('server.map_changed', async (e) => {
    await new Promise((r) => setTimeout(r, 30));
    got.push(e.data.current!);
  });
  await stream.connect();
  await until(() => got.length === 3);
  await stream.close();
  assert.deepEqual(got, ['m1', 'm2', 'm3']);
  assert.equal(readFileSync(path, 'utf8'), id(3));
  assert.equal(seen[0]!.auth, 'Bearer enum_test');

  const again = client.stream({ cursor: fileCursor(path) });
  await closing(t, again);
  assert.deepEqual(asked, [null, id(2), id(3)]);
});

test('a handler that throws is reported and does not stop the next event', async (t) => {
  const { client } = await api(t, (ws) => send(ws, { type: 'subscribed', cursor: id(0) }, event(1), event(2)));
  const errors: unknown[] = [];
  const got: string[] = [];
  const stream = client.stream().on('error', (e) => errors.push(e)).on('event', (e) => {
    if (e.id === id(1)) throw new Error('boom');
    got.push(e.id);
  });
  await closing(t, stream);
  await until(() => got.length === 1);
  assert.equal((errors[0] as Error).message, 'boom');
  assert.equal(stream.cursor, id(2));
});

test('hands over every server when the cursor is too old', async (t) => {
  const { client } = await api(t, (ws) => send(ws, { type: 'resync_required', cursor: id(9) }), { status: 200, body: '{"servers":[{"id":"s"}],"nextCursor":null}' });
  let now: string[] = [];
  const stream = client.stream().on('resync', (servers) => (now = servers.map((s) => s.id)));
  await closing(t, stream);
  await until(() => stream.cursor === id(9));
  assert.deepEqual(now, ['s']);
});

test('notices a connection that died in silence', async (t) => {
  const before = { ...timing };
  Object.assign(timing, { heartbeat: 60, silence: 60 });
  t.after(() => Object.assign(timing, before));
  // The first connection answers once and then never again.
  const { client, seen } = await api(t, (ws, m, connection) => {
    if (connection > 1 || m.after === null && !once) send(ws, { type: 'subscribed', cursor: id(0) });
    once = true;
  });
  let once = false;
  await closing(t, client.stream());
  await until(() => seen.length >= 2);
});

test('a refused key is an error, not an endless retry', async (t) => {
  const { client, seen } = await api(t, () => {}, { status: 401, body: '{"error":"invalid_key","message":"No such key."}' });
  await assert.rejects(client.stream().connect(), (e) => e instanceof EnumError && e.code === 'invalid_key');
  assert.equal(seen.length, 1);
});

test('a revoked key ends the stream with an error', async (t) => {
  const { client, seen } = await api(t, (ws) => {
    send(ws, { type: 'subscribed', cursor: id(0) });
    ws.close(4001);
  });
  const errors: unknown[] = [];
  await client.stream().on('error', (e) => errors.push(e)).connect();
  await until(() => errors.length === 1);
  assert.equal((errors[0] as EnumError).status, 401);
  assert.equal(seen.length, 1);
});

test('options the API refuses fail connect with the reason', async (t) => {
  const { client, seen } = await api(t, (ws) => send(ws, { type: 'error', error: 'unknown_server', message: 'No such server: x' }));
  await assert.rejects(client.stream({ servers: ['x'] }).connect(), (e) => e instanceof EnumError && e.code === 'unknown_server');
  assert.equal(seen.length, 1);
});

test('options refused after a drop are reported and tried again', async (t) => {
  const { client, seen } = await api(t, (ws, _, connection) => {
    if (connection === 2) return send(ws, { type: 'error', error: 'unknown_server', message: 'No such server: x' });
    send(ws, { type: 'subscribed', cursor: id(0) });
    if (connection === 1) ws.close(1001);
  });
  const errors: unknown[] = [];
  await closing(t, client.stream({ servers: ['x'] }).on('error', (e) => errors.push(e)));
  await until(() => seen.length === 3);
  assert.equal((errors[0] as EnumError).code, 'unknown_server');
});

test('says why it cannot connect, and keeps trying', async (t) => {
  const rest = { status: 429, retryAfter: 1, body: '{"error":"rate_limited","message":"This project already has 50 open connections."}' };
  const { client, seen } = await api(t, (ws) => send(ws, { type: 'subscribed', cursor: id(0) }), rest);
  const errors: unknown[] = [];
  const stream = client.stream().on('error', (e) => {
    errors.push(e);
    rest.status = 200;
  });
  await closing(t, stream);
  assert.match((errors[0] as EnumError).message, /50 open connections/);
  assert.equal(seen.length, 2);
});

test('warns about an event name that does not exist', (t) => {
  const warn = t.mock.method(console, 'warn', () => {});
  const stream = new EnumClient({ key: 'k' }).stream();
  stream.on('server.offline', () => {});
  assert.equal(warn.mock.callCount(), 0);
  stream.on('server.ofline' as 'server.offline', () => {});
  assert.match(String(warn.mock.calls[0]!.arguments[0]), /server\.ofline/);
});

test('the key stays out of logs and off plain http', () => {
  const client = new EnumClient({ key: 'enum_secret' });
  assert.ok(!inspect(client, { depth: 9, showHidden: true }).includes('enum_secret'));
  assert.ok(!JSON.stringify(client).includes('enum_secret'));
  assert.throws(() => new EnumClient({ key: 'k', baseUrl: 'http://api.enum.gg' }), /https/);
  assert.throws(() => new EnumClient({ key: '' }), /ENUM_KEY/);
});

test('track keeps the servers up to date from events, reading them once', async (t) => {
  const reads: string[] = [];
  const at = (s: number) => new Date(Date.UTC(2026, 0, 1, 0, 0, s)).toISOString();
  const server = (over = {}) => ({ id: 's', label: null, name: 'S', status: 'online', players: { current: 1, max: 10 }, map: 'now', mode: null, version: '1', lastCheckedAt: at(10), ...over });
  let socket!: Socket;
  const { client } = await api(t, (ws, m) => {
    socket = ws;
    // Older than the read below: it must not put the old map back.
    send(ws, { type: 'subscribed', cursor: m.after ?? id(0) }, change(1, 5, 'server.map_changed', { previous: null, current: 'old' }));
  }, {
    status: 200,
    body: (url) => {
      reads.push(url);
      return url.includes('?') ? JSON.stringify({ servers: [server()], nextCursor: null }) : JSON.stringify(server({ id: url.split('/').at(-1), players: { current: 5, max: 10 }, lastCheckedAt: at(30) }));
    },
  });
  const change = (n: number, s: number, type: string, data: object, on = 's') => ({ type: 'event', event: { ...event(n).event, type, data, recordedAt: at(s), server: { id: on, label: null, name: 'S' } } });
  const stream = client.stream({ track: true });
  let seen = 0;
  stream.on('event', () => void seen++);
  await closing(t, stream);
  assert.equal(stream.servers.get('s')?.map, 'now', 'filled before connect() resolves');
  await until(() => seen === 1);
  assert.equal(stream.servers.get('s')?.map, 'now');

  send(socket, change(2, 11, 'server.players_changed', { previousPlayers: 1, players: 4 }), change(3, 12, 'server.map_changed', { previous: 'now', current: 'next' }));
  await until(() => seen === 3);
  assert.deepEqual(stream.servers.get('s')?.players, { current: 4, max: 10 });
  assert.equal(stream.servers.get('s')?.map, 'next');
  send(socket, change(4, 13, 'server.offline', { reason: 'sleeping' }));
  await until(() => seen === 4);
  assert.equal(stream.servers.get('s')?.status, 'sleeping');
  assert.equal(stream.servers.get('s')?.players, null);
  assert.equal(reads.length, 1, 'no reads for any of that');

  // Back online, and a server added since: the event does not say the rest.
  send(socket, change(5, 20, 'server.online', {}), change(6, 21, 'server.map_changed', { previous: null, current: 'x' }, 'new'));
  await until(() => seen === 6);
  assert.equal(stream.servers.get('s')?.players?.current, 5);
  assert.ok(stream.servers.has('new'));
  assert.deepEqual(reads.slice(1), ['/v1/servers/s', '/v1/servers/new']);
});

test('track fails connect when the key may not read servers', async (t) => {
  const { client } = await api(t, (ws) => send(ws, { type: 'subscribed', cursor: id(0) }, event(1)), {
    status: 200, reads: 403, body: JSON.stringify({ error: 'missing_scope', message: 'This key may not read servers.' }),
  });
  const stream = client.stream({ track: true });
  stream.on('event', () => assert.fail('handled an event without the servers'));
  await assert.rejects(stream.connect(), (err: EnumError) => err.code === 'missing_scope');
  assert.throws(() => client.stream({ track: true, events: ['server.offline'] }), TypeError);
  assert.throws(() => client.stream().servers, /track/);
});

test('track does not keep a state read too soon after coming online', async (t) => {
  const at = (s: number) => new Date(Date.UTC(2026, 0, 1, 0, 0, s)).toISOString();
  let reads = 0;
  const server = (online: boolean) => ({ id: 's', status: online ? 'online' : 'offline', players: online ? { current: 0, max: 10 } : null, lastCheckedAt: at(online ? 20 : 10) });
  const { client } = await api(t, (ws, m) => {
    send(ws, { type: 'subscribed', cursor: m.after ?? id(0) }, { type: 'event', event: { ...event(1).event, type: 'server.online', data: {}, occurredAt: at(20), recordedAt: at(21) } });
  }, {
    status: 200,
    body: (url) => JSON.stringify(url.includes('?') ? { servers: [server(false)], nextCursor: null } : server(++reads > 1)),
  });
  const stream = client.stream({ track: true });
  let seen = false;
  stream.on('server.online', () => void (seen = true));
  await closing(t, stream);
  await until(() => seen);
  assert.equal(stream.servers.get('s')?.status, 'online');
  assert.deepEqual(stream.servers.get('s')?.players, { current: 0, max: 10 });
  assert.equal(reads, 2);
});

test('track notices servers that were added or removed, and survives a failed read', async (t) => {
  const was = { ...timing };
  Object.assign(timing, { heartbeat: 30, readAgain: 50 });
  t.after(() => void Object.assign(timing, was));
  let ids = ['s'];
  let socket!: Socket;
  const { client } = await api(t, (ws, m) => {
    socket = ws;
    send(ws, { type: 'subscribed', cursor: m.after ?? id(0) });
  }, { status: 200, body: (url) => (url.includes('?') ? JSON.stringify({ servers: ids.map((one) => ({ id: one, status: 'offline', players: null, lastCheckedAt: null })), nextCursor: null }) : 'not json') });
  const stream = client.stream({ track: true });
  const sizes: number[] = [];
  const errors: unknown[] = [];
  stream.on('servers', (servers) => void sizes.push(servers.size)).on('error', (err) => void errors.push(err));
  await closing(t, stream);
  await until(() => sizes[0] === 1);
  ids = ['s', 'new'];
  await until(() => sizes.at(-1) === 2);
  timing.readAgain = 60_000;
  send(socket, { type: 'event', event: { ...event(1).event, type: 'server.online', data: {} } });
  await until(() => errors.length > 0);
  assert.equal(stream.servers.get('s')?.status, 'online');
});

const within = (ms: number, what: Promise<unknown>) =>
  Promise.race([what, new Promise((_, reject) => setTimeout(() => reject(new Error(`took over ${ms} ms`)), ms).unref())]);

test('close() works from inside a handler', async (t) => {
  for (const name of ['server.map_changed', 'disconnected', 'error'] as const) {
    const { client } = await api(t, (ws) => {
      send(ws, { type: 'subscribed', cursor: id(0) }, event(1));
      if (name === 'disconnected') ws.close(1001);
    });
    const stream = client.stream();
    if (name === 'error') stream.on('event', () => { throw new Error('boom'); });
    let closed = false;
    stream.on(name, async () => {
      await stream.close();
      closed = true;
    });
    await stream.connect();
    await until(() => closed);
    await within(1000, stream.close());
  }
});

test('close() does not wait for an API that never answers', async (t) => {
  const before = { ...timing };
  timing.connect = 50; // so the check for why it failed is what is waiting
  t.after(() => Object.assign(timing, before));
  const { client } = await api(t, () => {}, { status: 200, body: '', mute: true });
  for (const pause of [10, 150]) {
    const stream = client.stream();
    const connecting = assert.rejects(stream.connect(), /closed before/);
    await new Promise((r) => setTimeout(r, pause));
    await within(1000, stream.close());
    await connecting;
  }
});

test('connect() rejects when it is used twice or after close()', async (t) => {
  const { client } = await api(t, (ws) => send(ws, { type: 'subscribed', cursor: id(0) }));
  const stream = client.stream();
  await closing(t, stream);
  await assert.rejects(stream.connect(), /already started/);
  const closed = client.stream();
  await closed.close();
  await assert.rejects(closed.connect(), /closed before/);
});

test('keeps its place until the servers were read after a gap', async (t) => {
  const rest = { status: 200, reads: 503, retryAfter: 60, body: '{"servers":[{"id":"s"}],"nextCursor":null}' };
  const asked: (string | null)[] = [];
  const { client } = await api(t, (ws, m, connection) => {
    asked.push(m.after);
    if (connection > 1) rest.reads = 200;
    send(ws, { type: 'resync_required', cursor: id(9) });
  }, rest);
  let cursor = id(3);
  const cursors = { load: async () => cursor, save: async (c: string) => void (cursor = c) };
  const errors: unknown[] = [];
  const got: string[] = [];
  const stream = client.stream({ cursor: cursors }).on('error', (e) => errors.push(e)).on('resync', (servers) => {
    assert.equal(cursor, id(3));
    got.push(...servers.map((s) => s.id));
  });
  await closing(t, stream);
  await until(() => got.length === 1);
  assert.deepEqual(asked, [id(3), id(3)]);
  assert.equal((errors[0] as EnumError).status, 503);
  await until(() => cursor === id(9));
});

test('a key that may not read servers does not reconnect for ever after a gap', async (t) => {
  const { client, seen } = await api(t, (ws) => send(ws, { type: 'resync_required', cursor: id(9) }), {
    status: 200, reads: 403, body: '{"error":"missing_scope","message":"no"}',
  });
  const errors: unknown[] = [];
  const stream = client.stream().on('error', (e) => errors.push(e));
  await closing(t, stream);
  await until(() => stream.cursor === id(9));
  assert.equal((errors[0] as EnumError).code, 'missing_scope');
  assert.equal(seen.length, 1);
});

test('waits longer when the API says it is busy', async (t) => {
  const before = { ...timing };
  timing.tryLater = 2_500;
  t.after(() => Object.assign(timing, before));
  const at: number[] = [];
  const { client } = await api(t, (ws) => {
    at.push(Date.now());
    send(ws, { type: 'subscribed', cursor: id(0) });
    if (at.length === 1) ws.close(1013);
  });
  await closing(t, client.stream());
  await until(() => at.length === 2);
  assert.ok(at[1]! - at[0]! >= 2_500, `came back after ${at[1]! - at[0]!} ms`);
  assert.equal(before.tryLater, 10_000, 'the contract says at least 10 seconds');
});

test('a slow handler is reported once and bounds what waits, and nothing is lost', async (t) => {
  const before = { ...timing };
  Object.assign(timing, { slowHandler: 30, maxWaiting: 5 });
  t.after(() => Object.assign(timing, before));
  const { client, seen } = await api(t, (ws, m) => {
    const after = m.after ? parseInt(m.after.slice(4), 36) : 0;
    send(ws, { type: 'subscribed', cursor: m.after ?? id(0) });
    for (let n = after + 1; n <= 12; n++) send(ws, event(n));
  });
  const got: string[] = [];
  const errors: string[] = [];
  const stream = client.stream().on('error', (e) => errors.push((e as Error).message)).on('event', async (e) => {
    if (got.length < 2) await new Promise((r) => setTimeout(r, 80));
    got.push(e.id);
  });
  await closing(t, stream);
  await until(() => got.length === 12);
  assert.deepEqual(got, Array.from({ length: 12 }, (_, i) => id(i + 1)));
  assert.ok(seen.length > 1);
  assert.equal(errors.filter((m) => /has been running/.test(m)).length, 1);
  assert.equal(errors.filter((m) => /slower than/.test(m)).length, 1);
});

test('an answer that is not JSON is an EnumError', async (t) => {
  const { client } = await api(t, () => {}, { status: 200, body: '<html>' });
  await assert.rejects(client.servers.get('s'), (e) => e instanceof EnumError && e.code === 'internal' && e.status === 200);
});

test('a write is tried again only when it was refused for being too soon', async (t) => {
  const rest = { status: 200, reads: 429, retryAfter: 1, body: () => { calls++; if (calls === 2) rest.reads = 201; return calls > 2 ? '{"id":"s"}' : '{"error":"rate_limited","message":"slow"}'; } };
  let calls = 0;
  const { client } = await api(t, () => {}, rest);
  assert.equal((await client.servers.add('a:1')).id, 's');
  assert.equal(calls, 3);
  rest.reads = 503;
  await assert.rejects(client.servers.add('a:1'), (e) => (e as EnumError).status === 503);
  assert.equal(calls, 4);
});

test('says which Node.js it needs', async (t) => {
  const { WebSocket } = globalThis;
  t.after(() => void (globalThis.WebSocket = WebSocket));
  delete (globalThis as { WebSocket?: unknown }).WebSocket;
  await assert.rejects(new EnumClient({ key: 'k' }).stream().connect(), /Node\.js 22\.4/);
});
