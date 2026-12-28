import assert from 'node:assert/strict';
import test, { type TestContext } from 'node:test';
import { chartUrl, EnumClient, type Player, type PlayerList, type Server, type StreamOptions } from '../src/index.ts';
import { pace } from '../src/rosters.ts';
import { api, closing, id, send, until } from './fake.ts';

const at = (s: number) => new Date(Date.UTC(2026, 0, 1, 0, 0, s)).toISOString();
const server = (over: object = {}) => ({ id: 's', status: 'online', players: { current: 2, max: 10 }, lastCheckedAt: at(10), ...over });
const row = (name: string, over: Partial<Player> = {}): Player => ({ name, joinedAt: null, score: null, pingMs: null, team: null, bot: null, ...over });
const list = (names: string[], s: number, over: Partial<PlayerList> = {}): PlayerList =>
  ({ state: 'known', count: names.length, max: 10, players: names.map((name) => row(name)), asOf: at(s), ...over });

/** An API with one server, whose events you send. */
async function world(t: TestContext, servers: object[], lists: Record<string, PlayerList>, options: StreamOptions = {}) {
  const w = {
    lists, servers, reads: [] as string[], asked: [] as unknown[], n: 0, seen: 0,
    event: (_s: number, _type: string, _data: object) => {},
    names: (on = 's') => w.stream.players.get(on)?.players.map((p) => p.name),
    stream: undefined as unknown as ReturnType<EnumClient['stream']>,
  };
  const { client } = await api(t, (ws, m) => {
    w.asked.push((m as unknown as { events: unknown }).events);
    send(ws, { type: 'subscribed', cursor: m.after ?? id(0) });
    w.event = (s, type, data) => send(ws, { type: 'event', event: { id: id(++w.n), type, occurredAt: at(s), recordedAt: at(s), projectId: 'p', server: { id: 's', label: null, name: 'S' }, data } });
  }, {
    status: 200,
    body: (url) => {
      const [, , , one, what] = url.split('?')[0]!.split('/');
      if (what === 'players') w.reads.push(one!);
      if (what === 'players') return JSON.stringify(w.lists[one!]);
      return JSON.stringify(one ? w.servers[0] : { servers: w.servers, nextCursor: null });
    },
  });
  w.stream = client.stream({ track: true, players: true, ...options }).on('event', () => void w.seen++);
  await closing(t, w.stream);
  return w;
}

test('players are read once and then changed by events', async (t) => {
  const w = await world(t, [server(), server({ id: 'empty', players: { current: 0, max: 10 } }), server({ id: 'off', status: 'offline', players: null })], { s: list(['ann', 'bob'], 10) });
  assert.deepEqual(w.names(), ['ann', 'bob'], 'filled before connect() resolves');
  assert.equal(w.stream.players.get('empty')?.state, 'empty');
  assert.equal(w.stream.players.get('off')?.state, 'offline');
  assert.deepEqual(w.reads, ['s'], 'nothing to ask about the others');
  assert.ok((w.asked[0] as string[]).includes('server.players_joined') && (w.asked[0] as string[]).includes('server.offline'));

  w.event(10, 'server.players_joined', { names: ['bob'], count: 1, players: 2 }); // in the list already
  // One check, two events. asOf has no fractions, so ann, who is in the list, can come again.
  w.event(20, 'server.players_joined', { names: ['ann', 'cid'], count: 2, players: 3 });
  w.event(30, 'server.players_left', { names: ['ann'], count: 1, players: 3 });
  w.event(30, 'server.players_joined', { names: ['dan'], count: 1, players: 3 });
  await until(() => w.seen === 4);
  assert.deepEqual(w.names(), ['bob', 'cid', 'dan'], 'one row for a name');
  assert.equal(w.stream.players.get('s')?.players.at(-1)?.joinedAt, at(30));
  assert.equal(w.stream.players.get('s')?.count, 3);
  w.event(40, 'server.players_left', { names: ['bob', 'cid', 'dan'], count: 3, players: 0 });
  await until(() => w.seen === 5);
  assert.equal(w.stream.players.get('s')?.state, 'empty');
  assert.deepEqual(w.reads, ['s'], 'no reads for any of that');
});

test('an event without names makes it read the list again', async (t) => {
  const w = await world(t, [server()], { s: list(['ann'], 10) });
  w.lists.s = list(Array.from({ length: 30 }, (_, i) => `p${i}`), 20);
  w.event(20, 'server.players_left', { names: null, count: 25, players: 30 });
  w.event(20, 'server.players_joined', { names: null, count: 30, players: 30 });
  await until(() => w.seen === 2);
  assert.equal(w.names()?.length, 30);
  assert.equal(w.reads.length, 2, 'once for both');

  w.lists.s = list([], 30, { state: 'hidden', count: 31 });
  w.event(30, 'server.players_joined', { names: null, count: 1, players: 31 });
  w.event(40, 'server.players_joined', { names: null, count: 1, players: 32 });
  await until(() => w.seen === 4);
  assert.deepEqual([w.stream.players.get('s')?.state, w.stream.players.get('s')?.count, w.names()], ['hidden', 32, []]);
  assert.equal(w.reads.length, 3, 'hidden names are not asked for with every event');
});

test('a server that comes back has its new list, not the old one', async (t) => {
  const was = pace.early;
  pace.early = 5;
  t.after(() => void (pace.early = was));
  const w = await world(t, [server()], { s: list(['ann'], 10) });
  w.event(20, 'server.offline', { reason: 'unreachable' });
  await until(() => w.seen === 1);
  assert.deepEqual([w.stream.players.get('s')?.state, w.names()], ['offline', []]);

  w.servers[0] = server({ lastCheckedAt: at(60) });
  setTimeout(() => (w.lists.s = list(['bob'], 60)), 8); // a moment after the event
  w.event(60, 'server.online', {});
  await until(() => w.seen === 2);
  assert.deepEqual(w.names(), ['bob']);

  // It never comes: unknown, not whoever was on before.
  w.event(70, 'server.offline', { reason: 'unreachable' });
  w.servers[0] = server({ lastCheckedAt: at(80) });
  w.event(80, 'server.online', {});
  await until(() => w.seen === 4);
  assert.deepEqual([w.stream.players.get('s')?.state, w.names()], ['unknown', []]);
});

test('catching up does not undo what was read', async (t) => {
  const w = await world(t, [server({ lastCheckedAt: at(50) })], { s: list(['ann'], 50) });
  w.event(20, 'server.offline', { reason: 'unreachable' }); // from before the read
  await until(() => w.seen === 1);
  assert.equal(w.stream.servers.get('s')?.status, 'online');
  assert.deepEqual(w.names(), ['ann']);

  w.event(60, 'server.offline', { reason: 'unreachable' });
  w.event(30, 'server.online', {});
  await until(() => w.seen === 3);
  assert.equal(w.stream.servers.get('s')?.status, 'offline');
  assert.equal(w.stream.players.get('s')?.state, 'offline', 'not unknown, and not read');
  assert.deepEqual(w.reads, ['s']);
});

test('scores are kept when you ask for them', async (t) => {
  const w = await world(t, [server()], { s: list(['ann'], 10, { players: [row('ann', { score: 3 }), row('Sarge', { bot: true })], count: 1 }) }, { scores: true });
  const scores = () => w.stream.players.get('s')?.players.map((p) => [p.name, p.score]);
  assert.ok((w.asked[0] as string[]).includes('server.scoreboard_changed'));
  assert.deepEqual(scores(), [['ann', 3], ['Sarge', null]]);

  // Everything of one check, in the order it is sent.
  w.event(20, 'server.players_joined', { names: ['bob'], count: 1, players: 2 });
  w.event(20, 'server.scoreboard_changed', { rows: [row('bob', { score: 0 }), row('ann', { score: 9 })], players: 2 });
  w.event(15, 'server.scoreboard_changed', { rows: [row('ann', { score: 4 })], players: 1 }); // older than what we hold
  await until(() => w.seen === 3);
  assert.deepEqual(scores(), [['bob', 0], ['ann', 9]]);
  assert.equal(w.stream.players.get('s')?.count, 2);
  assert.deepEqual(w.reads, ['s'], 'no reads for any of that');

  // Too long to send: read, but not with every check.
  w.lists.s = list(Array.from({ length: 120 }, (_, i) => `p${i}`), 30);
  w.event(30, 'server.scoreboard_changed', { rows: null, players: 120 });
  w.event(40, 'server.scoreboard_changed', { rows: null, players: 120 });
  await until(() => w.seen === 5);
  assert.equal(w.names()?.length, 120);
  assert.equal(w.reads.length, 2);

  w.event(50, 'server.scoreboard_changed', { rows: [], players: 0 });
  await until(() => w.seen === 6);
  assert.deepEqual([w.stream.players.get('s')?.state, w.names()], ['empty', []]);
});

test('without scores a list has names only, never old scores', async (t) => {
  const w = await world(t, [server()], { s: list([], 10, { players: [row('ann', { score: 3, pingMs: 20 }), row('Sarge', { bot: true })], count: 1 }) });
  assert.ok(!(w.asked[0] as string[]).includes('server.scoreboard_changed'));
  assert.deepEqual(w.stream.players.get('s')?.players, [row('ann')]);
});

test('names are asked for only when somebody wants them', async (t) => {
  const asked: (string[] | null)[] = [];
  const { client } = await api(t, (ws, m) => {
    asked.push((m as unknown as { events: string[] | null }).events);
    send(ws, { type: 'subscribed', cursor: id(0) });
  });
  await closing(t, client.stream());
  await closing(t, client.stream().on('server.players_left', () => {}));
  await closing(t, client.stream({ events: ['server.offline'] }));
  assert.equal(asked[0], null);
  assert.ok(asked[1]!.includes('server.players_left') && asked[1]!.includes('server.map_changed'), 'and the rest still come');
  assert.deepEqual(asked[2], ['server.offline']);
  await closing(t, client.stream().on('server.scoreboard_changed', () => {}));
  assert.ok(asked[3]!.includes('server.scoreboard_changed') && !asked[3]!.includes('server.players_left'), 'only what has a handler');
  assert.throws(() => client.stream({ players: true }), /track/);
  assert.throws(() => client.stream({ track: true, scores: true }), /players: true/);
  assert.throws(() => client.stream({ track: true }).players, /players: true/);
});

test('chartUrl', () => {
  const s = { chartUrl: 'https://api.enum.gg/v1/charts/abc.png' } as Server;
  assert.equal(chartUrl(s, { size: 'large', background: '#1a2b3c', color: 'ff0000', hours: 12, title: false, version: 'evt_1' }),
    'https://api.enum.gg/v1/charts/abc.png?size=large&background=1a2b3c&color=ff0000&hours=12&title=off&v=evt_1');
  assert.match(chartUrl(s), /^https:\/\/api\.enum\.gg\/v1\/charts\/abc\.png\?v=[0-9a-z]+$/);
});
