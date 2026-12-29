import { AsyncLocalStorage } from 'node:async_hooks';
import { sleep } from './sleep.ts';
import type { CursorStore } from './cursor.ts';
import { EnumError } from './error.ts';
import { Rosters } from './rosters.ts';
import type { EventType, PlayerList, Server, ServerEvent, StreamMessage } from './types.ts';

export interface StreamOptions {
  /** Server ids. Leave out for every server in the project, including ones added later. */
  servers?: string[] | undefined;
  /**
   * Leave out for every kind of event. Player names come only if you add a
   * handler for `server.players_joined`, `server.players_left` or
   * `server.scoreboard_changed`, or name them here.
   */
  events?: EventType[] | undefined;
  /** Where to remember the last finished event, for example `fileCursor('cursor.txt')`. */
  cursor?: CursorStore | undefined;
  /**
   * Keep `stream.servers` up to date, so your bot can always show the current
   * state without asking for it. The servers are read when it connects and then
   * changed by events. The key must be allowed to read servers.
   */
  track?: boolean | undefined;
  /**
   * With `track`, also keep `stream.players`: who is on each server. The lists
   * are read when it connects and then changed by events.
   */
  players?: boolean | undefined;
  /**
   * With `players`, also keep each player's score, ping, team and whether it is
   * a bot, as far as the game says. Without it those are null. It is a message
   * per server per check, so leave it out if you only show names.
   */
  scores?: boolean | undefined;
}

type EventHandlers = { [T in EventType]: (event: Extract<ServerEvent, { type: T }>) => unknown };

export interface StreamHandlers extends EventHandlers {
  /** Every event, whatever its type. */
  event: (event: ServerEvent) => unknown;
  /** Connected, or connected again. Missed events follow. */
  connected: () => unknown;
  /**
   * `stream.servers` was read again: on connecting, and every 10 minutes to
   * notice servers you added or removed. Needs `track: true`.
   */
  servers: (servers: ReadonlyMap<string, Server>) => unknown;
  /** The connection dropped. It comes back on its own. */
  disconnected: () => unknown;
  /**
   * Your bot was away longer than the 7 days of events we keep. Here is every
   * server as it is now, so you can correct what you show.
   */
  resync: (servers: Server[]) => unknown;
  /** A handler threw or is too slow, or a connection failed and is being tried again. Printed if you do not handle it. */
  error: (error: unknown) => unknown;
}

interface Transport {
  open(): WebSocket;
  /** Fails with the reason when the key is refused. A WebSocket hides it. */
  check(signal: AbortSignal): Promise<unknown>;
  servers(signal: AbortSignal): Promise<Server[]>;
  server(id: string, signal: AbortSignal): Promise<Server>;
  players(id: string, signal: AbortSignal): Promise<PlayerList>;
}

const KEY_REVOKED = 4001;
const TRY_LATER = 1013;
/** Sent only to a stream that names them. */
const BY_NAME: EventType[] = ['server.players_joined', 'server.players_left', 'server.scoreboard_changed'];
/** They change nothing we hold: the new count comes with server.players_changed. */
const NO_CHANGE: EventType[] = ['server.first_player', ...BY_NAME];
const EVENTS: EventType[] = [
  'server.online', 'server.offline', 'server.map_changed', 'server.mode_changed', 'server.version_changed', 'server.renamed',
  'server.first_player', 'server.players_changed', ...BY_NAME,
];
const NAMES = new Set<string>(['event', 'connected', 'servers', 'disconnected', 'resync', 'error', ...EVENTS]);
const FIRST_WAIT_MS = 1_000;
const MAX_WAIT_MS = 30_000;
/**
 * @internal Changed in tests. readAgain: no event says that a server was added
 * or removed. tryLater: the least to wait when the API says it is busy.
 * maxWaiting: messages that may wait for your handlers.
 */
export const timing = {
  heartbeat: 60_000, silence: 20_000, connect: 20_000, readAgain: 10 * 60_000, tryLater: 10_000, slowHandler: 60_000, maxWaiting: 10_000,
};

/**
 * @internal How long to wait before connecting again. Spread out, so a restart
 * on our side does not bring everybody back at once.
 */
export function pause(least: number, wait: number, random = Math.random()): number {
  return Math.max(least, wait / 2) + random * Math.min(Math.max(least, wait) / 2, MAX_WAIT_MS / 2);
}

/** The stream whose handler is running, so that close() inside one does not wait for itself. */
const inside = new AsyncLocalStorage<EventStream>();

/**
 * One live connection that looks after itself. Handlers run one at a time and in
 * order, and the cursor moves only when they have finished: a crash repeats the
 * last event rather than losing it.
 */
export class EventStream {
  readonly #options: StreamOptions;
  readonly #transport: Transport;
  readonly #handlers = new Map<string, Array<(arg: never) => unknown>>();
  readonly #servers = new Map<string, Server>();
  readonly #rosters: Rosters | null;
  #readAt = 0;
  #cursor: string | null = null;
  #stopped: Promise<void> | null = null;
  #socket: WebSocket | null = null;
  #closing = new AbortController();
  readonly #warned = new Set<string>();

  /** @internal Use `client.stream()`. */
  constructor(options: StreamOptions, transport: Transport) {
    if (options.track && options.events) throw new TypeError('track needs every kind of event, so leave out events.');
    if (options.players && !options.track) throw new TypeError('players needs track: true.');
    if (options.scores && !options.players) throw new TypeError('scores needs players: true.');
    this.#options = options;
    this.#transport = transport;
    this.#rosters = options.players ? new Rosters((id) => transport.players(id, this.#closing.signal), (err) => this.#failed(err), this.#closing.signal, options.scores) : null;
  }

  /**
   * Your servers as they are now, by id. Needs `track: true`. It is filled
   * before `connect()` resolves, and changed before your handlers run.
   */
  get servers(): ReadonlyMap<string, Server> {
    if (!this.#options.track) throw new Error('Pass track: true to stream() to use stream.servers.');
    return this.#servers;
  }

  /**
   * Who is on each server now, by server id. Needs `track: true` and
   * `players: true`. Like `servers`, it is changed before your handlers run.
   */
  get players(): ReadonlyMap<string, PlayerList> {
    if (!this.#rosters) throw new Error('Pass track: true and players: true to stream() to use stream.players.');
    return this.#rosters.lists;
  }

  /** The last event this stream finished. */
  get cursor(): string | null {
    return this.#cursor;
  }

  on<K extends keyof StreamHandlers>(name: K, handler: StreamHandlers[K]): this {
    // Not an error: a newer API can send types this version has not heard of.
    if (!NAMES.has(name)) console.warn(`[enum] There is no event called "${name}" in this version of the SDK. Check the spelling.`);
    const list = this.#handlers.get(name) ?? [];
    list.push(handler as (arg: never) => unknown);
    this.#handlers.set(name, list);
    return this;
  }

  /**
   * Resolves once events are flowing. Rejects if the key or the options are
   * refused, or if you close it first. A connection that fails is reported to `error` and tried again,
   * until `close()`.
   */
  connect(): Promise<void> {
    if (this.#stopped) return Promise.reject(new Error('This stream was already started.'));
    return new Promise((resolve, reject) => {
      let connected = false;
      const started = () => {
        connected = true;
        resolve();
      };
      this.#stopped = this.#run(started).then(() => reject(new Error('The stream was closed before it connected.')), async (err) => {
        if (connected) await this.#emit('error', err);
        else reject(err);
      });
    });
  }

  /**
   * Stops, after the event being handled is finished. Called from a handler, it
   * returns at once: that handler is what it would wait for.
   */
  async close(): Promise<void> {
    this.#closing.abort();
    this.#socket?.close(1000);
    if (inside.getStore() !== this) await this.#stopped;
  }

  async #run(started: () => void): Promise<void> {
    this.#cursor = (await this.#options.cursor?.load()) ?? null;
    let wait = FIRST_WAIT_MS;
    let everLive = false;
    while (!this.#closing.signal.aborted) {
      let live = false;
      const { code, refused } = await this.#session(() => {
        live = everLive = true;
        started();
      });
      if (this.#closing.signal.aborted) return;
      let least = code === TRY_LATER ? timing.tryLater : 0;
      if (code === KEY_REVOKED) throw new EnumError(401, 'invalid_key', 'The Enum API key was revoked or has expired.');
      if (live) {
        if (code !== TRY_LATER && !refused) wait = FIRST_WAIT_MS;
        await this.#emit('disconnected');
      } else {
        const err = refused ?? (await this.#problem());
        if (this.#closing.signal.aborted) return;
        const { status } = err;
        least = Math.max(least, (err.retryAfter ?? 0) * 1000);
        if (status === 401 || status === 403 || (status === 400 && refused && !everLive)) throw err;
        await this.#emit('error', err);
      }
      await sleep(pause(least, wait), this.#closing.signal);
      wait = Math.min(wait * 2, MAX_WAIT_MS);
    }
  }

  /** Why a connection did not open. A WebSocket does not say. */
  async #problem(): Promise<EnumError> {
    try {
      await this.#transport.check(this.#closing.signal);
    } catch (err) {
      if (err instanceof EnumError) return err;
    }
    return new EnumError(0, 'unreachable', 'Could not open the event stream. Trying again.');
  }

  /** One connection, from open to closed. `refused` is why it was of no use: we were not subscribed, or could not read the servers. */
  async #session(onLive: () => void): Promise<{ code: number; refused?: EnumError }> {
    const socket = this.#transport.open();
    this.#socket = socket;
    let queue = Promise.resolve();
    let subscribed = false;
    let refused: EnumError | undefined;
    let waiting = 0;
    let full = false;
    let quiet: ReturnType<typeof setTimeout>;
    // A connection can die without either side being told. Subscribing again
    // changes nothing and is always answered, so silence means it is gone.
    const listen = (ms: number) => {
      clearTimeout(quiet);
      quiet = setTimeout(() => closed(0), ms);
    };
    const heartbeat = setInterval(() => {
      this.#subscribe(socket, null);
      listen(timing.silence);
    }, timing.heartbeat);

    let closed!: (code: number) => void;
    const done = new Promise<number>((resolve) => {
      closed = resolve;
    });
    const giveUp = (err: EnumError) => {
      refused = err;
      closed(0);
    };
    const onClosing = () => closed(0);
    this.#closing.signal.addEventListener('abort', onClosing);
    listen(timing.connect);
    socket.addEventListener('open', () => this.#subscribe(socket, this.#cursor));
    socket.addEventListener('close', (e) => closed(e.code));
    socket.addEventListener('error', () => closed(0));
    socket.addEventListener('message', (e) => {
      if (subscribed) clearTimeout(quiet);
      if (full) return;
      const message = JSON.parse(String(e.data)) as StreamMessage;
      if (message.type === 'error' && !subscribed) return giveUp(new EnumError(400, message.error, message.message));
      if (!subscribed) {
        subscribed = true;
        clearTimeout(quiet);
        queue = queue.then(async () => {
          try {
            if (this.#options.track) await this.#read();
          } catch (err) {
            return giveUp(asEnumError(err));
          }
          onLive();
          if (this.#options.track) await this.#emit('servers', this.#servers);
          await this.#emit('connected');
        });
      }
      waiting++;
      queue = queue.then(async () => {
        // After a failed read nothing counts as handled, so it all comes again.
        if (!refused) await this.#handle(message, giveUp);
        waiting--;
      });
      if (waiting <= timing.maxWaiting) return;
      // Finish what waits here, then connect again for the rest.
      full = true;
      closed(0);
      this.#warnOnce('full', 'Your handlers are slower than the events. Reconnecting after the ones that wait. Changes in players sent meanwhile are lost.');
    });
    try {
      return { code: await done, refused };
    } finally {
      clearTimeout(quiet!);
      clearInterval(heartbeat);
      this.#closing.signal.removeEventListener('abort', onClosing);
      socket.close();
      await queue; // the next connection resumes from what this one finished
    }
  }

  #subscribe(socket: WebSocket, after: string | null): void {
    if (socket.readyState !== WebSocket.OPEN) return;
    socket.send(JSON.stringify({ type: 'subscribe', servers: this.#options.servers ?? null, events: this.#wanted(), after }));
  }

  /** Null is every kind but the ones that must be named, so to get one of those we name the rest too. */
  #wanted(): EventType[] | null {
    if (this.#options.events) return this.#options.events;
    const keeps = (type: EventType) => (type === 'server.scoreboard_changed' ? this.#options.scores : this.#rosters);
    const named = BY_NAME.filter((type) => keeps(type) || this.#handlers.has(type));
    return named.length ? EVENTS.filter((type) => !BY_NAME.includes(type) || named.includes(type)) : null;
  }

  async #handle(message: StreamMessage, giveUp: (err: EnumError) => void): Promise<void> {
    if (this.#closing.signal.aborted) return;
    switch (message.type) {
      case 'subscribed':
        if (this.#options.track && Date.now() - this.#readAt > timing.readAgain) {
          await this.#read().then(() => this.#emit('servers', this.#servers), (err) => this.#failed(err));
        }
        return this.#finished(message.cursor);
      case 'event':
        if (this.#options.track) await this.#apply(message.event);
        if (this.#closing.signal.aborted) return;
        await this.#emit(message.event.type, message.event);
        await this.#emit('event', message.event);
        return this.#finished(message.event.id);
      case 'resync_required':
        try {
          await this.#emit('resync', await this.#transport.servers(this.#closing.signal));
        } catch (err) {
          await this.#failed(err);
          // Moving on would leave the gap for good, so ask again. A key that may
          // not read servers never can.
          if (!(err instanceof EnumError && err.status === 403)) return giveUp(asEnumError(err));
        }
        return this.#finished(message.cursor);
      case 'error':
        return this.#emit('error', new EnumError(400, message.error, message.message));
    }
  }

  async #read(): Promise<void> {
    const only = this.#options.servers;
    const servers = await this.#transport.servers(this.#closing.signal);
    this.#readAt = Date.now();
    const held = new Map(this.#servers);
    this.#servers.clear();
    for (const server of servers) if (!only || only.includes(server.id)) this.#servers.set(server.id, newest(server, held.get(server.id)));
    await this.#rosters?.read(this.#servers.values());
  }

  /** Changes what we hold the way an event says. */
  async #apply(event: ServerEvent): Promise<void> {
    await this.#applyToServer(event);
    await this.#rosters?.apply(event, this.#servers.get(event.server.id));
  }

  async #applyToServer(event: ServerEvent): Promise<void> {
    const { id } = event.server;
    const server = this.#servers.get(id);
    if (server && NO_CHANGE.includes(event.type)) return;
    // Caught up on after a read that already had something newer.
    if (server?.lastCheckedAt && Date.parse(event.recordedAt) < Date.parse(server.lastCheckedAt)) return;
    const change = (now: Partial<Server>) => void this.#servers.set(id, { ...server!, ...now, lastCheckedAt: event.recordedAt });
    if (server) {
      switch (event.type) {
        case 'server.offline':
          return change({ status: event.data.reason === 'sleeping' ? 'sleeping' : 'offline', players: null, lastOnlineAt: event.occurredAt });
        case 'server.map_changed':
          return change({ map: event.data.current });
        case 'server.mode_changed':
          return change({ mode: event.data.current });
        case 'server.version_changed':
          return change({ version: event.data.current });
        case 'server.renamed':
          return change({ name: event.data.current });
        case 'server.players_changed':
          if (server.players) return change({ players: { ...server.players, current: event.data.players } });
      }
    }
    // Back online, or new to us: the event does not say the rest.
    try {
      this.#servers.set(id, await this.#readAfter(event));
    } catch (err) {
      if (err instanceof EnumError && err.status === 404) return void this.#servers.delete(id);
      if (server && event.type === 'server.online') change({ status: 'online' });
      await this.#failed(err);
    }
  }

  /**
   * The server of an event, no older than the event. An event is sent a moment
   * before the state it describes is saved, so the first read can be too early.
   */
  async #readAfter(event: ServerEvent): Promise<Server> {
    for (let wait = 250; ; wait *= 2) {
      const server = await this.#transport.server(event.server.id, this.#closing.signal);
      const early = server.lastCheckedAt !== null && Date.parse(server.lastCheckedAt) < Date.parse(event.occurredAt);
      if (!early) return server;
      if (wait > 1_000 || this.#closing.signal.aborted) return event.type === 'server.online' ? { ...server, status: 'online' } : server;
      await sleep(wait, this.#closing.signal);
    }
  }

  async #finished(cursor: string): Promise<void> {
    if (cursor === this.#cursor) return;
    this.#cursor = cursor;
    try {
      await this.#options.cursor?.save(cursor);
    } catch (err) {
      await this.#emit('error', err);
    }
  }

  async #emit(name: string, arg?: unknown): Promise<void> {
    const handlers = this.#handlers.get(name) ?? [];
    if (name === 'error' && !handlers.length) console.error('[enum]', arg);
    for (const handler of handlers) {
      const slow = setTimeout(
        () => this.#warnOnce('slow', `A handler for "${name}" has been running for ${timing.slowHandler / 1000} seconds. Later events wait for it.`), timing.slowHandler);
      try {
        await inside.run(this, () => handler(arg as never));
      } catch (err) {
        // One bad event must not stop the ones after it.
        if (name === 'error') console.error('[enum]', err);
        else await this.#emit('error', err);
      } finally {
        clearTimeout(slow);
      }
    }
  }

  /** A read that failed because we are closing is nobody's problem. */
  async #failed(err: unknown): Promise<void> {
    if (!this.#closing.signal.aborted) await this.#emit('error', err);
  }

  #warnOnce(what: string, message: string): void {
    if (this.#warned.has(what)) return;
    this.#warned.add(what);
    void this.#emit('error', new Error(message));
  }
}

/** A server we read, with what events said since. They come a moment before the state is saved. */
function newest(read: Server, held: Server | undefined): Server {
  if (!held?.lastCheckedAt || !read.lastCheckedAt || Date.parse(read.lastCheckedAt) >= Date.parse(held.lastCheckedAt)) return read;
  const { status, players, map, mode, version, name, lastCheckedAt } = held;
  return { ...read, status, players, map, mode, version, name, lastCheckedAt };
}

function asEnumError(err: unknown): EnumError {
  return err instanceof EnumError ? err : new EnumError(0, 'unreachable', 'Could not read the servers.', { cause: err });
}
