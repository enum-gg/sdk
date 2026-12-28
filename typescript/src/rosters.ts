import type { Player, PlayerList, Server, ServerEvent } from './types.ts';
import { sleep } from './sleep.ts';

/** How many lists are read at once after connecting. */
const TOGETHER = 5;

/** @internal Changed in tests: the first wait before reading a list again that was from before the server came back. */
export const pace = { early: 250 };

/** The least time between two reads of a list that is too long to be sent. */
const LONG_LIST_MS = 60_000;

const NOT_SAID = { score: null, pingMs: null, team: null, bot: null };

const UNKNOWN: PlayerList = { state: 'unknown', count: null, max: null, players: [], asOf: null };

/**
 * Who is on each server: read once, then changed by events. An event that has
 * no names (more than 20 moved at once, or they were hidden) is the one time a
 * list is read again.
 */
export class Rosters {
  readonly lists = new Map<string, PlayerList>();
  /** When each list we read was from. An event from before that is in it already. */
  readonly #readFrom = new Map<string, number>();
  readonly #fetch: (id: string) => Promise<PlayerList>;
  readonly #failed: (err: unknown) => Promise<void>;
  readonly #closing: AbortSignal;
  readonly #scores: boolean;
  /** When a list that is too long to be sent was last read. */
  readonly #longReadAt = new Map<string, number>();

  constructor(fetch: (id: string) => Promise<PlayerList>, failed: (err: unknown) => Promise<void>, closing: AbortSignal, scores = false) {
    this.#fetch = fetch;
    this.#failed = failed;
    this.#closing = closing;
    this.#scores = scores;
  }

  /** Every list, for the servers there are now. Only a server with somebody on it is asked about. */
  async read(servers: Iterable<Server>): Promise<void> {
    const gone = new Set(this.lists.keys());
    const ask: string[] = [];
    for (const server of servers) {
      gone.delete(server.id);
      if (server.status !== 'online') this.#take(server.id, blank(server.status === 'unknown' ? 'unknown' : 'offline', server));
      else if (server.players?.current === 0) this.#take(server.id, blank('empty', server));
      else ask.push(server.id);
    }
    for (const id of gone) this.#forget(id);
    while (ask.length) await Promise.all(ask.splice(0, TOGETHER).map((id) => this.#read(id)));
  }

  async apply(event: ServerEvent, server: Server | undefined): Promise<void> {
    const { id } = event.server;
    if (!server) return this.#forget(id); // no longer in the project
    // The server has this event already, unless it is from before it was read.
    if (event.type === 'server.offline') return server.status === 'online' ? undefined : void this.lists.set(id, blank('offline', server));
    if (event.type === 'server.online') return server.status === 'online' ? this.#readAfter(id, event.occurredAt) : undefined;
    const list = this.lists.get(id);
    if (!list) return this.#read(id);
    if (event.type === 'server.players_changed') {
      if (list.state === 'count_only') this.lists.set(id, { ...list, count: event.data.players });
      return;
    }
    if (event.type === 'server.scoreboard_changed') return this.#scored(id, list, event.occurredAt, event.data);
    if (event.type !== 'server.players_joined' && event.type !== 'server.players_left') return;
    if (Date.parse(event.occurredAt) <= (this.#readFrom.get(id) ?? 0)) return;
    const { names, players: count } = event.data;
    const nameless = list.state === 'count_only' || list.state === 'hidden';
    if (!names && nameless) return void this.lists.set(id, { ...list, count, asOf: event.occurredAt });
    if (!names || (list.state !== 'known' && list.state !== 'empty')) return this.#read(id);
    const players = [...list.players];
    for (const name of names) {
      const at = players.findIndex((p) => p.name === name);
      if (event.type === 'server.players_left') {
        if (at >= 0) players.splice(at, 1);
      } else if (at < 0) players.push({ name, joinedAt: event.occurredAt, ...NOT_SAID });
    }
    this.lists.set(id, { ...list, state: count ? 'known' : 'empty', count, players: count ? players : [], asOf: event.occurredAt });
  }

  /** A scoreboard is the whole list. Without rows it was too long to send. */
  async #scored(id: string, list: PlayerList, at: string, { rows, players: count }: { rows: Player[] | null; players: number }): Promise<void> {
    const from = Date.parse(at);
    if (!this.#scores || from <= (this.#readFrom.get(id) ?? 0)) return;
    if (rows) {
      this.#readFrom.set(id, from);
      return void this.lists.set(id, { ...list, state: count ? 'known' : 'empty', count, players: count ? rows : [], asOf: at });
    }
    if (Date.now() - (this.#longReadAt.get(id) ?? 0) < LONG_LIST_MS) return;
    this.#longReadAt.set(id, Date.now());
    await this.#read(id);
  }

  /** The list of a server that came back, not the one from before it left. */
  async #readAfter(id: string, occurredAt: string): Promise<void> {
    const since = Math.floor(Date.parse(occurredAt) / 1000) * 1000;
    for (let wait = pace.early; ; wait *= 2) {
      await this.#read(id);
      const { state, asOf } = this.lists.get(id)!;
      const early = state === 'offline' || state === 'unknown' || Date.parse(asOf!) < since;
      if (!early || this.#closing.aborted) return;
      if (wait > pace.early * 4) return void this.lists.set(id, UNKNOWN); // the next event reads it again
      await sleep(wait, this.#closing);
    }
  }

  async #read(id: string): Promise<void> {
    try {
      this.#take(id, await this.#fetch(id));
    } catch (err) {
      if (!this.lists.has(id)) this.lists.set(id, UNKNOWN);
      await this.#failed(err);
    }
  }

  /** Keeps a list we read, unless events have taken ours further already. */
  #take(id: string, list: PlayerList): void {
    const held = this.lists.get(id)?.asOf;
    const from = list.asOf ? Date.parse(list.asOf) : 0;
    if (from && held && from < Date.parse(held)) return;
    // Joins and leaves keep the names right and say nothing about the rest, so
    // without scoreboards the rest would be old.
    const names = () => list.players.filter((p) => !p.bot).map((p) => ({ ...p, ...NOT_SAID }));
    this.lists.set(id, this.#scores ? list : { ...list, players: names() });
    this.#readFrom.set(id, from);
  }

  #forget(id: string): void {
    this.lists.delete(id);
    this.#readFrom.delete(id);
    this.#longReadAt.delete(id);
  }
}

function blank(state: PlayerList['state'], server: Server): PlayerList {
  return { state, count: state === 'empty' ? 0 : null, max: server.players?.max ?? null, players: [], asOf: server.lastCheckedAt };
}
