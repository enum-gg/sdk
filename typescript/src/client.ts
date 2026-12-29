import { EnumError } from './error.ts';
import { sleep } from './sleep.ts';
import { EventStream, type StreamOptions } from './stream.ts';
import type { EventPage, PlayerList, Server, Uptime } from './types.ts';

export interface ClientOptions {
  /** A project key from https://enum.gg/console/developers. Left out, it is read from ENUM_KEY. Keep it on your server, never in a web page. */
  key?: string | undefined;
  /** Left out, it is ENUM_URL, or else https://api.enum.gg. */
  baseUrl?: string | undefined;
}

const TIMEOUT_MS = 60_000; // adding a server waits for it to answer
const TRIES = 3;
const VERSION = '0.7.0'; // package.json, checked by sdk/embed_test.go

export class EnumClient {
  // Private fields, so that logging the client does not print the key.
  readonly #key: string;
  readonly #base: string;

  constructor(options: ClientOptions = {}) {
    const env = globalThis.process?.env ?? {};
    // Not ??: a key that is passed but empty is a mistake to report.
    const key = 'key' in options ? options.key : env.ENUM_KEY;
    if (!key) throw new TypeError('No Enum API key. Set ENUM_KEY, or pass one: new EnumClient({ key }).');
    this.#key = key;
    const base = new URL(options.baseUrl || env.ENUM_URL || 'https://api.enum.gg');
    if (base.protocol !== 'https:' && !['localhost', '127.0.0.1', '[::1]'].includes(base.hostname)) {
      throw new TypeError('baseUrl must be https, or your key would be sent in the clear.');
    }
    this.#base = base.origin;
  }

  readonly servers = {
    /** Every server in the project, with its latest state. */
    list: (): Promise<Server[]> => this.#list(),
    get: (id: string): Promise<Server> => this.#call('GET', `/v1/servers/${encodeURIComponent(id)}`),
    /**
     * Adds a server by the address players join. Waits for it to answer, so
     * this can take up to half a minute, and fails with code "no_answer" when
     * nothing does.
     */
    add: (address: string, options: { label?: string | undefined } = {}): Promise<Server> =>
      this.#call('POST', '/v1/servers', { address, label: options.label ?? null }),
    /**
     * Who is on now. To follow it, use `stream({ track: true, players: true })`,
     * which reads this once and then changes with events.
     */
    players: (id: string): Promise<PlayerList> => this.#call('GET', `/v1/servers/${encodeURIComponent(id)}/players`),
    remove: (id: string): Promise<void> => this.#call('DELETE', `/v1/servers/${encodeURIComponent(id)}`),
    uptime: (id: string): Promise<Uptime> => this.#call('GET', `/v1/servers/${encodeURIComponent(id)}/uptime`),
  };

  readonly events = {
    /** Events after an id you have, up to 7 days old. Without `after` you get only a cursor for now. For live ones use `stream()`. */
    list: (options: { after?: string | undefined; limit?: number | undefined } = {}): Promise<EventPage> => {
      const q = new URLSearchParams();
      if (options.after) q.set('after', options.after);
      if (options.limit) q.set('limit', String(options.limit));
      return this.#call('GET', `/v1/events?${q}`);
    },
  };

  /** Live events. Add handlers with `.on()`, then call `.connect()`. */
  stream(options: StreamOptions = {}): EventStream {
    return new EventStream(options, {
      // Only Node, Bun and Deno take headers here, which is right: a browser
      // would have to hold the key.
      open: () => {
        if (typeof WebSocket === 'undefined') throw new Error('The event stream needs Node.js 22.4 or newer.');
        return new (WebSocket as unknown as new (url: string, init: object) => WebSocket)(
        `${this.#base.replace(/^http/, 'ws')}/v1/stream`, { headers: { Authorization: `Bearer ${this.#key}` } });
      },
      // The same address without the upgrade: it answers with what is wrong, or
      // with 426 when nothing is.
      check: (signal) => this.#call('GET', '/v1/stream', undefined, signal).catch((err: unknown) => {
        if (!(err instanceof EnumError && err.status === 426)) throw err;
      }),
      servers: (signal) => this.#list(signal),
      server: (id, signal) => this.#call('GET', `/v1/servers/${encodeURIComponent(id)}`, undefined, signal),
      players: (id, signal) => this.#call('GET', `/v1/servers/${encodeURIComponent(id)}/players`, undefined, signal),
    });
  }

  async #list(signal?: AbortSignal): Promise<Server[]> {
    const all: Server[] = [];
    let cursor: string | null = null;
    do {
      const page: { servers: Server[]; nextCursor: string | null } = await this.#call('GET', `/v1/servers?limit=200${cursor ? `&cursor=${encodeURIComponent(cursor)}` : ''}`, undefined, signal);
      all.push(...page.servers);
      cursor = page.nextCursor;
    } while (cursor);
    return all;
  }

  /** `signal` gives up at once, with the reason it was given. */
  async #call<T>(method: string, path: string, body?: unknown, signal?: AbortSignal): Promise<T> {
    for (let attempt = 1; ; attempt++) {
      signal?.throwIfAborted();
      const last = attempt === TRIES;
      const timeout = AbortSignal.timeout(TIMEOUT_MS);
      let res: Response;
      let text: string;
      try {
        res = await fetch(this.#base + path, {
          method,
          headers: { Authorization: `Bearer ${this.#key}`, 'User-Agent': `enum-sdk-ts/${VERSION}`, ...(body ? { 'Content-Type': 'application/json' } : {}) },
          body: body ? JSON.stringify(body) : undefined,
          redirect: 'error',
          signal: signal ? AbortSignal.any([signal, timeout]) : timeout,
        });
        text = await res.text();
      } catch (cause) {
        signal?.throwIfAborted();
        // A repeated write could do its work twice.
        if (last || method !== 'GET') throw new EnumError(0, 'unreachable', 'Could not reach the Enum API.', { cause });
        await sleep(500 * attempt, signal);
        continue;
      }
      if (res.status === 204) return undefined as T;
      if (res.ok) {
        try {
          return JSON.parse(text) as T;
        } catch (cause) {
          throw new EnumError(res.status, 'internal', 'The Enum API sent an answer that is not JSON.', { cause });
        }
      }
      const wait = Number(res.headers.get('Retry-After')) || 0;
      // A 429 did nothing, so even a write may be sent again.
      const again = res.status === 429 || (res.status >= 500 && method === 'GET');
      if (last || !again || wait > 30) {
        const { error, message } = problem(text);
        throw new EnumError(res.status, error ?? 'internal', message ?? `The Enum API answered ${res.status}.`, { retryAfter: wait || null });
      }
      // Spread out, so calls refused together do not come back together.
      await sleep(Math.max(wait * 1000, 500 * attempt) + Math.random() * 500, signal);
    }
  }
}

function problem(text: string): { error?: string; message?: string } {
  try {
    return (JSON.parse(text) ?? {}) as { error?: string; message?: string };
  } catch {
    return {};
  }
}
