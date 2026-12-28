// The JSON the API sends. Checked against its published examples in
// test/types.test.ts.

export type Status = 'online' | 'offline' | 'sleeping' | 'unknown';

export interface Server {
  id: string;
  /** The name you gave it, if any. */
  label: string | null;
  /** What Enum checks, written its way. Show players `join.address`. */
  address: string;
  addedAt: string;
  /** The name the server reports. Null until it first answers. */
  name: string | null;
  /** The server's page on Enum. */
  url: string;
  /** How players get on. Look at `status` too: a server that is off keeps these. */
  join: Join;
  game: { name: string | null; slug: string | null } | null;
  protocol: string;
  /** "sleeping" means its host stopped it, as free Minecraft hosts do when nobody is on. */
  status: Status;
  /** Null unless the server is online and its game reports players. */
  players: { current: number; max: number } | null;
  /** Whether players need a password. Null when the game does not say. */
  password: boolean | null;
  map: string | null;
  mode: string | null;
  version: string | null;
  country: string | null;
  lastCheckedAt: string | null;
  lastOnlineAt: string | null;
}

export interface Join {
  /**
   * A web link for a Join button. Opens the server's page on Enum, which starts
   * the game or shows the steps. Use it in Discord, whose buttons take only web links.
   */
  url: string | null;
  /** Starts the game, such as `steam://`. For your own website. Discord refuses it. */
  launchUrl: string | null;
  /** What a player types in the game. */
  address: string | null;
}

/** Percentages. Null until Enum has watched the server for the whole period. */
export interface Uptime {
  percent24h: number | null;
  percent7d: number | null;
  percent30d: number | null;
}

interface Event<Type extends string, Data> {
  /** Unique, and the same if the event is ever sent twice. */
  id: string;
  type: Type;
  occurredAt: string;
  recordedAt: string;
  projectId: string;
  server: {
    id: string;
    /** The name you gave it, if any. */
    label: string | null;
    /** The name the server reports. */
    name: string | null;
  };
  data: Data;
}

export interface Change {
  previous: string | null;
  current: string | null;
}

export type OnlineEvent = Event<'server.online', Record<string, never>>;
/** "sleeping" is a host stopping an idle server, which most bots should not call an outage. */
export type OfflineEvent = Event<'server.offline', { reason: 'unreachable' | 'sleeping' }>;
export type MapChangedEvent = Event<'server.map_changed', Change>;
export type ModeChangedEvent = Event<'server.mode_changed', Change>;
export type VersionChangedEvent = Event<'server.version_changed', Change>;
export type RenamedEvent = Event<'server.renamed', Change>;
/**
 * Live only: not sent again after your bot was away. The number is what the
 * game reports, and some games count bots.
 */
export type PlayersChangedEvent = Event<'server.players_changed', { previousPlayers: number; players: number }>;

export type ServerEvent =
  | OnlineEvent
  | OfflineEvent
  | MapChangedEvent
  | ModeChangedEvent
  | VersionChangedEvent
  | RenamedEvent
  | PlayersChangedEvent;

export type EventType = ServerEvent['type'];

/** What the "Send a test" button in the console sends. */
export interface WebhookTest {
  id: string;
  type: 'webhook.test';
  occurredAt: string;
  projectId: string;
}

export interface EventPage {
  events: ServerEvent[];
  /** Pass this as `after` next time. Set even when there are no events. */
  cursor: string;
  hasMore: boolean;
}

/** What the stream sends. */
export type StreamMessage =
  | { type: 'subscribed'; cursor: string }
  | { type: 'event'; event: ServerEvent }
  | { type: 'resync_required'; cursor: string }
  | { type: 'error'; error: string; message: string };
