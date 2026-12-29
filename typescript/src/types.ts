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
  /**
   * What this server can tell you, so you need no table of games. Not affected
   * by it being off right now. New ones can appear: ignore those you do not know.
   */
  capabilities: Capability[];
  /** A picture of the last day's players. Needs no key. Add options with `chartUrl()`. */
  chartUrl: string;
  /** A picture for a card: the server's own icon where we have one, else the cover of its game. */
  imageUrl: string | null;
}

/** The ones known to this version. The rest of the type lets newer ones through. */
export type Capability =
  | 'player_count' | 'player_list' | 'player_score' | 'player_ping' | 'player_team' | 'player_bot'
  | 'current_map' | 'game_mode' | 'version' | 'password'
  | (string & {});

/**
 * Who is on a server. `state` says whether that is known:
 *
 * - `known`: `players` is everybody.
 * - `empty`: nobody is on.
 * - `count_only`: the game or the server does not send names. `count` is all there is.
 * - `hidden`: Enum does not show this server's names.
 * - `offline`: the server is off or asleep.
 * - `unknown`: not known right now. Read it again in a minute.
 */
export interface PlayerList {
  state: 'known' | 'empty' | 'count_only' | 'hidden' | 'offline' | 'unknown';
  count: number | null;
  max: number | null;
  /**
   * Longest on first, then bots. Players choose their names, so escape them.
   * Those with the same name are one row, which has no score, ping or team.
   */
  players: Player[];
  /** When Enum last looked. */
  asOf: string | null;
}

/** Null means the game or the server does not say. It never means 0. */
export interface Player {
  name: string;
  /** When Enum first saw them on. Null when they were on before Enum looked. */
  joinedAt: string | null;
  /** What the game puts on its scoreboard: kills in one game, points in another. Can be negative. */
  score: number | null;
  pingMs: number | null;
  team: string | null;
  /** True for a bot, which `count` leaves out. */
  bot: boolean | null;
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
 * Somebody joined after nobody had been on for at least 10 minutes. Sent once
 * each time, and also after your bot was away. `players` is how many are on now,
 * and `emptySince` is when Enum first saw nobody on. It never says who joined:
 * use `server.players_joined` for that.
 */
export type FirstPlayerEvent = Event<'server.first_player', { players: number; emptySince: string }>;
/**
 * Live only: not sent again after your bot was away. The number is what the
 * game reports, and some games count bots.
 */
export type PlayersChangedEvent = Event<'server.players_changed', { previousPlayers: number; players: number }>;

export interface Moved {
  /**
   * Who. Null when that is not known, when the names are hidden, or when more
   * than 20 moved at once. Players choose their names, so escape them.
   */
  names: string[] | null;
  count: number;
  /** How many are on after it. */
  players: number;
}

/** Live only, and sent only to a stream that asks for it by adding a handler or naming it in `events`. */
export type PlayersJoinedEvent = Event<'server.players_joined', Moved>;
/** Live only, and sent only to a stream that asks for it by adding a handler or naming it in `events`. */
export type PlayersLeftEvent = Event<'server.players_left', Moved>;
/**
 * A score, ping or team changed, or somebody came or went: the whole list as it
 * is now. Live only, sent only to a stream that asks for it, at most once per
 * check and never to a webhook. `rows` is null when the list is too long to
 * send. Then read it with `servers.players()`, at most once a minute.
 */
export type ScoreboardChangedEvent = Event<'server.scoreboard_changed', { rows: Player[] | null; players: number }>;

export type ServerEvent =
  | OnlineEvent
  | OfflineEvent
  | MapChangedEvent
  | ModeChangedEvent
  | VersionChangedEvent
  | RenamedEvent
  | FirstPlayerEvent
  | PlayersChangedEvent
  | PlayersJoinedEvent
  | PlayersLeftEvent
  | ScoreboardChangedEvent;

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
