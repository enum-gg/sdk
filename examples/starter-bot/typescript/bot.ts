// A status board for your game servers: one message that keeps itself up to
// date, and a line in the channel when a server goes down or comes back.
//
// It does not keep asking Enum how the servers are doing. It reads them when it
// connects, and after that Enum says what changed.
//
// One bot covers all your servers. To split them over channels, see "More than
// one channel" in README.md.
import { mkdir, readFile, writeFile } from 'node:fs/promises';
import { setTimeout as sleep } from 'node:timers/promises';
import {
  EnumClient, EnumError, fileCursor, type Server, type ServerEvent,
} from '@enum-gg/sdk';
import {
  Client, DiscordAPIError, EmbedBuilder, Events, GatewayIntentBits,
  RESTJSONErrorCodes, escapeMarkdown, type Message, type SendableChannels,
} from 'discord.js';

try {
  process.loadEnvFile();
} catch {} // No .env: a host can set these another way.
const { ENUM_KEY = '', DISCORD_TOKEN = '', CHANNEL_ID = '' } = process.env;
const missing = Object.entries({ ENUM_KEY, DISCORD_TOKEN, CHANNEL_ID })
  .filter(([, value]) => !value)
  .map(([key]) => key);
if (missing.length) {
  console.error(`${missing.join(', ')} not set.`);
  console.error('Copy .env.example to .env in this folder and fill it in.');
  process.exit(1);
}

await mkdir('data', { recursive: true });
const api = new EnumClient({ key: ENUM_KEY });
// Server names are written by strangers, so nothing in them may ping anybody.
const discord = new Client({
  intents: [GatewayIntentBits.Guilds],
  allowedMentions: { parse: [] },
});

// channels.json: { "channel id": ["server name or id", ...] }. A server it does
// not mention goes to CHANNEL_ID.
const groups: Record<string, string[]> = await readFile('channels.json', 'utf8')
  .then(JSON.parse)
  .catch((err: NodeJS.ErrnoException) => {
    if (err.code === 'ENOENT') return {};
    console.error('channels.json is not right:', err.message);
    process.exit(1);
  });
type Named = ServerEvent['server']; // what an event says about its server
const same = (a: string | null, b: string) =>
  a?.trim().toLowerCase() === b.trim().toLowerCase();
const isServer = (name: string, server: Named) =>
  name === server.id || same(server.label, name) || same(server.name, name);
function channelIdsOf(server: Named): string[] {
  const has = (names: string[] = []) =>
    [names].flat().some((name) => isServer(name, server));
  const ids = Object.keys(groups).filter((id) => has(groups[id]));
  return ids.length ? ids : [CHANNEL_ID];
}

const MARK = { online: '🟢', offline: '🔴', sleeping: '🌙', unknown: '⚪' };
function nameOf({ label, name, id }: Named): string {
  const best = label ?? name ?? stream.servers.get(id)?.join.address ?? id;
  return escapeMarkdown(best, { maskedLink: true });
}

// Discord allows 4096 characters.
const ROOM = 4000;

function lineOf(server: Server): string {
  const { players, status, map, password, join, url } = server;
  const name = nameOf(server).replace(/\\?[[\]]/g, '');
  const count = players ? `${players.current}/${players.max}` : status;
  const where = map ? `, ${escapeMarkdown(map)}` : '';
  const parts = [`${MARK[status]} [${name}](${url}) ${count}${where}`];
  if (password) parts.push('🔒');
  // join.url is a web link that starts the game. Discord takes no steam:// links.
  if (status === 'online' && join.url) parts.push(`[Join](${join.url})`);
  return parts.join(' ');
}

function embed(servers: Server[]): EmbedBuilder {
  const lines: string[] = [];
  let used = 0;
  for (const server of servers) {
    const line = lineOf(server);
    used += line.length + 1;
    if (used > ROOM) break;
    lines.push(line);
  }
  if (servers.length > lines.length) lines.push(`and ${servers.length - lines.length} more`);
  const nothing = stream.servers.size
    ? 'No servers in this channel.'
    : 'No servers yet. Add one at https://enum.gg/console/developers';
  return new EmbedBuilder()
    .setTitle('Servers')
    .setDescription(lines.join('\n') || nothing)
    // The API is free and asks for this credit.
    .setFooter({ text: 'Powered by enum.gg' })
    .setTimestamp();
}

// Any other failure is Discord having a bad moment: the board is still there.
function ifDeleted(err: unknown): undefined {
  const gone = RESTJSONErrorCodes.UnknownMessage;
  if (!(err instanceof DiscordAPIError) || err.code !== gone) throw err;
}

const reason = (err: unknown) => (err instanceof Error ? err.message : String(err));
const nameOfChannel = (channel: SendableChannels) =>
  'name' in channel ? `#${channel.name}` : channel.id;

// The status message in one channel.
class Board {
  #channel: SendableChannels;
  #file: string;
  #message: Message | undefined;
  #updating = false;
  #again = false;

  constructor(channel: SendableChannels) {
    this.#channel = channel;
    this.#file = `data/message-${channel.id}.txt`;
  }

  // One edit at a time, with a pause after each: Discord limits how often a
  // message may change. Everything that happens meanwhile becomes a single edit.
  async refresh(): Promise<void> {
    this.#again = true;
    if (this.#updating) return;
    this.#updating = true;
    while (this.#again) {
      this.#again = false;
      try {
        await this.#update();
      } catch (err) {
        console.error(`Board in ${nameOfChannel(this.#channel)} not updated:`, reason(err));
      }
      await sleep(PAUSE_MS);
    }
    this.#updating = false;
  }

  async #update(): Promise<void> {
    const servers = [...stream.servers.values()]
      .filter((server) => channelIdsOf(server).includes(this.#channel.id));
    if (!this.#message) {
      const id = await readFile(this.#file, 'utf8').catch(() => null);
      if (id) this.#message = await this.#channel.messages.fetch(id).catch(ifDeleted);
    }
    // Every server has a channel of its own, so this one needs no board.
    if (!this.#message && !servers.length && stream.servers.size) return;
    const embeds = [embed(servers)];
    if (this.#message) {
      this.#message = await this.#message.edit({ embeds }).catch(ifDeleted);
      if (this.#message) return;
    }
    this.#message = await this.#channel.send({ embeds });
    await writeFile(this.#file, this.#message.id);
  }
}
const PAUSE_MS = 10_000;

try {
  await discord.login(DISCORD_TOKEN);
} catch (err) {
  if (err instanceof Error && 'code' in err && err.code === 'TokenInvalid') {
    console.error('Discord refused DISCORD_TOKEN. In the developer portal choose Bot,');
    console.error('then Reset Token, and put the new one in .env.');
  } else console.error(`Could not sign in to Discord: ${reason(err)}`);
  process.exit(1);
}
if (!discord.isReady()) {
  await new Promise((resolve) => discord.once(Events.ClientReady, resolve));
}
const channels = new Map<string, SendableChannels>(); // by id
for (const id of new Set([CHANNEL_ID, ...Object.keys(groups)])) {
  try {
    const channel = await discord.channels.fetch(id);
    if (!channel?.isSendable()) throw new Error('it takes no messages');
    channels.set(id, channel);
  } catch (err) {
    console.error(`Can't open channel ${id}: ${reason(err)}.`);
    console.error('Is your bot in that Discord, and can it see the channel?');
    process.exit(1);
  }
}
const boards = new Map([...channels].map(([id, channel]) => [id, new Board(channel)]));

// track keeps stream.servers up to date from the events.
const stream = api.stream({ cursor: fileCursor('data/cursor.txt'), track: true });

const post = (server: Named, text: string) =>
  Promise.all(channelIdsOf(server).map((id) => channels.get(id)?.send(text)));

// Discord shows this as "3 minutes ago". After a restart it can be days.
const when = (event: ServerEvent) =>
  `<t:${Math.floor(Date.parse(event.occurredAt) / 1000)}:R>`;

stream.on('server.offline', async (event) => {
  // A free host putting an empty server to sleep is not an outage.
  if (event.data.reason === 'sleeping') return;
  await post(event.server, `🔴 **${nameOf(event.server)}** went offline ${when(event)}`);
});
stream.on('server.online', async (event) => {
  await post(event.server, `🟢 **${nameOf(event.server)}** is online ${when(event)}`);
});
stream.on('event', (event) => {
  for (const id of channelIdsOf(event.server)) void boards.get(id)?.refresh();
});
// The whole list was read: on connecting, and every 10 minutes.
stream.on('servers', (servers) => {
  for (const board of boards.values()) void board.refresh();
  for (const name of Object.values(groups).flat()) {
    if ([...servers.values()].some((server) => isServer(name, server))) continue;
    console.error(`channels.json has "${name}", but no server has that name or id.`);
  }
});
// A dropped connection comes back on its own. A revoked key does not.
stream.on('error', (err) => {
  console.error(reason(err));
  if (err instanceof EnumError && err.code === 'invalid_key') process.exit(1);
});

try {
  await stream.connect();
} catch (err) {
  console.error(reason(err));
  process.exit(1);
}
const where = [...channels.values()].map(nameOfChannel).join(', ');
console.log(`Watching ${stream.servers.size} servers in ${where}.`);

for (const signal of ['SIGINT', 'SIGTERM']) {
  process.once(signal, async () => {
    await stream.close();
    await discord.destroy();
    process.exit(0);
  });
}
