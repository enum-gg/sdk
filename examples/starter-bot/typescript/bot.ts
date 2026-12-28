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
  EnumClient, EnumError, chartUrl, fileCursor, type Server, type ServerEvent,
} from '@enum-gg/sdk';
import {
  ActionRowBuilder, ButtonBuilder, ButtonStyle, Client, DiscordAPIError, EmbedBuilder,
  Events, GatewayIntentBits, RESTJSONErrorCodes, type Message, type SendableChannels,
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

const nameOf = ({ label, name, id }: Named): string =>
  label ?? name ?? stream.servers.get(id)?.join.address ?? id;
// Strangers write server names, so nothing in them may format text or make links.
const plain = (text: string) => text.replace(/[\\*_~`|<>[\]()#:]/g, '\\$&');

const LOOK = {
  online: { mark: '🟢', word: 'Online', color: 0x57f287 },
  offline: { mark: '🔴', word: 'Offline', color: 0xff4d4d },
  sleeping: { mark: '🌙', word: 'Sleeping', color: 0x99aab5 },
  unknown: { mark: '⚪', word: 'Not checked yet', color: 0x99aab5 },
};
const look = (server: Server) => LOOK[server.status] ?? LOOK.unknown;
const canJoin = (server: Server) => server.status === 'online' && server.join.url;
const flag = (country: string | null) =>
  country ? `${String.fromCodePoint(...[...country].map((c) => 0x1f1a5 + c.charCodeAt(0)))} ` : '';
// By character, so that an emoji is never cut in half.
const clip = (text: string, length: number) => [...text].slice(0, length).join('');
const box = (text: string) => `\`\`\`${clip(text.replaceAll('`', "'"), 60)}\`\`\``;

// One server as a card. Change this to change how the bot looks.
function card(server: Server): EmbedBuilder {
  const { game, map, mode, players, password, join, imageUrl, lastOnlineAt } = server;
  const { mark, word, color } = look(server);
  const embed = new EmbedBuilder()
    .setColor(color)
    .setAuthor({ name: `${game?.name ?? ''} ${mark} ${word}`.trim() })
    .setTitle(flag(server.country) + clip(nameOf(server), 120))
    .setURL(server.url)
    .setThumbnail(imageUrl ?? null)
    // The last 24 hours. A new version makes Discord load a new picture.
    .setImage(chartUrl(server, { color: '57f287', title: false, version: tenMinutes() }));
  if (server.status !== 'online' && lastOnlineAt) {
    embed.setDescription(`Last online <t:${Math.floor(Date.parse(lastOnlineAt) / 1000)}:R>`);
  }
  const add = (name: string, value: string) => embed.addFields({ name, value, inline: true });
  if (map) add('Map', box(map));
  if (players) add('Players', box(`${players.current} / ${players.max}`));
  if (mode) add('Mode', box(mode));
  if (password) add('Locked', box('yes'));
  if (join.address) add('Address', `\`${join.address}\``);
  return embed;
}
const tenMinutes = () => String(Math.floor(Date.now() / 600_000));

// A server as one line, for a channel with too many of them for cards.
function lineOf(server: Server): string {
  const { players, status, map, password, join, url } = server;
  const count = players ? `${players.current}/${players.max}` : status;
  const parts = [`${look(server).mark} **${plain(nameOf(server))}** ${count}`];
  if (map) parts.push(`on ${plain(map)}`);
  if (password) parts.push('🔒');
  // join.url is a web link that starts the game. Discord takes no steam:// links.
  parts.push(canJoin(server) ? `[Join](${join.url})` : `[Details](${url})`);
  return parts.join(' ');
}

function list(servers: Server[]): EmbedBuilder {
  const lines: string[] = [];
  let used = 0;
  for (const server of servers) {
    const line = lineOf(server);
    used += line.length + 1;
    if (used > 4000) break; // Discord allows 4096 characters
    lines.push(line);
  }
  if (servers.length > lines.length) lines.push(`and ${servers.length - lines.length} more`);
  const nothing = stream.servers.size
    ? 'No servers in this channel.'
    : 'No servers yet. Add one at https://enum.gg/console/developers';
  return new EmbedBuilder().setTitle('Servers').setDescription(lines.join('\n') || nothing);
}

// What the status message shows: cards with a button to join, or a list.
function board(servers: Server[]) {
  // Discord allows 10 cards in a message.
  const cards = servers.length > 0 && servers.length <= 10;
  const embeds = cards ? servers.map(card) : [list(servers)];
  // The API is free and asks for this credit.
  embeds.at(-1)?.setFooter({ text: 'Powered by enum.gg' }).setTimestamp();
  const buttons = (cards ? servers : []).filter(canJoin).map((server) =>
    new ButtonBuilder()
      .setStyle(ButtonStyle.Link)
      .setLabel(servers.length > 1 ? `Join ${clip(nameOf(server), 30)}` : 'Join')
      .setEmoji('🚀')
      .setURL(server.join.url!));
  const components = []; // 5 buttons in a row
  while (buttons.length) {
    components.push(new ActionRowBuilder<ButtonBuilder>().addComponents(buttons.splice(0, 5)));
  }
  return { embeds, components };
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
    const content = board(servers);
    if (this.#message) {
      this.#message = await this.#message.edit(content).catch(ifDeleted);
      if (this.#message) return;
    }
    this.#message = await this.#channel.send(content);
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
  await post(event.server, `🔴 **${plain(nameOf(event.server))}** went offline ${when(event)}`);
});
stream.on('server.online', async (event) => {
  await post(event.server, `🟢 **${plain(nameOf(event.server))}** is online ${when(event)}`);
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
