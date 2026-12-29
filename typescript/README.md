# @enum-gg/sdk

Live game server events and status for your own Discord bot, dashboard or script.
Enum checks your servers about every 30 seconds and tells your code when one goes
offline, comes back, changes map or gets a player.

Works with Steam games such as Rust, Counter-Strike 2, Garry's Mod, ARK and Valheim,
and with FiveM, RedM, Minecraft Java and Bedrock, Palworld, SCUM, Assetto Corsa and
more. The API is free.

Typed, no dependencies. Needs Node.js 22.4 or newer (or Bun). It is an ES module: in a
CommonJS project, load it with `await import('@enum-gg/sdk')`.

```sh
curl -O https://enum.gg/sdk/enum-gg-sdk-0.7.0.tgz
npm install ./enum-gg-sdk-0.7.0.tgz
```

It is not in the npm registry yet, so install it from that file, and keep the file
with your project. In Windows PowerShell, write `curl.exe`.

Create a project and a key at [enum.gg/console/developers](https://enum.gg/console/developers).

Save this as `bot.ts`, put `ENUM_KEY=...` in a file called `.env`, and run
`node --env-file=.env bot.ts`:

```js
import { EnumClient, fileCursor } from '@enum-gg/sdk';

const api = new EnumClient();

const stream = api.stream({ cursor: fileCursor('cursor.txt') });
const nameOf = (server) => server.label ?? server.name ?? server.id;

stream.on('server.offline', (event) => {
  if (event.data.reason === 'sleeping') return; // its host stopped it, not an outage
  console.log(`${nameOf(event.server)} went offline`);
});
stream.on('server.map_changed', (event) => {
  console.log(`${nameOf(event.server)} is now on ${event.data.current}`);
});

await stream.connect();
console.log('Connected. Waiting for something to change.');
```

| Event | When | In `data` |
|---|---|---|
| `server.online` | It answers again | |
| `server.offline` | No answer for at least 3 minutes, or its host stopped it | `reason`: `unreachable` or `sleeping` |
| `server.map_changed` | The map changed | `previous`, `current` |
| `server.mode_changed` | The game mode changed | `previous`, `current` |
| `server.version_changed` | The server was updated | `previous`, `current` |
| `server.renamed` | The server changed its name | `previous`, `current` |
| `server.first_player` | Somebody joined after nobody had been on for 10 minutes | `players`, `emptySince` |
| `server.players_changed` | The number of players changed | `previousPlayers`, `players` |
| `server.players_joined` | Somebody joined | `names`, `count`, `players` |
| `server.players_left` | Somebody left | `names`, `count`, `players` |
| `server.scoreboard_changed` | A score, ping or team changed | `rows`, `players` |

The last four are live only: they are not sent again after your bot was away. The number
of players is what the game reports, and some games count bots.

## Show the current state without asking for it

With `track: true` the stream keeps `stream.servers` up to date for you. It reads
your servers once when it connects, then changes them as events arrive. There is
nothing to poll, and your bot knows about a change as soon as we do. Every 10
minutes it reads them again, only to notice servers you added or removed, and the
`servers` handler tells you.

```js
const stream = api.stream({ track: true });

stream.on('event', (event) => {
  const server = stream.servers.get(event.server.id);
  if (server) console.log(server.label ?? server.name, server.status, server.map, server.players?.current ?? 0);
});

await stream.connect();
console.log(`Watching ${stream.servers.size} servers.`);
```

The key must be allowed to receive events and read servers.

## Who is on

Add `players: true` and the stream also keeps `stream.players`: the names of who is on
each server. They are read once and then changed by events, so there is nothing to poll.

```js
const stream = api.stream({ track: true, players: true });

stream.on('server.players_joined', ({ server, data }) => {
  console.log(data.names, 'joined.', stream.players.get(server.id)?.count, 'on now');
});

await stream.connect();
for (const [id, list] of stream.players) {
  console.log(id, list.state, list.players.map((p) => p.name));
}
```

`state` says why a list has no names: `empty`, `count_only` (the game does not send them),
`hidden`, `offline` or `unknown`. `data.names` is null when more than 20 players moved at
once, and `stream.players` is right even then. Players choose their names, so escape them
and turn mentions off before they go in a Discord message. For a single look, use
`await api.servers.players(id)`.

For scores, pings and teams, add `scores: true`. Ask the server whether it has them, so
you need no list of games:

```js
const stream = api.stream({ track: true, players: true, scores: true });

stream.on('server.scoreboard_changed', ({ server }) => {
  const { players } = stream.players.get(server.id);
  if (stream.servers.get(server.id).capabilities.includes('player_score')) drawScoreboard(players);
  else drawNames(players);
});
```

null means the game does not say, and never 0.

## A player chart for Discord

`chartUrl` gives the address of a picture of the last 24 hours. Enum draws and hosts it,
and it needs no key.

```js
import { chartUrl } from '@enum-gg/sdk';

const image = { url: chartUrl(server, { size: 'large', color: '57f287', version: event.id }) };
await message.edit({ embeds: [{ title: 'Players today', image }] });
```

Discord keeps a picture for as long as its address is the same. `version` changes the
address. Left out, it is the current minute.

## What the stream does for you

- **Reconnects** by itself, and notices a connection that died without a word.
- **Catches up.** With a `cursor`, events except the ones about players from the last 7 days that your bot missed
  while it was off arrive first, in order.
- **Loses nothing.** Handlers run one at a time and the cursor moves only after
  yours has finished. If your bot crashes in the middle, that one event comes again,
  with the same `id`.
- **Tells you when it could not.** If you were away longer than 7 days, `resync` hands
  you every server as it is now.

A handler that throws is reported to `error` and the next event still runs. So is one
that takes over a minute, because later events wait for it. `await stream.close()`
stops after the event being handled.

## Read and change servers

Adding and removing needs a key that can add and remove servers.

```js
const servers = await api.servers.list();
const server = await api.servers.add('your.server.address:27015', { label: 'EU 1' });
const { percent7d } = await api.servers.uptime(server.id);
await api.servers.remove(server.id);
```

Failures are an `EnumError` with a `code`, a `status` and a `message` for you to read:

| `code` | What to do |
|---|---|
| `invalid_key`, `missing_scope` | Check the key and what it may do |
| `invalid_request`, `not_found`, `address_not_public` | Fix the call. `message` says what is wrong |
| `no_answer` | The server you are adding did not answer. Check its address and that it is running |
| `server_limit` | Your project has all 50 servers it can have. Remove one first |
| `cursor_expired` | The events you asked for are gone. Read the servers, then start from now |
| `rate_limited` | Wait `retryAfter` seconds |
| `unavailable`, `internal`, `unreachable` | Our side or the network. Try again later |
| `invalid_message`, `unknown_server`, `unknown_event_type` | The stream refused its options |

The SDK already waits and tries a few times where that helps.

## Webhooks

Check the signature on the raw body before you trust it.

```js
import { verifyWebhook } from '@enum-gg/sdk';

app.post('/enum', express.raw({ type: 'application/json' }), async (req, res) => {
  let event;
  try {
    event = await verifyWebhook({
      secret: process.env.ENUM_WEBHOOK_SECRET,
      headers: req.headers,
      body: req.body,
    });
  } catch (err) {
    console.error(err.message);
    return res.sendStatus(400);
  }
  res.sendStatus(204); // answer first, then do the slow part
  if (event.type === 'server.offline') await tellEverybody(event.server.label ?? event.server.name);
});
```

## AI assistants

Ask one about your servers over MCP. In Claude Code:

```sh
claude mcp add --transport http enum https://api.enum.gg/mcp --header "Authorization: Bearer $ENUM_KEY"
```

Full guide: [enum.gg/docs/developers](https://enum.gg/docs/developers), also as
[Markdown](https://enum.gg/docs/developers.md) for coding assistants. It has a
[finished Discord bot](https://enum.gg/docs/developers/starter-bot) to download and change.

## Free, with credit

This package is MIT licensed. The Enum API is free. In return, if other people
see the data, show "Powered by enum.gg" in one place they can find: the status
message, the bot's profile or the channel's topic. On a website, make it a link.
The [terms](https://enum.gg/terms) have the details.
