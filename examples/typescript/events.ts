// Says in a Discord channel when one of your game servers goes down, comes back
// or gets its first player. After a restart it carries on where it stopped.
import { setTimeout } from 'node:timers/promises';
import { EnumClient, EnumError, fileCursor, type ServerEvent } from '@enum-gg/sdk';

const api = new EnumClient();
const stream = api.stream({ cursor: fileCursor('cursor.txt') });

// Strangers write server names, so they must not format text or make links.
const nameOf = ({ label, name, id }: ServerEvent['server']) =>
  (label ?? name ?? id).replace(/[\\*_~`|<>[\]()#:]/g, '\\$&');

// Posts to the channel webhook in DISCORD_WEBHOOK, or prints.
async function announce(text: string) {
  console.log(text);
  if (!process.env.DISCORD_WEBHOOK) return;
  for (let tries = 0; tries < 3; tries++) {
    const res = await fetch(process.env.DISCORD_WEBHOOK, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      // Nothing in a name may ping anybody either.
      body: JSON.stringify({ content: text, allowed_mentions: { parse: [] } }),
    });
    if (res.ok) return;
    console.error('Discord refused the message:', res.status);
    if (res.status !== 429) return;
    // Too many messages at once. Discord says how long to wait.
    await setTimeout(Math.min(Number(res.headers.get('retry-after') ?? 1), 30) * 1000);
  }
}

stream.on('server.offline', async (event) => {
  // A free host putting an empty server to sleep is not an outage.
  if (event.data.reason === 'sleeping') return;
  await announce(`${nameOf(event.server)} went offline`);
});
stream.on('server.online', (event) => announce(`${nameOf(event.server)} is online`));
// Comes when somebody joins a server that was empty for 10 minutes.
stream.on('server.first_player', (event) => announce(`Someone is playing on ${nameOf(event.server)}`));
// A dropped connection comes back on its own. A revoked key does not.
stream.on('error', (err) => {
  console.error(err instanceof Error ? err.message : err);
  if (err instanceof EnumError && err.code === 'invalid_key') process.exit(1);
});

try {
  await stream.connect();
  console.log('Connected. Waiting for something to change.');
} catch (err) {
  console.error(err instanceof Error ? err.message : err);
  process.exit(1);
}
