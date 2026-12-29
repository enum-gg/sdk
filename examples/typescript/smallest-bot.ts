// The smallest useful bot: says in your Discord channel when a game server goes
// down, comes back or gets its first player. DISCORD_WEBHOOK is the channel's
// own webhook: Edit Channel, Integrations, Webhooks, New Webhook, Copy URL.
import { EnumClient, fileCursor, type ServerEvent } from '@enum-gg/sdk';

const api = new EnumClient();
// The file lets it catch up on what it missed while it was off.
const stream = api.stream({ cursor: fileCursor('cursor.txt') });

// Strangers write server names, so they must not format text, make links or ping.
const nameOf = ({ label, name, id }: ServerEvent['server']) =>
  (label ?? name ?? id).replace(/[\\*_~`|<>[\]()#]/g, '\\$&');

async function say(content: string) {
  const res = await fetch(process.env.DISCORD_WEBHOOK!, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ content, allowed_mentions: { parse: [] } }),
  });
  if (!res.ok) console.error('Discord refused the message:', res.status);
}

stream.on('server.offline', async ({ server, data }) => {
  // A free host putting an empty server to sleep is not an outage.
  if (data.reason !== 'sleeping') await say(`${nameOf(server)} went offline`);
});
stream.on('server.online', ({ server }) => say(`${nameOf(server)} is online`));
// Comes when somebody joins a server that was empty for 10 minutes.
stream.on('server.first_player', ({ server }) => say(`Someone is playing on ${nameOf(server)}`));

await stream.connect();
console.log('Connected. Waiting for something to change.');
