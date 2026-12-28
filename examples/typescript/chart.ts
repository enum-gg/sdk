// Puts a chart of the last day's players in a Discord channel, and keeps it up to
// date. Enum draws the picture and hosts it.
import { setTimeout } from 'node:timers/promises';
import { chartUrl, EnumClient, type Server } from '@enum-gg/sdk';

const api = new EnumClient();
const webhook = process.env.DISCORD_WEBHOOK;
const nameOf = ({ label, name, id }: Server) => label ?? name ?? id;

// The address works without your key, so Discord can load it. Discord keeps a
// picture for as long as its address stays the same, so each new chart needs a new
// version. The id of an event is one.
const chart = (server: Server, version?: string) =>
  chartUrl(server, { size: 'medium', background: 'dark', color: '57f287', hours: 24, version });

async function send(method: string, url: string, server: Server, version?: string) {
  const embed = { title: nameOf(server), image: { url: chart(server, version) } };
  const body = JSON.stringify({ embeds: [embed], allowed_mentions: { parse: [] } });
  const headers = { 'Content-Type': 'application/json' };
  let res = await fetch(url, { method, headers, body });
  while (res.status === 429) {
    // Too many messages at once. Discord says how long to wait.
    await setTimeout(Number(res.headers.get('retry-after') ?? 1) * 1000);
    res = await fetch(url, { method, headers, body });
  }
  if (!res.ok) throw new Error(`Discord refused the message: ${res.status}`);
  return (await res.json()) as { id: string };
}

// Editing the message is enough for Discord to load the new picture. Once a minute
// is plenty for a chart, and keeps you far from Discord's limits.
const posted = new Map<string, { message: string; at: number }>();
const stream = api.stream({ track: true });
stream.on('server.players_changed', async (event) => {
  const [server, last] = [stream.servers.get(event.server.id), posted.get(event.server.id)];
  if (!server || !last || Date.now() - last.at < 60_000) return;
  last.at = Date.now();
  await send('PATCH', `${webhook}/messages/${last.message}`, server, event.id);
  console.log(`${event.data.players} players now, new chart for ${nameOf(server)}`);
});
await stream.connect();

// One message for each server. Without a webhook you get the addresses, to open in
// a browser.
for (const server of stream.servers.values()) {
  if (!webhook) {
    console.log(`${nameOf(server)}: ${chart(server)}`);
    continue;
  }
  const { id } = await send('POST', `${webhook}?wait=true`, server);
  posted.set(server.id, { message: id, at: 0 });
  console.log(`Posted the chart of ${nameOf(server)}`);
}
if (!webhook) await stream.close();
