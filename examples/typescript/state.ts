// Always knows how your servers are, without asking again and again. Use it
// under a status message, a website or a bot command.
import { EnumClient, type Server } from '@enum-gg/sdk';

const api = new EnumClient();

// With track, the SDK reads your servers once when it connects. After that the
// events change them, and stream.servers is always how things are now.
const stream = api.stream({ track: true });

function show(server: Server) {
  const { label, name, id, players, status, map } = server;
  const now = players ? `${players.current} of ${players.max} players` : status;
  console.log(`${label ?? name ?? id}: ${now}, ${map ?? 'no map'}`);
}

// "servers" is the first read, and one more every 10 minutes to notice servers
// you added or removed.
let known = 0;
stream.on('servers', (servers) => {
  if (servers.size !== known) for (const server of servers.values()) show(server);
  known = servers.size;
});

// By the time your code gets an event, stream.servers has the change in it.
stream.on('event', (event) => {
  const server = stream.servers.get(event.server.id);
  if (server) show(server);
});

await stream.connect();
