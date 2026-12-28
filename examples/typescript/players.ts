// Always knows who is on your servers. It reads the names once, and events say
// who joined and who left.
import { EnumClient, type PlayerList } from '@enum-gg/sdk';

const api = new EnumClient();

// With players, the SDK reads who is on when it connects. After that the events
// change it, and stream.players is always who is on now.
const stream = api.stream({ track: true, players: true });

// Not every game sends names, and an owner can have them hidden. Then state says
// so and there is only a count. Players choose their names: before you put one in
// a Discord message, escape it and turn mentions off.
function show(name: string, list?: PlayerList) {
  if (list?.state === 'known') return `${name}: ${list.players.map((p) => p.name).join(', ')}`;
  return `${name}: ${list?.count ?? 0} players`;
}

// names is null when we do not know them, or when more than 20 moved at once.
stream.on('server.players_joined', ({ server, data }) => {
  const who = data.names?.join(', ') ?? `${data.count} players`;
  console.log(`${who} joined. ${show(server.label ?? server.name ?? server.id, stream.players.get(server.id))}`);
});
stream.on('server.players_left', ({ server, data }) => {
  const who = data.names?.join(', ') ?? `${data.count} players`;
  console.log(`${who} left. ${show(server.label ?? server.name ?? server.id, stream.players.get(server.id))}`);
});

await stream.connect();
for (const { id, label, name } of stream.servers.values()) {
  console.log(show(label ?? name ?? id, stream.players.get(id)));
}
