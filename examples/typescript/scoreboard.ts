// A live scoreboard, for every server that sends scores. The server says whether
// it does, so there is no list of games here.
import { EnumClient, type Player, type Server } from '@enum-gg/sdk';

const api = new EnumClient();

// With scores, stream.players always holds the names and scores of now. It is a
// message per server about every 30 seconds, so only ask for it to draw scores.
const stream = api.stream({ track: true, players: true, scores: true });

// A score is what the game calls it: kills in one, points in another. null means
// it did not say, which is not 0.
const row = (p: Player) => (p.score === null ? p.name : `${p.name} ${p.score}`);

// capabilities is what this server can give, also while it is off or empty.
const hasScores = (server: Server) => server.capabilities.includes('player_score');

// The five best, without bots. Players choose their names: before you put one in a
// Discord message, escape it and turn mentions off.
function show(server: Server) {
  const people = (stream.players.get(server.id)?.players ?? []).filter((p) => !p.bot);
  const name = server.label ?? server.name ?? server.id;
  if (!hasScores(server)) return `${name}: sends no scores`;
  const best = people.toSorted((a, b) => (b.score ?? 0) - (a.score ?? 0)).slice(0, 5);
  return `${name}: ${best.map(row).join(', ')}`;
}

// Sent after a check that found a score changed. Here a bot edits its message.
stream.on('server.scoreboard_changed', ({ server }) => {
  const now = stream.servers.get(server.id);
  if (now && hasScores(now)) console.log(show(now));
});

await stream.connect();
for (const server of stream.servers.values()) console.log(show(server));
