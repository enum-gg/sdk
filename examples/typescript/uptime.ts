// Shows how much of the time each of your servers was online.
import { EnumClient, EnumError } from '@enum-gg/sdk';

const api = new EnumClient();

// A figure is null until Enum has watched the server for that whole period. Say
// so, because 0% would be wrong.
const percent = (n: number | null) => (n === null ? 'not known yet' : `${n}%`);

try {
  for (const server of await api.servers.list()) {
    const up = await api.servers.uptime(server.id);
    const day = `24 hours ${percent(up.percent24h)}`;
    const week = `7 days ${percent(up.percent7d)}`;
    const month = `30 days ${percent(up.percent30d)}`;
    console.log(`${server.label ?? server.name ?? server.id}: ${day}, ${week}, ${month}`);
  }
} catch (err) {
  // code is for your program, message is for you.
  if (!(err instanceof EnumError)) throw err;
  console.error(`${err.message} (${err.code})`);
  process.exit(1);
}
