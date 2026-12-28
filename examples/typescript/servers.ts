// Lists your servers, with their status and players.
import { EnumClient, EnumError } from '@enum-gg/sdk';

const api = new EnumClient();

try {
  // With an address it adds that server first:
  //   node --env-file=.env servers.ts your.server.address:27015
  const address = process.argv[2];
  if (address) console.log('Added', (await api.servers.add(address)).id);

  for (const server of await api.servers.list()) {
    // players is null unless the server is online.
    const { label, name, id, status, players } = server;
    const count = players ? `, ${players.current} of ${players.max} players` : '';
    console.log(`${label ?? name ?? id}: ${status}${count}`);
  }
} catch (err) {
  if (!(err instanceof EnumError)) throw err;
  console.error(`${err.message} (${err.code})`);
  process.exit(1);
}
