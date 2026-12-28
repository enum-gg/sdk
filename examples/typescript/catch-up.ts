// Gets the events it missed while it was off, up to 7 days back. Stop it, let
// something happen, and start it again.
import { EnumClient, EnumError, fileCursor } from '@enum-gg/sdk';

const api = new EnumClient();

// The cursor is the id of the last event you handled. Here it lives in a file,
// so a restart carries on from it.
const stream = api.stream({ cursor: fileCursor('cursor.txt') });

// It is saved after this function finishes. If your program crashes halfway, you
// get the same event again instead of losing it.
stream.on('event', async (event) => {
  const { label, name, id } = event.server;
  console.log(`${event.type}: ${label ?? name ?? id}`);
});

// Missed events come first, in order, and then live ones. Player counts are the
// exception: an old count is of no use, so they are never sent late.
stream.on('connected', () => console.log('Connected.'));
stream.on('disconnected', () => console.log('Disconnected, trying again.'));

// Away for more than 7 days: the events are gone, so you get every server as it
// is now.
stream.on('resync', (servers) => {
  console.log(`Away too long. You have ${servers.length} servers.`);
});

// A dropped connection comes back. A revoked key does not.
stream.on('error', (err) => {
  if (!(err instanceof EnumError) || err.code !== 'invalid_key') return;
  console.error(err.message);
  process.exit(1);
});

await stream.connect();
