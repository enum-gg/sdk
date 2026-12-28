// Prints a line every time something happens on one of your game servers.
import { EnumClient } from '@enum-gg/sdk';

// Reads your API key from ENUM_KEY. A key belongs to one project, so there is no
// project id to fill in.
const api = new EnumClient();
const stream = api.stream();

// "event" is every event. To get one kind only, write its type here, such as
// "server.offline".
stream.on('event', (event) => {
  const { label, name, id } = event.server;
  console.log(`${event.type}: ${label ?? name ?? id}`);
});

// From here on Enum calls the code above. If the connection drops, the SDK
// connects again by itself.
await stream.connect();
console.log('Connected. Waiting for something to change.');
