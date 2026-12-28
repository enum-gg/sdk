// Receives events from an Enum webhook and checks that they are ours.
import { createServer } from 'node:http';
import { verifyWebhook, type ServerEvent } from '@enum-gg/sdk';

const secret = process.env.ENUM_WEBHOOK_SECRET;
if (!secret) throw new Error('Set ENUM_WEBHOOK_SECRET first');
const port = process.env.PORT ?? 3000;
const MAX_BODY = 1 << 20; // anybody can send to this address
const seen = new Set<string>(); // ids we have handled: the same event can come twice
const nameOf = ({ label, name, id }: ServerEvent['server']) => label ?? name ?? id;

createServer(async (req, res) => {
  let event;
  try {
    // The signature covers the exact bytes, so read them before any JSON parsing.
    const chunks: Buffer[] = [];
    let size = 0;
    for await (const chunk of req) {
      size += chunk.length;
      if (size > MAX_BODY) throw new Error('Refused a body that is too big.');
      chunks.push(chunk);
    }
    const body = Buffer.concat(chunks);
    event = await verifyWebhook({ secret, headers: req.headers, body });
  } catch (err) {
    console.error(err instanceof Error ? err.message : err);
    res.writeHead(400, { Connection: 'close' }).end();
    return;
  }
  // Answer first, then do the slow part. Once answered it is not sent again: if
  // you must not lose one, save it first.
  res.writeHead(204).end();
  if (seen.has(event.id)) return;
  seen.add(event.id);
  if (event.type === 'webhook.test') console.log('The test event arrived. It works.');
  if (event.type === 'server.offline' && event.data.reason !== 'sleeping') {
    console.log(nameOf(event.server), 'went offline');
  }
}).listen(port, () => console.log(`Waiting for events on port ${port}, at /enum`));
