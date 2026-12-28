// Prints what happened since the last time you ran it, and stops. For a daily
// report, or for code that a schedule starts, such as cron or GitHub Actions.
import { readFile, writeFile } from 'node:fs/promises';
import { EnumClient, EnumError, type EventPage } from '@enum-gg/sdk';

const api = new EnumClient();

// Where the last run stopped. The first run has none, so it only learns where
// now is.
let after: string | undefined = await readFile('last-run.txt', 'utf8')
  .catch(() => undefined);
if (!after) console.log('First run. The next one shows what happened in between.');

try {
  // One page has up to 100 events. hasMore says whether to ask again.
  let page: EventPage;
  do {
    page = await api.events.list({ after });
    for (const event of page.events) {
      const { label, name, id } = event.server;
      const when = event.occurredAt.slice(0, 16).replace('T', ' ');
      console.log(`${when} ${event.type}: ${label ?? name ?? id}`);
    }
    after = page.cursor;
  } while (page.hasMore);
} catch (err) {
  // We keep 7 days. After a longer break, start again from now.
  if (!(err instanceof EnumError) || err.code !== 'cursor_expired') throw err;
  console.log('The last run was over 7 days ago. Starting again from now.');
  after = (await api.events.list()).cursor;
}
await writeFile('last-run.txt', after);
