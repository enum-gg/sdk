import assert from 'node:assert/strict';
import { createHmac } from 'node:crypto';
import test from 'node:test';
import { verifyWebhook } from '../src/index.ts';

const secret = 'whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw';
const body = '{"id":"evt_00000000a1b2d","type":"server.offline","data":{"reason":"unreachable"}}';
const now = () => String(Math.floor(Date.now() / 1000));

function sign(id: string, at: string, text: string, key = secret): string {
  return 'v1,' + createHmac('sha256', Buffer.from(key.slice(6), 'base64')).update(`${id}.${at}.${text}`).digest('base64');
}

test('accepts a real delivery, as text or bytes, with any header casing', async () => {
  const at = now();
  const headers = { 'Webhook-Id': 'evt_1', 'webhook-timestamp': at, 'webhook-signature': sign('evt_1', at, body) };
  const event = await verifyWebhook({ secret, headers, body });
  assert.equal(event.type, 'server.offline');
  await verifyWebhook({ secret, headers: new Headers(headers), body: new TextEncoder().encode(body) });
});

test('accepts either signature after a secret was replaced', async () => {
  const at = now();
  const other = sign('evt_1', at, body, 'whsec_' + Buffer.from('another secret, long enough').toString('base64'));
  await verifyWebhook({ secret, headers: { 'webhook-id': 'evt_1', 'webhook-timestamp': at, 'webhook-signature': `${other} ${sign('evt_1', at, body)}` }, body });
});

test('refuses anything else', async () => {
  const at = now();
  const old = String(Number(at) - 301);
  const good = { 'webhook-id': 'evt_1', 'webhook-timestamp': at, 'webhook-signature': sign('evt_1', at, body) };
  const cases = {
    'changed body': { headers: good, body: body.replace('unreachable', 'sleeping') },
    'changed id': { headers: { ...good, 'webhook-id': 'evt_2' }, body },
    'replayed later': { headers: { ...good, 'webhook-timestamp': old, 'webhook-signature': sign('evt_1', old, body) }, body },
    'time is not a number': { headers: { ...good, 'webhook-timestamp': 'x', 'webhook-signature': sign('evt_1', 'x', body) }, body },
    'no signature': { headers: { ...good, 'webhook-signature': undefined }, body },
    'empty signature': { headers: { ...good, 'webhook-signature': 'v1,' }, body },
    'broken signature': { headers: { ...good, 'webhook-signature': 'v1,%%%' }, body },
    'other version': { headers: { ...good, 'webhook-signature': good['webhook-signature'].replace('v1', 'v0') }, body },
  };
  for (const [name, c] of Object.entries(cases)) await assert.rejects(verifyWebhook({ secret, ...c }), Error, name);
  for (const parsed of [JSON.parse(body), undefined]) {
    await assert.rejects(verifyWebhook({ secret, headers: good, body: parsed as string }), /raw body/);
  }
  await assert.rejects(verifyWebhook({ secret: '', headers: good, body }), /signing secret/);
});
