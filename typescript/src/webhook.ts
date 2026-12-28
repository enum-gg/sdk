import type { ServerEvent, WebhookTest } from './types.ts';

export interface WebhookRequest {
  /** The signing secret, `whsec_...`. */
  secret: string;
  headers: Headers | Record<string, string | string[] | undefined>;
  /** The body exactly as it arrived, before any JSON parsing. */
  body: string | Uint8Array;
}

const TOLERANCE_S = 5 * 60;

/**
 * Checks that a webhook came from Enum and returns its event. Throws if it did
 * not: answer 400 and do nothing else. The same event can arrive twice, so skip
 * an `id` you have already handled.
 */
export async function verifyWebhook({ secret, headers, body }: WebhookRequest): Promise<ServerEvent | WebhookTest> {
  if (!secret) throw new TypeError('Pass the signing secret of this webhook. It starts with whsec_.');
  if (typeof body !== 'string' && !(body instanceof Uint8Array)) {
    throw new TypeError('Pass the raw body, before any JSON parsing. In Express, use express.raw({ type: "application/json" }) on this route.');
  }
  const id = header(headers, 'webhook-id');
  const timestamp = header(headers, 'webhook-timestamp');
  const signatures = header(headers, 'webhook-signature');
  if (!id || !timestamp || !signatures) throw new Error('Not an Enum webhook: signature headers are missing.');
  if (!(Math.abs(Date.now() / 1000 - Number(timestamp)) <= TOLERANCE_S)) {
    throw new Error('Webhook refused: its time is more than 5 minutes off. Check the clock of this machine.');
  }

  const raw = typeof body === 'string' ? new TextEncoder().encode(body) : body;
  const signed = concat(new TextEncoder().encode(`${id}.${timestamp}.`), raw);
  const key = await crypto.subtle.importKey('raw', fromBase64(secret.replace(/^whsec_/, '')), { name: 'HMAC', hash: 'SHA-256' }, false, ['verify']);
  // Two signatures for a day after you replace the secret.
  for (const signature of signatures.split(' ')) {
    const [version, value] = signature.split(',');
    if (version !== 'v1' || !value) continue;
    // Compares in constant time.
    if (await crypto.subtle.verify('HMAC', key, fromBase64(value), signed)) {
      return JSON.parse(new TextDecoder().decode(raw)) as ServerEvent | WebhookTest;
    }
  }
  throw new Error('Webhook refused: the signature does not match. Check the secret, and that the body is the raw text.');
}

function header(headers: WebhookRequest['headers'], name: string): string | undefined {
  if (headers instanceof Headers) return headers.get(name) ?? undefined;
  const value = Object.entries(headers).find(([key]) => key.toLowerCase() === name)?.[1];
  return Array.isArray(value) ? value[0] : value;
}

function fromBase64(text: string): Uint8Array<ArrayBuffer> {
  try {
    return Uint8Array.from(atob(text), (c) => c.charCodeAt(0));
  } catch {
    return new Uint8Array();
  }
}

function concat(a: Uint8Array, b: Uint8Array): Uint8Array<ArrayBuffer> {
  const out = new Uint8Array(a.length + b.length);
  out.set(a);
  out.set(b, a.length);
  return out;
}
