// An API made of one HTTP server, for the tests here.
import { createServer, type Server as HttpServer } from 'node:http';
import type { AddressInfo } from 'node:net';
import type { TestContext } from 'node:test';
import { WebSocketServer, type WebSocket as Socket } from 'ws';
import { EnumClient, type EventStream } from '../src/index.ts';

export const id = (n: number) => 'evt_' + n.toString(36).padStart(13, '0');
export const event = (n: number) => ({
  type: 'event',
  event: { id: id(n), type: 'server.map_changed', occurredAt: '', recordedAt: '', projectId: 'p', server: { id: 's', label: null, name: 'S' }, data: { previous: null, current: `m${n}` } },
});

export type Subscribe = { servers: string[] | null; after: string | null };

export async function api(t: TestContext, onSubscribe: (socket: Socket, message: Subscribe, connection: number) => void, rest: { status: number; reads?: number; body: string | ((url: string) => string); mute?: boolean; retryAfter?: number } = { status: 200, body: '{}' }) {
  const http: HttpServer = createServer((req, res) => {
    if (rest.mute) return; // accepts the connection and never answers
    res.writeHead(rest.reads ?? rest.status, { 'Content-Type': 'application/json', 'Retry-After': String(rest.retryAfter ?? 60) });
    res.end(typeof rest.body === 'string' ? rest.body : rest.body(req.url ?? ''));
  });
  const seen: { auth: string | undefined }[] = [];
  const wss = new WebSocketServer({ noServer: true });
  http.on('upgrade', (req, socket, head) => {
    if (rest.mute) return;
    seen.push({ auth: req.headers.authorization });
    if (rest.status !== 200) return socket.end(`HTTP/1.1 ${rest.status} Refused\r\n\r\n`);
    const connection = seen.length;
    wss.handleUpgrade(req, socket, head, (ws) => ws.on('message', (raw) => onSubscribe(ws, JSON.parse(String(raw)) as Subscribe, connection)));
  });
  await new Promise<void>((resolve) => http.listen(0, '127.0.0.1', resolve));
  t.after(() => {
    for (const ws of wss.clients) ws.terminate();
    http.close();
    http.closeAllConnections();
  });
  const client = new EnumClient({ key: 'enum_test', baseUrl: `http://127.0.0.1:${(http.address() as AddressInfo).port}` });
  return { client, seen };
}

export const send = (ws: Socket, ...messages: unknown[]) => messages.forEach((m) => ws.send(JSON.stringify(m)));

export function until(check: () => boolean): Promise<void> {
  return new Promise((resolve, reject) => {
    const end = Date.now() + 8000;
    const poll = setInterval(() => {
      if (!check() && Date.now() < end) return;
      clearInterval(poll);
      check() ? resolve() : reject(new Error('timed out'));
    }, 5);
  });
}

export async function closing(t: TestContext, stream: EventStream) {
  t.after(() => stream.close());
  await stream.connect();
}
