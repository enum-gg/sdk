import type { ServerEvent } from '@enum-gg/sdk';

// TypeScript knows which data each type of event carries.
export function describe(event: ServerEvent): string {
  const name = event.server.label ?? event.server.name ?? event.server.id;
  switch (event.type) {
    case 'server.offline':
      return event.data.reason === 'sleeping' ? `${name} went to sleep` : `${name} went offline`;
    case 'server.online':
      return `${name} is online`;
    case 'server.map_changed':
      return `${name} is now on ${event.data.current ?? 'an unknown map'}`;
    case 'server.players_changed':
      return `${name} has ${event.data.players} players`;
    default:
      return `${name}: ${event.type}`;
  }
}
