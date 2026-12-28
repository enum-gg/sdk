import type { Server } from './types.ts';

export interface ChartOptions {
  /** 400, 600 or 800 wide. Left out, it is "medium". */
  size?: 'small' | 'medium' | 'large' | undefined;
  /** "dark" unless you say otherwise. "transparent" shows whatever is behind it. Or six hex digits, such as "1a2b3c". */
  background?: 'dark' | 'light' | 'transparent' | (string & {}) | undefined;
  /** The bars. Six hex digits, such as "5865f2". */
  color?: string | undefined;
  hours?: 6 | 12 | 24 | undefined;
  /** The line of text above the bars. On unless you turn it off. */
  title?: boolean | undefined;
  /**
   * Discord keeps a picture for as long as its address is the same, so this
   * changes the address. Left out, it is the current minute. Pass the id of an
   * event to change it only when something happened.
   */
  version?: string | undefined;
}

/**
 * The address of a picture of the last day's players, for an embed or a web
 * page. Enum hosts it and it needs no key. It stops working when the server
 * leaves your project.
 */
export function chartUrl(server: Pick<Server, 'chartUrl'>, options: ChartOptions = {}): string {
  const url = new URL(server.chartUrl);
  const { size, background, color, hours, title, version = Math.floor(Date.now() / 60_000).toString(36) } = options;
  const set = { size, background: background?.replace(/^#/, ''), color: color?.replace(/^#/, ''), hours, title: title === undefined ? undefined : title ? 'on' : 'off', v: version };
  for (const [name, value] of Object.entries(set)) if (value !== undefined) url.searchParams.set(name, String(value));
  return url.href;
}
