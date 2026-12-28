/** Remembers the last event your bot finished, so a restart misses nothing. */
export interface CursorStore {
  load(): Promise<string | null>;
  save(cursor: string): Promise<void>;
}

/** Keeps the cursor in a small file. Put it on a disk that survives a redeploy. */
export function fileCursor(path: string): CursorStore {
  return {
    async load() {
      const { readFile } = await import('node:fs/promises');
      try {
        return (await readFile(path, 'utf8')).trim() || null;
      } catch (err) {
        if ((err as { code?: string }).code === 'ENOENT') return null;
        throw err;
      }
    },
    async save(cursor) {
      const { rename, writeFile } = await import('node:fs/promises');
      // Written beside it and moved, so a crash cannot leave half a cursor.
      await writeFile(`${path}.tmp`, cursor);
      await rename(`${path}.tmp`, path);
    },
  };
}
