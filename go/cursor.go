package enum

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"strings"
)

// CursorStore remembers the last event your program finished, so that a restart
// misses nothing. FileCursor is one. Write your own to keep it in a database.
type CursorStore interface {
	// Load returns "" when nothing was saved yet.
	Load(ctx context.Context) (string, error)
	Save(ctx context.Context, cursor string) error
}

// FileCursor keeps the cursor in a small file. Put it on a disk that survives a
// redeploy, in a folder that exists.
func FileCursor(path string) CursorStore { return fileCursor(path) }

type fileCursor string

func (path fileCursor) Load(context.Context) (string, error) {
	text, err := os.ReadFile(string(path))
	if errors.Is(err, fs.ErrNotExist) {
		return "", nil
	}
	return strings.TrimSpace(string(text)), err
}

// Save writes beside the file and moves it, so a crash cannot leave half a
// cursor.
func (path fileCursor) Save(_ context.Context, cursor string) error {
	beside := string(path) + ".tmp"
	if err := os.WriteFile(beside, []byte(cursor), 0o600); err != nil {
		return err
	}
	return os.Rename(beside, string(path))
}
