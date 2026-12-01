package local

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"strings"

	"github.com/liweiyi88/onedump/fileutil"
	"github.com/liweiyi88/onedump/storage"
)

type Local struct {
	Path string `yaml:"path"`
}

func (local *Local) Save(reader io.Reader, pathGenerator storage.PathGeneratorFunc) (err error) {
	path := pathGenerator(local.Path)

	file, err := os.Create(path)
	if err != nil {
		return fmt.Errorf("failed to create local dump file: %w", err)
	}

	defer func() {
		closeErr := file.Close()
		if closeErr != nil {
			slog.Error("fail to close local dump file", slog.Any("error", closeErr))

			if err == nil {
				err = fmt.Errorf("failed to close local dump file: %w", closeErr)
			}
		}
	}()

	_, err = io.Copy(file, reader)

	if err != nil {
		return fmt.Errorf("failed to save content to the destination: %w", err)
	}

	return nil
}

// Discard deletes a dump file that was written by an incomplete run.
func (local *Local) Discard(path string) error {
	if err := os.Remove(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("failed to delete incomplete local dump file %s: %w", path, err)
	}

	return nil
}

// RetentionNamespace identifies the files that Rotate considers for this destination.
func (local *Local) RetentionNamespace(gzip bool) string {
	dir, target := filepath.Split(fileutil.EnsureFileSuffix(local.Path, gzip))

	// A relative path and the absolute path it resolves to name the same destination, and so do a symlinked directory and its target.
	// A directory that does not exist yet cannot be resolved, and keeps its absolute path.
	dir = filepath.Clean(dir)
	if abs, err := filepath.Abs(dir); err == nil {
		dir = abs

		if resolved, err := filepath.EvalSymlinks(dir); err == nil {
			dir = resolved
		}
	}

	// The target is not cleaned, as a path with a trailing separator writes into a directory of that name instead of next to it.
	sep := string(filepath.Separator)

	return "local:" + strings.TrimSuffix(dir, sep) + sep + target
}

// Rotate deletes the oldest unique dump files in the destination directory, keeping the newest `keep` files.
func (local *Local) Rotate(keep int, gzip bool, written string) error {
	dir, target := filepath.Split(fileutil.EnsureFileSuffix(local.Path, gzip))

	// Clean the directory like filepath.Join does when Save builds the path, so both resolve to the same directory.
	dir = filepath.Clean(dir)

	entries, err := os.ReadDir(dir)
	if err != nil {
		return fmt.Errorf("failed to list local dump directory: %w", err)
	}

	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		if !entry.IsDir() {
			names = append(names, entry.Name())
		}
	}

	for _, name := range storage.ExpiredDumps(names, target, keep, filepath.Base(written)) {
		path := filepath.Join(dir, name)

		slog.Debug("[local] deleting rotated dump file", slog.String("path", path))

		if err := os.Remove(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("failed to delete old local dump file %s: %w", path, err)
		}
	}

	return nil
}
