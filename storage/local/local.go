package local

import (
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"

	"github.com/liweiyi88/onedump/fileutil"
	"github.com/liweiyi88/onedump/storage"
)

type Local struct {
	Path string `yaml:"path"`
}

func (local *Local) Save(reader io.Reader, pathGenerator storage.PathGeneratorFunc) error {
	path := pathGenerator(local.Path)

	file, err := os.Create(path)
	if err != nil {
		return fmt.Errorf("failed to create local dump file: %w", err)
	}

	defer func() {
		err := file.Close()
		if err != nil {
			slog.Error("fail to close local dump file", slog.Any("error", err))
		}
	}()

	_, err = io.Copy(file, reader)

	if err != nil {
		return fmt.Errorf("failed to save content to the destination: %w", err)
	}

	return nil
}

// Rotate deletes the oldest unique dump files in the destination directory, keeping the newest `keep` files.
func (local *Local) Rotate(keep int, gzip bool) error {
	dir, target := filepath.Split(fileutil.EnsureFileSuffix(local.Path, gzip))

	if dir == "" {
		dir = "."
	}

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

	for _, name := range storage.ExpiredDumps(names, target, keep) {
		path := filepath.Join(dir, name)

		slog.Debug("[local] deleting rotated dump file", slog.String("path", path))

		if err := os.Remove(path); err != nil {
			return fmt.Errorf("failed to delete old local dump file %s: %w", path, err)
		}
	}

	return nil
}
