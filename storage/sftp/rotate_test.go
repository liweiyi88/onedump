package sftp

import (
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

type fakeFileInfo struct {
	name string
	dir  bool
}

func (f fakeFileInfo) Name() string       { return f.name }
func (f fakeFileInfo) Size() int64        { return 0 }
func (f fakeFileInfo) Mode() os.FileMode  { return 0 }
func (f fakeFileInfo) ModTime() time.Time { return time.Time{} }
func (f fakeFileInfo) IsDir() bool        { return f.dir }
func (f fakeFileInfo) Sys() any           { return nil }

type fakeRotateClient struct {
	dir     string
	files   []os.FileInfo
	removed []string

	removeErr error
}

func (f *fakeRotateClient) ReadDir(p string) ([]os.FileInfo, error) {
	f.dir = p
	return f.files, nil
}

func (f *fakeRotateClient) Remove(path string) error {
	f.removed = append(f.removed, path)
	return f.removeErr
}

func TestRotate(t *testing.T) {
	files := []os.FileInfo{
		fakeFileInfo{name: "20240101000000-dump.sql.gz"},
		fakeFileInfo{name: "20240103000000-dump.sql.gz"},
		fakeFileInfo{name: "20240102000000-dump.sql.gz"},
		fakeFileInfo{name: "20240101000000-other.sql.gz"},
		fakeFileInfo{name: "20240101000000-dump.sql.gz.d", dir: true},
	}

	tests := []struct {
		name    string
		keep    int
		removed []string
	}{
		{"fewer dumps than the limit", 5, nil},
		{"exactly the limit", 3, nil},
		{"more dumps than the limit", 1, []string{"/var/backup/20240102000000-dump.sql.gz", "/var/backup/20240101000000-dump.sql.gz"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client := &fakeRotateClient{files: files}
			sf := &Sftp{Path: "/var/backup/dump.sql"}

			assert.NoError(t, sf.rotate(client, tt.keep, true))
			assert.Equal(t, "/var/backup", client.dir)
			assert.Equal(t, tt.removed, client.removed)
		})
	}

	t.Run("relative path without a directory", func(t *testing.T) {
		client := &fakeRotateClient{files: files}
		sf := &Sftp{Path: "dump.sql"}

		assert.NoError(t, sf.rotate(client, 1, true))
		assert.Equal(t, ".", client.dir)
		assert.Equal(t, []string{"20240102000000-dump.sql.gz", "20240101000000-dump.sql.gz"}, client.removed)
	})

	t.Run("a file that is already gone is not an error", func(t *testing.T) {
		client := &fakeRotateClient{files: files, removeErr: os.ErrNotExist}
		sf := &Sftp{Path: "/var/backup/dump.sql"}

		assert.NoError(t, sf.rotate(client, 1, true))
		assert.Len(t, client.removed, 2)
	})
}
