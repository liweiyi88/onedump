package sftp

import (
	"os"
	"path"
	"path/filepath"
	"testing"
	"time"

	"github.com/liweiyi88/onedump/fileutil"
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

			assert.NoError(t, sf.rotate(client, tt.keep, true, "20240103000000-dump.sql.gz"))
			assert.Equal(t, "/var/backup", client.dir)
			assert.Equal(t, tt.removed, client.removed)
		})
	}

	t.Run("dumps newer than the stored one are left alone", func(t *testing.T) {
		client := &fakeRotateClient{files: append([]os.FileInfo{fakeFileInfo{name: "99991231235959-dump.sql.gz"}}, files...)}
		sf := &Sftp{Path: "/var/backup/dump.sql"}

		assert.NoError(t, sf.rotate(client, 1, true, "20240103000000-dump.sql.gz"))
		assert.Equal(t, []string{"/var/backup/20240102000000-dump.sql.gz", "/var/backup/20240101000000-dump.sql.gz"}, client.removed)
	})

	t.Run("the cutoff name is taken from a generated remote path", func(t *testing.T) {
		client := &fakeRotateClient{files: files}
		sf := &Sftp{Path: "/var/backup/dump.sql"}

		assert.NoError(t, sf.rotate(client, 1, true, path.Base(remotePath("/var/backup/20240103000000-dump.sql.gz"))))
		assert.Len(t, client.removed, 2)
	})

	t.Run("relative path without a directory", func(t *testing.T) {
		client := &fakeRotateClient{files: files}
		sf := &Sftp{Path: "dump.sql"}

		assert.NoError(t, sf.rotate(client, 1, true, "20240103000000-dump.sql.gz"))
		assert.Equal(t, ".", client.dir)
		assert.Equal(t, []string{"20240102000000-dump.sql.gz", "20240101000000-dump.sql.gz"}, client.removed)
	})

	t.Run("a file that is already gone is not an error", func(t *testing.T) {
		client := &fakeRotateClient{files: files, removeErr: os.ErrNotExist}
		sf := &Sftp{Path: "/var/backup/dump.sql"}

		assert.NoError(t, sf.rotate(client, 1, true, "20240103000000-dump.sql.gz"))
		assert.Len(t, client.removed, 2)
	})
}

func TestRetentionNamespace(t *testing.T) {
	base := &Sftp{SshHost: "host:22", SshUser: "root", Path: "/backup/db.sql"}

	assert.Equal(t, base.RetentionNamespace(true), (&Sftp{SshHost: "host:22", SshUser: "root", Path: "/backup//db.sql.gz"}).RetentionNamespace(false))
	assert.Equal(t, base.RetentionNamespace(false), (&Sftp{SshHost: "host", SshUser: "root", Path: "/backup/db.sql"}).RetentionNamespace(false), "the default port is 22")
	assert.Equal(t, base.RetentionNamespace(false), (&Sftp{SshHost: "HOST:22", SshUser: "root", Path: "/backup/db.sql"}).RetentionNamespace(false), "host names are case-insensitive")
	ipv6 := &Sftp{SshHost: "[::1]:22", SshUser: "root", Path: "/backup/db.sql"}
	assert.Equal(t, ipv6.RetentionNamespace(false), (&Sftp{SshHost: "[0:0:0:0:0:0:0:1]:22", SshUser: "root", Path: "/backup/db.sql"}).RetentionNamespace(false), "equivalent IPv6 literals")
	assert.Equal(t, ipv6.RetentionNamespace(false), (&Sftp{SshHost: "::1", SshUser: "root", Path: "/backup/db.sql"}).RetentionNamespace(false), "an IPv6 literal without a port")
	assert.NotEqual(t, base.RetentionNamespace(false), (&Sftp{SshHost: "host:2222", SshUser: "root", Path: "/backup/db.sql"}).RetentionNamespace(false))
	assert.NotEqual(t, (&Sftp{SshHost: "host:22", SshUser: "root", Path: "/backup"}).RetentionNamespace(false), (&Sftp{SshHost: "host:22", SshUser: "root", Path: "/backup/"}).RetentionNamespace(false), "a trailing slash writes into a different directory")
	assert.NotEqual(t, base.RetentionNamespace(false), (&Sftp{SshHost: "other:22", SshUser: "root", Path: "/backup/db.sql"}).RetentionNamespace(false))
	assert.NotEqual(t, base.RetentionNamespace(false), (&Sftp{SshHost: "host:22", SshUser: "other", Path: "/backup/db.sql"}).RetentionNamespace(false))
}

func TestRemotePath(t *testing.T) {
	assert.Equal(t, "backup/20240101000000-db.sql", remotePath(filepath.Join("backup", "20240101000000-db.sql")))
	assert.Equal(t, "/var/backup/db.sql", remotePath("/var/backup/db.sql"))
}

// The path that Save writes to must be found by the listing in rotate, whatever the client OS separator is.
func TestRotateFindsWrittenPath(t *testing.T) {
	written := remotePath(fileutil.EnsureFileName("backup/dump.sql", false, true))
	dir, name := path.Split(written)

	assert.Equal(t, "backup/", dir)

	client := &fakeRotateClient{files: []os.FileInfo{
		fakeFileInfo{name: name},
		fakeFileInfo{name: "20200101000000-dump.sql"},
	}}

	assert.NoError(t, (&Sftp{Path: "backup/dump.sql"}).rotate(client, 1, false, name))
	assert.Equal(t, "backup", client.dir)
	assert.Equal(t, []string{"backup/20200101000000-dump.sql"}, client.removed)
}
