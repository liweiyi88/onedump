package local

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/liweiyi88/onedump/storage"
	"github.com/stretchr/testify/assert"
)

func TestSave(t *testing.T) {
	filename := os.TempDir() + "/test.sql.gz"
	local := &Local{Path: filename}

	expected := "hello"
	reader := strings.NewReader(expected)

	err := local.Save(reader, storage.PathGenerator(true, false))
	assert.Nil(t, err)

	data, err := os.ReadFile(filename)
	assert.Nil(t, err)

	assert.Equal(t, expected, string(data))
	defer func() { assert.NoError(t, os.Remove(filename)) }()
}

func touch(t *testing.T, dir, name string) {
	t.Helper()
	assert.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte("dump"), 0o600))
}

func remaining(t *testing.T, dir string) []string {
	t.Helper()

	entries, err := os.ReadDir(dir)
	assert.NoError(t, err)

	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		names = append(names, entry.Name())
	}

	return names
}

func TestRotate(t *testing.T) {
	dumps := []string{
		"20240101000000-mydb.sql.gz",
		"20240102000000-mydb.sql.gz",
		"20240103000000-mydb.sql.gz",
	}

	setup := func(t *testing.T) (string, *Local) {
		dir := t.TempDir()
		for _, name := range dumps {
			touch(t, dir, name)
		}

		touch(t, dir, "20240101000000-other.sql.gz")
		touch(t, dir, "notes.txt")
		assert.NoError(t, os.Mkdir(filepath.Join(dir, "20240101000000-mydb.sql.gz.d"), 0o700))

		return dir, &Local{Path: filepath.Join(dir, "mydb.sql")}
	}

	written := func(dir string) string { return filepath.Join(dir, "20240103000000-mydb.sql.gz") }

	unrelated := []string{"20240101000000-mydb.sql.gz.d", "20240101000000-other.sql.gz", "notes.txt"}

	t.Run("fewer dumps than the limit", func(t *testing.T) {
		dir, l := setup(t)
		assert.NoError(t, l.Rotate(5, true, written(dir)))
		assert.ElementsMatch(t, append(append([]string{}, dumps...), unrelated...), remaining(t, dir))
	})

	t.Run("exactly the limit", func(t *testing.T) {
		dir, l := setup(t)
		assert.NoError(t, l.Rotate(3, true, written(dir)))
		assert.ElementsMatch(t, append(append([]string{}, dumps...), unrelated...), remaining(t, dir))
	})

	t.Run("more dumps than the limit", func(t *testing.T) {
		dir, l := setup(t)
		assert.NoError(t, l.Rotate(1, true, written(dir)))
		assert.ElementsMatch(t, append([]string{"20240103000000-mydb.sql.gz"}, unrelated...), remaining(t, dir))
	})

	t.Run("dumps newer than the stored one are left alone", func(t *testing.T) {
		dir, l := setup(t)
		touch(t, dir, "20240104000000-mydb.sql.gz")
		touch(t, dir, "99991231235959-mydb.sql.gz")

		assert.NoError(t, l.Rotate(1, true, written(dir)))
		assert.ElementsMatch(t, append([]string{"20240103000000-mydb.sql.gz", "20240104000000-mydb.sql.gz", "99991231235959-mydb.sql.gz"}, unrelated...), remaining(t, dir))
	})

	t.Run("path that only resolves after cleaning", func(t *testing.T) {
		dir, l := setup(t)
		l.Path = dir + string(filepath.Separator) + "missing" + string(filepath.Separator) + ".." + string(filepath.Separator) + "mydb.sql"

		assert.NoError(t, l.Rotate(1, true, written(dir)))
		assert.ElementsMatch(t, append([]string{"20240103000000-mydb.sql.gz"}, unrelated...), remaining(t, dir))
	})

	t.Run("missing directory", func(t *testing.T) {
		l := &Local{Path: filepath.Join(t.TempDir(), "missing", "mydb.sql")}
		assert.Error(t, l.Rotate(1, true, filepath.Join(filepath.Dir(l.Path), "20240103000000-mydb.sql.gz")))
	})
}

func TestDiscard(t *testing.T) {
	dir := t.TempDir()
	touch(t, dir, "20240101000000-db.sql")
	touch(t, dir, "20240102000000-db.sql")

	l := &Local{Path: filepath.Join(dir, "db.sql")}

	assert.NoError(t, l.Discard(filepath.Join(dir, "20240102000000-db.sql")))
	assert.Equal(t, []string{"20240101000000-db.sql"}, remaining(t, dir))

	assert.NoError(t, l.Discard(filepath.Join(dir, "20240102000000-db.sql")), "a missing file is not an error")
}

func TestRetentionNamespace(t *testing.T) {
	assert.Equal(t, (&Local{Path: "/backup/db.sql"}).RetentionNamespace(false), (&Local{Path: "/backup/../backup/db.sql"}).RetentionNamespace(false))
	assert.NotEqual(t, (&Local{Path: "/backup/db.sql"}).RetentionNamespace(false), (&Local{Path: "/backup/db.sql"}).RetentionNamespace(true))
	assert.Equal(t, (&Local{Path: "/backup/db.sql.gz"}).RetentionNamespace(false), (&Local{Path: "/backup/db.sql"}).RetentionNamespace(true))
	assert.NotEqual(t, (&Local{Path: "/backup/db.sql"}).RetentionNamespace(false), (&Local{Path: "/backup/other.sql"}).RetentionNamespace(false))
	assert.NotEqual(t, (&Local{Path: "/backup"}).RetentionNamespace(false), (&Local{Path: "/backup/"}).RetentionNamespace(false), "a trailing separator writes into a different directory")
}

func TestRetentionNamespaceResolvesRelativePaths(t *testing.T) {
	wd, err := os.Getwd()
	assert.NoError(t, err)

	relative := (&Local{Path: filepath.Join("backups", "db.sql")}).RetentionNamespace(false)
	absolute := (&Local{Path: filepath.Join(wd, "backups", "db.sql")}).RetentionNamespace(false)

	assert.Equal(t, absolute, relative)
	assert.NotEqual(t, absolute, (&Local{Path: filepath.Join(wd, "other", "db.sql")}).RetentionNamespace(false))
}

func TestRetentionNamespaceResolvesSymlinkedDirectories(t *testing.T) {
	root := t.TempDir()
	real := filepath.Join(root, "real")
	link := filepath.Join(root, "link")

	assert.NoError(t, os.Mkdir(real, 0o700))

	if err := os.Symlink(real, link); err != nil {
		t.Skipf("symlinks are not available: %v", err)
	}

	assert.Equal(t,
		(&Local{Path: filepath.Join(real, "db.sql")}).RetentionNamespace(false),
		(&Local{Path: filepath.Join(link, "db.sql")}).RetentionNamespace(false),
	)
}
