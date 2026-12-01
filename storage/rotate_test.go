package storage

import (
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
)

func newest(names []string) string {
	return slices.Max(names)
}

func TestExpiredDumps(t *testing.T) {
	target := "mydb.sql.gz"

	t.Run("fewer dumps than the limit", func(t *testing.T) {
		names := []string{"20240101000000-mydb.sql.gz", "20240102000000-mydb.sql.gz"}
		assert.Empty(t, ExpiredDumps(names, target, 3, newest(names)))
	})

	t.Run("exactly the limit", func(t *testing.T) {
		names := []string{"20240101000000-mydb.sql.gz", "20240102000000-mydb.sql.gz", "20240103000000-mydb.sql.gz"}
		assert.Empty(t, ExpiredDumps(names, target, 3, newest(names)))
	})

	t.Run("more dumps than the limit", func(t *testing.T) {
		names := []string{
			"20240102000000-mydb.sql.gz",
			"20240104000000-mydb.sql.gz",
			"20240101000000-mydb.sql.gz",
			"20240103000000-mydb.sql.gz",
		}

		assert.Equal(t, []string{"20240102000000-mydb.sql.gz", "20240101000000-mydb.sql.gz"}, ExpiredDumps(names, target, 2, "20240104000000-mydb.sql.gz"))
	})

	t.Run("ignores files that are not dumps of the target", func(t *testing.T) {
		names := []string{
			"20240101000000-mydb.sql.gz",
			"20240102000000-mydb.sql.gz",
			"20240103000000-other.sql.gz",
			"20240103000000-mydb.sql",
			"mydb.sql.gz",
			"notes.txt",
			"20240103000000-mydb.sql.gz.bak",
			"20240103000000-xmydb.sql.gz",
		}

		assert.Equal(t, []string{"20240101000000-mydb.sql.gz"}, ExpiredDumps(names, target, 1, "20240103000000-mydb.sql.gz"))
	})

	t.Run("a non positive limit deletes nothing", func(t *testing.T) {
		names := []string{"20240101000000-mydb.sql.gz"}
		assert.Empty(t, ExpiredDumps(names, target, 0, "20240101000000-mydb.sql.gz"))
		assert.Empty(t, ExpiredDumps(names, target, -1, "20240101000000-mydb.sql.gz"))
	})

	t.Run("dumps newer than the stored one are neither counted nor deleted", func(t *testing.T) {
		names := []string{
			"20240101000000-mydb.sql.gz",
			"20240102000000-mydb.sql.gz",
			"20240103000000-mydb.sql.gz",
			"20240104000000-mydb.sql.gz", // still being written by an overlapping run
			"99991231235959-mydb.sql.gz", // not written by this run
		}

		assert.Equal(t, []string{"20240101000000-mydb.sql.gz"}, ExpiredDumps(names, target, 2, "20240103000000-mydb.sql.gz"))
		assert.Empty(t, ExpiredDumps(names, target, 3, "20240103000000-mydb.sql.gz"))
	})

	t.Run("nothing is deleted unless the stored dump is a dump name", func(t *testing.T) {
		names := []string{"20240101000000-mydb.sql.gz", "20240102000000-mydb.sql.gz", "20240103000000-mydb.sql.gz"}

		assert.Empty(t, ExpiredDumps(names, target, 1, ""))
		assert.Empty(t, ExpiredDumps(names, target, 1, "mydb.sql.gz"))
		assert.Empty(t, ExpiredDumps(names, target, 1, "20240103000000-other.sql.gz"))
	})
}
