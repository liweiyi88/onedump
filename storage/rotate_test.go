package storage

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestExpiredDumps(t *testing.T) {
	target := "mydb.sql.gz"

	t.Run("fewer dumps than the limit", func(t *testing.T) {
		names := []string{"20240101000000-mydb.sql.gz", "20240102000000-mydb.sql.gz"}
		assert.Empty(t, ExpiredDumps(names, target, 3))
	})

	t.Run("exactly the limit", func(t *testing.T) {
		names := []string{"20240101000000-mydb.sql.gz", "20240102000000-mydb.sql.gz", "20240103000000-mydb.sql.gz"}
		assert.Empty(t, ExpiredDumps(names, target, 3))
	})

	t.Run("more dumps than the limit", func(t *testing.T) {
		names := []string{
			"20240102000000-mydb.sql.gz",
			"20240104000000-mydb.sql.gz",
			"20240101000000-mydb.sql.gz",
			"20240103000000-mydb.sql.gz",
		}

		assert.Equal(t, []string{"20240102000000-mydb.sql.gz", "20240101000000-mydb.sql.gz"}, ExpiredDumps(names, target, 2))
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

		assert.Equal(t, []string{"20240101000000-mydb.sql.gz"}, ExpiredDumps(names, target, 1))
	})

	t.Run("a non positive limit deletes nothing", func(t *testing.T) {
		names := []string{"20240101000000-mydb.sql.gz"}
		assert.Empty(t, ExpiredDumps(names, target, 0))
		assert.Empty(t, ExpiredDumps(names, target, -1))
	})
}
