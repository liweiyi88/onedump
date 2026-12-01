//go:build windows

package sftp

import (
	"testing"

	"github.com/liweiyi88/onedump/fileutil"
	"github.com/stretchr/testify/assert"
)

func TestRemotePathWindows(t *testing.T) {
	assert.Equal(t, "backup/db.sql", remotePath(`backup\db.sql`))
	assert.Equal(t, "backup/20240101000000-db.sql", remotePath(`backup\20240101000000-db.sql`))
	assert.NotContains(t, remotePath(fileutil.EnsureFileName("backup/db.sql", true, true)), `\`)
	assert.Equal(t, "sftp:root@host:22:backup/db.sql", (&Sftp{SshHost: "host:22", SshUser: "root", Path: `backup\db.sql`}).RetentionNamespace(false))
}
