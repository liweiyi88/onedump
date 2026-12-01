package handler

import (
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"golang.org/x/crypto/ssh"

	"github.com/liweiyi88/onedump/config"
	"github.com/liweiyi88/onedump/dumper"
	"github.com/liweiyi88/onedump/fileutil"
	"github.com/liweiyi88/onedump/storage"
	"github.com/liweiyi88/onedump/storage/dropbox"
	"github.com/liweiyi88/onedump/storage/gdrive"
	"github.com/liweiyi88/onedump/storage/local"
	"github.com/liweiyi88/onedump/storage/s3"
	"github.com/liweiyi88/onedump/testutils"
	"github.com/stretchr/testify/assert"
)

var testDBDsn = "root@tcp(127.0.0.1:3306)/dump_test"

func TestGenerateCacheFileName(t *testing.T) {
	expectedLen := 5
	name := fileutil.GenerateRandomName(expectedLen)

	actualLen := len([]rune(name))
	assert.Equal(t, expectedLen, actualLen)
}

func TestDo(t *testing.T) {
	assert := assert.New(t)
	privateKey, err := testutils.GenerateRSAPrivateKey()
	assert.Nil(err)

	jobs := make([]*config.Job, 0, 1)
	sshJob := config.NewJob("ssh", "mysqldump", testDBDsn, config.WithSshHost("127.0.0.1:20002"), config.WithSshUser("root"), config.WithSshKey(privateKey))
	localStorages := make([]*local.Local, 0)

	dir, _ := os.Getwd()
	dumpFile := dir + "/hello.sql"

	t.Logf("dump file: %s", dumpFile)

	localStorages = append(localStorages, &local.Local{Path: dumpFile})

	sshJob.Storage.Local = localStorages

	jobs = append(jobs, sshJob)
	onedump := config.Dump{Jobs: jobs}

	// An SSH server is represented by a ServerConfig, which holds
	// certificate details and handles authentication of ServerConns.
	sshConfig := &ssh.ServerConfig{
		PublicKeyCallback: func(c ssh.ConnMetadata, pubKey ssh.PublicKey) (*ssh.Permissions, error) {
			return &ssh.Permissions{
				// Record the public key used for authentication.
				Extensions: map[string]string{
					"pubkey-fp": ssh.FingerprintSHA256(pubKey),
				},
			}, nil
		},
	}

	private, err := ssh.ParsePrivateKey([]byte(privateKey))
	assert.Nil(err)

	sshConfig.AddHostKey(private)

	// Once a ServerConfig has been configured, connections can be
	// accepted.
	listener, err := net.Listen("tcp", "0.0.0.0:20002")
	assert.Nil(err)

	finishCh := make(chan struct{}, len(onedump.Jobs))
	go func(onedump config.Dump) {
		for _, job := range onedump.Jobs {
			NewJobHandler(job).Do()
		}

		finishCh <- struct{}{}
	}(onedump)

	nConn, err := listener.Accept()
	assert.Nil(err)

	// Before use, a handshake must be performed on the incoming
	// net.Conn.
	conn, chans, reqs, err := ssh.NewServerConn(nConn, sshConfig)
	assert.Nil(err)
	t.Logf("logged in with key %s", conn.Permissions.Extensions["pubkey-fp"])

	// The incoming Request channel must be serviced.
	go ssh.DiscardRequests(reqs)

	// Service the incoming Channel channel.
	newChannel := <-chans
	// Channels have a type, depending on the application level
	// protocol intended. In the case of a shell, the type is
	// "session" and ServerShell may be used to present a simple
	// terminal interface.
	if newChannel.ChannelType() != "session" {
		assert.NoError(newChannel.Reject(ssh.UnknownChannelType, "unknown channel type"))
		t.Fatal("unknown channel type")
	}

	channel, requests, err := newChannel.Accept()
	assert.Nil(err)

	req := <-requests
	assert.NoError(req.Reply(true, nil))

	_, err = channel.Write([]byte("ssh dump"))
	assert.Nil(err)

	_, err = channel.SendRequest("exit-status", false, []byte{0, 0, 0, 0})
	assert.Nil(err)

	err = channel.Close()
	assert.Nil(err)

	<-finishCh
	if _, err := os.Stat(dumpFile); errors.Is(err, os.ErrNotExist) {
		t.Error("dump file does not existed")
	} else {
		err := os.Remove(dumpFile)
		assert.Nil(err)
	}
}

func TestGetStorages(t *testing.T) {
	localStore := local.Local{Path: "db_backup/onedump.sql"}
	s3 := s3.NewS3("mybucket", "key", "", "", "", "")
	gdrive := &gdrive.GDrive{
		FileName: "mydump",
		FolderId: "",
	}

	dropbox := &dropbox.Dropbox{
		RefreshToken: "token",
	}

	job := &config.Job{}
	job.Storage.Local = append(job.Storage.Local, &localStore)
	job.Storage.S3 = append(job.Storage.S3, s3)
	job.Storage.GDrive = append(job.Storage.GDrive, gdrive)
	job.Storage.Dropbox = append(job.Storage.Dropbox, dropbox)

	jobHandler := NewJobHandler(job)

	assert.Len(t, jobHandler.getStorages(), 4)
}

func TestEnsureFileSuffix(t *testing.T) {
	gzip := fileutil.EnsureFileSuffix("test.sql", true)
	assert.Equal(t, "test.sql.gz", gzip)

	sql := fileutil.EnsureFileSuffix("test.sql.gz", true)
	assert.Equal(t, "test.sql.gz", sql)
}

func TestGetDumper(t *testing.T) {
	assert := assert.New(t)
	job := &config.Job{}
	jobHandler := NewJobHandler(job)

	_, err := jobHandler.getDumper()
	assert.NotNil(err)

	job.DBDriver = "mysqldump"
	r, err := jobHandler.getDumper()
	assert.Nil(err)

	if _, ok := r.(*dumper.MysqlDump); !ok {
		t.Errorf("expect exec dumper, but got type: %T", r)
	}

	job.DBDriver = "postgresql"
	job.SshHost = "localhost"
	job.SshUser = "admin"
	job.SshKey = "ssh key"
	r, err = jobHandler.getDumper()
	assert.Nil(err)

	if _, ok := r.(*dumper.PgDump); !ok {
		t.Errorf("expect ssh dumper, but got type: %T", r)
	}
}

type fakeRotateStorage struct {
	keep    int
	gzip    bool
	calls   int
	written string
	rotateE error
}

func (f *fakeRotateStorage) Save(reader io.Reader, pathGenerator storage.PathGeneratorFunc) error {
	return nil
}

func (f *fakeRotateStorage) Rotate(keep int, gzip bool, written string) error {
	f.calls++
	f.written = written
	f.keep = keep
	f.gzip = gzip
	return f.rotateE
}

func TestRotate(t *testing.T) {
	t.Run("disabled by default", func(t *testing.T) {
		s := &fakeRotateStorage{}
		job := config.NewJob("job", "mysql", testDBDsn)

		assert.NoError(t, NewJobHandler(job).rotate(s, "20240101000000-db.sql"))
		assert.Equal(t, 0, s.calls)
	})

	t.Run("rotates with the job settings", func(t *testing.T) {
		s := &fakeRotateStorage{}
		job := config.NewJob("job", "mysql", testDBDsn, config.WithGzip(true))
		job.Unique = true
		job.Keep = 3

		assert.NoError(t, NewJobHandler(job).rotate(s, "20240101000000-db.sql"))
		assert.Equal(t, 1, s.calls)
		assert.Equal(t, 3, s.keep)
		assert.True(t, s.gzip)
		assert.Equal(t, "20240101000000-db.sql", s.written)
	})

	t.Run("does not rotate without the path of the saved dump", func(t *testing.T) {
		s := &fakeRotateStorage{}
		job := config.NewJob("job", "mysql", testDBDsn)
		job.Unique = true
		job.Keep = 3

		assert.NoError(t, NewJobHandler(job).rotate(s, ""))
		assert.Equal(t, 0, s.calls)
	})

	t.Run("returns rotation errors", func(t *testing.T) {
		s := &fakeRotateStorage{rotateE: errors.New("boom")}
		job := config.NewJob("job", "mysql", testDBDsn)
		job.Unique = true
		job.Keep = 1

		assert.ErrorContains(t, NewJobHandler(job).rotate(s, "20240101000000-db.sql"), "boom")
	})

	t.Run("skips storages that do not support rotation", func(t *testing.T) {
		job := config.NewJob("job", "mysql", testDBDsn)
		job.Unique = true
		job.Keep = 1

		assert.NoError(t, NewJobHandler(job).rotate(&gdrive.GDrive{}, "20240101000000-db.sql"))
	})
}

func TestRotateSaved(t *testing.T) {
	newJob := func() *config.Job {
		job := config.NewJob("job", "mysql", testDBDsn)
		job.Unique = true
		job.Keep = 2

		return job
	}

	t.Run("rotates only storages that saved", func(t *testing.T) {
		saved, failed := &fakeRotateStorage{}, &fakeRotateStorage{}

		err := NewJobHandler(newJob()).rotateSaved(false, []storage.Storage{saved, failed}, []bool{true, false}, []string{"saved", "failed"})

		assert.NoError(t, err)
		assert.Equal(t, 1, saved.calls)
		assert.Equal(t, "saved", saved.written)
		assert.Equal(t, 0, failed.calls)
	})

	t.Run("does not rotate when the dump failed", func(t *testing.T) {
		s := &fakeRotateStorage{}

		err := NewJobHandler(newJob()).rotateSaved(true, []storage.Storage{s}, []bool{true}, []string{"a"})

		assert.NoError(t, err)
		assert.Equal(t, 0, s.calls)
	})

	t.Run("collects rotation errors", func(t *testing.T) {
		s := &fakeRotateStorage{rotateE: errors.New("boom")}

		err := NewJobHandler(newJob()).rotateSaved(false, []storage.Storage{s}, []bool{true}, []string{"a"})

		assert.ErrorContains(t, err, "boom")
	})
}

type fakeDiscardStorage struct {
	fakeRotateStorage
	discarded []string
	discardE  error
}

func (f *fakeDiscardStorage) Discard(path string) error {
	f.discarded = append(f.discarded, path)
	return f.discardE
}

func TestDiscardIncomplete(t *testing.T) {
	newJob := func(keep int) *config.Job {
		job := config.NewJob("job", "mysql", testDBDsn)
		job.Unique = true
		job.Keep = keep

		return job
	}

	t.Run("discards the file when the dump failed", func(t *testing.T) {
		s := &fakeDiscardStorage{}

		NewJobHandler(newJob(2)).discardIncomplete(true, []storage.Storage{s}, []bool{true}, []string{"a/20240101000000-db.sql"})

		assert.Equal(t, []string{"a/20240101000000-db.sql"}, s.discarded)
	})

	t.Run("discards only the storages that failed to save", func(t *testing.T) {
		ok, failed := &fakeDiscardStorage{}, &fakeDiscardStorage{}

		NewJobHandler(newJob(2)).discardIncomplete(false, []storage.Storage{ok, failed}, []bool{true, false}, []string{"ok", "failed"})

		assert.Empty(t, ok.discarded)
		assert.Equal(t, []string{"failed"}, failed.discarded)
	})

	t.Run("keeps files of a successful run", func(t *testing.T) {
		s := &fakeDiscardStorage{}

		NewJobHandler(newJob(2)).discardIncomplete(false, []storage.Storage{s}, []bool{true}, []string{"a"})

		assert.Empty(t, s.discarded)
	})

	t.Run("does nothing when rotation is disabled", func(t *testing.T) {
		s := &fakeDiscardStorage{}

		NewJobHandler(newJob(0)).discardIncomplete(true, []storage.Storage{s}, []bool{false}, []string{"a"})

		assert.Empty(t, s.discarded)
	})

	t.Run("skips storages without a generated path or discard support", func(t *testing.T) {
		s := &fakeDiscardStorage{}

		NewJobHandler(newJob(2)).discardIncomplete(true, []storage.Storage{s, &fakeRotateStorage{}}, []bool{false, false}, []string{"", "b"})

		assert.Empty(t, s.discarded)
	})

	t.Run("keeps going when a discard fails", func(t *testing.T) {
		first, second := &fakeDiscardStorage{discardE: errors.New("boom")}, &fakeDiscardStorage{}

		NewJobHandler(newJob(2)).discardIncomplete(true, []storage.Storage{first, second}, []bool{true, true}, []string{"a", "b"})

		assert.Equal(t, []string{"b"}, second.discarded)
	})

	t.Run("a discarded failed dump does not displace good backups", func(t *testing.T) {
		dir := t.TempDir()
		for _, name := range []string{"20240101000000-db.sql", "20240102000000-db.sql", "20240103000000-db.sql"} {
			assert.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte("dump"), 0o600))
		}

		l := &local.Local{Path: filepath.Join(dir, "db.sql")}
		job := newJob(2)

		// The Jan 3 dump failed and its partial file is discarded, then the Jan 4 run succeeds and rotates.
		NewJobHandler(job).discardIncomplete(true, []storage.Storage{l}, []bool{true}, []string{filepath.Join(dir, "20240103000000-db.sql")})
		assert.NoError(t, os.WriteFile(filepath.Join(dir, "20240104000000-db.sql"), []byte("dump"), 0o600))
		assert.NoError(t, l.Rotate(job.Keep, false, filepath.Join(dir, "20240104000000-db.sql")))

		entries, err := os.ReadDir(dir)
		assert.NoError(t, err)

		var names []string
		for _, e := range entries {
			names = append(names, e.Name())
		}

		assert.Equal(t, []string{"20240102000000-db.sql", "20240104000000-db.sql"}, names)
	})
}

func TestStablePathGenerator(t *testing.T) {
	job := config.NewJob("job", "mysql", testDBDsn)
	job.Unique = true

	var resolved string
	generate := NewJobHandler(job).stablePathGenerator(&resolved)

	first := generate("backup/db.sql")
	assert.Equal(t, first, resolved)

	// A retry after the timestamp second has changed must still use the first path.
	time.Sleep(time.Until(time.Now().Truncate(time.Second).Add(time.Second + 50*time.Millisecond)))

	assert.Equal(t, first, generate("backup/db.sql"))
	assert.NotEqual(t, first, fileutil.EnsureFileName("backup/db.sql", job.Gzip, job.Unique), "the unique name must have moved on")
}
