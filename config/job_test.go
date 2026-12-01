package config

import (
	"errors"
	"testing"
	"time"

	"github.com/liweiyi88/onedump/jobresult"
	"github.com/liweiyi88/onedump/storage/local"
	"github.com/liweiyi88/onedump/storage/s3"
	"github.com/liweiyi88/onedump/storage/sftp"
	"github.com/stretchr/testify/assert"
)

var testDBDsn = "root@tcp(127.0.0.1:3306)/dump_test"

func TestWithSshHost(t *testing.T) {
	job := NewJob("job", "mysql", testDBDsn, WithSshHost("localhost"))
	assert.Equal(t, "localhost", job.SshHost)
}

func TestWithSshUser(t *testing.T) {
	job := NewJob("job", "mysql", testDBDsn, WithSshUser("root"))
	assert.Equal(t, "root", job.SshUser)
}

func TestWithGzip(t *testing.T) {
	job := NewJob("job", "mysql", testDBDsn, WithGzip(true))
	assert.True(t, job.Gzip)
}

func TestWithSshKey(t *testing.T) {
	job := NewJob("job", "mysql", testDBDsn, WithSshKey("ssh key"))
	assert.Equal(t, "ssh key", job.SshKey)
}

func TestValidateDump(t *testing.T) {
	assert := assert.New(t)

	jobs := make([]*Job, 0)
	job1 := NewJob(
		"job1",
		"mysql",
		testDBDsn,
		WithGzip(true),
		WithDumpOptions("--skip-comments"),
		WithSshKey("====privatekey===="),
		WithSshUser("root"),
		WithSshHost("localhost"),
	)
	jobs = append(jobs, job1)

	dump := Dump{MaxJobs: DefaultMaxConcurrentJobs, Jobs: jobs}

	err := dump.Validate()
	assert.Nil(err)

	job2 := NewJob("", "mysql", "")
	jobs = append(jobs, job2)
	dump.Jobs = jobs
	err = dump.Validate()
	assert.ErrorIs(err, ErrMissingJobName)

	job3 := NewJob("job3", "mysql", "")
	jobs = append(jobs, job3)
	dump.Jobs = jobs
	err = dump.Validate()
	assert.ErrorIs(err, ErrMissingDBDsn)

	job4 := NewJob("job3", "", testDBDsn)
	jobs = append(jobs, job4)
	dump.Jobs = jobs
	err = dump.Validate()

	assert.ErrorIs(err, ErrMissingDBDriver)
}

func TestResultString(t *testing.T) {
	assert := assert.New(t)
	r1 := &jobresult.JobResult{
		JobName: "job1",
		Elapsed: time.Second,
	}

	s := r1.String()
	assert.Equal("job1 succeeded, it took 1s", s)

	r2 := &jobresult.JobResult{
		Error:   errors.New("test err"),
		JobName: "job1",
		Elapsed: time.Second,
	}

	s = r2.String()
	assert.Equal("job1 failed, it took 1s with error: test err", s)
}

func TestViaSsh(t *testing.T) {
	assert := assert.New(t)
	job := &Job{}
	assert.False(job.ViaSsh())

	job.SshHost = "mydump.com"
	job.SshUser = "admin"
	job.SshKey = "my-ssh-key"

	assert.True(job.ViaSsh())
}

func TestValidateKeep(t *testing.T) {
	newDump := func(unique bool, keep int) *Dump {
		job := NewJob("job", "mysql", testDBDsn)
		job.Unique = unique
		job.Keep = keep

		return &Dump{MaxJobs: DefaultMaxConcurrentJobs, Jobs: []*Job{job}}
	}

	assert.NoError(t, newDump(false, 0).Validate(), "keep is disabled by default")
	assert.NoError(t, newDump(true, 0).Validate())
	assert.NoError(t, newDump(true, 3).Validate())
	assert.ErrorIs(t, newDump(true, -1).Validate(), ErrInvalidKeep)
	assert.ErrorIs(t, newDump(false, 3).Validate(), ErrKeepNotUnique)
}

func TestValidateKeepSharedDestination(t *testing.T) {
	newJob := func(name, path string, keep int, gzip bool) *Job {
		job := NewJob(name, "mysql", testDBDsn, WithGzip(gzip))
		job.Unique = true
		job.Keep = keep
		job.Storage.Local = []*local.Local{{Path: path}}

		return job
	}

	validate := func(jobs ...*Job) error {
		return (&Dump{MaxJobs: DefaultMaxConcurrentJobs, Jobs: jobs}).Validate()
	}

	assert.NoError(t, validate(newJob("a", "/backup/db.sql", 2, false), newJob("b", "/backup/other.sql", 2, false)), "distinct file names")
	assert.NoError(t, validate(newJob("a", "/backup/db.sql", 2, false), newJob("b", "/other/db.sql", 2, false)), "distinct directories")
	assert.NoError(t, validate(newJob("a", "/backup/db.sql", 2, true), newJob("b", "/backup/db.sql", 2, false)), "gzip changes the file name")
	assert.NoError(t, validate(newJob("a", "/backup/db.sql", 0, false), newJob("b", "/backup/db.sql", 0, false)), "no rotation")

	err := validate(newJob("a", "/backup/db.sql", 2, false), newJob("b", "/backup//db.sql", 0, false))
	assert.ErrorIs(t, err, ErrKeepShared)
	assert.ErrorContains(t, err, "a, b")

	assert.ErrorIs(t, validate(newJob("a", "/backup/db.sql", 1, false), newJob("b", "/backup/db.sql", 3, false)), ErrKeepShared)

	nonUnique := newJob("b", "/backup/db.sql", 0, false)
	nonUnique.Unique = false
	assert.NoError(t, validate(newJob("a", "/backup/db.sql", 2, false), nonUnique), "a non-unique file name that is the same as the target is not a dump name")

	literal := func(path string) *Job {
		job := newJob("b", path, 0, false)
		job.Unique = false

		return job
	}

	err = validate(newJob("a", "/backup/db.sql", 2, false), literal("/backup/20240101000000-db.sql"))
	assert.ErrorIs(t, err, ErrKeepMatchesFile, "a non-unique file name that looks like a dump of a rotated job")
	assert.ErrorContains(t, err, "job b")
	assert.NoError(t, validate(newJob("a", "/backup/db.sql", 0, false), literal("/backup/20240101000000-db.sql")), "no rotation")
	assert.NoError(t, validate(newJob("a", "/backup/db.sql", 2, false), literal("/other/20240101000000-db.sql")), "another directory")
	assert.NoError(t, validate(newJob("a", "/backup/db.sql", 2, false), literal("/backup/20240101000000-other.sql")), "another file name")
	assert.NoError(t, validate(newJob("a", "/backup/db.sql", 2, false), literal("/backup/2024-db.sql")), "not a timestamp")

	s3Key := func(name, key string, keep int) *Job {
		job := NewJob(name, "mysql", testDBDsn)
		job.Unique = keep > 0
		job.Keep = keep
		job.Storage.S3 = []*s3.S3{{Bucket: "bucket", Key: key}}

		return job
	}

	assert.ErrorIs(t, validate(s3Key("a", "backup/db.sql", 2), s3Key("b", "backup/20240101000000-db.sql", 0)), ErrKeepMatchesFile)
	assert.NoError(t, validate(s3Key("a", "backup/db.sql", 2), s3Key("b", "backup//20240101000000-db.sql", 0)), "S3 keys are not cleaned, so this is a different key")

	sameJob := newJob("a", "/backup/db.sql", 2, false)
	sameJob.Storage.Local = append(sameJob.Storage.Local, &local.Local{Path: "/backup/db.sql"})
	assert.ErrorIs(t, validate(sameJob), ErrKeepDuplicate, "one job listing a destination twice")

	sameJobNoKeep := newJob("a", "/backup/db.sql", 0, false)
	sameJobNoKeep.Storage.Local = append(sameJobNoKeep.Storage.Local, &local.Local{Path: "/backup/db.sql"})
	assert.NoError(t, validate(sameJobNoKeep), "nothing is cleaned up without keep")

	sftpJob := func(name, host string) *Job {
		job := NewJob(name, "mysql", testDBDsn)
		job.Unique = true
		job.Keep = 2
		job.Storage.Sftp = []*sftp.Sftp{{SshHost: host, SshUser: "root", Path: "/backup/db.sql"}}

		return job
	}

	assert.NoError(t, validate(sftpJob("a", "host1:22"), sftpJob("b", "host2:22")), "different hosts")
	assert.ErrorIs(t, validate(sftpJob("a", "host1:22"), sftpJob("b", "host1:22")), ErrKeepShared)

	s3Job := func(name, bucket string) *Job {
		job := NewJob(name, "mysql", testDBDsn)
		job.Unique = true
		job.Keep = 2
		job.Storage.S3 = []*s3.S3{{Bucket: bucket, Key: "backup/db.sql"}}

		return job
	}

	assert.NoError(t, validate(s3Job("a", "bucket1"), s3Job("b", "bucket2")), "different buckets")
	assert.ErrorIs(t, validate(s3Job("a", "bucket1"), s3Job("b", "bucket1")), ErrKeepShared)
}
