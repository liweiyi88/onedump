package config

import (
	"errors"
	"fmt"
	"strings"

	"github.com/liweiyi88/onedump/notifier/slack"
	"github.com/liweiyi88/onedump/storage"
	"github.com/liweiyi88/onedump/storage/dropbox"
	"github.com/liweiyi88/onedump/storage/gdrive"
	"github.com/liweiyi88/onedump/storage/local"
	"github.com/liweiyi88/onedump/storage/s3"
	"github.com/liweiyi88/onedump/storage/sftp"
)

const (
	DefaultMaxConcurrentJobs = 10
)

var (
	ErrMissingJobName  = errors.New("job name is required")
	ErrMissingDBDsn    = errors.New("databse dsn is required")
	ErrMissingDBDriver = errors.New("databse driver is required")
	ErrInvalidKeep     = errors.New("keep should not be negative")
	ErrKeepNotUnique   = errors.New("keep requires unique to be true")
	ErrKeepShared      = errors.New("keep cannot be used when another unique job writes to the same destination file name")
	ErrKeepDuplicate   = errors.New("keep cannot be used when a job lists the same destination more than once")
)

type Dump struct {
	MaxJobs  int `yaml:"maxjobs"`
	Notifier struct {
		Slack []*slack.Slack `yaml:"slack"`
	} `yaml:"notifier"`
	Jobs []*Job `yaml:"jobs"`
}

func (dump *Dump) Validate() error {
	var errs error

	if dump.MaxJobs <= 0 {
		return fmt.Errorf("max jobs should be greater than 0, got %d", dump.MaxJobs)
	}

	for _, job := range dump.Jobs {
		err := job.validate()
		if err != nil {
			errs = errors.Join(errs, err)
		}
	}

	return errors.Join(errs, dump.validateRetentionNamespaces())
}

// Rotation matches files by destination and file name only, so it cannot tell jobs apart.
// Reject a job with keep when another unique job writes the same file names to the same destination, as rotation would delete the other job's dumps.
func (dump *Dump) validateRetentionNamespaces() error {
	type owner struct {
		jobs []string
		keep bool
	}

	owners := make(map[string]*owner)
	var order []string
	var errs error

	for _, job := range dump.Jobs {
		if job == nil || !job.Unique {
			continue
		}

		seen := make(map[string]struct{})

		for _, namespace := range job.retentionNamespaces() {
			// Both copies would write the same file, so cleaning up a failed copy could delete the other copy's successful dump.
			if _, duplicate := seen[namespace]; duplicate {
				if job.Keep > 0 {
					errs = errors.Join(errs, fmt.Errorf("%w: job %s lists %s twice", ErrKeepDuplicate, job.Name, namespace))
				}

				continue
			}

			seen[namespace] = struct{}{}

			o, ok := owners[namespace]
			if !ok {
				o = &owner{}
				owners[namespace] = o
				order = append(order, namespace)
			}

			o.jobs = append(o.jobs, job.Name)
			o.keep = o.keep || job.Keep > 0
		}
	}

	for _, namespace := range order {
		o := owners[namespace]
		if o.keep && len(o.jobs) > 1 {
			errs = errors.Join(errs, fmt.Errorf("%w: jobs %s share %s", ErrKeepShared, strings.Join(o.jobs, ", "), namespace))
		}
	}

	return errs
}

// The retention namespaces of the job's storages that support rotation, one per storage.
func (job *Job) retentionNamespaces() []string {
	var namespacers []storage.RetentionNamespacer

	for _, s := range job.Storage.Local {
		if s != nil {
			namespacers = append(namespacers, s)
		}
	}

	for _, s := range job.Storage.S3 {
		if s != nil {
			namespacers = append(namespacers, s)
		}
	}

	for _, s := range job.Storage.Sftp {
		if s != nil {
			namespacers = append(namespacers, s)
		}
	}

	namespaces := make([]string, 0, len(namespacers))
	for _, n := range namespacers {
		namespaces = append(namespaces, n.RetentionNamespace(job.Gzip))
	}

	return namespaces
}

type Job struct {
	Name         string   `yaml:"name"`
	DBDriver     string   `yaml:"dbdriver"`
	DBDriverPath string   `yaml:"driverpath"`
	DBDsn        string   `yaml:"dbdsn"`
	Gzip         bool     `yaml:"gzip"`
	Unique       bool     `yaml:"unique"`
	Keep         int      `yaml:"keep"` // number of newest dumps to keep per destination, 0 (default) disables rotation.
	SshHost      string   `yaml:"sshhost"`
	SshUser      string   `yaml:"sshuser"`
	SshKey       string   `yaml:"sshkey"`
	DumpOptions  []string `yaml:"options"`
	Storage      struct {
		Local   []*local.Local     `yaml:"local"`
		S3      []*s3.S3           `yaml:"s3"`
		GDrive  []*gdrive.GDrive   `yaml:"gdrive"`
		Dropbox []*dropbox.Dropbox `yaml:"dropbox"`
		Sftp    []*sftp.Sftp       `yaml:"sftp"`
	} `yaml:"storage"`
}

type Option func(job *Job)

func WithSshHost(sshHost string) Option {
	return func(job *Job) {
		job.SshHost = sshHost
	}
}

func WithSshUser(sshUser string) Option {
	return func(job *Job) {
		job.SshUser = sshUser
	}
}

func WithGzip(gzip bool) Option {
	return func(job *Job) {
		job.Gzip = gzip
	}
}

func WithDumpOptions(dumpOptions ...string) Option {
	return func(job *Job) {
		job.DumpOptions = dumpOptions
	}
}

func WithSshKey(sshKey string) Option {
	return func(job *Job) {
		job.SshKey = sshKey
	}
}

func NewJob(name, driver, dbDsn string, opts ...Option) *Job {
	job := &Job{
		Name:     name,
		DBDriver: driver,
		DBDsn:    dbDsn,
	}

	for _, opt := range opts {
		opt(job)
	}

	return job
}

func (job Job) validate() error {
	if strings.TrimSpace(job.Name) == "" {
		return ErrMissingJobName
	}

	if strings.TrimSpace(job.DBDsn) == "" {
		return ErrMissingDBDsn
	}

	if strings.TrimSpace(job.DBDriver) == "" {
		return ErrMissingDBDriver
	}

	if job.Keep < 0 {
		return ErrInvalidKeep
	}

	if job.Keep > 0 && !job.Unique {
		return ErrKeepNotUnique
	}

	return nil
}

func (job *Job) ViaSsh() bool {
	if strings.TrimSpace(job.SshHost) != "" && strings.TrimSpace(job.SshUser) != "" && strings.TrimSpace(job.SshKey) != "" {
		return true
	}

	return false
}
