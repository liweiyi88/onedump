package handler

import (
	"compress/gzip"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"reflect"
	"sync"
	"time"

	"github.com/liweiyi88/onedump/config"
	"github.com/liweiyi88/onedump/dumper"
	"github.com/liweiyi88/onedump/fileutil"
	"github.com/liweiyi88/onedump/jobresult"
	"github.com/liweiyi88/onedump/storage"
)

type JobHandler struct {
	Job *config.Job
}

// Create a new job handler.
func NewJobHandler(job *config.Job) *JobHandler {
	return &JobHandler{
		Job: job,
	}
}

// Pipe readers, writer and closers for fanout the same writer.
func storageReadWriteCloser(count int, compress bool) ([]io.Reader, io.Writer, io.Closer) {
	var prs []io.Reader
	var pws []io.Writer
	var pcs []io.Closer
	for i := 0; i < count; i++ {
		pr, pw := io.Pipe()

		prs = append(prs, pr)

		if compress {
			gw := gzip.NewWriter(pw)
			pws = append(pws, gw)
			pcs = append(pcs, gw)
		} else {
			pws = append(pws, pw)
		}

		// This following append method must not be moved before pcs = append(pcs, gw) if compress is in use as the closer won't be able to close properly.
		// Thus, we put this line here and do not move it to other place.
		pcs = append(pcs, pw)
	}

	return prs, io.MultiWriter(pws...), config.NewMultiCloser(pcs)
}

// Save database dump to different storages.
func (handler *JobHandler) save() error {
	job := handler.Job
	storages := handler.getStorages()

	numberOfStorages := len(storages)

	errCh := make(chan error, numberOfStorages+1)

	dumper, err := handler.getDumper()

	if err != nil {
		return fmt.Errorf("could not get dumper: %v", err)
	}

	if numberOfStorages > 0 {
		// Use pipe to pass content from the database dump to different writer.
		readers, writer, closer := storageReadWriteCloser(numberOfStorages, job.Gzip)

		saved := make([]bool, numberOfStorages)
		paths := make([]string, numberOfStorages)
		dumpFailed := false

		var dumpWg sync.WaitGroup
		dumpWg.Add(1)
		go func() {
			err := dumper.Dump(writer)
			if err != nil {
				dumpFailed = true
				errCh <- err
			}

			// We must call .Done before the closer.Close method
			// writer and readers are connected via pipe and readers wait for the closer.Close to signal EOF so they can finish reading.
			// If we call .Done after close then it will block as dumpWg has not finished yet while readers wait for the EOF signal.
			dumpWg.Done()

			// We must call closer.Close() after the dump call. Then it will signal all readers with proper EOF.
			if closeErr := closer.Close(); closeErr != nil {
				slog.Error("can not close pipe readers and writers", slog.Any("error", closeErr))
			}
		}()

		var readWg sync.WaitGroup
		readWg.Add(numberOfStorages)
		for i, s := range storages {
			storage := s
			go func(i int) {
				defer readWg.Done()

				e := storage.Save(readers[i], handler.stablePathGenerator(&paths[i]))
				if e != nil {
					errCh <- e
					return
				}

				saved[i] = true
			}(i)
		}

		go func() {
			dumpWg.Wait()
			readWg.Wait()
			close(errCh)
		}()

		var allErrors []error

		for err := range errCh {
			allErrors = append(allErrors, err)
		}

		// errCh is only closed after the dump and all saves have finished, so dumpFailed, saved and paths are safe to read here.
		handler.discardIncomplete(dumpFailed, storages, saved, paths)

		if err := handler.rotateSaved(dumpFailed, storages, saved, paths); err != nil {
			allErrors = append(allErrors, err)
		}

		if len(allErrors) > 0 {
			return errors.Join(allErrors...)
		}
	}

	return nil
}

// Returns a path generator that resolves the destination path on the first call and returns the same path on every later call.
// A storage may retry its save (e.g. SFTP resumes an interrupted transfer), and a unique file name carries a timestamp, so a retry must not start a new file:
// the earlier partial file would be left behind, and the resumed content would be appended to a file that lacks the beginning of the dump.
func (handler *JobHandler) stablePathGenerator(resolved *string) storage.PathGeneratorFunc {
	job := handler.Job

	return func(filename string) string {
		if *resolved == "" {
			*resolved = fileutil.EnsureFileName(filename, job.Gzip, job.Unique)
		}

		return *resolved
	}
}

// Delete the output of destinations that did not receive a complete dump, so it cannot take a retention slot from a good backup in a later run.
// Only done when rotation is enabled, as then every run writes a new unique file.
func (handler *JobHandler) discardIncomplete(dumpFailed bool, storages []storage.Storage, saved []bool, paths []string) {
	job := handler.Job

	if job.Keep <= 0 {
		return
	}

	for i, s := range storages {
		if saved[i] && !dumpFailed {
			continue
		}

		discarder, ok := s.(storage.Discarder)
		if !ok || paths[i] == "" {
			continue
		}

		if err := discarder.Discard(paths[i]); err != nil {
			slog.Error("failed to delete the incomplete dump", slog.String("job", job.Name), slog.String("path", paths[i]), slog.Any("error", err))
		}
	}
}

// Rotate the storages that have saved the dump. Nothing is rotated when the dump failed, so a partial dump can never replace good backups.
func (handler *JobHandler) rotateSaved(dumpFailed bool, storages []storage.Storage, saved []bool, paths []string) error {
	if dumpFailed {
		return nil
	}

	var errs error
	for i, s := range storages {
		if !saved[i] {
			continue
		}

		if err := handler.rotate(s, paths[i]); err != nil {
			errs = errors.Join(errs, err)
		}
	}

	return errs
}

// Delete the oldest dumps from a storage after a successful save, when rotation is enabled.
// written is the path of the dump that was just saved, and rotation never touches anything newer than it.
func (handler *JobHandler) rotate(s storage.Storage, written string) error {
	job := handler.Job

	if job.Keep <= 0 {
		return nil
	}

	rotator, ok := s.(storage.Rotator)
	if !ok {
		slog.Warn("backup rotation is not supported by this storage, skipping", slog.String("job", job.Name), slog.String("storage", fmt.Sprintf("%T", s)))
		return nil
	}

	if written == "" {
		return nil
	}

	if err := rotator.Rotate(job.Keep, job.Gzip, written); err != nil {
		return fmt.Errorf("failed to rotate dumps: %w", err)
	}

	return nil
}

// Get all storage structs based on job configuration.
func (handler *JobHandler) getStorages() []storage.Storage {
	var storages []storage.Storage

	v := reflect.ValueOf(handler.Job.Storage)
	for i := 0; i < v.NumField(); i++ {
		field := v.Field(i)
		switch field.Kind() {
		case reflect.Slice:
			for i := 0; i < field.Len(); i++ {
				s, ok := field.Index(i).Interface().(storage.Storage)
				if ok {
					storages = append(storages, s)
				}
			}
		}
	}

	return storages
}

// Get the database dumper.
func (handler *JobHandler) getDumper() (dumper.Dumper, error) {
	job := handler.Job

	switch job.DBDriver {
	case "mysql":
		return dumper.NewMysqlNativeDump(job)
	case "postgresql":
		return dumper.NewPgDump(job)
	case "mysqldump":
		return dumper.NewMysqlDump(job)
	case "pgdump":
		return dumper.NewPgDump(job)
	default:
		return nil, fmt.Errorf("%s is not a supported database driver", job.DBDriver)
	}
}

// Do the job.
func (handler *JobHandler) Do() *jobresult.JobResult {
	start := time.Now()
	result := &jobresult.JobResult{}

	defer func() {
		elapsed := time.Since(start)
		result.Elapsed = elapsed
	}()

	result.JobName = handler.Job.Name

	err := handler.save()
	if err != nil {
		result.Error = fmt.Errorf("failed to store dump file %v", err)
	}

	return result
}
