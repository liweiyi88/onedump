package storage

import (
	"regexp"
	"sort"
)

// Rotator is implemented by storages that can delete old dump files.
type Rotator interface {
	// Rotate keeps the newest `keep` unique dump files next to the configured destination path and deletes the older ones.
	// gzip must match the job's gzip option so the destination file name resolves the same way as it does in Save.
	// written is the path that Save generated for the dump that was just stored. Dumps dated after it are left alone,
	// as they belong to a run that has not completed (or to a file that onedump did not write) and cannot be confirmed as finished dumps.
	Rotate(keep int, gzip bool, written string) error
}

// Discarder is implemented by storages that can delete a single dump file by the path that was generated for Save.
// It is used to remove output of runs that did not complete, so it never counts toward the retention limit.
type Discarder interface {
	// Discard deletes the file at path. A file that does not exist is not an error.
	Discard(path string) error
}

// RetentionNamespacer is implemented by storages that rotate files. Two destinations that return the same namespace for the same gzip option
// share the same retention pool, as they match the same file names in the same location.
type RetentionNamespacer interface {
	RetentionNamespace(gzip bool) string
}

// WrittenNamespacer is implemented by storages that write the configured name unchanged when the unique option is off, and that do not treat
// differently spelled names as the same location (unlike a file system, which cleans the path). WrittenNamespace names that exact location.
type WrittenNamespacer interface {
	WrittenNamespace(gzip bool) string
}

// IsDumpName returns a function that reports whether a file name (without directory) was produced by the unique option for target.
func IsDumpName(target string) func(name string) bool {
	pattern := regexp.MustCompile(`^\d{14}-` + regexp.QuoteMeta(target) + `$`)
	return pattern.MatchString
}

// ExpiredDumps returns the names from the given list of file names that should be deleted so that only the newest `keep` dumps remain.
// target is the destination file name (without directory) after the gzip suffix has been applied.
// Only names produced by the unique option (<yyyymmddhhmmss>-<target>) are considered, so unrelated files are never selected.
// newest is the name of the dump that was just stored. Names that sort after it are neither counted nor deleted, so a run that is still in progress,
// or a file with a timestamp in the future, can never take a retention slot from a completed dump. Nothing is deleted when newest is not a dump name.
func ExpiredDumps(names []string, target string, keep int, newest string) []string {
	isDump := IsDumpName(target)

	if keep <= 0 || !isDump(newest) {
		return nil
	}

	var dumps []string
	for _, name := range names {
		// The timestamp prefix is fixed-width and UTC, and the rest of the name is the same, so lexical order is chronological order.
		if isDump(name) && name <= newest {
			dumps = append(dumps, name)
		}
	}

	if len(dumps) <= keep {
		return nil
	}

	// The timestamp prefix is fixed-width and UTC, so descending lexical order is newest first.
	sort.Sort(sort.Reverse(sort.StringSlice(dumps)))

	return dumps[keep:]
}
