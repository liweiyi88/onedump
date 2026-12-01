package storage

import (
	"regexp"
	"sort"
)

// Rotator is implemented by storages that can delete old dump files.
type Rotator interface {
	// Rotate keeps the newest `keep` unique dump files next to the configured destination path and deletes the older ones.
	// gzip must match the job's gzip option so the destination file name resolves the same way as it does in Save.
	Rotate(keep int, gzip bool) error
}

// IsDumpName returns a function that reports whether a file name (without directory) was produced by the unique option for target.
func IsDumpName(target string) func(name string) bool {
	pattern := regexp.MustCompile(`^\d{14}-` + regexp.QuoteMeta(target) + `$`)
	return pattern.MatchString
}

// ExpiredDumps returns the names from the given list of file names that should be deleted so that only the newest `keep` dumps remain.
// target is the destination file name (without directory) after the gzip suffix has been applied.
// Only names produced by the unique option (<yyyymmddhhmmss>-<target>) are considered, so unrelated files are never selected.
func ExpiredDumps(names []string, target string, keep int) []string {
	if keep <= 0 {
		return nil
	}

	isDump := IsDumpName(target)

	var dumps []string
	for _, name := range names {
		if isDump(name) {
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
