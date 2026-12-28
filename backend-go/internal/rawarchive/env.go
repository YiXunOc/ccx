package rawarchive

import (
	"errors"
	"os"
	"strconv"
	"strings"
	"time"
)

// OpenFromEnvironment is default-off. An explicitly provisioned encrypted
// volume is expected; this service never chooses a general log directory.
func OpenFromEnvironment() (*Store, error) {
	dir := strings.TrimSpace(os.Getenv("CCX_RAW_ARCHIVE_DIR"))
	if dir == "" {
		return nil, nil
	}
	scope := strings.TrimSpace(os.Getenv("CCX_RAW_ARCHIVE_PROTOCOLS"))
	if strings.Trim(scope, " ,\t") == "" {
		return nil, errors.New("archive protocol scope required")
	}
	var max int64
	if text := strings.TrimSpace(os.Getenv("CCX_RAW_ARCHIVE_MAX_MIB")); text != "" {
		n, err := strconv.ParseInt(text, 10, 64)
		if err != nil || n < 1 || n > 1024*1024 {
			return nil, errors.New("invalid archive disk quota")
		}
		max = n << 20
	}
	var ttl time.Duration
	if text := strings.TrimSpace(os.Getenv("CCX_RAW_ARCHIVE_RETENTION")); text != "" {
		n, err := time.ParseDuration(text)
		if err != nil || n < time.Minute {
			return nil, errors.New("invalid archive retention")
		}
		ttl = n
	}
	return Open(Options{Directory: dir, Protocols: scope, MaxBytes: max, Retention: ttl})
}
