package rawarchive

import (
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

// CollectionOptions reads storage settings only. The application switch owns
// admission; environment variables must not independently enable capture.
func CollectionOptions(defaultDir string) (Options, error) {
	opts := Options{Directory: defaultDir, Protocols: "*"}
	if dir := strings.TrimSpace(os.Getenv("CCX_RAW_ARCHIVE_DIR")); dir != "" {
		opts.Directory = dir
	}
	if !filepath.IsAbs(opts.Directory) {
		return Options{}, errors.New("absolute archive directory required")
	}
	if text := strings.TrimSpace(os.Getenv("CCX_RAW_ARCHIVE_MAX_MIB")); text != "" {
		n, err := strconv.ParseInt(text, 10, 64)
		if err != nil || n < 1 || n > 1024*1024 {
			return Options{}, errors.New("invalid archive disk quota")
		}
		opts.MaxBytes = n << 20
	}
	if text := strings.TrimSpace(os.Getenv("CCX_RAW_ARCHIVE_RETENTION")); text != "" {
		ttl, err := time.ParseDuration(text)
		if err != nil || ttl < time.Minute {
			return Options{}, errors.New("invalid archive retention")
		}
		opts.Retention = ttl
	}
	return opts, nil
}
