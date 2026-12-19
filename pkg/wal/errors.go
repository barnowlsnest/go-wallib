package wal

import "errors"

// Sentinel errors returned by the WAL. All are checkable with errors.Is.
var (
	// ErrClosed is returned by any operation on a WAL that has been closed.
	ErrClosed = errors.New("wal: closed")

	// ErrCorrupt indicates unrecoverable corruption detected during recovery,
	// such as a checksum mismatch in a non-final segment or non-contiguous
	// segment base LSNs.
	ErrCorrupt = errors.New("wal: corrupt log")

	// ErrRecordTooLarge is returned by Append when a payload exceeds the
	// configured maximum record size.
	ErrRecordTooLarge = errors.New("wal: record exceeds max size")

	// ErrInvalidLSN is returned when an LSN argument is outside the valid range,
	// for example a Truncate or Replay bound beyond the current LastLSN.
	ErrInvalidLSN = errors.New("wal: invalid lsn")

	// ErrTruncated is returned by a Follower whose next required LSN was reclaimed
	// by Truncate (its position fell below the low-water mark), so the stream has
	// an unrecoverable gap.
	ErrTruncated = errors.New("wal: follower position truncated")

	// ErrInvalidOption is returned by Open when an Option was given a value
	// outside its valid range.
	ErrInvalidOption = errors.New("wal: invalid option")

	// ErrBroken is returned once rolling back a failed append has failed. The
	// log files may then hold records of the failed append, so the WAL refuses
	// appends, truncates and cuts until it is reopened, when recovery decides
	// what the log holds. An append error that wraps ErrBroken does not promise
	// that nothing was written.
	ErrBroken = errors.New("wal: broken after a failed rollback")

	// ErrInvalidHookResult is returned by AppendBatchWithHook when the hook's
	// Prepare returns a keep list whose length differs from the payload count.
	ErrInvalidHookResult = errors.New("wal: hook keep list does not match payloads")
)
