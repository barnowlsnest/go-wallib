package wal

import "context"

// AppendHook lets a caller make its own state change part of an append: it is
// told, on the writer goroutine, which records to write and whether they were
// committed. Because the writer handles one request at a time, a hook sees the
// outcome of every earlier request before its Prepare runs, without a lock of
// its own held across the append.
//
// All three methods run on the writer goroutine, so they must be fast, must not
// block, must not panic and must not call the WAL.
type AppendHook interface {
	// Prepare runs after the request's context check and before its records
	// are staged. It returns which payloads to write, one entry per payload;
	// nil writes them all. Skipped payloads get no LSN.
	Prepare() (keep []bool)
	// Commit runs after the request's records are written and fsynced (only
	// written under SyncInterval), before AppendBatchWithHook returns.
	Commit()
	// Abort runs when the request fails after Prepare. Its records were rolled
	// back unless the error wraps ErrBroken. A request that fails on its own is
	// aborted before the next request in the same group is prepared.
	Abort()
}

// AppendBatchWithHook is AppendBatch with a hook called around the write (see
// AppendHook). It returns the LSNs of the kept payloads, in order. A request
// whose context is done before the writer reaches it never calls the hook. A
// nil hook makes it AppendBatch.
func (w *WAL) AppendBatchWithHook(ctx context.Context, payloads [][]byte, hook AppendHook) ([]uint64, error) {
	return w.appendBatch(ctx, payloads, hook)
}
