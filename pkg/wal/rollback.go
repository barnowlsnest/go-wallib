package wal

import (
	"errors"
	"fmt"
	"slices"

	"github.com/barnowlsnest/go-wallib/internal/segment"
)

// rollbackMark is where the log stood before a group or a request was written:
// the active segment, the byte offset of its end counting staged bytes, the
// next LSN, and the number of segments.
type rollbackMark struct {
	offset   int64
	baseLSN  uint64
	nextLSN  uint64
	segments int
}

// mark records the current position for a later rollBack. It runs on the
// writer goroutine, the only one that changes what it reads.
func (w *WAL) mark() rollbackMark {
	return rollbackMark{
		offset:   w.active.Size() + int64(w.active.Staged()),
		baseLSN:  w.active.BaseLSN(),
		nextLSN:  w.nextLSN,
		segments: len(w.segmentBaseLSNs),
	}
}

// rollBack returns the log to m: it removes segments created since m, cuts the
// segment that was active at m back to m's offset, and resets the next LSN, so
// nothing written since m can become visible or be recovered. Records since m
// were never published, so readers never saw them. If the rollback fails the
// WAL is marked broken and the broken error is returned.
func (w *WAL) rollBack(m rollbackMark) error {
	if w.broken != nil {
		return w.broken
	}

	if err := w.rewind(m); err != nil {
		return w.breakWith(err)
	}

	w.nextLSN = m.nextLSN

	return nil
}

// breakWith marks the WAL broken by err and returns the broken error.
func (w *WAL) breakWith(err error) error {
	w.broken = fmt.Errorf("%w: %w", ErrBroken, err)
	w.opts.logger.Error("wal: failed append could not be rolled back",
		Field{Key: logKeyError, Value: err.Error()},
	)

	return w.broken
}

// rewind does the file work of rollBack. New segments are removed before the
// old one is cut back, so a crash in between leaves a log recovery accepts.
func (w *WAL) rewind(m rollbackMark) error {
	if len(w.segmentBaseLSNs) > m.segments {
		if err := w.reopenRolled(m); err != nil {
			return err
		}
	}

	written := w.active.Size() >= m.offset
	if err := w.active.Rewind(m.offset, m.nextLSN-1); err != nil {
		return err
	}

	if written {
		w.stagedFromLSN = m.nextLSN
		w.republishIndex()
	}

	return nil
}

// reopenRolled undoes the segment rolls since m: it closes the active segment,
// removes every segment created since m, newest first, and makes the segment
// that was active at m the active one again.
func (w *WAL) reopenRolled(m rollbackMark) error {
	added := slices.Clone(w.segmentBaseLSNs[m.segments:])
	if err := w.active.Close(); err != nil {
		return err
	}

	for i := len(added) - 1; i >= 0; i-- {
		if err := w.removeSegmentFile(added[i]); err != nil {
			return err
		}
	}

	reopened, err := segment.Open(w.root, m.baseLSN)
	if err != nil {
		return err
	}

	if res := reopened.Scan(w.opts.maxRecordSize); res.Err != nil {
		_ = reopened.Close()

		return errors.Join(ErrCorrupt, res.Err)
	}

	w.mu.Lock()
	w.active = w.adopt(reopened)
	w.segmentBaseLSNs = slices.Clone(w.segmentBaseLSNs[:m.segments])
	for _, baseLSN := range added {
		delete(w.indexes, baseLSN)
	}
	w.mu.Unlock()

	return nil
}

// republishIndex replaces the active segment's published index with a copy of
// its index after a rollback shortened it. It is a copy so a later publishIndex
// appends into new memory, never into entries a reader may still hold.
func (w *WAL) republishIndex() {
	baseLSN, written := w.active.BaseLSN(), w.active.Index()

	w.mu.Lock()
	defer w.mu.Unlock()

	if len(written) == 0 {
		delete(w.indexes, baseLSN)

		return
	}

	w.indexes[baseLSN] = slices.Clone(written)
}

// withBroken adds the broken error to err once the WAL is broken, so a caller
// can tell that the failed append may have left records behind.
func (w *WAL) withBroken(err error) error {
	if w.broken == nil {
		return err
	}

	return errors.Join(err, w.broken)
}

// adopt installs a test's file wrapper, if any, on a segment the writer uses.
func (w *WAL) adopt(seg *segment.Segment) *segment.Segment {
	if w.opts.fileWrap != nil {
		seg.WrapFile(w.opts.fileWrap)
	}

	return seg
}
