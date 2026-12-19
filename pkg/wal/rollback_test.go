package wal

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/stretchr/testify/suite"

	"github.com/barnowlsnest/go-wallib/internal/record"
	"github.com/barnowlsnest/go-wallib/internal/segment"
)

var errInjected = errors.New("injected failure")

// faults makes the segment files a WAL writes fail on demand. Each counter is
// the number of calls to let through before one injected failure; -1 never fails.
type faults struct {
	// onSyncFail, when set, runs just before an injected fsync failure.
	onSyncFail func()
	mu         sync.Mutex
	writes     int
	syncs      int
	truncates  int
}

func newFaults() *faults {
	return &faults{writes: -1, syncs: -1, truncates: -1}
}

func (f *faults) set(counter *int, after int) {
	f.mu.Lock()
	defer f.mu.Unlock()

	*counter = after
}

func (f *faults) hit(counter *int) bool {
	f.mu.Lock()
	defer f.mu.Unlock()

	switch {
	case *counter < 0:
		return false
	case *counter == 0:
		*counter = -1

		return true
	default:
		*counter--

		return false
	}
}

func (f *faults) wrap(file segment.File) segment.File {
	return &faultFile{File: file, faults: f}
}

type faultFile struct {
	segment.File
	faults *faults
}

func (f *faultFile) WriteAt(p []byte, off int64) (int, error) {
	if f.faults.hit(&f.faults.writes) {
		return 0, errInjected
	}

	return f.File.WriteAt(p, off)
}

func (f *faultFile) Sync() error {
	if f.faults.hit(&f.faults.syncs) {
		if f.faults.onSyncFail != nil {
			f.faults.onSyncFail()
		}

		return errInjected
	}

	return f.File.Sync()
}

func (f *faultFile) Truncate(size int64) error {
	if f.faults.hit(&f.faults.truncates) {
		return errInjected
	}

	return f.File.Truncate(size)
}

// RollbackSuite covers rolling the log back after a failed append, so an append
// error means nothing from it was kept.
type RollbackSuite struct {
	suite.Suite
	faults *faults
	dir    string
}

func TestRollbackSuite(t *testing.T) {
	suite.Run(t, new(RollbackSuite))
}

func (s *RollbackSuite) SetupTest() {
	s.dir = s.T().TempDir()
	s.faults = newFaults()
}

func (s *RollbackSuite) open(opts ...Option) *WAL {
	s.T().Helper()

	w, _, err := Open(s.dir, append(opts, withFileWrapper(s.faults.wrap))...)
	s.Require().NoError(err)

	return w
}

// readAll returns every entry of the log in dir, reopened without faults.
func (s *RollbackSuite) readAll() (lsns []uint64, payloads [][]byte) {
	s.T().Helper()

	w, _, err := Open(s.dir)
	s.Require().NoError(err)
	defer func() { s.Require().NoError(w.Close()) }()

	reader, err := w.NewReader(w.FirstLSN())
	s.Require().NoError(err)
	defer func() { s.Require().NoError(reader.Close()) }()

	for reader.Next() {
		entry := reader.Entry()
		lsns = append(lsns, entry.LSN)
		payloads = append(payloads, bytes.Clone(entry.Payload))
	}
	s.Require().NoError(reader.Err())

	return lsns, payloads
}

func (s *RollbackSuite) segmentFiles() int {
	s.T().Helper()

	paths, err := segment.List(s.dir)
	s.Require().NoError(err)

	return len(paths)
}

// After a failed group commit nothing of the group is readable, LastLSN does not
// cover it, the next append reuses its LSNs, and a reopen does not recover it.
func (s *RollbackSuite) TestFailedGroupLeavesNothing() {
	const recordSize = 1 << 20
	large := make([][]byte, 6)
	for i := range large {
		large[i] = bytes.Repeat([]byte{byte('a' + i)}, recordSize)
	}

	smallSegment := int64(segment.HeaderSize + 2*record.EncodedSize(len(appendSetCommand)))

	tests := []struct {
		inject         func(f *faults)
		name           string
		group          [][]byte
		maxSegmentSize int64
	}{
		{
			name:   "fsync fails",
			group:  [][]byte{appendDeleteCommand, appendSnapshotChunk},
			inject: func(f *faults) { f.set(&f.syncs, 0) },
		},
		{
			name:   "write fails",
			group:  [][]byte{appendDeleteCommand, appendSnapshotChunk},
			inject: func(f *faults) { f.set(&f.writes, 0) },
		},
		{
			name:   "write fails after an early write of a large group",
			group:  large,
			inject: func(f *faults) { f.set(&f.writes, 1) },
		},
		{
			name:           "fsync fails after a roll inside the group",
			group:          [][]byte{appendSetCommand, appendSetCommand, appendSetCommand},
			maxSegmentSize: smallSegment,
			inject:         func(f *faults) { f.set(&f.syncs, 1) },
		},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			s.SetupTest()

			opts := []Option{WithSyncPolicy(SyncBatched)}
			if tc.maxSegmentSize > 0 {
				opts = append(opts, WithMaxSegmentSize(tc.maxSegmentSize))
			}
			w := s.open(opts...)

			_, err := w.Append(context.Background(), appendSetCommand)
			s.Require().NoError(err)

			tc.inject(s.faults)
			_, err = w.AppendBatch(context.Background(), tc.group)
			s.Require().ErrorIs(err, errInjected)
			s.Require().NotErrorIs(err, ErrBroken)
			s.Require().Equal(uint64(1), w.LastLSN())

			actualLSN, err := w.Append(context.Background(), appendDeleteCommand)
			s.Require().NoError(err)
			s.Require().Equal(uint64(2), actualLSN)
			s.Require().NoError(w.Close())

			actualLSNs, actualPayloads := s.readAll()
			s.Require().Equal([]uint64{1, 2}, actualLSNs)
			s.Require().Equal([][]byte{appendSetCommand, appendDeleteCommand}, actualPayloads)
			s.Require().Equal(1, s.segmentFiles())
		})
	}
}

// A request that fails on its own after part of it was written (here by a roll
// whose new segment cannot be created) leaves none of its records behind.
func (s *RollbackSuite) TestFailedRequestLeavesNothing() {
	w := s.open(
		WithSyncPolicy(SyncBatched),
		WithMaxSegmentSize(int64(segment.HeaderSize+2*record.EncodedSize(len(appendSetCommand)))),
	)

	_, err := w.Append(context.Background(), appendSetCommand)
	s.Require().NoError(err)

	// The second record of the batch rolls to seg-3, which already exists.
	blocker := filepath.Join(s.dir, segment.Name(3))
	s.Require().NoError(os.WriteFile(blocker, nil, 0o600))

	_, err = w.AppendBatch(context.Background(), [][]byte{appendSetCommand, appendSetCommand})
	s.Require().Error(err)
	s.Require().NotErrorIs(err, ErrBroken)
	s.Require().Equal(uint64(1), w.LastLSN())

	s.Require().NoError(os.Remove(blocker))
	actualLSN, err := w.Append(context.Background(), appendDeleteCommand)
	s.Require().NoError(err)
	s.Require().Equal(uint64(2), actualLSN)
	s.Require().NoError(w.Close())

	actualLSNs, actualPayloads := s.readAll()
	s.Require().Equal([]uint64{1, 2}, actualLSNs)
	s.Require().Equal([][]byte{appendSetCommand, appendDeleteCommand}, actualPayloads)
}

// When the rollback itself fails the WAL is broken: the append error wraps
// ErrBroken, and appends, truncates and cuts fail until it is reopened.
func (s *RollbackSuite) TestFailedRollbackBreaksWAL() {
	w := s.open(WithSyncPolicy(SyncBatched))

	_, err := w.Append(context.Background(), appendSetCommand)
	s.Require().NoError(err)

	s.faults.set(&s.faults.syncs, 0)
	s.faults.set(&s.faults.truncates, 0)
	_, err = w.AppendBatch(context.Background(), [][]byte{appendDeleteCommand})
	s.Require().ErrorIs(err, errInjected)
	s.Require().ErrorIs(err, ErrBroken)

	_, err = w.Append(context.Background(), appendDeleteCommand)
	s.Require().ErrorIs(err, ErrBroken)
	s.Require().ErrorIs(w.Truncate(1), ErrBroken)
	s.Require().ErrorIs(w.CutOffset(1), ErrBroken)
	s.Require().NoError(w.Close())

	reopened := s.open(WithSyncPolicy(SyncBatched))
	_, err = reopened.Append(context.Background(), appendDeleteCommand)
	s.Require().NoError(err)
	s.Require().NoError(reopened.Close())
}

// A roll whose new segment fails after its file was made removes that file, so
// no stray segment is left to overlap the active one, and the next roll works.
func (s *RollbackSuite) TestFailedSegmentCreateLeavesNoFile() {
	w := s.open(
		WithSyncPolicy(SyncBatched),
		WithMaxSegmentSize(int64(segment.HeaderSize+record.EncodedSize(len(appendSetCommand)))),
	)

	_, err := w.Append(context.Background(), appendSetCommand)
	s.Require().NoError(err)

	// The roll fsyncs the full segment, then the new segment's header fsync fails.
	s.faults.set(&s.faults.syncs, 1)
	_, err = w.Append(context.Background(), appendSetCommand)
	s.Require().ErrorIs(err, errInjected)
	s.Require().NotErrorIs(err, ErrBroken)
	s.Require().Equal(1, s.segmentFiles())

	actualLSN, err := w.Append(context.Background(), appendDeleteCommand)
	s.Require().NoError(err)
	s.Require().Equal(uint64(2), actualLSN)
	s.Require().NoError(w.Close())

	actualLSNs, actualPayloads := s.readAll()
	s.Require().Equal([]uint64{1, 2}, actualLSNs)
	s.Require().Equal([][]byte{appendSetCommand, appendDeleteCommand}, actualPayloads)
	s.Require().Equal(2, s.segmentFiles())
}

// If the file of a failed new segment cannot be removed, the WAL is broken.
func (s *RollbackSuite) TestFailedSegmentCleanupBreaksWAL() {
	if os.Geteuid() == 0 {
		s.T().Skip("root ignores directory permissions")
	}

	w := s.open(
		WithSyncPolicy(SyncBatched),
		WithMaxSegmentSize(int64(segment.HeaderSize+record.EncodedSize(len(appendSetCommand)))),
	)

	_, err := w.Append(context.Background(), appendSetCommand)
	s.Require().NoError(err)

	// A read-only directory makes removing the failed segment's file fail.
	s.faults.onSyncFail = func() { s.Require().NoError(os.Chmod(s.dir, 0o500)) }
	defer func() { s.Require().NoError(os.Chmod(s.dir, 0o700)) }()

	s.faults.set(&s.faults.syncs, 1)
	_, err = w.Append(context.Background(), appendSetCommand)
	s.Require().ErrorIs(err, ErrBroken)
	s.Require().ErrorIs(err, segment.ErrLeftBehind)

	_, err = w.Append(context.Background(), appendDeleteCommand)
	s.Require().ErrorIs(err, ErrBroken)

	s.Require().NoError(os.Chmod(s.dir, 0o700))
	s.Require().NoError(w.Close())
}

// If a cut of the whole log cannot remove the file of its failed new segment,
// the WAL is broken.
func (s *RollbackSuite) TestFailedCutEverythingCleanupBreaksWAL() {
	if os.Geteuid() == 0 {
		s.T().Skip("root ignores directory permissions")
	}

	w := s.open(WithSyncPolicy(SyncBatched))

	_, err := w.Append(context.Background(), appendSetCommand)
	s.Require().NoError(err)

	// The new segment's header fsync fails, and a read-only directory makes
	// removing its file fail.
	s.faults.onSyncFail = func() { s.Require().NoError(os.Chmod(s.dir, 0o500)) }
	defer func() { s.Require().NoError(os.Chmod(s.dir, 0o700)) }()

	s.faults.set(&s.faults.syncs, 0)
	err = w.CutOffset(2)
	s.Require().ErrorIs(err, ErrBroken)
	s.Require().ErrorIs(err, segment.ErrLeftBehind)

	_, err = w.Append(context.Background(), appendDeleteCommand)
	s.Require().ErrorIs(err, ErrBroken)

	s.Require().NoError(os.Chmod(s.dir, 0o700))
	s.Require().NoError(w.Close())
}

// A request that fails on its own and whose rollback also fails reports ErrBroken.
func (s *RollbackSuite) TestFailedRequestRollbackFailureReportsBroken() {
	w := s.open(
		WithSyncPolicy(SyncBatched),
		WithMaxSegmentSize(int64(segment.HeaderSize+2*record.EncodedSize(len(appendSetCommand)))),
	)

	_, err := w.Append(context.Background(), appendSetCommand)
	s.Require().NoError(err)

	// The second record rolls to seg-3, which already exists, after the roll
	// wrote the first; cutting that first record back out then fails.
	blocker := filepath.Join(s.dir, segment.Name(3))
	s.Require().NoError(os.WriteFile(blocker, nil, 0o600))
	s.faults.set(&s.faults.truncates, 0)

	_, err = w.AppendBatch(context.Background(), [][]byte{appendSetCommand, appendSetCommand})
	s.Require().ErrorIs(err, ErrBroken)

	_, err = w.Append(context.Background(), appendDeleteCommand)
	s.Require().ErrorIs(err, ErrBroken)
	s.Require().NoError(w.Close())
}
