package wal

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/suite"

	"github.com/barnowlsnest/go-wallib/internal/record"
	"github.com/barnowlsnest/go-wallib/internal/segment"
)

// recordingHook appends every call it gets to a log shared by the hooks of one
// group. Hooks run on the writer goroutine; the test reads the log only after
// every result arrived.
type recordingHook struct {
	events *[]string
	name   string
	keep   []bool
}

func (h *recordingHook) Prepare() []bool {
	*h.events = append(*h.events, h.name+":prepare")

	return h.keep
}

func (h *recordingHook) Commit() { *h.events = append(*h.events, h.name+":commit") }

func (h *recordingHook) Abort() { *h.events = append(*h.events, h.name+":abort") }

// HookSuite covers when an AppendHook is called and what its keep list does.
type HookSuite struct {
	suite.Suite
	dir string
}

func TestHookSuite(t *testing.T) {
	suite.Run(t, new(HookSuite))
}

func (s *HookSuite) SetupTest() {
	s.dir = s.T().TempDir()
}

type hookCase struct {
	keep     []bool
	payloads [][]byte
	name     string
	canceled bool
}

func (s *HookSuite) TestHookCalls() {
	oneRecordSegment := int64(segment.HeaderSize + record.EncodedSize(len(appendSetCommand)))

	tests := []struct {
		setup          func(f *faults)
		name           string
		requests       []hookCase
		expectedEvents []string
		expectedLSNs   [][]uint64
		expectedFailed []bool
		maxSegmentSize int64
		blockSegment   uint64
		expectedBroken bool
	}{
		{
			name: "prepare skips payloads",
			requests: []hookCase{
				{name: "a", payloads: [][]byte{appendSetCommand, appendDeleteCommand, appendSnapshotChunk}, keep: []bool{true, false, true}},
			},
			expectedEvents: []string{"a:prepare", "a:commit"},
			expectedLSNs:   [][]uint64{{1, 2}},
			expectedFailed: []bool{false},
		},
		{
			name: "request failing alone is aborted before the next is prepared",
			requests: []hookCase{
				{name: "a", payloads: [][]byte{appendSetCommand, appendSetCommand}},
				{name: "b", payloads: [][]byte{appendDeleteCommand}},
			},
			maxSegmentSize: oneRecordSegment,
			blockSegment:   2,
			expectedEvents: []string{"a:prepare", "a:abort", "b:prepare", "b:commit"},
			expectedLSNs:   [][]uint64{nil, {1}},
			expectedFailed: []bool{true, false},
		},
		{
			name: "failed rollback of a later request aborts an earlier success",
			requests: []hookCase{
				{name: "a", payloads: [][]byte{appendSetCommand}},
				{name: "b", payloads: [][]byte{appendDeleteCommand, appendDeleteCommand}},
			},
			// b's first record rolls to seg-2 and its second to seg-3, which
			// already exists; cutting b back out of seg-1 then fails.
			maxSegmentSize: oneRecordSegment,
			blockSegment:   3,
			setup:          func(f *faults) { f.set(&f.truncates, 0) },
			expectedEvents: []string{"a:prepare", "b:prepare", "b:abort", "a:abort"},
			expectedLSNs:   [][]uint64{nil, nil},
			expectedFailed: []bool{true, true},
			expectedBroken: true,
		},
		{
			name: "group failure aborts every prepared request",
			requests: []hookCase{
				{name: "a", payloads: [][]byte{appendSetCommand}},
				{name: "b", payloads: [][]byte{appendDeleteCommand}},
			},
			setup:          func(f *faults) { f.set(&f.syncs, 0) },
			expectedEvents: []string{"a:prepare", "b:prepare", "a:abort", "b:abort"},
			expectedLSNs:   [][]uint64{nil, nil},
			expectedFailed: []bool{true, true},
		},
		{
			name: "canceled request never calls the hook",
			requests: []hookCase{
				{name: "a", payloads: [][]byte{appendSetCommand}, canceled: true},
				{name: "b", payloads: [][]byte{appendDeleteCommand}},
			},
			expectedEvents: []string{"b:prepare", "b:commit"},
			expectedLSNs:   [][]uint64{nil, {1}},
			expectedFailed: []bool{true, false},
		},
		{
			name: "keep list of the wrong length fails the request",
			requests: []hookCase{
				{name: "a", payloads: [][]byte{appendSetCommand, appendDeleteCommand}, keep: []bool{true}},
			},
			expectedEvents: []string{"a:prepare", "a:abort"},
			expectedLSNs:   [][]uint64{nil},
			expectedFailed: []bool{true},
		},
	}

	for i := range tests {
		tc := &tests[i]
		s.Run(tc.name, func() {
			s.SetupTest()

			injected := newFaults()
			opts := []Option{WithSyncPolicy(SyncBatched), withFileWrapper(injected.wrap)}
			if tc.maxSegmentSize > 0 {
				opts = append(opts, WithMaxSegmentSize(tc.maxSegmentSize))
			}

			w, _, err := Open(s.dir, opts...)
			s.Require().NoError(err)
			defer func() { s.Require().NoError(w.Close()) }()

			if tc.blockSegment > 0 {
				s.Require().NoError(os.WriteFile(filepath.Join(s.dir, segment.Name(tc.blockSegment)), nil, 0o600))
			}
			if tc.setup != nil {
				tc.setup(injected)
			}

			var events []string
			group := make([]*appendRequest, len(tc.requests))
			for i, rc := range tc.requests {
				ctx := context.Background()
				if rc.canceled {
					canceled, cancel := context.WithCancel(ctx)
					cancel()
					ctx = canceled
				}

				group[i] = &appendRequest{
					ctx:      ctx,
					hook:     &recordingHook{events: &events, name: rc.name, keep: rc.keep},
					resultCh: make(chan appendResult, 1),
					payloads: rc.payloads,
				}
			}

			w.commit(group)

			for i, request := range group {
				actual := <-request.resultCh
				s.Require().Equal(tc.expectedFailed[i], actual.err != nil, "request %d: %v", i, actual.err)
				s.Require().Equal(tc.expectedLSNs[i], actual.assignedLSNs, "request %d", i)
				if tc.expectedBroken {
					s.Require().ErrorIs(actual.err, ErrBroken, "request %d", i)
				}
			}
			s.Require().Equal(tc.expectedEvents, events)
		})
	}
}

// AppendBatchWithHook writes only the kept payloads, and readers see only them.
func (s *HookSuite) TestAppendBatchWithHookWritesKeptPayloads() {
	w, _, err := Open(s.dir, WithSyncPolicy(SyncBatched))
	s.Require().NoError(err)
	defer func() { s.Require().NoError(w.Close()) }()

	var events []string
	hook := &recordingHook{events: &events, name: "a", keep: []bool{false, true, true}}
	actualLSNs, err := w.AppendBatchWithHook(context.Background(),
		[][]byte{appendSetCommand, appendDeleteCommand, appendSnapshotChunk}, hook)
	s.Require().NoError(err)
	s.Require().Equal([]uint64{1, 2}, actualLSNs)
	s.Require().Equal([]string{"a:prepare", "a:commit"}, events)

	reader, err := w.NewReader(1)
	s.Require().NoError(err)
	defer func() { s.Require().NoError(reader.Close()) }()

	var actualPayloads [][]byte
	for reader.Next() {
		actualPayloads = append(actualPayloads, reader.Entry().Payload)
	}
	s.Require().NoError(reader.Err())
	s.Require().Equal([][]byte{appendDeleteCommand, appendSnapshotChunk}, actualPayloads)
}

// A hook that drops every payload writes nothing: the request succeeds with no
// LSNs, its hook commits, and an empty log stays empty.
func (s *HookSuite) TestHookDroppingEveryPayloadLeavesLogEmpty() {
	w, _, err := Open(s.dir, WithSyncPolicy(SyncBatched))
	s.Require().NoError(err)
	defer func() { s.Require().NoError(w.Close()) }()

	var events []string
	hook := &recordingHook{events: &events, name: "a", keep: []bool{false, false}}
	actualLSNs, err := w.AppendBatchWithHook(context.Background(),
		[][]byte{appendSetCommand, appendDeleteCommand}, hook)
	s.Require().NoError(err)
	s.Require().Empty(actualLSNs)
	s.Require().Equal([]string{"a:prepare", "a:commit"}, events)
	s.Require().Equal(uint64(0), w.FirstLSN())
	s.Require().Equal(uint64(0), w.LastLSN())

	actualLSN, err := w.Append(context.Background(), appendSetCommand)
	s.Require().NoError(err)
	s.Require().Equal(uint64(1), actualLSN)
	s.Require().Equal(uint64(1), w.FirstLSN())
	s.Require().Equal(uint64(1), w.LastLSN())
}
