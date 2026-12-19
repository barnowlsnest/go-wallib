package segment

import (
	"bufio"
	"errors"
	"io"
	"os"
	"time"

	"github.com/barnowlsnest/go-wallib/internal/record"
)

// Segment is an open segment file: a validated header followed by framed
// records. It is not safe for concurrent use — the WAL writer goroutine owns the
// single writable Segment. All file access is confined to the WAL directory via
// the *os.Root the WAL holds.
type Segment struct {
	file File
	name string
	// staged holds encoded records that Stage added and Flush has not written yet.
	staged []byte
	// index holds an entry every IndexInterval bytes for the records in the
	// file; stagedIndex holds the entries for staged records until Flush writes
	// them, so a record that never reaches the file is never indexed.
	index         []IndexEntry
	stagedIndex   []IndexEntry
	baseLSN       uint64
	size          int64  // total bytes written, including the header
	lastLSN       uint64 // highest record LSN; baseLSN-1 when the segment is empty
	stagedLastLSN uint64 // highest LSN in staged
}

// File is the part of *os.File a Segment uses. It exists so tests can wrap a
// segment's file to inject write, fsync and truncate failures.
type File interface {
	io.ReaderAt
	io.WriterAt
	Sync() error
	Truncate(size int64) error
	Close() error
}

// maxRetainedStaged is the largest staged buffer kept for reuse after a Flush.
// A larger one (left by an oversized record) is released so it is not held for
// the life of the segment.
const maxRetainedStaged = 8 << 20

// ScanResult reports the outcome of scanning a segment's records.
type ScanResult struct {
	// Err is nil at a clean end of records, or record.ErrTorn/ErrCorrupt/
	// ErrTooLarge when scanning stopped early.
	Err      error
	Records  uint64 // number of valid records read
	LastLSN  uint64 // highest valid record LSN (0 if none)
	ValidEnd int64  // byte offset just past the last valid record
}

// Create makes a new segment file named for baseLSN inside root, writes and
// fsyncs its header, then fsyncs the directory so the new file is durable. It
// fails if a segment with that base LSN already exists.
func Create(root *os.Root, baseLSN uint64) (*Segment, error) {
	return CreateWrapped(root, baseLSN, nil)
}

// CreateWrapped is Create with the new file wrapped by wrap, when wrap is not
// nil, before its header is written; the WAL uses it to install a test's
// fault-injecting file. If a step after the file was made fails, the file is
// closed and removed again, so a failed Create leaves no segment behind; if
// that removal fails, the error also wraps ErrLeftBehind.
func CreateWrapped(root *os.Root, baseLSN uint64, wrap func(File) File) (seg *Segment, err error) {
	name := Name(baseLSN)

	created, err := root.OpenFile(name, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return nil, err
	}

	var file File = created
	if wrap != nil {
		file = wrap(file)
	}

	// Close and remove the file unless we hand ownership to the caller; on
	// success the returned *Segment keeps it open.
	committed := false
	defer func() {
		if committed {
			return
		}

		_ = file.Close()
		if removeErr := removeCreated(root, name); removeErr != nil {
			err = errors.Join(err, ErrLeftBehind, removeErr)
		}
	}()

	header := EncodeHeader(Header{
		Version:   Version,
		BaseLSN:   baseLSN,
		CreatedAt: nowUnixNanos(),
	})
	if _, err := file.WriteAt(header, 0); err != nil {
		return nil, err
	}

	if err := file.Sync(); err != nil {
		return nil, err
	}

	if err := fsyncDir(root); err != nil {
		return nil, err
	}

	committed = true

	return &Segment{
		file:    file,
		name:    name,
		baseLSN: baseLSN,
		size:    HeaderSize,
		lastLSN: baseLSN - 1,
	}, nil
}

// removeCreated removes a file a failed Create made and fsyncs the directory so
// the removal is durable.
func removeCreated(root *os.Root, name string) error {
	if err := root.Remove(name); err != nil && !os.IsNotExist(err) {
		return err
	}

	return fsyncDir(root)
}

// Open opens the existing segment named for baseLSN inside root for read/write,
// validates its header, and verifies the header's base LSN matches the filename
// so a renamed or mislabeled file cannot masquerade as another segment.
func Open(root *os.Root, baseLSN uint64) (*Segment, error) {
	name := Name(baseLSN)

	file, err := root.OpenFile(name, os.O_RDWR, 0)
	if err != nil {
		return nil, err
	}
	// Close the file unless we hand ownership to the caller; on success the
	// returned *Segment owns it.
	committed := false
	defer func() {
		if !committed {
			_ = file.Close()
		}
	}()

	var headerBuf [HeaderSize]byte
	if _, err := io.ReadFull(file, headerBuf[:]); err != nil {
		return nil, ErrCorrupt
	}

	header, err := DecodeHeader(headerBuf[:])
	if err != nil {
		return nil, err
	}

	if header.BaseLSN != baseLSN {
		return nil, ErrCorrupt
	}

	info, err := file.Stat()
	if err != nil {
		return nil, err
	}

	committed = true

	return &Segment{
		file:    file,
		name:    name,
		baseLSN: baseLSN,
		size:    info.Size(),
		lastLSN: baseLSN - 1,
	}, nil
}

// WrapFile replaces the segment's file with wrap(file). The WAL uses it only to
// install a test's fault-injecting file.
func (s *Segment) WrapFile(wrap func(File) File) { s.file = wrap(s.file) }

// Name returns the segment's filename (relative to the WAL directory root).
func (s *Segment) Name() string { return s.name }

// BaseLSN returns the LSN of the first record this segment may contain.
func (s *Segment) BaseLSN() uint64 { return s.baseLSN }

// Size returns the total number of bytes in the segment, including the header.
func (s *Segment) Size() int64 { return s.size }

// LastLSN returns the highest record LSN written so far, or baseLSN-1 when empty.
func (s *Segment) LastLSN() uint64 { return s.lastLSN }

// Index returns the index entries for the records written to the file, in LSN
// order. The caller must not modify it.
func (s *Segment) Index() []IndexEntry { return s.index }

// Append encodes and writes a single record at the end of the segment. It does
// not fsync; call Sync to flush.
func (s *Segment) Append(lsn uint64, payload []byte) (int, error) {
	encoded, err := record.Encode(nil, lsn, payload)
	if err != nil {
		return 0, err
	}

	if _, err := s.file.WriteAt(encoded, s.size); err != nil {
		return 0, err
	}

	if indexDue(s.index, s.size) {
		s.index = append(s.index, IndexEntry{LSN: lsn, Offset: s.size})
	}

	s.size += int64(len(encoded))
	s.lastLSN = lsn

	return len(encoded), nil
}

// Stage encodes one record into the segment's write buffer. Nothing reaches the
// file until Flush, so many records cost one write instead of one each.
func (s *Segment) Stage(lsn uint64, payload []byte) error {
	offset := s.size + int64(len(s.staged))
	staged, err := record.Encode(s.staged, lsn, payload)
	if err != nil {
		return err
	}

	lastIndexed := s.index
	if len(s.stagedIndex) > 0 {
		lastIndexed = s.stagedIndex
	}
	if indexDue(lastIndexed, offset) {
		s.stagedIndex = append(s.stagedIndex, IndexEntry{LSN: lsn, Offset: offset})
	}

	s.staged = staged
	s.stagedLastLSN = lsn

	return nil
}

// Staged returns the number of encoded bytes waiting for Flush.
func (s *Segment) Staged() int { return len(s.staged) }

// Discard drops the staged bytes from offset keep onward, undoing the Stage
// calls made after Staged returned keep. lastLSN is the highest LSN still
// staged; it is unused when keep is zero.
func (s *Segment) Discard(keep int, lastLSN uint64) {
	s.staged = s.staged[:keep]
	s.stagedLastLSN = lastLSN

	end := s.size + int64(keep)
	for len(s.stagedIndex) > 0 && s.stagedIndex[len(s.stagedIndex)-1].Offset >= end {
		s.stagedIndex = s.stagedIndex[:len(s.stagedIndex)-1]
	}
}

// Flush writes every staged record at the end of the segment with one write. It
// does not fsync; call Sync for that. The staged records are dropped whether or
// not the write succeeds: on failure the size is unchanged, so the next write
// lands at the same offset over whatever part of this one reached the file.
func (s *Segment) Flush() error {
	if len(s.staged) == 0 {
		return nil
	}

	_, err := s.file.WriteAt(s.staged, s.size)
	if err == nil {
		s.size += int64(len(s.staged))
		s.lastLSN = s.stagedLastLSN
		s.index = append(s.index, s.stagedIndex...)
	}

	s.staged = s.staged[:0]
	s.stagedIndex = s.stagedIndex[:0]
	if cap(s.staged) > maxRetainedStaged {
		s.staged = nil
	}

	return err
}

// Sync fsyncs the segment file.
func (s *Segment) Sync() error { return s.file.Sync() }

// Scan reads every record after the header, validating each, and rebuilds the
// index from them. On a torn or corrupt record it stops early; ValidEnd marks
// the safe truncation point for tail recovery, and nothing past it is indexed.
func (s *Segment) Scan(maxRecordSize int) ScanResult {
	section := io.NewSectionReader(s.file, HeaderSize, s.size-HeaderSize)
	scanner := record.NewScanner(bufio.NewReader(section), maxRecordSize)

	var result ScanResult
	s.index = nil
	for {
		offset := HeaderSize + scanner.Offset()
		if !scanner.Next() {
			break
		}

		result.Records++
		result.LastLSN = scanner.Record().LSN
		if indexDue(s.index, offset) {
			s.index = append(s.index, IndexEntry{LSN: result.LastLSN, Offset: offset})
		}
	}

	result.ValidEnd = HeaderSize + scanner.Offset()
	result.Err = scanner.Err()
	if result.Records > 0 {
		s.lastLSN = result.LastLSN
	}

	return result
}

// TruncateTo truncates the segment to offset bytes, fsyncs it, and updates the
// tracked size. It is used to chop a torn tail during recovery.
func (s *Segment) TruncateTo(offset int64) error {
	if err := s.file.Truncate(offset); err != nil {
		return err
	}

	if err := s.file.Sync(); err != nil {
		return err
	}

	s.size = offset

	return nil
}

// Rewind drops everything from byte offset onward, counting staged bytes as if
// they followed the file. lastLSN is the highest LSN left before offset. If
// offset is past the file's end, only staged bytes are dropped, as Discard does,
// and the file is not touched. Otherwise every staged byte is dropped and the
// file is truncated to offset and fsynced, which also removes any bytes a failed
// write left past the file's end; the index loses its entries from offset on.
func (s *Segment) Rewind(offset int64, lastLSN uint64) error {
	if offset > s.size {
		s.Discard(int(offset-s.size), lastLSN)

		return nil
	}

	s.Discard(0, 0)
	if err := s.TruncateTo(offset); err != nil {
		return err
	}

	s.lastLSN = lastLSN
	for len(s.index) > 0 && s.index[len(s.index)-1].Offset >= offset {
		s.index = s.index[:len(s.index)-1]
	}

	return nil
}

// RewriteFrom builds seg-<fromLSN> holding every record of src whose LSN is >=
// fromLSN and returns it open and fsynced. It publishes atomically: the records
// are written to a temporary file, fully fsynced, and only then renamed to the
// canonical segment name (followed by a directory fsync). So the canonical name
// can only ever appear pointing at a COMPLETE segment; a crash mid-rewrite leaves
// at most a stale "*.wal.tmp" file (ignored by List, deleted by
// RemoveStaleTempFiles) and never a durable-but-empty segment that recovery would
// wrongly trust over the original. src is left untouched.
func RewriteFrom(root *os.Root, src *Segment, fromLSN uint64, maxRecordSize int) (*Segment, error) {
	name := Name(fromLSN)
	tempName := name + TempSuffix

	// Clear any leftover temp from a prior interrupted rewrite so O_EXCL succeeds;
	// it holds no committed data (it was never renamed).
	if err := root.Remove(tempName); err != nil && !os.IsNotExist(err) {
		return nil, err
	}

	file, err := root.OpenFile(tempName, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return nil, err
	}
	// Close and discard the temp file unless we publish it successfully.
	committed := false
	defer func() {
		if !committed {
			_ = file.Close()
			_ = root.Remove(tempName)
		}
	}()

	header := EncodeHeader(Header{
		Version:   Version,
		BaseLSN:   fromLSN,
		CreatedAt: nowUnixNanos(),
	})
	if _, err := file.WriteAt(header, 0); err != nil {
		return nil, err
	}

	dst := &Segment{
		file:    file,
		name:    name,
		baseLSN: fromLSN,
		size:    HeaderSize,
		lastLSN: fromLSN - 1,
	}

	section := io.NewSectionReader(src.file, HeaderSize, src.size-HeaderSize)
	scanner := record.NewScanner(bufio.NewReader(section), maxRecordSize)
	for scanner.Next() {
		scanned := scanner.Record()
		if scanned.LSN < fromLSN {
			continue
		}

		if _, appendErr := dst.Append(scanned.LSN, scanned.Payload); appendErr != nil {
			return nil, appendErr
		}
	}

	if scanErr := scanner.Err(); scanErr != nil {
		return nil, scanErr
	}

	// Sync the full contents, THEN publish the name, THEN make the rename durable.
	if err := dst.Sync(); err != nil {
		return nil, err
	}

	if err := root.Rename(tempName, name); err != nil {
		return nil, err
	}

	if err := fsyncDir(root); err != nil {
		return nil, err
	}

	committed = true

	return dst, nil
}

// Close closes the underlying file.
func (s *Segment) Close() error { return s.file.Close() }

// fsyncDir fsyncs the WAL directory through root so that prior create/remove
// operations on segment files become durable.
func fsyncDir(root *os.Root) error {
	dir, err := root.Open(".")
	if err != nil {
		return err
	}
	defer func() { _ = dir.Close() }()

	return dir.Sync()
}

// nowUnixNanos returns the current time as unsigned Unix nanoseconds. The guard
// keeps the int64->uint64 conversion provably non-negative (and thus lossless),
// which matters only for the impossible pre-1970 clock case.
func nowUnixNanos() uint64 {
	nanos := time.Now().UnixNano()
	if nanos < 0 {
		nanos = 0
	}

	return uint64(nanos)
}
