// Package storage provides a durable, file-backed raft.Storage.
//
// On-disk layout of a node's data directory:
//
//	LOCK    empty file, flock'ed while the directory is open (one process only)
//	state   HardState: magic | term u64 | votedFor (u16 len + bytes) | crc32
//	        replaced atomically: write state.tmp, fsync, rename, fsync dir
//	log     header: magic | firstIndex u64 | crc32
//	        then records: len u32 | crc32 u32 | index u64 | term u64 | type u8 | data
//	        (len and crc32 cover everything after the crc field)
//
// All integers are big-endian; checksums are CRC-32C (Castagnoli).
//
// Crash recovery: on Open the log is scanned from the start and cut at the
// first record that is incomplete, fails its checksum, does not have the
// next expected index, or has a lower term than the record before it. Such a record can only be one whose write had not been
// fsynced, so nothing a caller was told is durable is lost. (A bit flip in
// the middle of an fsynced log would also be cut here; detecting genuine
// media corruption is out of scope.)
package storage

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sync"

	"raftkv/raft"
)

const (
	stateFile   = "state"
	stateTmp    = "state.tmp"
	logFile     = "log"
	lockFile    = "LOCK"
	stateMagic  = "RKVST001"
	logMagic    = "RKVLOG01"
	logHdrSize  = 8 + 8 + 4
	recHdrSize  = 4 + 4
	recFixed    = 8 + 8 + 1 // index, term, type
	maxRecBytes = 64 << 20  // larger "records" are treated as corruption
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// FileStorage is a raft.Storage backed by files in one directory. It keeps a
// copy of the whole log in memory (there is no compaction yet).
type FileStorage struct {
	mu   sync.Mutex
	dir  string
	lock *os.File
	logf *os.File

	hs      raft.HardState
	first   uint64       // index of first entry in the log file
	ents    []raft.Entry // ents[i].Index == first+i
	offsets []int64      // file offset of the record for ents[i]
	end     int64        // offset just past the last valid record

	truncatedBytes int64 // torn tail removed during Open, for logging
	err            error // sticky: set when a write fails part way
}

// Open opens (creating if needed) the storage in dir.
func Open(dir string) (*FileStorage, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	lock, err := lockDir(filepath.Join(dir, lockFile))
	if err != nil {
		return nil, fmt.Errorf("storage: lock %s: %w", dir, err)
	}
	s := &FileStorage{dir: dir, lock: lock}
	if err := s.load(); err != nil {
		lock.Close()
		if s.logf != nil {
			s.logf.Close()
		}
		return nil, err
	}
	return s, nil
}

// TruncatedBytes reports how many bytes of torn log tail Open removed.
func (s *FileStorage) TruncatedBytes() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.truncatedBytes
}

// Close releases the files and the directory lock.
func (s *FileStorage) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	err := s.logf.Close()
	if lerr := s.lock.Close(); err == nil {
		err = lerr
	}
	if s.err == nil {
		s.err = errors.New("storage: closed")
	}
	return err
}

func (s *FileStorage) load() error {
	hs, err := readState(filepath.Join(s.dir, stateFile))
	if err != nil {
		return err
	}
	s.hs = hs
	os.Remove(filepath.Join(s.dir, stateTmp)) // leftover from a crash mid-write

	path := filepath.Join(s.dir, logFile)
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if errors.Is(err, os.ErrNotExist) {
		return s.createLog(path)
	}
	if err != nil {
		return err
	}
	s.logf = f
	data, err := io.ReadAll(f)
	if err != nil {
		return err
	}
	if len(data) < logHdrSize {
		// The header is fsynced before the file is ever used, so a short
		// header means we crashed while creating it: start again.
		f.Close()
		s.logf = nil
		return s.createLog(path)
	}
	if string(data[:8]) != logMagic ||
		crc32.Checksum(data[:16], crcTable) != binary.BigEndian.Uint32(data[16:20]) {
		return fmt.Errorf("storage: %s: bad log header", path)
	}
	s.first = binary.BigEndian.Uint64(data[8:16])
	if s.first == 0 {
		return fmt.Errorf("storage: %s: first index is 0", path)
	}

	off := int64(logHdrSize)
	next := s.first
	var lastTerm uint64
	for {
		e, n, ok := decodeRecord(data[off:], next)
		if !ok || e.Term < lastTerm { // terms never decrease in a valid log
			break
		}
		lastTerm = e.Term
		s.ents = append(s.ents, e)
		s.offsets = append(s.offsets, off)
		off += n
		next++
	}
	s.end = off
	if tail := int64(len(data)) - off; tail > 0 {
		s.truncatedBytes = tail
		if err := f.Truncate(off); err != nil {
			return err
		}
		if err := f.Sync(); err != nil {
			return err
		}
	}
	return nil
}

func (s *FileStorage) createLog(path string) error {
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	var hdr [logHdrSize]byte
	copy(hdr[:8], logMagic)
	binary.BigEndian.PutUint64(hdr[8:16], 1)
	binary.BigEndian.PutUint32(hdr[16:20], crc32.Checksum(hdr[:16], crcTable))
	if _, err := f.Write(hdr[:]); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		f.Close()
		return err
	}
	if err := syncDir(s.dir); err != nil {
		f.Close()
		return err
	}
	s.logf = f
	s.first = 1
	s.end = logHdrSize
	return nil
}

// decodeRecord parses one record from b. It returns ok=false for an
// incomplete, corrupt or out-of-sequence record.
func decodeRecord(b []byte, wantIndex uint64) (raft.Entry, int64, bool) {
	if len(b) < recHdrSize {
		return raft.Entry{}, 0, false
	}
	n := binary.BigEndian.Uint32(b[0:4])
	sum := binary.BigEndian.Uint32(b[4:8])
	if n < recFixed || n > maxRecBytes || uint64(len(b)-recHdrSize) < uint64(n) {
		return raft.Entry{}, 0, false
	}
	p := b[recHdrSize : recHdrSize+int(n)]
	if crc32.Checksum(p, crcTable) != sum {
		return raft.Entry{}, 0, false
	}
	e := raft.Entry{
		Index: binary.BigEndian.Uint64(p[0:8]),
		Term:  binary.BigEndian.Uint64(p[8:16]),
		Type:  raft.EntryType(p[16]),
	}
	if e.Index != wantIndex {
		return raft.Entry{}, 0, false
	}
	if len(p) > recFixed {
		e.Data = bytes.Clone(p[recFixed:])
	}
	return e, int64(recHdrSize) + int64(n), true
}

func appendRecord(buf []byte, e raft.Entry) []byte {
	n := recFixed + len(e.Data)
	start := len(buf)
	buf = binary.BigEndian.AppendUint32(buf, uint32(n))
	buf = binary.BigEndian.AppendUint32(buf, 0) // crc placeholder
	buf = binary.BigEndian.AppendUint64(buf, e.Index)
	buf = binary.BigEndian.AppendUint64(buf, e.Term)
	buf = append(buf, byte(e.Type))
	buf = append(buf, e.Data...)
	binary.BigEndian.PutUint32(buf[start+4:], crc32.Checksum(buf[start+recHdrSize:], crcTable))
	return buf
}

func readState(path string) (raft.HardState, error) {
	b, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return raft.HardState{}, nil
	}
	if err != nil {
		return raft.HardState{}, err
	}
	// The file is only ever replaced by an atomic rename of a fully fsynced
	// file, so any damage here is real corruption: refuse to start.
	bad := fmt.Errorf("storage: %s: corrupt state file", path)
	if len(b) < 8+8+2+4 || string(b[:8]) != stateMagic {
		return raft.HardState{}, bad
	}
	body, sum := b[:len(b)-4], binary.BigEndian.Uint32(b[len(b)-4:])
	if crc32.Checksum(body, crcTable) != sum {
		return raft.HardState{}, bad
	}
	term := binary.BigEndian.Uint64(body[8:16])
	vlen := int(binary.BigEndian.Uint16(body[16:18]))
	if len(body) != 18+vlen {
		return raft.HardState{}, bad
	}
	return raft.HardState{Term: term, VotedFor: raft.NodeID(body[18:])}, nil
}

func (s *FileStorage) InitialState() (raft.HardState, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.hs, s.err
}

func (s *FileStorage) SetHardState(hs raft.HardState) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return s.err
	}
	if len(hs.VotedFor) > 0xffff {
		return fmt.Errorf("storage: node id too long")
	}
	b := []byte(stateMagic)
	b = binary.BigEndian.AppendUint64(b, hs.Term)
	b = binary.BigEndian.AppendUint16(b, uint16(len(hs.VotedFor)))
	b = append(b, hs.VotedFor...)
	b = binary.BigEndian.AppendUint32(b, crc32.Checksum(b, crcTable))

	tmp := filepath.Join(s.dir, stateTmp)
	if err := writeFileSync(tmp, b); err != nil {
		return err
	}
	if err := os.Rename(tmp, filepath.Join(s.dir, stateFile)); err != nil {
		return err
	}
	if err := syncDir(s.dir); err != nil {
		// The rename may or may not be durable: we cannot tell which state
		// a restart would see, so stop accepting writes.
		s.err = fmt.Errorf("storage: sync dir after state rename: %w", err)
		return s.err
	}
	s.hs = hs
	return nil
}

func (s *FileStorage) FirstIndex() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.first
}

func (s *FileStorage) LastIndex() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.first + uint64(len(s.ents)) - 1
}

func (s *FileStorage) Term(i uint64) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if i == s.first-1 {
		return 0, nil // becomes the snapshot's term once compaction exists
	}
	if i < s.first {
		return 0, raft.ErrCompacted
	}
	if i-s.first >= uint64(len(s.ents)) {
		return 0, raft.ErrUnavailable
	}
	return s.ents[i-s.first].Term, nil
}

func (s *FileStorage) Entries(lo, hi uint64) ([]raft.Entry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if lo < s.first {
		return nil, raft.ErrCompacted
	}
	if lo > hi || hi > s.first+uint64(len(s.ents)) {
		return nil, raft.ErrUnavailable
	}
	out := make([]raft.Entry, hi-lo)
	copy(out, s.ents[lo-s.first:hi-s.first])
	return out, nil
}

func (s *FileStorage) Append(entries []raft.Entry) error {
	if len(entries) == 0 {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return s.err
	}
	last := s.first + uint64(len(s.ents)) - 1
	if err := raft.CheckAppend(entries, s.first, last); err != nil {
		return err
	}

	// Drop the conflicting suffix, and make the truncation durable before
	// writing over that region. Without this fsync a crash could leave new
	// records followed by intact old ones (same sizes, valid checksums, the
	// next expected index): a log that never existed. Conflicts are rare,
	// so the extra fsync is cheap.
	keep := int(entries[0].Index - s.first)
	off := s.end
	if keep < len(s.ents) {
		off = s.offsets[keep]
		if err := s.logf.Truncate(off); err != nil {
			s.err = fmt.Errorf("storage: truncate log: %w", err)
			return s.err
		}
		if err := s.logf.Sync(); err != nil {
			s.err = fmt.Errorf("storage: fsync log after truncate: %w", err)
			return s.err
		}
		s.ents = s.ents[:keep]
		s.offsets = s.offsets[:keep]
		s.end = off
	}

	var buf []byte
	offs := make([]int64, len(entries))
	for i, e := range entries {
		offs[i] = off + int64(len(buf))
		buf = appendRecord(buf, e)
	}
	if _, err := s.logf.WriteAt(buf, off); err != nil {
		s.err = fmt.Errorf("storage: write log: %w", err)
		return s.err
	}
	if err := s.logf.Sync(); err != nil {
		// After a failed fsync the kernel may have dropped the dirty pages;
		// retrying is not safe (the "fsyncgate" problem). Stop for good.
		s.err = fmt.Errorf("storage: fsync log: %w", err)
		return s.err
	}

	for i, e := range entries {
		e.Data = bytes.Clone(e.Data)
		s.ents = append(s.ents, e)
		s.offsets = append(s.offsets, offs[i])
	}
	s.end = off + int64(len(buf))
	return nil
}

func writeFileSync(path string, b []byte) error {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write(b); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

var _ raft.Storage = (*FileStorage)(nil)
