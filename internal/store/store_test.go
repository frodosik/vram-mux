package store

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

const fp = "0123456789ab"

// ns is a route namespace, the 12-hex prefix a (backend, model) route carries.
const ns = "111111111111"

func key(i int) string { return fmt.Sprintf("%064x", i) }

func name(i, tokens int) string { return FileName(ns, fp, key(i), tokens) }

func write(t *testing.T, dir, name string, size int, mtime time.Time) {
	t.Helper()
	p := filepath.Join(dir, name)
	if err := os.WriteFile(p, make([]byte, size), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(p, mtime, mtime); err != nil {
		t.Fatal(err)
	}
}

func exists(dir, name string) bool { _, err := os.Stat(filepath.Join(dir, name)); return err == nil }

func newStore(t *testing.T, maxBytes, free int64) (*Store, string, map[string]int) {
	t.Helper()
	dir := t.TempDir()
	evicted := map[string]int{}
	s := New(Options{Dir: dir, MaxBytes: maxBytes, MaxAge: 7 * 24 * time.Hour, MinFree: 100,
		OnEvict:   func(ev EvictEvent) { evicted[ev.Reason]++ },
		Log:       slog.New(slog.NewTextHandler(io.Discard, nil)),
		FreeSpace: func(string) (int64, error) { return free, nil }})
	return s, dir, evicted
}

// diskFiles is the folder as the disk reports it: every regular dc-*.session
// whose name the store can index, by name, plus its sidecars, by total size.
// chain.jsonl, the engine's temporaries, and files of other programs are not
// the store's. A dc-*.session whose name the store cannot index, and a sidecar
// whose manifest is missing, is listed in unparseable: Load deletes those, so
// one surviving means the index never owned it.
func diskFiles(t *testing.T, dir string) (map[string]int64, []string) {
	t.Helper()
	ents, err := os.ReadDir(dir)
	if err != nil {
		t.Errorf("the folder is unreadable: %v", err)
		return map[string]int64{}, nil
	}
	disk, unparseable := map[string]int64{}, []string(nil)
	type sidecarSet struct {
		bytes int64
		names []string
	}
	sidecars := map[string]sidecarSet{}
	for _, d := range ents {
		name := d.Name()
		info, err := d.Info()
		if err != nil || !info.Mode().IsRegular() {
			continue
		}
		if !strings.HasPrefix(name, "dc-") || !strings.HasSuffix(name, ".session") {
			if base, ok := sidecarBase(name); ok {
				set := sidecars[base]
				set.bytes += info.Size()
				set.names = append(set.names, name)
				sidecars[base] = set
			}
			continue
		}
		if _, _, _, m := splitName(name); m == nil {
			unparseable = append(unparseable, name)
			continue
		}
		disk[name] = info.Size()
	}
	for base, set := range sidecars {
		if _, ok := disk[base]; !ok {
			unparseable = append(unparseable, set.names...)
			continue
		}
		disk[base] += set.bytes
	}
	return disk, unparseable
}

// trackedFile is one indexed entry's counted total and its manifest size.
type trackedFile struct {
	total, manifest int64
}

// trackedNames is the index as the store reports it: one entry per file it owns,
// the last-key entries in entries and the turn-boundary files held by the prefix
// index, deduped.
func trackedNames(s *Store) map[string]trackedFile {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := map[string]trackedFile{}
	for _, e := range s.all() {
		out[e.Name()] = trackedFile{e.Size, e.manifestSize()}
	}
	return out
}

// assertDiskMatchesStats is the store's invariant: the index owns every session
// file in the folder, every file it owns is on disk at the size it counts, and
// the counted total is under the cap. A file dropped from entries, prefixes, or
// totalBytes without unlinking it fails here, and so does a byte total the cap
// never saw — the production leak: 569 files on disk, 39 counted, 712 GiB
// against an 85.9 GB cap.
func assertDiskMatchesStats(t *testing.T, dir string, s *Store) {
	t.Helper()
	disk, unparseable := diskFiles(t, dir)
	if len(unparseable) > 0 {
		t.Errorf("unparseable session files on disk: %v", unparseable)
	}
	index := trackedNames(s)
	for name, size := range disk {
		if _, ok := index[name]; !ok {
			t.Errorf("orphan: %s (%d bytes) is on disk and not in the index", name, size)
		}
	}
	for name, tf := range index {
		info, err := os.Stat(filepath.Join(dir, name))
		if err != nil {
			t.Errorf("%s is in the index and not on disk: %v", name, err)
			continue
		}
		if info.Size() != tf.manifest {
			t.Errorf("%s: manifest is %d bytes, the index counts %d", name, info.Size(), tf.manifest)
		}
		if size, ok := disk[name]; !ok || size != tf.total {
			t.Errorf("%s: the index counts %d bytes, disk has %d", name, tf.total, size)
		}
	}
	var bytes int64
	for _, size := range disk {
		bytes += size
	}
	files, counted := s.Stats()
	if files != len(disk) {
		t.Errorf("the index counts %d files, disk has %d", files, len(disk))
	}
	if counted != bytes {
		t.Errorf("the index counts %d bytes, disk has %d", counted, bytes)
	}
	if counted > s.opt.MaxBytes {
		t.Errorf("%d bytes counted exceeds the cap %d", counted, s.opt.MaxBytes)
	}
}

// engineSave runs one save exactly as cache.save does: reserve the room, write
// the file under the planned name, index it. The invariant is checked after every
// step, so a leak fails at the save that made it.
func engineSave(t *testing.T, s *Store, dir string, keys []string, tokens, size int, when time.Time) Entry {
	t.Helper()
	e := reserveWriteCommit(t, s, dir, keys, tokens, size, when)
	if e.Tokens > 0 {
		assertDiskMatchesStats(t, dir, s)
	}
	return e
}

// reserveWriteCommit is the same save without the invariant check: the window
// between the engine writing and Commit indexing is a file the index does not
// own yet, so parallel saves check the folder once, when they are all done.
func reserveWriteCommit(t *testing.T, s *Store, dir string, keys []string, tokens, size int, when time.Time) Entry {
	t.Helper()
	name := FileName(ns, fp, keys[len(keys)-1], tokens)
	if !s.Reserve(int64(size)) {
		return Entry{}
	}
	p := filepath.Join(dir, name)
	if err := os.WriteFile(p, make([]byte, size), 0o600); err != nil {
		t.Errorf("write %s: %v", name, err)
		return Entry{}
	}
	if err := os.Chtimes(p, when, when); err != nil {
		t.Errorf("chtimes %s: %v", name, err)
		return Entry{}
	}
	e, err := s.Commit(ns, fp, keys, tokens, tokens)
	if err != nil {
		t.Errorf("commit %s: %v", name, err)
		return Entry{}
	}
	return e
}

func TestLoadCleansUp(t *testing.T) {
	s, dir, _ := newStore(t, 1000, 1<<40)
	now := time.Now()
	write(t, dir, name(1, 20000), 10, now.Add(-8*24*time.Hour)) // past the age limit
	write(t, dir, name(2, 20000), 10, now.Add(-time.Hour))
	write(t, dir, name(3, 20000), 0, now)                        // empty: a broken write
	write(t, dir, "dc-"+key(4)+"-20000.session", 10, now)        // an older format
	write(t, dir, ".dc-abc.1234.tmp", 10, now.Add(-2*time.Hour)) // a dead save's temporary
	write(t, dir, ".dc-def.5678.tmp", 10, now)                   // maybe a save in progress
	write(t, dir, "saved-by-hand.bin", 10, now.Add(-30*24*time.Hour))
	if err := s.Load(); err != nil {
		t.Fatal(err)
	}
	for file, want := range map[string]bool{
		name(1, 20000): false, name(2, 20000): true, name(3, 20000): false,
		"dc-" + key(4) + "-20000.session": false, ".dc-abc.1234.tmp": false,
		".dc-def.5678.tmp": true, "saved-by-hand.bin": true,
	} {
		if exists(dir, file) != want {
			t.Errorf("%s: exists=%v, want %v", file, !want, want)
		}
	}
	if n, _ := s.Stats(); n != 1 {
		t.Errorf("%d files indexed, want 1", n)
	}
}

func TestLoadAccountsSidecarsAndEvictsThemWithTheSession(t *testing.T) {
	s, dir, evicted := newStore(t, 300, 1<<40)
	now := time.Now()
	old, newer := name(1, 10000), name(2, 10000)
	for _, f := range []struct {
		name string
		used time.Time
	}{
		{old, now.Add(-2 * time.Hour)},
		{old + ".kv", now.Add(-2 * time.Hour)},
		{old + ".ckpt.8192", now.Add(-2 * time.Hour)},
		{newer, now.Add(-time.Hour)},
		{newer + ".kv", now.Add(-time.Hour)},
		{newer + ".ckpt.8192", now.Add(-time.Hour)},
	} {
		write(t, dir, f.name, 100, f.used)
	}
	if err := s.Load(); err != nil {
		t.Fatal(err)
	}
	assertDiskMatchesStats(t, dir, s)
	if n, bytes := s.Stats(); n != 1 || bytes != 300 {
		t.Errorf("indexed %d entries %d bytes, want 1 entry 300 bytes", n, bytes)
	}
	if evicted["size"] != 1 {
		t.Errorf("evictions %v, want one sidecar-bearing session evicted", evicted)
	}
	for _, f := range []string{old, old + ".kv", old + ".ckpt.8192"} {
		if exists(dir, f) {
			t.Errorf("evicted session left %s on disk", f)
		}
	}
	for _, f := range []string{newer, newer + ".kv", newer + ".ckpt.8192"} {
		if !exists(dir, f) {
			t.Errorf("surviving session lost %s", f)
		}
	}
}

func TestLoadRemovesOrphanSidecars(t *testing.T) {
	s, dir, evicted := newStore(t, 1<<30, 1<<40)
	now := time.Now()
	live, orphan := name(1, 10000), name(2, 10000)
	write(t, dir, live, 100, now)
	write(t, dir, live+".kv", 200, now)
	write(t, dir, live+".ckpt.8192", 50, now)
	write(t, dir, orphan+".kv", 200, now)
	write(t, dir, orphan+".ckpt.8192", 50, now)
	if err := s.Load(); err != nil {
		t.Fatal(err)
	}
	assertDiskMatchesStats(t, dir, s)
	if evicted["orphan_sidecar"] != 1 {
		t.Errorf("evictions %v, want the orphan sidecars removed", evicted)
	}
	for _, f := range []string{orphan, orphan + ".kv", orphan + ".ckpt.8192"} {
		if exists(dir, f) {
			t.Errorf("orphan %s stayed on disk", f)
		}
	}
	if n, bytes := s.Stats(); n != 1 || bytes != 350 {
		t.Errorf("indexed %d entries %d bytes, want 1 entry 350 bytes", n, bytes)
	}
}

func TestCommitCountsAndRenamesSidecars(t *testing.T) {
	s, dir, evicted := newStore(t, 1<<30, 1<<40)
	now := time.Now()
	turn := []string{key(1), key(2)}
	planned := name(2, 30000)
	write(t, dir, planned, 300, now)
	write(t, dir, planned+".kv", 700, now.Add(time.Second))
	write(t, dir, planned+".ckpt.8192", 400, now.Add(2*time.Second))
	e, err := s.Commit(ns, fp, turn, 30000, 30123)
	if err != nil {
		t.Fatal(err)
	}
	if e.Tokens != 30123 || e.Name() != name(2, 30123) {
		t.Fatalf("commit renamed to %s/%d, want %s/30123", e.Name(), e.Tokens, name(2, 30123))
	}
	if e.SessionSize != 300 || e.Size != 1400 {
		t.Errorf("commit counted manifest %d total %d, want 300 and 1400", e.SessionSize, e.Size)
	}
	for _, f := range []string{planned, planned + ".kv", planned + ".ckpt.8192"} {
		if exists(dir, f) {
			t.Errorf("rename left %s behind", f)
		}
	}
	for _, f := range []string{e.Name(), e.Name() + ".kv", e.Name() + ".ckpt.8192"} {
		if !exists(dir, f) {
			t.Errorf("rename lost %s", f)
		}
	}
	assertDiskMatchesStats(t, dir, s)
	// A later save of the same key supersedes the old entry and every sidecar it
	// owns; the new manifest and sidecars land at the count the engine reports.
	planned = name(2, 40000)
	write(t, dir, planned, 350, now.Add(time.Minute))
	write(t, dir, planned+".kv", 650, now.Add(time.Minute))
	e, err = s.Commit(ns, fp, turn, 40000, 30123)
	if err != nil {
		t.Fatal(err)
	}
	if evicted["superseded"] != 1 {
		t.Errorf("evictions %v, want the superseded sidecar-bearing file dropped", evicted)
	}
	if e.Size != 1000 || e.SessionSize != 350 {
		t.Errorf("superseding save counted manifest %d total %d, want 350 and 1000", e.SessionSize, e.Size)
	}
	for _, f := range []string{e.Name(), e.Name() + ".kv"} {
		if !exists(dir, f) {
			t.Errorf("superseding save lost %s", f)
		}
	}
	if exists(dir, e.Name()+".ckpt.8192") {
		t.Error("superseding save kept the old checkpoint sidecar")
	}
	assertDiskMatchesStats(t, dir, s)
}

func TestLoadIndexesLegacyNames(t *testing.T) {
	s, dir, _ := newStore(t, 1<<30, 1<<40)
	now := time.Now()
	write(t, dir, FileName("", fp, key(1), 20000), 10, now)
	write(t, dir, FileName(ns, fp, key(2), 20000), 10, now)
	if err := s.Load(); err != nil {
		t.Fatal(err)
	}
	if n, bytes := s.Stats(); n != 2 || bytes != 20 {
		t.Errorf("legacy and namespaced files: %d files %d bytes, want 2 20", n, bytes)
	}
	if _, ok := s.Lookup("", fp, []string{key(1)}, 20000); !ok {
		t.Error("the legacy file is not found in the legacy namespace")
	}
	if _, ok := s.Lookup(ns, fp, []string{key(2)}, 20000); !ok {
		t.Error("the namespaced file is not found in its namespace")
	}
}

func TestKeepFingerprintIsScopedPerRoute(t *testing.T) {
	s, dir, evicted := newStore(t, 1<<30, 1<<40)
	now := time.Now()
	strata, llama := NamespaceOf("strata", "flash-next"), NamespaceOf("llama", "swift-27b")
	write(t, dir, FileName(strata, fp, key(1), 20000), 10, now)
	write(t, dir, FileName(strata, "ffffffffffff", key(2), 20000), 10, now)
	write(t, dir, FileName(llama, "eeeeeeeeeeee", key(3), 20000), 10, now)
	if err := s.Load(); err != nil {
		t.Fatal(err)
	}
	// The 27B parent learns its own fingerprint: only its route's stale files go.
	s.KeepFingerprint(llama, "eeeeeeeeeeee")
	if !exists(dir, FileName(strata, fp, key(1), 20000)) || !exists(dir, FileName(strata, "ffffffffffff", key(2), 20000)) {
		t.Error("learning the 27B fingerprint evicted flash-next's sessions")
	}
	if evicted["fingerprint"] != 0 {
		t.Errorf("nothing of llama's route was evicted: %v", evicted)
	}
	// Its route's other fingerprints go, and only those.
	s.KeepFingerprint(llama, "dddddddddddd")
	if !exists(dir, FileName(strata, fp, key(1), 20000)) || exists(dir, FileName(llama, "eeeeeeeeeeee", key(3), 20000)) {
		t.Errorf("KeepFingerprint kept the wrong files: %v", evicted)
	}
}

func TestAdoptMovesLegacyFilesIntoTheirRoute(t *testing.T) {
	s, dir, _ := newStore(t, 1<<30, 1<<40)
	now := time.Now()
	strata := NamespaceOf("strata", "flash-next")
	write(t, dir, FileName("", fp, key(1), 20000), 10, now)
	write(t, dir, FileName("", "ffffffffffff", key(2), 20000), 10, now)
	write(t, dir, FileName(NamespaceOf("llama", "swift-27b"), "dddddddddddd", key(3), 20000), 10, now)
	if err := s.Load(); err != nil {
		t.Fatal(err)
	}
	if n := s.Adopt(strata, fp); n != 1 {
		t.Fatalf("Adopt moved %d files, want 1", n)
	}
	if exists(dir, FileName("", fp, key(1), 20000)) {
		t.Error("the legacy file is still under its old name")
	}
	moved := FileName(strata, fp, key(1), 20000)
	if !exists(dir, moved) {
		t.Fatalf("%s is gone", moved)
	}
	if _, ok := s.Lookup(strata, fp, []string{key(1)}, 20000); !ok {
		t.Error("the adopted file is not found in its namespace")
	}
	if _, ok := s.Lookup("", fp, []string{key(1)}, 20000); ok {
		t.Error("the adopted file is still found under the legacy namespace")
	}
	if _, ok := s.Lookup("", "ffffffffffff", []string{key(2)}, 20000); !ok {
		t.Error("Adopt took a legacy file of another fingerprint")
	}
}

func TestCapIsGlobalAcrossRoutes(t *testing.T) {
	s, dir, _ := newStore(t, 250, 1<<40)
	now := time.Now()
	strata, llama := NamespaceOf("strata", "flash-next"), NamespaceOf("llama", "swift-27b")
	for i := 1; i <= 4; i++ { // 1 is the least recently used, across both routes
		nsOf := strata
		if i%2 == 0 {
			nsOf = llama
		}
		write(t, dir, FileName(nsOf, fp, key(i), 20000), 100, now.Add(time.Duration(i-10)*time.Minute))
	}
	if err := s.Load(); err != nil {
		t.Fatal(err)
	}
	if !exists(dir, FileName(strata, fp, key(3), 20000)) || !exists(dir, FileName(llama, fp, key(4), 20000)) ||
		exists(dir, FileName(strata, fp, key(2), 20000)) {
		t.Fatal("the cap kept the wrong files across routes")
	}
}

func TestCapAndLRU(t *testing.T) {
	s, dir, _ := newStore(t, 250, 1<<40)
	now := time.Now()
	for i := 1; i <= 4; i++ { // 1 is the least recently used
		write(t, dir, name(i, 20000), 100, now.Add(time.Duration(i-10)*time.Minute))
	}
	if err := s.Load(); err != nil {
		t.Fatal(err)
	}
	if !exists(dir, name(3, 20000)) || !exists(dir, name(4, 20000)) || exists(dir, name(2, 20000)) {
		t.Fatal("the cap kept the wrong files")
	}
	s.Touch(Entry{Namespace: ns, Fingerprint: fp, Key: key(3), Tokens: 20000}) // 3 is now the most recent
	if !s.Reserve(100) || exists(dir, name(4, 20000)) || !exists(dir, name(3, 20000)) {
		t.Fatal("Reserve evicted the wrong file")
	}
	if s.Reserve(300) {
		t.Error("a file bigger than the cap fits")
	}
}

func TestDiskFloorWins(t *testing.T) {
	s, dir, evicted := newStore(t, 1<<30, 0)
	s.opt.MinFree = 1000
	for i := 1; i <= 3; i++ {
		write(t, dir, name(i, 20000), 100, time.Now().Add(time.Duration(i)*time.Second))
	}
	if err := s.Load(); err != nil {
		t.Fatal(err)
	}
	s.opt.FreeSpace = func(string) (int64, error) { return 1050, nil } // needs 50 more: the oldest goes
	if !s.Reserve(100) || exists(dir, name(1, 20000)) || !exists(dir, name(2, 20000)) {
		t.Fatal("wrong eviction for the disk floor")
	}
	s.opt.FreeSpace = func(string) (int64, error) { return 500, nil } // no room even with every file gone
	if s.Reserve(100) {
		t.Fatal("saved below the disk floor")
	}
	if n, _ := s.Stats(); n != 2 || evicted["disk"] != 1 {
		t.Errorf("a hopeless reserve evicted files: %d left, %v", n, evicted)
	}
	s.opt.FreeSpace = func(string) (int64, error) { return 0, os.ErrPermission }
	if s.Reserve(1) {
		t.Error("statfs failing still reserved")
	}
}

func TestAnyFingerprint(t *testing.T) {
	s, dir, _ := newStore(t, 1<<30, 1<<40)
	if s.AnyFingerprint(ns) != "" {
		t.Error("an empty store gave a fingerprint")
	}
	now := time.Now()
	write(t, dir, FileName(ns, "aaaaaaaaaaaa", key(1), 20000), 10, now.Add(-2*time.Hour))
	write(t, dir, FileName(ns, fp, key(2), 20000), 10, now.Add(-time.Hour))
	write(t, dir, FileName("222222222222", fp, key(3), 20000), 10, now) // another route, the newest
	if err := s.Load(); err != nil {
		t.Fatal(err)
	}
	if got := s.AnyFingerprint(ns); got != fp {
		t.Errorf("AnyFingerprint = %q, want the most recently used file of this route", got)
	}
	s.Touch(Entry{Namespace: ns, Fingerprint: "aaaaaaaaaaaa", Key: key(1), Tokens: 20000})
	if got := s.AnyFingerprint(ns); got != "aaaaaaaaaaaa" {
		t.Errorf("After a Touch, AnyFingerprint = %q, want the file just used", got)
	}
	if got := s.AnyFingerprint("222222222222"); got != fp {
		t.Errorf("the other route's AnyFingerprint = %q, want %q", got, fp)
	}
}

func TestAnyFingerprintTie(t *testing.T) {
	s, dir, _ := newStore(t, 1<<30, 1<<40)
	now := time.Now()
	write(t, dir, FileName(ns, "aaaaaaaaaaaa", key(1), 20000), 10, now)
	write(t, dir, FileName(ns, "bbbbbbbbbbbb", key(2), 20000), 10, now)
	if err := s.Load(); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 20; i++ { // map order is randomized: the tie must break the same way
		if got := s.AnyFingerprint(ns); got != "bbbbbbbbbbbb" {
			t.Fatalf("AnyFingerprint = %q, want the higher file name for the same mtime", got)
		}
	}
}

func TestCommitLookupAndCorruptFiles(t *testing.T) {
	s, dir, _ := newStore(t, 1<<30, 1<<40)
	t1 := []string{key(1)}
	t2 := []string{key(1), key(2), key(3)}
	t3 := []string{key(1), key(2), key(3), key(4), key(5)}

	write(t, dir, name(1, 20000), 10, time.Now())
	if _, err := s.Commit(ns, fp, t1, 20000, 20000); err != nil {
		t.Fatal(err)
	}
	if e, ok := s.Lookup(ns, fp, t3, 40000); !ok || e.Key != key(1) {
		t.Fatal("turn 3 does not find turn 1's file")
	}
	if e, ok := s.Lookup(ns, fp, t3, 10000); !ok || e.Key != key(1) {
		t.Error("the conversation's own turn boundary must pass the prompt filter")
	}
	if _, ok := s.Lookup(ns, "ffffffffffff", t3, 40000); ok {
		t.Error("found under another fingerprint")
	}
	if _, ok := s.Lookup("222222222222", fp, t3, 40000); ok {
		t.Error("found in another route's namespace")
	}
	// Covered looks only at the conversation's own last key: t2's key(2) has no
	// file, so no count covers it, and turn 1's file covers exactly its own count.
	if s.Covered(ns, fp, t2, 1) || !s.Covered(ns, fp, t1, 20000) || s.Covered(ns, fp, t1, 20001) {
		t.Error("Covered must look only at the conversation's own last key")
	}

	// The engine counted 30123 tokens where 30000 were planned: renamed, and turn 1's
	// file survives as a turn-boundary, its key in the prefix index
	write(t, dir, name(3, 30000), 10, time.Now())
	if e, err := s.Commit(ns, fp, t2, 30000, 30123); err != nil || e.Tokens != 30123 || !exists(dir, name(3, 30123)) {
		t.Fatalf("commit with another count: %+v %v", e, err)
	}
	if !exists(dir, name(1, 20000)) {
		t.Error("turn 1's file did not survive as a turn-boundary")
	}
	if e, ok := s.Lookup(ns, fp, t2, 25000); !ok || e.Key != key(3) || e.Tokens != 30123 {
		t.Errorf("the conversation's own last key: %+v %v, want turn 2's file", e, ok)
	}
	// A chain key that was never terminal names no file: key(2) resolves to
	// nothing at any prompt, and the descent reaches turn 1's boundary, whose
	// file is restored only by a prompt that can hold its 20000 tokens.
	if _, ok := s.Lookup(ns, fp, []string{key(2), key(9)}, 31000); ok {
		t.Error("a key that was never terminal resolved to a longer file")
	}
	if e, ok := s.Lookup(ns, fp, []string{key(1), key(2), key(9)}, 25000); !ok || e.Key != key(1) || e.Tokens != 20000 {
		t.Errorf("the descent to turn 1's boundary: %+v %v, want turn 1's file", e, ok)
	}
	if _, ok := s.Lookup(ns, fp, []string{key(1), key(2), key(9)}, 15000); ok {
		t.Error("a prompt shorter than the boundary file restored it")
	}
	if _, err := s.Commit(ns, fp, t3, 1, 1); err == nil {
		t.Error("committed a file the engine did not write")
	}

	// truncated behind our back: dropped on lookup, and the descent lands on turn 1's file
	if err := os.Truncate(filepath.Join(dir, name(3, 30123)), 5); err != nil {
		t.Fatal(err)
	}
	if e, ok := s.Lookup(ns, fp, t3, 40000); !ok || e.Key != key(1) || exists(dir, name(3, 30123)) {
		t.Errorf("a changed file was restored, or the descent lost turn 1's file: %+v %v", e, ok)
	}
}

// A fork whose chain reaches an earlier turn finds that turn's own file, the
// files of turn boundaries survive every later commit, and a restart rebuilds
// the prefix index from the chain side index.
func TestPrefixIndexSurvivesCommitsAndRestart(t *testing.T) {
	s, dir, _ := newStore(t, 1<<30, 1<<40)
	t1 := []string{key(1)}
	t2 := []string{key(1), key(2), key(3)}
	t3 := []string{key(1), key(2), key(3), key(4), key(5)}
	t4 := append(append([]string(nil), t3...), key(6), key(7))

	write(t, dir, name(1, 20000), 10, time.Now())
	if _, err := s.Commit(ns, fp, t1, 20000, 20000); err != nil {
		t.Fatal(err)
	}
	write(t, dir, name(3, 30000), 20, time.Now())
	if _, err := s.Commit(ns, fp, t2, 30000, 30000); err != nil {
		t.Fatal(err)
	}
	write(t, dir, name(5, 40000), 30, time.Now())
	if _, err := s.Commit(ns, fp, t3, 40000, 40000); err != nil {
		t.Fatal(err)
	}

	// Every turn boundary's file survives the commits after it
	if !exists(dir, name(1, 20000)) || !exists(dir, name(3, 30000)) || !exists(dir, name(5, 40000)) {
		t.Fatal("a turn-boundary file did not survive the next commit")
	}
	// A fork reaches the newest turn boundary: its own last-key entry passes
	// unfiltered
	if e, ok := s.Lookup(ns, fp, t4, 35000); !ok || e.Key != key(5) || e.Tokens != 40000 {
		t.Errorf("fork lookup: %+v %v, want turn 3's file", e, ok)
	}
	// key(2) was never a terminal key, so it names no file at any prompt. key(3),
	// the turn-boundary file of 30000 tokens, is restored by a prompt that can
	// hold it and skipped by a shorter one.
	if _, ok := s.Lookup(ns, fp, []string{key(2), key(6)}, 35000); ok {
		t.Error("a key that was never terminal resolved to a deeper file")
	}
	if e, ok := s.Lookup(ns, fp, []string{key(3), key(6)}, 35000); !ok || e.Key != key(3) || e.Tokens != 30000 {
		t.Errorf("fork boundary lookup: %+v %v, want turn 2's file", e, ok)
	}
	if _, ok := s.Lookup(ns, fp, []string{key(3), key(6)}, 25000); ok {
		t.Error("a prompt shorter than the boundary file restored it")
	}

	// Restart: a fresh store on the same folder rebuilds the prefix index from
	// the chain side index, and the fork finds turn 2's file again
	s2 := New(Options{Dir: dir, MaxBytes: 1 << 30, MaxAge: 7 * 24 * time.Hour, MinFree: 100,
		Log: slog.New(slog.NewTextHandler(io.Discard, nil)), FreeSpace: func(string) (int64, error) { return 1 << 40, nil }})
	if err := s2.Load(); err != nil {
		t.Fatal(err)
	}
	if e, ok := s2.Lookup(ns, fp, []string{key(3), key(6)}, 35000); !ok || e.Key != key(3) || e.Tokens != 30000 {
		t.Errorf("after a restart: %+v %v, want turn 2's file", e, ok)
	}
	if _, ok := s2.Lookup(ns, fp, []string{key(2), key(6)}, 35000); ok {
		t.Error("the restart rebuilt an alias for a key that was never terminal")
	}
}

// The measured session-save bug: a new conversation shares the opening chain keys
// of an older, much deeper one — the same system prompt and the same first
// messages, a 3,309-token root inside an 116k conversation — and every shared key
// resolves to the deep session's file. Covered must consult only the
// conversation's own last key, so the 20k and 43k conversations are never marked
// on_disk and their saves run.
func TestNewSessionSharingRootKeyIsNotCovered(t *testing.T) {
	s, dir, _ := newStore(t, 1<<30, 1<<40)
	deep := []string{key(1), key(2), key(3), key(4)}
	write(t, dir, name(4, 116000), 60, time.Now())
	if _, err := s.Commit(ns, fp, deep, 116000, 116000); err != nil {
		t.Fatal(err)
	}
	// The new session: its launch boundary at 20,802 tokens, then 43,278, both
	// sharing key(1) and key(2) with the deep session.
	launch := []string{key(1), key(2), key(9)}
	grown := []string{key(1), key(2), key(9), key(10)}
	if s.Covered(ns, fp, launch, 20802-4096) || s.Covered(ns, fp, grown, 43278-4096) {
		t.Error("sharing an ancestor key with a deep session marked the new conversation on_disk")
	}
	// Its own saves run, each keyed by its own last key
	write(t, dir, name(9, 20802), 12, time.Now())
	if _, err := s.Commit(ns, fp, launch, 20802, 20802); err != nil {
		t.Fatal(err)
	}
	if !exists(dir, name(9, 20802)) || !s.Covered(ns, fp, launch, 20802-4096) {
		t.Error("the 20k conversation's own boundary is not on disk and covering it")
	}
	write(t, dir, name(10, 43278), 24, time.Now())
	if _, err := s.Commit(ns, fp, grown, 43278, 43278); err != nil {
		t.Fatal(err)
	}
	if !exists(dir, name(10, 43278)) || !s.Covered(ns, fp, grown, 43278-4096) {
		t.Error("the 43k conversation's own boundary is not on disk and covering it")
	}
	// The deep session's file is still its own, and a chain reaching key(4) finds it
	if e, ok := s.Lookup(ns, fp, []string{key(1), key(2), key(3), key(4), key(11)}, 120000); !ok || e.Tokens != 116000 {
		t.Errorf("the deep conversation's own boundary: %+v %v, want its 116000-token file", e, ok)
	}
}

// The prefix index never aliases forward. A lookup for a chain that shares
// key(1) with a deep session finds only files whose own saved count is at or
// below the prompt, and a restart rebuilds the same rule.
func TestPrefixIndexNeverAliasesLongerDescendant(t *testing.T) {
	s, dir, _ := newStore(t, 1<<30, 1<<40)
	deep := []string{key(1), key(2), key(3), key(4)}
	write(t, dir, name(4, 116000), 60, time.Now())
	if _, err := s.Commit(ns, fp, deep, 116000, 116000); err != nil {
		t.Fatal(err)
	}
	// The new session's 20k prompt shares key(1): the deep file is not restored
	if _, ok := s.Lookup(ns, fp, []string{key(1), key(7)}, 20000); ok {
		t.Error("a 20k prompt restored the 116k file through a shared key")
	}
	// The session's own boundary is what its fork finds
	write(t, dir, name(7, 19000), 12, time.Now())
	if _, err := s.Commit(ns, fp, []string{key(1), key(7)}, 19000, 19000); err != nil {
		t.Fatal(err)
	}
	if e, ok := s.Lookup(ns, fp, []string{key(1), key(7), key(8)}, 20000); !ok || e.Name() != name(7, 19000) {
		t.Errorf("the fork of the 20k session: %+v %v, want its own 19000-token file", e, ok)
	}
	// A restart rebuilds the prefix index with the same rule
	s2 := New(Options{Dir: dir, MaxBytes: 1 << 30, MaxAge: 7 * 24 * time.Hour, MinFree: 100,
		Log: slog.New(slog.NewTextHandler(io.Discard, nil)), FreeSpace: func(string) (int64, error) { return 1 << 40, nil }})
	if err := s2.Load(); err != nil {
		t.Fatal(err)
	}
	if _, ok := s2.Lookup(ns, fp, []string{key(1), key(9)}, 20000); ok {
		t.Error("the restart aliased key(1) forward to a longer file")
	}
	if e, ok := s2.Lookup(ns, fp, []string{key(1), key(7), key(8)}, 20000); !ok || e.Name() != name(7, 19000) {
		t.Errorf("after a restart: %+v %v, want the session's own file", e, ok)
	}
}

// The chain side index is written atomically at Commit; a half-written line is
// cleaned at Load, and the rebuild keeps the chains of files that are on disk.
func TestChainTornLinesCleanAtLoad(t *testing.T) {
	s, dir, _ := newStore(t, 1<<30, 1<<40)
	write(t, dir, name(2, 20000), 10, time.Now())
	if _, err := s.Commit(ns, fp, []string{key(1), key(2)}, 20000, 20000); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(filepath.Join(dir, "chain.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(raw), `"`+key(1)+`"`) {
		t.Errorf("the chain side index does not name the prefix key: %s", raw)
	}

	// a half-written line, as a crash leaves it: torn, and no file behind it
	f, err := os.OpenFile(filepath.Join(dir, "chain.jsonl"), os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	torn := `{"Namespace":"` + ns + `","Fingerprint":"` + fp + `","Key":"` + key(4) +
		`","Toks":50000,"Name":"` + name(4, 50000) + `","Keys":["` + key(1) + `","` + key(4) + `")`
	if _, err := f.WriteString(torn); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()

	s2 := New(Options{Dir: dir, MaxBytes: 1 << 30, MaxAge: 7 * 24 * time.Hour, MinFree: 100,
		Log: slog.New(slog.NewTextHandler(io.Discard, nil)), FreeSpace: func(string) (int64, error) { return 1 << 40, nil }})
	if err := s2.Load(); err != nil {
		t.Fatal(err)
	}
	raw, err = os.ReadFile(filepath.Join(dir, "chain.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(raw), `"`+key(4)+`"`) {
		t.Errorf("the torn line survived Load: %s", raw)
	}
	// key(1) was never terminal, so the rebuild gives it no file, and a chain
	// reaching key(2), the terminal key of the clean line, finds that file.
	if _, ok := s2.Lookup(ns, fp, []string{key(1), key(5)}, 20000); ok {
		t.Error("the rebuild aliased a key that was never terminal")
	}
	if e, ok := s2.Lookup(ns, fp, []string{key(1), key(2), key(5)}, 20000); !ok || e.Tokens != 20000 || e.Name() != name(2, 20000) {
		t.Errorf("after a torn line: %+v %v, want the file of the clean chain", e, ok)
	}
}

// The startup case: the folder is full of legacy unprefixed files from the
// single-route build, and the first save of a namespaced route has to count them
// against the global cap. Legacy files are in the LRU like any other, so the
// least recently used go first, and the disk pressure the owner worried about
// does not appear: the save is admitted after the prune, not refused.
func TestLegacyFilesCountAgainstTheGlobalCap(t *testing.T) {
	s, dir, _ := newStore(t, 300, 1<<40)
	now := time.Now()
	strata := NamespaceOf("strata", "flash-next")
	for i := 1; i <= 3; i++ { // legacy 3-group names, oldest first
		write(t, dir, FileName("", fp, key(i), 20000), 100, now.Add(time.Duration(i-30)*time.Minute))
	}
	if err := s.Load(); err != nil {
		t.Fatal(err)
	}
	if n, bytes := s.Stats(); n != 3 || bytes != 300 {
		t.Fatalf("startup: %d files %d bytes, want 3 300", n, bytes)
	}
	if !s.Reserve(250) {
		t.Fatal("the first prefixed save was refused")
	}
	write(t, dir, FileName(strata, fp, key(4), 250), 250, now)
	if _, err := s.Commit(strata, fp, []string{key(4)}, 250, 250); err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 3; i++ {
		if exists(dir, FileName("", fp, key(i), 20000)) {
			t.Errorf("legacy file %d survived the cap", i)
		}
	}
	if !exists(dir, FileName(strata, fp, key(4), 250)) {
		t.Error("the prefixed save is not on disk")
	}
	if n, bytes := s.Stats(); n != 1 || bytes != 250 {
		t.Errorf("after the save: %d files %d bytes, want 1 250", n, bytes)
	}
}

// The production leak: one conversation saved every 2-3 minutes, 150875 ->
// 152461 -> 154050 -> 155032 tokens. A save is keyed by the last chain key, so
// repeated saves of the same conversation overwrite the last-key entry with a
// longer file, and the older file of that key stayed on disk with nothing
// counting it. 50 growth saves of one key, 10k -> 155k tokens, must leave
// exactly one file, and the cap must see every byte.
func TestRepeatedGrowthSavesOnTheSameKeyLeaveNoOrphans(t *testing.T) {
	maxBytes := int64(400 << 10)
	s, dir, evicted := newStore(t, maxBytes, 1<<40)
	start := time.Now()
	chain := []string{key(1), key(2), key(3)}
	tokens, written := 10000, int64(0)
	saves := 0
	for i := 0; i < 50; i++ {
		size := 2 * tokens // 2 bytes per token: 50 saves are ~20x the cap
		if e := engineSave(t, s, dir, chain, tokens, size, start.Add(time.Duration(i)*time.Minute)); e.Tokens > 0 {
			saves++
			written += int64(size)
		}
		tokens += 2900
	}
	if saves < 50 {
		t.Fatalf("%d saves ran, want 50", saves)
	}
	if written < 5*maxBytes {
		t.Fatalf("the saves wrote %d bytes, want over 5x the cap %d", written, maxBytes)
	}
	// One file: the newest save of the key. Every superseded file is unlinked.
	want := FileName(ns, fp, key(3), tokens-2900)
	if !exists(dir, want) {
		t.Errorf("%s is not on disk", want)
	}
	if n, bytes := s.Stats(); n != 1 {
		t.Errorf("%d files in the index, want 1 (the disk has %d bytes)", n, bytes)
	}
	assertDiskMatchesStats(t, dir, s)
	// Every save unlinked exactly one older file of this key, either as the entry
	// it replaced (superseded) or as the oldest under the cap (size).
	if evicted["superseded"]+evicted["size"] != 49 {
		t.Errorf("evictions %v, want one older file of the key unlinked by every save", evicted)
	}
}

// 50 saves, each at its own turn boundary: the files of the earlier turns live
// only in the prefix index, and the cap must count them. A restart loads the
// folder, prunes it under the cap, rebuilds the prefix index, and the disk still
// matches the index.
func TestGrowthAcrossTurnBoundariesSurvivesRestart(t *testing.T) {
	maxBytes := int64(2 << 20)
	s, dir, _ := newStore(t, maxBytes, 1<<40)
	start := time.Now()
	tokens := 10000
	var chain []string
	var turns []struct {
		keys   []string
		tokens int
	}
	for i := 0; i < 50; i++ {
		chain = append(chain, key(2*i+1), key(2*i+2)) // two new chain keys per turn
		engineSave(t, s, dir, chain, tokens, 2*tokens, start.Add(time.Duration(i)*time.Minute))
		turns = append(turns, struct {
			keys   []string
			tokens int
		}{append([]string(nil), chain...), tokens})
		tokens += 2900
	}
	// A fresh store on the same folder: Load indexes every file, replays the
	// chain, and prunes the over-cap total at startup.
	s2 := New(Options{Dir: dir, MaxBytes: maxBytes, MaxAge: 7 * 24 * time.Hour, MinFree: 100,
		Log: slog.New(slog.NewTextHandler(io.Discard, nil)), FreeSpace: func(string) (int64, error) { return 1 << 40, nil }})
	if err := s2.Load(); err != nil {
		t.Fatal(err)
	}
	assertDiskMatchesStats(t, dir, s2)
	if _, bytes := s2.Stats(); bytes > maxBytes {
		t.Errorf("%d bytes after startup, want under the cap %d", bytes, maxBytes)
	}
	// Every turn boundary on disk is what its own key resolves to, and a file
	// that is gone leaves no alias behind: Covered is exactly the disk.
	surviving := 0
	for i, tr := range turns {
		name := FileName(ns, fp, tr.keys[len(tr.keys)-1], tr.tokens)
		onDisk := exists(dir, name)
		if onDisk != s2.Covered(ns, fp, tr.keys, tr.tokens) {
			t.Errorf("turn %d: %s exists=%v, the index covers=%v", i, name, onDisk, s2.Covered(ns, fp, tr.keys, tr.tokens))
		}
		if !onDisk {
			continue
		}
		surviving++
		// A fork behind this boundary finds this file, not a deeper one.
		fork := append(append([]string(nil), tr.keys...), key(1000+i))
		if e, ok := s2.Lookup(ns, fp, fork, tr.tokens); !ok || e.Name() != name {
			t.Errorf("fork behind turn %d: %+v %v, want %s", i, e, ok, name)
		}
	}
	if surviving < 2 {
		t.Errorf("%d turn-boundary files survived, want the newest turns kept", surviving)
	}
}

// A commit whose rename lands on a name the index already owns: the file under
// that name is unlinked with its entry before the rename buries it.
func TestCommitRenameOntoATrackedNameUnlinksIt(t *testing.T) {
	s, dir, evicted := newStore(t, 1<<30, 1<<40)
	now := time.Now()
	turn := []string{key(1), key(2), key(3)}
	// The engine writes under the planned count, Commit renames it to the count
	// the engine reported.
	write(t, dir, name(3, 30000), 30000, now)
	if e, err := s.Commit(ns, fp, turn, 30000, 30123); err != nil || e.Tokens != 30123 {
		t.Fatalf("the first save: %+v %v", e, err)
	}
	assertDiskMatchesStats(t, dir, s)
	// The next save planned 40000, the engine counted 30123: the rename lands on
	// the name the index owns, so that entry and file go first.
	write(t, dir, name(3, 40000), 40000, now.Add(time.Minute))
	e, err := s.Commit(ns, fp, turn, 40000, 30123)
	if err != nil || e.Tokens != 30123 {
		t.Fatalf("the rename onto a tracked name: %+v %v", e, err)
	}
	assertDiskMatchesStats(t, dir, s)
	if n, bytes := s.Stats(); n != 1 || bytes != 40000 {
		t.Errorf("after the rename: %d files %d bytes, want 1 40000", n, bytes)
	}
	if evicted["superseded"] != 1 {
		t.Errorf("evictions %v, want the overwritten file unlinked", evicted)
	}
}

// Startup over the cap: every file is indexed, the total is pruned to the cap at
// Load, and nothing is left on disk outside the index.
func TestLoadPrunesTheFolderOverTheCapAtStartup(t *testing.T) {
	s, dir, evicted := newStore(t, 300, 1<<40)
	now := time.Now()
	for i := 1; i <= 10; i++ { // 10 files, 1000 bytes total, over a 300-byte cap
		write(t, dir, name(i, 10000+i), 100, now.Add(time.Duration(i-100)*time.Minute))
	}
	if err := s.Load(); err != nil {
		t.Fatal(err)
	}
	assertDiskMatchesStats(t, dir, s)
	if evicted["size"] != 7 {
		t.Errorf("evictions %v, want 7 files pruned at startup", evicted)
	}
}

// One key, several token counts on disk: Load keeps the longest and unlinks the
// duplicates, so a key names one file.
func TestLoadKeepsOneFilePerKey(t *testing.T) {
	s, dir, _ := newStore(t, 1<<30, 1<<40)
	now := time.Now()
	write(t, dir, name(3, 10000), 100, now)
	write(t, dir, name(3, 15000), 150, now.Add(time.Minute))
	write(t, dir, name(3, 12000), 120, now.Add(2*time.Minute))
	if err := s.Load(); err != nil {
		t.Fatal(err)
	}
	if !exists(dir, name(3, 15000)) {
		t.Error("the longest file of the key did not survive")
	}
	for _, tokens := range []int{10000, 12000} {
		if exists(dir, name(3, tokens)) {
			t.Errorf("the duplicate %d-token file stayed on disk", tokens)
		}
	}
	assertDiskMatchesStats(t, dir, s)
}

// Adopt renames a legacy file onto a name the index already owns: the file under
// that name goes with its entry, and the folder keeps one file per key.
func TestAdoptUnlinksTheFileItsRenameOverwrites(t *testing.T) {
	s, dir, _ := newStore(t, 1<<30, 1<<40)
	now := time.Now()
	strata := NamespaceOf("strata", "flash-next")
	write(t, dir, FileName("", fp, key(1), 20000), 100, now)
	write(t, dir, FileName(strata, fp, key(1), 20000), 100, now.Add(time.Minute))
	write(t, dir, FileName("", fp, key(2), 30000), 100, now.Add(2*time.Minute))
	write(t, dir, FileName(strata, fp, key(2), 30000), 100, now.Add(3*time.Minute))
	if err := s.Load(); err != nil {
		t.Fatal(err)
	}
	assertDiskMatchesStats(t, dir, s)
	if n := s.Adopt(strata, fp); n != 2 {
		t.Fatalf("Adopt moved %d files, want 2", n)
	}
	for _, k := range []string{key(1), key(2)} {
		if exists(dir, FileName("", fp, k, 20000)) || exists(dir, FileName("", fp, k, 30000)) {
			t.Errorf("the legacy file of %s is still under its old name", k)
		}
	}
	assertDiskMatchesStats(t, dir, s)
	if n, bytes := s.Stats(); n != 2 || bytes != 200 {
		t.Errorf("after Adopt: %d files %d bytes, want 2 200", n, bytes)
	}
	for _, k := range []string{key(1), key(2)} {
		if _, ok := s.Lookup(strata, fp, []string{k}, 30000); !ok {
			t.Errorf("the adopted file of %s is not found", k)
		}
	}
}

// The turn-boundary files the prefix index holds are under the cap: a save that
// needs room evicts them, and the counted total is the disk.
func TestTurnBoundaryFilesAreUnderTheCap(t *testing.T) {
	s, dir, evicted := newStore(t, 250, 1<<40)
	now := time.Now()
	engineSave(t, s, dir, []string{key(1)}, 20000, 100, now)
	engineSave(t, s, dir, []string{key(1), key(2), key(3)}, 30000, 100, now.Add(time.Minute))
	// turn 1's file lives only in the prefix index; its bytes were never counted
	e := engineSave(t, s, dir, []string{key(1), key(2), key(3), key(4), key(5)}, 40000, 100, now.Add(2*time.Minute))
	if e.Tokens == 0 {
		t.Fatal("the third save was refused")
	}
	if exists(dir, name(1, 20000)) {
		t.Error("the oldest turn-boundary file survived the cap")
	}
	if _, ok := s.Lookup(ns, fp, []string{key(1), key(9)}, 25000); ok {
		t.Error("a prefix key points at a file that is gone")
	}
	if evicted["size"] == 0 {
		t.Errorf("evictions %v: the cap never saw a turn-boundary file", evicted)
	}
	assertDiskMatchesStats(t, dir, s)
}

// An aborted save: no file, so Commit refuses and nothing is left to index.
func TestAbortedSaveLeavesNothingToIndex(t *testing.T) {
	s, dir, _ := newStore(t, 1<<30, 1<<40)
	if _, err := s.Commit(ns, fp, []string{key(1), key(2)}, 20000, 20000); err == nil {
		t.Error("a commit with no file on disk succeeded")
	}
	assertDiskMatchesStats(t, dir, s)
	// A save the engine finished, and a count that matches its file: indexed.
	write(t, dir, name(2, 20000), 100, time.Now())
	if e, err := s.Commit(ns, fp, []string{key(1), key(2)}, 20000, 20000); err != nil || e.Size != 100 {
		t.Errorf("the planned file was not indexed: %+v %v", e, err)
	}
	assertDiskMatchesStats(t, dir, s)
}

// Saves run concurrently: two routes' idle and switch saves hit one store. Every
// save reserves, writes, commits, and the folder must match the index at the
// end. -race is what this test runs under.
func TestConcurrentGrowthKeepsDiskAndIndexEqual(t *testing.T) {
	s, dir, _ := newStore(t, 600<<10, 1<<40)
	start := time.Now()
	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			tokens := 10000 + g*5000
			for i := 0; i < 20; i++ {
				reserveWriteCommit(t, s, dir, []string{key(1), key(2), key(3 + g)}, tokens, 2*tokens,
					start.Add(time.Duration(i)*time.Minute+time.Duration(g)*time.Second))
				tokens += 2900
			}
		}(g)
	}
	wg.Wait()
	assertDiskMatchesStats(t, dir, s)
	if n, bytes := s.Stats(); n == 0 || bytes > s.opt.MaxBytes {
		t.Errorf("%d files %d bytes, want files under the cap %d", n, bytes, s.opt.MaxBytes)
	}
}

// A turn-boundary alias and a last-key file can share a key: evicting the
// boundary must not take the newer entry of that key with it. Deleting the map
// slot by key, not by entry, leaves the newer file on disk with nothing counting
// it — an orphan the cap never sees again.
func TestEvictingATurnBoundaryKeepsTheLastKeyFileOfTheSameKey(t *testing.T) {
	s, dir, evicted := newStore(t, 300, 1<<40)
	now := time.Now()
	engineSave(t, s, dir, []string{key(1)}, 10000, 100, now)                          // A at key(1)
	engineSave(t, s, dir, []string{key(1), key(2)}, 15000, 100, now.Add(time.Minute)) // B at key(2), and A becomes a boundary
	engineSave(t, s, dir, []string{key(1)}, 20000, 100, now.Add(2*time.Minute))       // C at key(1): entries[key(1)] is C, prefixes[key(1)] is A
	// 300 bytes on disk, at the cap: a save of 100 needs room, so the oldest goes.
	if !s.Reserve(100) {
		t.Fatal("the save was refused at the cap")
	}
	if exists(dir, name(1, 10000)) {
		t.Error("the turn-boundary file survived the cap")
	}
	if !exists(dir, name(1, 20000)) {
		t.Error("the last-key file of key(1) was evicted with the boundary")
	}
	assertDiskMatchesStats(t, dir, s)
	if evicted["size"] != 1 {
		t.Errorf("evictions %v, want exactly the boundary file", evicted)
	}
	if e, ok := s.Lookup(ns, fp, []string{key(1), key(9)}, 12000); !ok || e.Name() != name(1, 20000) {
		t.Errorf("key(1) after the boundary eviction: %+v %v, want the last-key file", e, ok)
	}
}

// The legacy folder of the deployed build, with a namespaced file of the same key
// already indexed: Adopt unlinks the file its rename overwrites, so one key keeps
// one file and the counts stay the disk.
func TestAdoptCollisionOverTheSameKey(t *testing.T) {
	s, dir, _ := newStore(t, 1<<30, 1<<40)
	now := time.Now()
	strata := NamespaceOf("strata", "flash-next")
	// key(1): the namespaced file has a different token count, so Adopt's map
	// write replaces the entry; key(2): the namespaced name is exactly where the
	// rename lands.
	write(t, dir, FileName("", fp, key(1), 20000), 100, now)
	write(t, dir, FileName(strata, fp, key(1), 40000), 100, now.Add(time.Minute))
	write(t, dir, FileName("", fp, key(2), 30000), 100, now.Add(2*time.Minute))
	write(t, dir, FileName(strata, fp, key(2), 30000), 100, now.Add(3*time.Minute))
	if err := s.Load(); err != nil {
		t.Fatal(err)
	}
	assertDiskMatchesStats(t, dir, s)
	if n := s.Adopt(strata, fp); n != 2 {
		t.Fatalf("Adopt moved %d files, want 2", n)
	}
	assertDiskMatchesStats(t, dir, s)
	if n, bytes := s.Stats(); n != 2 || bytes != 200 {
		t.Errorf("after Adopt: %d files %d bytes, want 2 200", n, bytes)
	}
	for _, k := range []string{key(1), key(2)} {
		if exists(dir, FileName("", fp, k, 20000)) || exists(dir, FileName("", fp, k, 30000)) {
			t.Errorf("the legacy file of %s is still under its old name", k)
		}
	}
	if !exists(dir, FileName(strata, fp, key(2), 30000)) {
		t.Error("the adopted file of key(2) is not on disk")
	}
	if _, ok := s.Lookup(strata, fp, []string{key(1)}, 20000); !ok {
		t.Error("the adopted file of key(1) is not found")
	}
}

// reload is a fresh store on the same folder: Load indexes every file, replays
// the chain, and prunes an over-cap total at startup.
func reload(t *testing.T, dir string, maxBytes int64) *Store {
	t.Helper()
	s := New(Options{Dir: dir, MaxBytes: maxBytes, MaxAge: 7 * 24 * time.Hour, MinFree: 100,
		Log: slog.New(slog.NewTextHandler(io.Discard, nil)), FreeSpace: func(string) (int64, error) { return 1 << 40, nil }})
	if err := s.Load(); err != nil {
		t.Fatal(err)
	}
	return s
}

// The runtime invariant: Commit moves a superseded last-key entry to prefixes,
// so entries (last-key checkpoints) and prefixes (turn-boundary aliases) never
// share a key. Load rebuilds prefixes from chain.jsonl and must keep that
// disjointness, not leave the ancestors in both maps.
func TestRebuildChainsDisjoint(t *testing.T) {
	s, dir, _ := newStore(t, 1<<30, 1<<40)
	now := time.Now()
	engineSave(t, s, dir, []string{key(1)}, 10000, 100, now)                                    // turn 1, K1 terminal
	engineSave(t, s, dir, []string{key(1), key(2)}, 14000, 100, now.Add(time.Minute))           // turn 2
	engineSave(t, s, dir, []string{key(1), key(2), key(3)}, 18000, 100, now.Add(2*time.Minute)) // turn 3
	engineSave(t, s, dir, []string{key(1), key(2), key(4)}, 16000, 100, now.Add(3*time.Minute)) // fork from turn 2
	for _, k := range []string{key(1), key(2)} {
		if s.entries[ns+"/"+fp+"/"+k] != nil {
			t.Errorf("%s: a superseded ancestor is in entries at runtime", k)
		}
	}
	s2 := reload(t, dir, 1<<30)
	assertDiskMatchesStats(t, dir, s2)
	for _, k := range []string{key(1), key(2)} {
		id := ns + "/" + fp + "/" + k
		if s2.entries[id] != nil {
			t.Errorf("%s: a superseded ancestor is a last-key entry after restart", k)
		}
		if s2.prefixes[id] == nil {
			t.Errorf("%s: the turn boundary has no prefix alias after restart", k)
		}
	}
	for _, k := range []string{key(3), key(4)} {
		id := ns + "/" + fp + "/" + k
		if s2.entries[id] == nil {
			t.Errorf("%s: the last-key checkpoint is missing after restart", k)
		}
		if s2.prefixes[id] != nil {
			t.Errorf("%s: a checkpoint is also a prefix alias after restart", k)
		}
	}
}

// Several subagent forks share one parent key, and the parent's own turn line is
// in the replay too: deleting a promoted parent mid-replay would make a later
// line look gone. Phase 2 clears the entries slot only after the whole replay.
func TestSharedParentReplay(t *testing.T) {
	s, dir, _ := newStore(t, 1<<30, 1<<40)
	now := time.Now()
	engineSave(t, s, dir, []string{key(1)}, 10000, 100, now)
	engineSave(t, s, dir, []string{key(1), key(2)}, 14000, 100, now.Add(time.Minute)) // the shared parent boundary
	engineSave(t, s, dir, []string{key(1), key(2), key(7)}, 15000, 100, now.Add(2*time.Minute))
	engineSave(t, s, dir, []string{key(1), key(2), key(8)}, 16000, 100, now.Add(3*time.Minute))
	engineSave(t, s, dir, []string{key(1), key(2), key(9)}, 17000, 100, now.Add(4*time.Minute))
	s2 := reload(t, dir, 1<<30)
	assertDiskMatchesStats(t, dir, s2)
	if s2.entries[ns+"/"+fp+"/"+key(2)] != nil {
		t.Error("the shared parent is a last-key entry after restart")
	}
	if s2.prefixes[ns+"/"+fp+"/"+key(2)] == nil {
		t.Error("the shared parent boundary has no prefix alias after restart")
	}
	// Every line resolved: the parent's own turn is covered by its boundary file,
	// and a new fork behind the parent finds it.
	if !s2.Covered(ns, fp, []string{key(1), key(2)}, 14000) {
		t.Error("the parent's own turn is not covered after restart")
	}
	if e, ok := s2.Lookup(ns, fp, []string{key(1), key(2), key(10)}, 14000); !ok || e.Name() != name(2, 14000) {
		t.Errorf("a fork behind the parent: %+v %v, want %s", e, ok, name(2, 14000))
	}
}

// The same folder answers the same questions before and after restart.
func TestRestartParityIndex(t *testing.T) {
	s, dir, _ := newStore(t, 1<<30, 1<<40)
	now := time.Now()
	engineSave(t, s, dir, []string{key(1)}, 3300, 100, now)
	engineSave(t, s, dir, []string{key(1), key(2)}, 20000, 200, now.Add(time.Minute))
	engineSave(t, s, dir, []string{key(1), key(2), key(3)}, 30000, 300, now.Add(2*time.Minute))
	s2 := reload(t, dir, 1<<30)
	// Lookup parity: a fork behind each boundary finds the same file on both.
	for _, tr := range []struct {
		keys   []string
		tokens int
		want   string
	}{
		{[]string{key(1), key(9)}, 3300, name(1, 3300)},
		{[]string{key(1), key(2), key(9)}, 20000, name(2, 20000)},
	} {
		if e, ok := s.Lookup(ns, fp, tr.keys, tr.tokens); !ok || e.Name() != tr.want {
			t.Errorf("before restart: %+v %v, want %s", e, ok, tr.want)
		}
		if e, ok := s2.Lookup(ns, fp, tr.keys, tr.tokens); !ok || e.Name() != tr.want {
			t.Errorf("after restart: %+v %v, want %s", e, ok, tr.want)
		}
	}
	// Touch parity: touching the root alias finds the same entry on both.
	root, ok := s2.Lookup(ns, fp, []string{key(1)}, 3300)
	if !ok {
		t.Fatal("the root alias is not found after restart")
	}
	s2.Touch(root)
	if e := s2.prefixes[ns+"/"+fp+"/"+key(1)]; e == nil || e.Name() != root.Name() {
		t.Error("Touch did not resolve to the root alias")
	}
	// AnyFingerprint parity.
	if s.AnyFingerprint(ns) != fp || s2.AnyFingerprint(ns) != fp {
		t.Error("AnyFingerprint differs after restart")
	}
	// Forget parity: forgetting the root drops the file and its aliases.
	s2.Forget(root, "test")
	if exists(dir, name(1, 3300)) {
		t.Error("Forget left the root file on disk")
	}
	assertDiskMatchesStats(t, dir, s2)
	// Adopt parity: a legacy file is adopted into the namespace.
	write(t, dir, FileName("", fp, key(5), 15000), 100, now)
	s3 := reload(t, dir, 1<<30)
	if n := s3.Adopt(ns, fp); n != 1 {
		t.Fatalf("Adopt moved %d files, want 1", n)
	}
	assertDiskMatchesStats(t, dir, s3)
	// Prune: a restart under a tiny cap prunes the folder and the disk matches.
	s4 := reload(t, dir, 250)
	assertDiskMatchesStats(t, dir, s4)
	if _, bytes := s4.Stats(); bytes > 250 {
		t.Errorf("%d bytes after startup under the 250-byte cap", bytes)
	}
}

// At runtime a turn-boundary alias and the last-key file can share a key. At
// startup Load keeps one file per key (the longer), so the boundary file goes as
// a duplicate and the surviving alias points at the entry of the longer file.
func TestStartupKeepsBoundaryAliasAfterDuplicateRemoval(t *testing.T) {
	s, dir, _ := newStore(t, 1<<30, 1<<40)
	now := time.Now()
	write(t, dir, name(1, 10000), 100, now)
	write(t, dir, name(1, 20000), 150, now.Add(time.Minute))
	write(t, dir, name(3, 25000), 200, now.Add(2*time.Minute))
	line1, err := json.Marshal(chainLine{Namespace: ns, Fingerprint: fp, Key: key(1), Toks: 10000, Name: name(1, 10000), Keys: []string{key(1)}})
	if err != nil {
		t.Fatal(err)
	}
	line2, err := json.Marshal(chainLine{Namespace: ns, Fingerprint: fp, Key: key(3), Toks: 25000, Name: name(3, 25000), Keys: []string{key(1), key(2), key(3)}})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(s.chainPath(), []byte(string(line1)+"\n"+string(line2)+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := s.Load(); err != nil {
		t.Fatal(err)
	}
	if exists(dir, name(1, 10000)) {
		t.Error("the shorter duplicate survived startup")
	}
	id1 := ns + "/" + fp + "/" + key(1)
	if s.entries[id1] != nil {
		t.Error("the surviving key(1) file is a last-key entry after startup")
	}
	if s.prefixes[id1] == nil {
		t.Error("key(1) has no boundary alias after startup")
	}
	assertDiskMatchesStats(t, dir, s)
	// The prompt bound applies to the surviving alias.
	if _, ok := s.Lookup(ns, fp, []string{key(1), key(4)}, 12000); ok {
		t.Error("a 12,000-token prompt restored the 20,000-token alias")
	}
	if e, ok := s.Lookup(ns, fp, []string{key(1), key(4)}, 25000); !ok || e.Name() != name(1, 20000) {
		t.Errorf("a 25,000-token prompt: %+v %v, want the surviving key(1) file", e, ok)
	}
}

// A chain line with an empty namespace aliases the legacy index only; Adopt
// re-keys the alias when the legacy file moves into a namespace.
func TestLegacyChainLineAliasesOnlyLegacyIndex(t *testing.T) {
	s, dir, _ := newStore(t, 1<<30, 1<<40)
	now := time.Now()
	legacy := FileName("", fp, key(5), 15000)
	write(t, dir, legacy, 100, now)
	write(t, dir, FileName("", fp, key(6), 25000), 150, now.Add(time.Minute))
	line, err := json.Marshal(chainLine{Namespace: "", Fingerprint: fp, Key: key(6), Toks: 25000,
		Name: FileName("", fp, key(6), 25000), Keys: []string{key(5), key(6)}})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(s.chainPath(), []byte(string(line)+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := s.Load(); err != nil {
		t.Fatal(err)
	}
	if s.prefixes[ns+"/"+fp+"/"+key(5)] != nil {
		t.Error("the legacy line aliased the namespaced index")
	}
	if s.prefixes["/"+fp+"/"+key(5)] == nil {
		t.Error("the legacy line did not alias the legacy index")
	}
	s.Adopt(ns, fp)
	if e := s.prefixes[ns+"/"+fp+"/"+key(5)]; e == nil || e.Name() != FileName(ns, fp, key(5), 15000) {
		t.Error("the legacy alias was not re-keyed by Adopt")
	}
	assertDiskMatchesStats(t, dir, s)
}

// The chain-wide coverage gate: an ancestor checkpoint on disk, no deeper than
// the conversation, within the gap, covers; everything else does not, and an
// entry whose file is gone never blocks a save.
func TestCoveredChain(t *testing.T) {
	s, dir, evicted := newStore(t, 1<<30, 1<<40)
	now := time.Now()
	// A chain whose root file is deeper than its parent: the scan must ignore the
	// root and cover through the parent (non-monotonic token counts).
	engineSave(t, s, dir, []string{key(1)}, 116000, 300, now)
	parent := []string{key(1)}
	for i := 2; i <= 100; i++ {
		parent = append(parent, key(i))
	}
	engineSave(t, s, dir, parent, 100000, 300, now.Add(time.Minute))
	child := append(append([]string(nil), parent...), key(101))
	// An in-gap ancestor covers.
	if !s.CoveredChain(ns, fp, child, 100800, 4096) {
		t.Error("the 800-token child is not covered by the 100,000-token parent")
	}
	// Beyond the gap: not covered.
	grown := append(append([]string(nil), child...), key(102))
	if s.CoveredChain(ns, fp, grown, 105000, 4096) {
		t.Error("the 5,000-token growth is covered; it must be saved")
	}
	// Exactly at the gap: not covered (the rule is < maxGap).
	if s.CoveredChain(ns, fp, grown, 104096, 4096) {
		t.Error("growth == maxGap is covered; the save must run")
	}
	// A deeper ancestor never covers a shorter conversation.
	short := []string{key(1), key(201)}
	if s.CoveredChain(ns, fp, short, 20000, 4096) {
		t.Error("the 116,000-token root covers a 20,000-token conversation")
	}
	// Guards.
	if s.CoveredChain(ns, fp, nil, 1000, 4096) || s.CoveredChain(ns, fp, child, 0, 4096) || s.CoveredChain(ns, fp, child, 100800, 0) {
		t.Error("guards: empty keys, zero tokens, zero gap must not cover")
	}
	// Namespace and fingerprint isolation.
	if s.CoveredChain("other", fp, child, 100800, 4096) || s.CoveredChain(ns, "ffffffffffff", child, 100800, 4096) {
		t.Error("isolation: coverage counted a file of another namespace or fingerprint")
	}
	// Non-monotonic chain: the shallower key holds the in-gap candidate.
	engineSave(t, s, dir, []string{key(200)}, 100400, 300, now.Add(2*time.Minute))
	engineSave(t, s, dir, []string{key(200), key(201)}, 105000, 300, now.Add(3*time.Minute))
	if !s.CoveredChain(ns, fp, []string{key(200), key(201), key(202)}, 100800, 4096) {
		t.Error("the shallower in-gap file must cover")
	}
	// A file whose size differs from its indexed size: the entry drops with
	// reason "changed", the file is unlinked, the descent continues, and the
	// save must run.
	write(t, dir, name(200, 100400), 400, now)
	if s.CoveredChain(ns, fp, []string{key(200), key(201), key(202)}, 100800, 4096) {
		t.Error("the size-changed file covers")
	}
	if s.entries[ns+"/"+fp+"/"+key(200)] != nil || s.prefixes[ns+"/"+fp+"/"+key(200)] != nil {
		t.Error("the size-changed entry is still indexed")
	}
	assertDiskMatchesStats(t, dir, s)
	// A file that is gone never blocks the save: the entry drops and the
	// descent continues past it.
	if err := os.Remove(filepath.Join(dir, name(100, 100000))); err != nil {
		t.Fatal(err)
	}
	if s.CoveredChain(ns, fp, child, 100800, 4096) {
		t.Error("the deleted parent file covers")
	}
	if s.entries[ns+"/"+fp+"/"+key(100)] != nil || s.prefixes[ns+"/"+fp+"/"+key(100)] != nil {
		t.Error("the phantom parent entry is still indexed")
	}
	if evicted["changed"] != 2 {
		t.Errorf("evictions %v, want the missing file dropped as changed", evicted)
	}
	assertDiskMatchesStats(t, dir, s)
}

// Commit stores an independent copy of the key chain: the cache's live slice is
// mutated by later turns, and the entry's chain must keep the committed slice.
func TestCommitCopiesTheChain(t *testing.T) {
	s, dir, _ := newStore(t, 1<<30, 1<<40)
	keys := []string{key(1), key(2), key(3)}
	write(t, dir, name(3, 20000), 10, time.Now())
	if _, err := s.Commit(ns, fp, keys, 20000, 20000); err != nil {
		t.Fatal(err)
	}
	s.mu.Lock()
	e := s.entries[ns+"/"+fp+"/"+key(3)]
	got := append([]string(nil), e.Chain...)
	s.mu.Unlock()
	keys[1] = key(9) // mutate the caller's slice, as the next turn does
	if len(got) != 3 || got[0] != key(1) || got[1] != key(2) || got[2] != key(3) {
		t.Errorf("chain %v, want the committed [k1 k2 k3] unchanged", got)
	}
}

// A prefix file with no line of its own recovers its chain from a surviving
// descendant line, up to and including the key where it was terminal.
func TestChainReplayRestoresAndRecoversChains(t *testing.T) {
	s, dir, _ := newStore(t, 1<<30, 1<<40)
	now := time.Now()
	write(t, dir, name(1, 3300), 10, now)
	if _, err := s.Commit(ns, fp, []string{key(1)}, 3300, 3300); err != nil {
		t.Fatal(err)
	}
	write(t, dir, name(2, 10000), 20, now.Add(time.Minute))
	if _, err := s.Commit(ns, fp, []string{key(1), key(2)}, 10000, 10000); err != nil {
		t.Fatal(err)
	}
	write(t, dir, name(3, 20000), 30, now.Add(2*time.Minute))
	if _, err := s.Commit(ns, fp, []string{key(1), key(2), key(3)}, 20000, 20000); err != nil {
		t.Fatal(err)
	}
	// The K2 line goes, as a torn write or an older version leaves it: K2's file
	// survives on disk, its own chain line does not.
	raw, err := os.ReadFile(filepath.Join(dir, "chain.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	var kept []string
	for _, line := range strings.Split(string(raw), "\n") {
		if line != "" && !strings.Contains(line, `","Key":"`+key(2)+`"`) {
			kept = append(kept, line)
		}
	}
	if len(kept) != 2 {
		t.Fatalf("fixture: %d lines kept, want 2", len(kept))
	}
	if err := os.WriteFile(filepath.Join(dir, "chain.jsonl"), []byte(strings.Join(kept, "\n")+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	s2 := New(Options{Dir: dir, MaxBytes: 1 << 30, MaxAge: 7 * 24 * time.Hour, MinFree: 100,
		Log: slog.New(slog.NewTextHandler(io.Discard, nil)), FreeSpace: func(string) (int64, error) { return 1 << 40, nil }})
	if err := s2.Load(); err != nil {
		t.Fatal(err)
	}
	s2.mu.Lock()
	if e := s2.entries[ns+"/"+fp+"/"+key(3)]; e == nil || len(e.Chain) != 3 {
		t.Errorf("K3's chain %v, want the full replayed [k1 k2 k3]", e.Chain)
	}
	if pe := s2.prefixes[ns+"/"+fp+"/"+key(1)]; pe == nil || len(pe.Chain) != 1 || pe.Chain[0] != key(1) {
		t.Errorf("K1's chain %v, want its own replayed [k1]", pe.Chain)
	}
	if pe := s2.prefixes[ns+"/"+fp+"/"+key(2)]; pe == nil || len(pe.Chain) != 2 || pe.Chain[1] != key(2) {
		t.Errorf("K2's chain %v, want the descendant fallback [k1 k2]", pe.Chain)
	}
	if s2.entries[ns+"/"+fp+"/"+key(2)] != nil {
		t.Error("K2 stayed in entries after the replay")
	}
	s2.mu.Unlock()
	assertDiskMatchesStats(t, dir, s2)
}

// entryKind roles: a sub-ceiling 1–2 key chain in prefixes is a root, a 2-key
// chain at or above the ceiling in prefixes is a prefix_alias (the turn-2 fork
// point the short rule admits by size), the entries-index entry is a last_key,
// and an unchained file resolves by map membership. marginalTokens measures the
// gap to the nearest surviving ancestor, clamps to 1 for a degenerate equal-token
// ancestor, and falls back to the full count when no ancestor survives.
func TestEntryKindAndMarginalTokens(t *testing.T) {
	s, dir, _ := newStore(t, 1<<30, 1<<40)
	s.opt.RootMaxTokens = 15000
	now := time.Now()
	// The root: 1 key, 3,300 tokens.
	write(t, dir, name(1, 3300), 10, now)
	if _, err := s.Commit(ns, fp, []string{key(1)}, 3300, 3300); err != nil {
		t.Fatal(err)
	}
	// A sub-ceiling turn-2 boundary: 2 keys, 10,000 tokens.
	write(t, dir, name(2, 10000), 20, now.Add(time.Minute))
	if _, err := s.Commit(ns, fp, []string{key(1), key(2)}, 10000, 10000); err != nil {
		t.Fatal(err)
	}
	// The next turn supersedes key(2): its file survives as a prefix alias.
	write(t, dir, name(3, 12000), 24, now.Add(90*time.Second))
	if _, err := s.Commit(ns, fp, []string{key(1), key(2), key(3)}, 12000, 12000); err != nil {
		t.Fatal(err)
	}
	// A turn-2 fork point: 2 keys, 20,000 tokens — above the ceiling.
	write(t, dir, name(4, 20000), 40, now.Add(2*time.Minute))
	if _, err := s.Commit(ns, fp, []string{key(1), key(4)}, 20000, 20000); err != nil {
		t.Fatal(err)
	}
	// A growth save superseding it moves key(4) into prefixes; the tip moves to K6.
	write(t, dir, name(6, 20000), 40, now.Add(3*time.Minute))
	if _, err := s.Commit(ns, fp, []string{key(1), key(4), key(6)}, 20000, 20000); err != nil {
		t.Fatal(err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	id := func(k string) string { return ns + "/" + fp + "/" + k }
	if k := s.entryKind(s.prefixes[id(key(1))]); k != "root" {
		t.Errorf("root in prefixes: %q, want root", k)
	}
	if k := s.entryKind(s.prefixes[id(key(2))]); k != "root" {
		t.Errorf("sub-ceiling 2-key boundary: %q, want root", k)
	}
	if k := s.entryKind(s.prefixes[id(key(4))]); k != "prefix_alias" {
		t.Errorf("turn-2 fork point at 20k: %q, want prefix_alias", k)
	}
	if k := s.entryKind(s.entries[id(key(6))]); k != "last_key" {
		t.Errorf("tip: %q, want last_key", k)
	}
	// K6's chain is [K1,K4,K6]: the nearest surviving ancestor K4 holds 20,000
	// tokens, equal to K6 — the clamp gives 1.
	if m := s.marginalTokens(s.entries[id(key(6))]); m != 1 {
		t.Errorf("equal-token ancestor: %d, want 1", m)
	}
	if m := s.marginalTokens(s.prefixes[id(key(4))]); m != 20000-3300 {
		t.Errorf("fork point over the root: %d, want 16700", m)
	}
	if m := s.marginalTokens(s.prefixes[id(key(2))]); m != 10000-3300 {
		t.Errorf("boundary over the root: %d, want 6700", m)
	}
}

// An unchained legacy file: role by map membership, marginal value the full
// token count, never 0.
func TestUnchainedLegacyFileIsNeverUndervalued(t *testing.T) {
	s, dir, _ := newStore(t, 1<<30, 1<<40)
	write(t, dir, FileName("", fp, key(7), 9000), 100, time.Now())
	if err := s.Load(); err != nil {
		t.Fatal(err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	e := s.entries["/"+fp+"/"+key(7)]
	if e == nil || len(e.Chain) != 0 {
		t.Fatalf("legacy entry %v, want indexed with no chain", e)
	}
	if k := s.entryKind(e); k != "last_key" {
		t.Errorf("legacy role %q, want last_key", k)
	}
	if m := s.marginalTokens(e); m != 9000 {
		t.Errorf("legacy marginal tokens %d, want 9000", m)
	}
}

// gib and fsz express GiB amounts as int64 sizes and int write sizes.
func gib(f float64) int64 { return int64(f * float64(1<<30)) }
func fsz(f float64) int   { return int(f * float64(1<<30)) }

// captureHandler is a slog handler that keeps every record for inspection.
type captureHandler struct{ recs []slog.Record }

func (h *captureHandler) Enabled(context.Context, slog.Level) bool { return true }
func (h *captureHandler) Handle(_ context.Context, r slog.Record) error {
	h.recs = append(h.recs, r)
	return nil
}
func (h *captureHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *captureHandler) WithGroup(string) slog.Handler      { return h }

// The sanity table of design.md: density, role weight and age decay combine as
// specified. Scores are within 1% of the formula, and the ordering relations
// hold: a 16h sole tip beats a fresh 4k fork ~19x, a fresh fat 27B tip ~10x,
// a stale reviewer yields to a recent tip, and the root's cheap density
// survives a full day of decay.
func TestEvictionScoreSanityTable(t *testing.T) {
	s, _, _ := newStore(t, 1<<30, 1<<40)
	s.opt.RootMaxTokens = 15000
	s.opt.EvictHalfLife = 8 * time.Hour
	now := time.Now()
	id := func(k string) string { return ns + "/" + fp + "/" + k }
	add := func(k string, chain []string, tokens int, sizeGiB float64, age time.Duration, inPrefixes bool) *Entry {
		e := &Entry{Namespace: ns, Fingerprint: fp, Key: k, Tokens: tokens,
			Size: gib(sizeGiB), Used: now.Add(-age), Chain: chain}
		if inPrefixes {
			s.prefixes[id(k)] = e
		} else {
			s.entries[id(k)] = e
		}
		return e
	}
	add(key(1), []string{key(1)}, 100000, 1.5, 6*time.Hour, true)
	fork := add(key(2), []string{key(1), key(2)}, 104096, 1.6, 5*time.Minute, true)
	tip := add(key(3), []string{key(9)}, 100000, 1.54, 16*time.Hour, false)
	reviewer := add(key(4), []string{key(10)}, 100000, 12, 10*time.Minute, false)
	stale := add(key(5), []string{key(11)}, 100000, 12, 24*time.Hour, false)
	root := add(key(6), []string{key(12), key(13)}, 3300, 0.05, 24*time.Hour, true)
	s.mu.Lock()
	defer s.mu.Unlock()
	sc1, k1, dt1 := s.evictionScore(fork, now)
	sc2, k2, dt2 := s.evictionScore(tip, now)
	sc3, _, _ := s.evictionScore(reviewer, now)
	sc4, _, _ := s.evictionScore(stale, now)
	sc5, k5, _ := s.evictionScore(root, now)
	if k1 != "prefix_alias" || dt1 != 4096 {
		t.Errorf("fork: kind %q, ΔT %d, want prefix_alias 4096", k1, dt1)
	}
	if k2 != "last_key" || dt2 != 100000 {
		t.Errorf("tip: kind %q, ΔT %d, want last_key 100000", k2, dt2)
	}
	if k5 != "root" {
		t.Errorf("root role %q, want root", k5)
	}
	check := func(name string, got, want float64) {
		if math.Abs(got-want)/want > 0.01 {
			t.Errorf("%s score %.0f, want ~%.0f", name, got, want)
		}
	}
	check("fork", sc1, 2541)
	check("old tip", sc2, 48701)
	check("fresh reviewer", sc3, 24640)
	check("stale reviewer", sc4, 3125)
	check("root", sc5, 82500)
	if r := sc2 / sc1; r < 18 || r > 20 {
		t.Errorf("old tip over fresh fork: ratio %.1f, want ~19", r)
	}
	if r := sc3 / sc1; r < 9 || r > 11 {
		t.Errorf("fresh reviewer over fresh fork: ratio %.1f, want ~10", r)
	}
	if sc4 >= sc2 {
		t.Errorf("stale reviewer %.0f must be below a recent tip %.0f", sc4, sc2)
	}
	if sc5 < sc2 {
		t.Errorf("root %.0f must survive above a decayed tip %.0f", sc5, sc2)
	}
}

// pickVictim: scores equal within 1e-9 break by older last-use, then the
// lexicographically smaller file name.
func TestPickVictimTieBreaks(t *testing.T) {
	s, _, _ := newStore(t, 1<<30, 1<<40)
	s.opt.EvictHalfLife = 0 // flat scores: the ties are exact
	now := time.Now()
	used := now.Add(-time.Hour)
	a := &Entry{Namespace: ns, Fingerprint: fp, Key: key(1), Tokens: 10000, Size: 1 << 30, Used: used, Chain: []string{key(2), key(1)}}
	b := &Entry{Namespace: ns, Fingerprint: fp, Key: key(3), Tokens: 10000, Size: 1 << 30, Used: used, Chain: []string{key(2), key(3)}}
	s.prefixes[ns+"/"+fp+"/"+key(1)] = a
	s.prefixes[ns+"/"+fp+"/"+key(3)] = b
	s.mu.Lock()
	v, kind, dt, sc := s.pickVictim(now)
	if kind != "prefix_alias" || dt != 10000 {
		t.Errorf("tie victim role %q, ΔT %d, want prefix_alias 10000", kind, dt)
	}
	if v != a {
		t.Errorf("equal score and Used: picked %s, want the lexicographically smaller name %s", v.Name(), a.Name())
	}
	b.Used = used.Add(-time.Minute) // older use decides first
	v2, _, _, _ := s.pickVictim(now)
	if v2 != b {
		t.Errorf("older Used: picked %s, want %s", v2.Name(), b.Name())
	}
	if sc <= 0 {
		t.Errorf("score %f, want positive", sc)
	}
	s.mu.Unlock()
}

// Geometric thinning: evicting a middle fork doubles the ΔT of the file that
// inherits its tokens, so the chain thins every other key and cannot be wiped.
// K0..K5, a 4k save step, cap 1.05 GiB: victims K1, K3, K2, K5; the root K0
// and the last-even fork K4 survive.
func TestMarginalEvictionGeometricThinning(t *testing.T) {
	s, dir, evicted := newStore(t, gib(6.05), 1<<40)
	s.opt.RootMaxTokens = 5000
	s.opt.EvictHalfLife = 0
	now := time.Now()
	s.opt.Now = func() time.Time { return now }
	order := []string{}
	s.opt.OnEvict = func(ev EvictEvent) {
		evicted[ev.Reason]++
		order = append(order, fmt.Sprintf("%d", ev.TotalTokens))
	}
	engineSave(t, s, dir, []string{key(1)}, 3300, fsz(0.005), now.Add(-60*time.Minute))
	for i, tok := range []int{7300, 11300, 15300, 19300, 23300} {
		engineSave(t, s, dir, keys16(i+2), tok, fsz(0.1), now.Add(-time.Duration(55-i*5)*time.Minute))
	}
	s.opt.MaxBytes = gib(0.105) // all six files are indexed: the cap pass runs the thinning
	s.Prune()
	if got := fmt.Sprint(order); got != "[7300 15300 11300 23300]" {
		t.Errorf("eviction order %s, want [7300 15300 11300 23300]: K1 first, K3 before K2", got)
	}
	s.mu.Lock()
	if s.entries[ns+"/"+fp+"/"+key(1)] != nil || s.prefixes[ns+"/"+fp+"/"+key(1)] == nil {
		t.Error("the root K0 must survive")
	}
	if s.prefixes[ns+"/"+fp+"/"+key(5)] == nil {
		t.Error("the fork K4 must survive: thinning keeps every other key")
	}
	for _, k := range []string{key(2), key(4), key(6)} {
		if s.entries[ns+"/"+fp+"/"+k] != nil || s.prefixes[ns+"/"+fp+"/"+k] != nil {
			t.Errorf("%s must be evicted", k)
		}
	}
	s.mu.Unlock()
	assertDiskMatchesStats(t, dir, s)
}

func keys16(n int) []string {
	out := []string{key(1)}
	for i := 2; i <= n; i++ {
		out = append(out, key(i))
	}
	return out
}

// An old conversation tip (100k unique tokens, 1.54 GiB, 16 h old) beats fresh
// fork points (4k tokens each): the size pass evicts the fresh forks and keeps
// the tip.
func TestMarginalEvictionProtectsOldLastKeyOverNewPrefixes(t *testing.T) {
	s, dir, _ := newStore(t, gib(6.39), 1<<40)
	s.opt.RootMaxTokens = 15000
	s.opt.EvictHalfLife = 8 * time.Hour
	now := time.Now()
	s.opt.Now = func() time.Time { return now }
	engineSave(t, s, dir, []string{key(1)}, 3300, fsz(0.05), now.Add(-24*time.Hour))
	engineSave(t, s, dir, []string{key(1), key(2)}, 100000, fsz(1.54), now.Add(-16*time.Hour))
	for i, k := range []string{key(3), key(4), key(5)} {
		engineSave(t, s, dir, []string{key(2), k}, 104096, fsz(1.6), now.Add(-time.Duration(5+i)*time.Minute))
	}
	s.opt.MaxBytes = gib(3.19) // the tip, the root and one fork fit
	s.Prune()
	s.mu.Lock()
	alive := func(id string) *Entry {
		if e := s.entries[id]; e != nil {
			return e
		}
		return s.prefixes[id]
	}
	if alive(ns+"/"+fp+"/"+key(2)) == nil {
		t.Error("the old last-key tip must survive")
	}
	if alive(ns+"/"+fp+"/"+key(1)) == nil {
		t.Error("the root must survive")
	}
	n := 0
	for _, k := range []string{key(3), key(4), key(5)} {
		if alive(ns+"/"+fp+"/"+k) == nil {
			n++
		}
	}
	if n != 2 {
		t.Errorf("fresh forks evicted %d, want 2", n)
	}
	s.mu.Unlock()
	assertDiskMatchesStats(t, dir, s)
}

// The 27B reviewer lifecycle: a fresh fat sole tip (100k tokens, 12 GiB, 10 min)
// is protected over fresh small fork points, and after its 8 h half-life a stale
// fat tip yields to a recent tip.
func TestMarginalEviction27BReviewerLifecycle(t *testing.T) {
	s, dir, _ := newStore(t, gib(1.36), 1<<40)
	s.opt.RootMaxTokens = 15000
	s.opt.EvictHalfLife = 8 * time.Hour
	now := time.Now()
	s.opt.Now = func() time.Time { return now }
	engineSave(t, s, dir, []string{key(1)}, 3300, fsz(0.005), now.Add(-24*time.Hour))
	engineSave(t, s, dir, []string{key(1), key(2)}, 104096, fsz(0.16), now.Add(-5*time.Minute))
	engineSave(t, s, dir, []string{key(1), key(3)}, 104096, fsz(0.16), now.Add(-4*time.Minute))
	engineSave(t, s, dir, []string{key(9)}, 100000, fsz(1.2), now.Add(-10*time.Minute))
	s.Prune()
	s.mu.Lock()
	if s.entries[ns+"/"+fp+"/"+key(9)] == nil {
		t.Error("the fresh fat tip must be protected over the fresh forks")
	}
	if s.prefixes[ns+"/"+fp+"/"+key(2)] != nil || s.prefixes[ns+"/"+fp+"/"+key(3)] != nil {
		t.Error("the fresh forks must be the victims")
	}
	s.mu.Unlock()
	assertDiskMatchesStats(t, dir, s)
}

// The chain root (3,300 tokens, 0.05 GiB, a day old) survives a size pass
// against a decayed 16 h tip, and a turn-2 fork point admitted at MinTokens is
// a prefix_alias, not a root: the negative fixture evicts it as an ordinary
// fork.
func TestMarginalEvictionProtectsChainRoot(t *testing.T) {
	s, dir, evicted := newStore(t, gib(3), 1<<40)
	s.opt.RootMaxTokens = 15000
	s.opt.EvictHalfLife = 8 * time.Hour
	now := time.Now()
	s.opt.Now = func() time.Time { return now }
	engineSave(t, s, dir, []string{key(1)}, 3300, fsz(0.05), now.Add(-24*time.Hour))
	engineSave(t, s, dir, []string{key(1), key(2)}, 20000, fsz(1), now.Add(-30*time.Minute))
	engineSave(t, s, dir, []string{key(1), key(2), key(3)}, 24000, fsz(1), now.Add(-10*time.Minute))
	s.opt.MaxBytes = gib(0.55) // only the root fits
	s.Prune()
	s.mu.Lock()
	if s.prefixes[ns+"/"+fp+"/"+key(1)] == nil {
		t.Error("the root must survive")
	}
	if s.entries[ns+"/"+fp+"/"+key(3)] != nil {
		t.Error("the tip (4k tokens, w=3) is the cheapest 1 GiB file: it goes first")
	}
	if s.prefixes[ns+"/"+fp+"/"+key(2)] != nil {
		t.Error("the turn-2 fork point at MinTokens is a prefix_alias, evicted next")
	}
	s.mu.Unlock()
	if evicted["size"] != 2 {
		t.Errorf("size evictions %d, want 2", evicted["size"])
	}
	assertDiskMatchesStats(t, dir, s)
}

// The split TTL: intermediate fork aliases expire at PrefixMaxAge (48 h), the
// root and the conversation tips keep the full MaxAge (7 d).
func TestSplitTTL(t *testing.T) {
	s, dir, evicted := newStore(t, 1<<30, 1<<40)
	s.opt.RootMaxTokens = 15000
	s.opt.PrefixMaxAge = 48 * time.Hour
	now := time.Now()
	s.opt.Now = func() time.Time { return now }
	engineSave(t, s, dir, []string{key(1)}, 3300, 100, now.Add(-2*24*time.Hour))
	engineSave(t, s, dir, []string{key(1), key(2)}, 20000, 100, now.Add(-49*time.Hour))
	engineSave(t, s, dir, []string{key(1), key(2), key(3)}, 24000, 100, now.Add(-49*time.Hour-10*time.Minute))
	engineSave(t, s, dir, []string{key(9)}, 100000, 100, now.Add(-3*24*time.Hour))
	engineSave(t, s, dir, []string{key(10)}, 100000, 100, now.Add(-8*24*time.Hour))
	s.Prune()
	s.mu.Lock()
	if s.prefixes[ns+"/"+fp+"/"+key(2)] != nil {
		t.Error("the 2-day-old prefix alias must expire at PrefixMaxAge")
	}
	if s.prefixes[ns+"/"+fp+"/"+key(1)] == nil {
		t.Error("the root keeps MaxAge, not the short prefix TTL")
	}
	if s.entries[ns+"/"+fp+"/"+key(3)] == nil {
		t.Error("the fresh tip must survive")
	}
	if s.entries[ns+"/"+fp+"/"+key(9)] == nil {
		t.Error("a 3-day tip keeps the 7-day MaxAge")
	}
	if s.entries[ns+"/"+fp+"/"+key(10)] != nil {
		t.Error("an 8-day-old tip expires at MaxAge")
	}
	s.mu.Unlock()
	if evicted["age"] != 2 {
		t.Errorf("age evictions %d, want 2", evicted["age"])
	}
	// PrefixMaxAge 0: prefixes fall back to MaxAge, a 2-day alias survives.
	s.opt.PrefixMaxAge = 0
	engineSave(t, s, dir, []string{key(1), key(6)}, 20000, 100, now.Add(-2*24*time.Hour))
	engineSave(t, s, dir, []string{key(6), key(7)}, 22000, 100, now.Add(-90*time.Minute))
	s.Prune()
	s.mu.Lock()
	if s.prefixes[ns+"/"+fp+"/"+key(6)] == nil {
		t.Error("PrefixMaxAge=0 must fall back to MaxAge for prefixes")
	}
	s.mu.Unlock()
	if evicted["age"] != 2 {
		t.Errorf("age evictions after the fallback %d, want 2", evicted["age"])
	}
	assertDiskMatchesStats(t, dir, s)
}

// The score state is the chain.jsonl replay: after a restart, the same victim
// order and the same survivors as before the restart.
func TestMarginalEvictionSurvivesRestart(t *testing.T) {
	s, dir, _ := newStore(t, gib(6.05), 1<<40)
	s.opt.RootMaxTokens = 5000
	s.opt.EvictHalfLife = 0
	now := time.Now()
	s.opt.Now = func() time.Time { return now }
	for i, tok := range []int{3300, 7300, 11300, 15300, 19300, 23300} {
		size := fsz(0.1)
		if i == 0 {
			size = fsz(0.005)
		}
		engineSave(t, s, dir, keys16(i+1), tok, size, now.Add(-time.Duration(60-i*5)*time.Minute))
	}
	s.opt.MaxBytes = gib(0.105)
	s.Prune() // victims K1, K3, K2, K6 (the tip): survivors K0 and K4
	s2 := New(Options{Dir: dir, MaxBytes: gib(0.105), MaxAge: 7 * 24 * time.Hour, MinFree: 100,
		RootMaxTokens: 5000, EvictHalfLife: 0,
		Log: slog.New(slog.NewTextHandler(io.Discard, nil)), FreeSpace: func(string) (int64, error) { return 1 << 40, nil },
		Now: func() time.Time { return now.Add(4 * time.Hour) }})
	if err := s2.Load(); err != nil {
		t.Fatal(err)
	}
	s2.mu.Lock()
	if s2.prefixes[ns+"/"+fp+"/"+key(1)] == nil {
		t.Fatal("the root's file must survive the restart")
	}
	if len(s2.prefixes[ns+"/"+fp+"/"+key(1)].Chain) != 1 {
		t.Errorf("root chain after restart %v, want [k1]", s2.prefixes[ns+"/"+fp+"/"+key(1)].Chain)
	}
	if s2.entries[ns+"/"+fp+"/"+key(5)] == nil {
		t.Fatal("K4's file must survive the restart")
	}
	if len(s2.entries[ns+"/"+fp+"/"+key(5)].Chain) != 5 {
		t.Errorf("K4's chain after restart %v, want the replayed 5 keys", s2.entries[ns+"/"+fp+"/"+key(5)].Chain)
	}
	// EvictHalfLife 0 makes decay flat, so the clock does not shift the scores; name it in a
	// half-life fixture.
	v, kind, dt, _ := s2.pickVictim(now)
	if v == nil || v.Key != key(5) {
		t.Errorf("after restart the cheapest victim is %v, want K4: the replayed chains give the same scores", v)
	}
	if kind != "last_key" || dt != 16000 {
		t.Errorf("K4 after restart: kind %q, ΔT %d, want last_key 16000", kind, dt)
	}
	s2.mu.Unlock()
	assertDiskMatchesStats(t, dir, s2)

	// The tip-death re-roll: when a chain's deepest file is gone before the restart, its deepest surviving
	// checkpoint is indexed in entries and scored as a tip — weight 3, full ΔT, served unfiltered by Lookup,
	// and it keeps --retention-days, so --prefix-retention-hours no longer applies to it.
	s3, dir2, _ := newStore(t, gib(2.0), 1<<40)
	s3.opt.RootMaxTokens = 5000
	s3.opt.EvictHalfLife = 0
	s3.opt.PrefixMaxAge = 3 * time.Hour
	s3.opt.Now = func() time.Time { return now }
	boundary := fsz(0.1)
	tip := fsz(0.1)
	engineSave(t, s3, dir2, keys16(3), 1000, boundary, now.Add(-2*time.Hour))
	engineSave(t, s3, dir2, keys16(5), 1300, tip, now.Add(-time.Hour))
	s3.mu.Lock()
	if s3.prefixes[ns+"/"+fp+"/"+key(3)] == nil {
		s3.mu.Unlock()
		t.Fatal("the boundary alias must exist before the restart")
	}
	s3.mu.Unlock()
	s3.opt.MaxBytes = gib(0.1) // the tip's score (3 x 300) is the cheapest: the tip dies, the boundary stays
	s3.Prune()
	if exists(dir2, name(5, 1300)) {
		t.Fatalf("the tip survived the size pass; the re-roll case needs the tip gone")
	}
	// The restart clock is 4 hours past the saves: the boundary is 6 hours old, past the 3-hour prefix TTL,
	// so the age pass must spare it as a last_key file under --retention-days.
	s4 := New(Options{Dir: dir2, MaxBytes: gib(0.1), MaxAge: 7 * 24 * time.Hour, PrefixMaxAge: 3 * time.Hour,
		MinFree: 100, RootMaxTokens: 5000, EvictHalfLife: 0,
		Log: slog.New(slog.NewTextHandler(io.Discard, nil)), FreeSpace: func(string) (int64, error) { return 1 << 40, nil },
		Now: func() time.Time { return now.Add(4 * time.Hour) }})
	if err := s4.Load(); err != nil {
		t.Fatal(err)
	}
	s4.mu.Lock()
	e := s4.entries[ns+"/"+fp+"/"+key(3)]
	if e == nil {
		s4.mu.Unlock()
		t.Fatal("the deepest surviving checkpoint must be indexed in entries after the restart")
	}
	if len(e.Chain) != 3 {
		s4.mu.Unlock()
		t.Errorf("re-rolled chain %v, want the replayed 3 keys", e.Chain)
	}
	if kind, dt := s4.entryKind(e), s4.marginalTokens(e); kind != "last_key" || dt != 1000 {
		s4.mu.Unlock()
		t.Errorf("re-rolled tip: kind %q, ΔT %d, want last_key 1000", kind, dt)
	}
	wantName := e.Name()
	s4.mu.Unlock()
	if got, ok := s4.Lookup(ns, fp, []string{key(3)}, 500); !ok || got.Name() != wantName {
		t.Errorf("Lookup for a 500-token prompt served %v, want the 1,000-token file unfiltered", got.Name())
	}
	s4.Prune() // 6 hours old, past the 3-hour prefix TTL: as a last_key file the age pass must not touch it
	if !exists(dir2, name(3, 1000)) {
		t.Error("the re-rolled tip died to --prefix-retention-hours; it keeps --retention-days")
	}
	assertDiskMatchesStats(t, dir2, s4)
}

// The evict log line carries the role, tokens, marginal tokens and score for
// score evictions, and no score for the age pass.
func TestEvictLogCarriesRoleTokensAndScore(t *testing.T) {
	h := &captureHandler{}
	s, dir, _ := newStore(t, gib(3), 1<<40)
	s.opt.Log = slog.New(h)
	s.opt.RootMaxTokens = 15000
	s.opt.EvictHalfLife = 8 * time.Hour
	s.opt.PrefixMaxAge = 48 * time.Hour
	now := time.Now()
	s.opt.Now = func() time.Time { return now }
	engineSave(t, s, dir, []string{key(1)}, 3300, fsz(0.05), now.Add(-24*time.Hour))
	engineSave(t, s, dir, []string{key(1), key(2)}, 20000, fsz(1), now.Add(-30*time.Minute))
	engineSave(t, s, dir, []string{key(1), key(2), key(3)}, 24000, fsz(1), now.Add(-10*time.Minute))
	engineSave(t, s, dir, []string{key(1), key(4)}, 20000, 100, now.Add(-60*time.Hour))
	engineSave(t, s, dir, []string{key(4), key(5)}, 22000, 500, now.Add(-50*time.Minute))
	s.opt.MaxBytes = gib(0.55)
	s.Prune()
	var size, age []map[string]any
	for _, r := range h.recs {
		if r.Message != "evict" {
			continue
		}
		f := map[string]any{"reason": r.Level}
		r.Attrs(func(a slog.Attr) bool { f[a.Key] = a.Value.String(); return true })
		if f["reason"] == "" {
			continue
		}
		if f["reason"] == "size" {
			size = append(size, f)
		}
		if f["reason"] == "age" {
			age = append(age, f)
		}
	}
	if len(size) != 2 {
		t.Fatalf("size evict lines %d, want 2", len(size))
	}
	for _, f := range size {
		if f["kind"] == nil || f["tokens"] == nil || f["marginal_tokens"] == nil || f["score"] == nil {
			t.Errorf("size evict line %v, want kind, tokens, marginal_tokens and score", f)
		}
	}
	if len(age) != 1 {
		t.Fatalf("age evict lines %d, want 1", len(age))
	}
	f := age[0]
	if f["kind"] != nil || f["marginal_tokens"] != nil {
		t.Errorf("age evict line %v, want no kind and no marginal_tokens: a TTL death is not a score loss", f)
	}
	if f["score"] != nil {
		t.Errorf("age evict line has a score %v, want none", f["score"])
	}
}

// Prune compacts chain.jsonl past 100 drops: the file keeps exactly the lines
// the startup replay would keep, and Load replays the same prefix index.
func TestPruneCompactsChains(t *testing.T) {
	s, dir, _ := newStore(t, 100, 1<<40)
	s.opt.EvictHalfLife = 0
	now := time.Now()
	s.opt.Now = func() time.Time { return now }
	for i := 0; i < 120; i++ {
		engineSave(t, s, dir, keys16(i+1), 1000+i, 10, now.Add(-time.Duration(120-i)*time.Minute))
	}
	s.Prune()
	raw, err := os.ReadFile(filepath.Join(dir, "chain.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	lines := 0
	for _, line := range strings.Split(string(raw), "\n") {
		if line == "" {
			continue
		}
		lines++
		if !strings.Contains(line, `"`+key(120)+`"`) {
			t.Errorf("chain.jsonl kept a dead line: %s", line)
		}
	}
	if lines != 1 {
		t.Errorf("chain.jsonl has %d lines, want the single surviving tip line", lines)
	}
	// Load replays the same prefix index the running store holds.
	s2 := New(Options{Dir: dir, MaxBytes: 100, MaxAge: 7 * 24 * time.Hour, MinFree: 100,
		Log: slog.New(slog.NewTextHandler(io.Discard, nil)), FreeSpace: func(string) (int64, error) { return 1 << 40, nil }})
	if err := s2.Load(); err != nil {
		t.Fatal(err)
	}
	s.mu.Lock()
	want := map[string]bool{}
	for k := range s.prefixes {
		want[k] = true
	}
	n := s.entries[ns+"/"+fp+"/"+key(120)] != nil
	s.mu.Unlock()
	if !n {
		t.Fatal("the tip must survive in the running store")
	}
	if len(want) != 9 {
		t.Errorf("running store prefixes %d, want 9 survivors", len(want))
	}
	for k := range want {
		if s2.prefixes[k] == nil {
			t.Errorf("Load replay lost the prefix alias %s", k)
		}
	}
	for k := range s2.prefixes {
		if !want[k] {
			t.Errorf("Load replay invented the prefix alias %s", k)
		}
	}
	if len(s2.prefixes) != len(want) {
		t.Errorf("prefix index after Load %d, want %d", len(s2.prefixes), len(want))
	}
	// The deepest surviving checkpoint is a tip, not an alias, after the replay, and its ΔT
	// is the tokens over its nearest surviving chain ancestor — the key(119) alias, 1118 tokens.
	s2.mu.Lock()
	tip := s2.entries[ns+"/"+fp+"/"+key(120)]
	kind, dt := "", 0
	if tip != nil {
		kind, dt = s2.entryKind(tip), s2.marginalTokens(tip)
	}
	s2.mu.Unlock()
	if tip == nil {
		t.Fatal("the deepest surviving file must be indexed in entries")
	}
	if kind != "last_key" || dt != 1 {
		t.Errorf("compacted tip: kind %q, ΔT %d, want last_key 1 (the key(119) alias is its chain ancestor)", kind, dt)
	}
	assertDiskMatchesStats(t, dir, s2)
}
