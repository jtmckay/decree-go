package statefs

import (
	"os"
	"path/filepath"
	"testing"
)

func write(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

func TestCheckSegments(t *testing.T) {
	for p, ok := range map[string]bool{"": true, "a.json": true, "a/b-c_d.txt": true, "../x": false, ".env": false, "a//b": false, "a b": false, "a/": false} {
		if got := CheckSegments(p, "path") == ""; got != ok {
			t.Errorf("CheckSegments(%q) valid = %v, want %v", p, got, ok)
		}
	}
}

func TestResolveAndList(t *testing.T) {
	state := filepath.Join(t.TempDir(), "state")
	write(t, filepath.Join(state, "leases", "a.json"), "{}")
	write(t, filepath.Join(state, "leases", ".hidden"), "x")
	write(t, filepath.Join(state, "leases", "old", "b.json"), "{}")
	write(t, filepath.Join(state, "..", "outside.json"), "secret")
	if err := os.Symlink(filepath.Join(state, "..", "outside.json"), filepath.Join(state, "leases", "out.json")); err != nil {
		t.Fatal(err)
	}

	dir, fi, root, ok := Resolve(state, "leases", "")
	if !ok || !fi.IsDir() {
		t.Fatalf("Resolve(leases) = %v %v", fi, ok)
	}
	if _, _, _, ok := Resolve(state, "leases", "out.json"); ok {
		t.Error("a symlink out of state/ resolved")
	}
	if _, _, _, ok := Resolve(filepath.Join(t.TempDir(), "none"), "", ""); ok {
		t.Error("a missing state/ resolved")
	}

	l, err := List(dir, root, "leases", nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(l.Items) != 2 || l.Items[0].Name != "a.json" || l.Items[1].Name != "old" || l.Items[0].Href != "" {
		t.Errorf("listing = %+v", l)
	}
	l, _ = List(dir, root, "leases", func(name string, isDir bool) string {
		if isDir {
			return name + "/"
		}
		return name
	})
	if l.Items[0].Href != "a.json" || l.Items[1].Href != "old/" || *l.Items[0].Size != 2 || l.Items[1].Size != nil {
		t.Errorf("listing with hrefs = %+v", l)
	}
	if ct := ContentType("X.JSON"); ct != "application/json" {
		t.Errorf("ContentType = %q", ct)
	}
}
