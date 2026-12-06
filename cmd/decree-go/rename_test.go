package main

import (
	"bytes"
	"errors"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// oldNames are the project's former names, renamed by orders 07 and 11.
// They are built here, so this file does not match itself.
var oldNames = []string{
	"decree" + "-api", "DECREE" + "_API_",
	"decree-go" + "-rest", "DECREE_GO" + "_REST_",
}

// readmeNote marks the README's paragraph about the image that is no
// longer published, which names the old image.
const readmeNote = "is no longer published"

// TestNoOldName: no tracked file (nor an untracked one that .gitignore
// does not ignore) names the project by an old name, except .decree/,
// whose orders and run history keep it, SPEC.md §13 and the README's note.
func TestNoOldName(t *testing.T) {
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	files := projectFiles(t, root)
	checked := 0
	for _, rel := range files {
		data, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(rel)))
		if errors.Is(err, fs.ErrNotExist) {
			continue // deleted in the working tree
		}
		if err != nil {
			t.Fatal(err)
		}
		checked++
		for _, hit := range oldNameHits(rel, data) {
			t.Error(hit)
		}
	}
	if checked < 20 {
		t.Fatalf("checked only %d files under %s", checked, root)
	}
}

// TestOldNameHits: the check finds an old name anywhere but the allowed
// places, in a file's content or its name.
func TestOldNameHits(t *testing.T) {
	old := oldNames[2]
	spec := "# spec\n\n## 12. Testing\n\nx\n\n## 13. Differences\n\n| " + old + " | y |\n\n## 14. Reading\n\nz\n"
	readme := "# decree-go\n\nIntro.\n\nThe image " + old + " " + readmeNote + ";\nuse ghcr.io/jtmckay/decree-go.\n\nMore.\n"
	cases := []struct {
		name, rel, data string
		hits            int
	}{
		{"spec §13", "SPEC.md", spec, 0},
		{"spec §12", "SPEC.md", strings.Replace(spec, "\nx\n", "\n"+old+"\n", 1), 1},
		{"spec §14", "SPEC.md", strings.Replace(spec, "\nz\n", "\n"+old+"\n", 1), 1},
		{"readme note", "README.md", readme, 0},
		{"readme elsewhere", "README.md", strings.Replace(readme, "More.", old, 1), 1},
		{"readme without the note", "README.md", "# x\n\n" + old + "\n", 1},
		{"another file", "internal/server/server.go", "// " + old + "\n", 1},
		{"another file, env prefix", "Dockerfile", "ENV " + oldNames[3] + "LISTEN=x\n", 1},
		{"§13 text elsewhere", "docs.md", spec, 1},
		{"file name", "cmd/" + old + "/main.go", "package main\n", 1},
		{".decree", ".decree/machines/develop/order/11.md", old + "\n", 0},
		{"clean", "go.mod", "module github.com/jtmckay/decree-go\n", 0},
	}
	for _, c := range cases {
		if got := oldNameHits(c.rel, []byte(c.data)); len(got) != c.hits {
			t.Errorf("%s: hits %q, want %d", c.name, got, c.hits)
		}
	}
}

// TestRenameNotes: SPEC.md §13 has a row for the rename, and the README
// names the image that replaces the one no longer published.
func TestRenameNotes(t *testing.T) {
	spec, err := os.ReadFile("../../SPEC.md")
	if err != nil {
		t.Fatal(err)
	}
	start, end := section13(string(spec))
	if start < 0 || !strings.Contains(string(spec[start:end]), oldNames[2]) {
		t.Error("SPEC.md §13 has no row for the rename from " + oldNames[2])
	}
	readme, err := os.ReadFile("../../README.md")
	if err != nil {
		t.Fatal(err)
	}
	note := ""
	if start, end := paragraphWith(string(readme), readmeNote); start >= 0 {
		note = string(readme[start:end])
	}
	if !strings.Contains(note, "ghcr.io/jtmckay/"+oldNames[2]) || !strings.Contains(note, "ghcr.io/jtmckay/decree-go`") {
		t.Errorf("README.md has no note that ghcr.io/jtmckay/%s %s, naming ghcr.io/jtmckay/decree-go: %q", oldNames[2], readmeNote, note)
	}
}

// oldNameHits lists where rel, holding data, names an old name outside
// the allowed places.
func oldNameHits(rel string, data []byte) []string {
	if rel == ".decree" || strings.HasPrefix(rel, ".decree/") {
		return nil
	}
	text := []byte(string(data))
	start, end := -1, -1
	switch rel {
	case "SPEC.md":
		start, end = section13(string(text))
	case "README.md":
		start, end = paragraphWith(string(text), readmeNote)
	}
	if start >= 0 {
		for i := start; i < end; i++ {
			if text[i] != '\n' {
				text[i] = ' '
			}
		}
	}
	var hits []string
	for _, name := range oldNames {
		if strings.Contains(rel, name) {
			hits = append(hits, rel+": the file name holds "+name)
		}
		if i := bytes.Index(text, []byte(name)); i >= 0 {
			line := 1 + bytes.Count(text[:i], []byte("\n"))
			hits = append(hits, rel+":"+strconv.Itoa(line)+": holds "+name)
		}
	}
	return hits
}

// section13 is the byte range of SPEC.md's §13, or -1, -1.
func section13(spec string) (int, int) {
	start := strings.Index(spec, "\n## 13. ")
	if start < 0 {
		return -1, -1
	}
	end := strings.Index(spec[start+1:], "\n## ")
	if end < 0 {
		return start, len(spec)
	}
	return start, start + 1 + end
}

// paragraphWith is the byte range of the first paragraph (text between
// blank lines) that holds marker, or -1, -1.
func paragraphWith(text, marker string) (int, int) {
	i := strings.Index(text, marker)
	if i < 0 {
		return -1, -1
	}
	start := strings.LastIndex(text[:i], "\n\n")
	if start < 0 {
		start = 0
	}
	end := strings.Index(text[i:], "\n\n")
	if end < 0 {
		return start, len(text)
	}
	return start, i + end
}

// projectFiles lists the files git tracks under root, and the untracked
// ones it does not ignore, slash-separated and relative to root. Without
// git, it walks root, leaving out .git/, .decree/ and the built binary.
func projectFiles(t *testing.T, root string) []string {
	t.Helper()
	if git, err := exec.LookPath("git"); err == nil {
		cmd := exec.Command(git, "-C", root, "ls-files", "-z", "--cached", "--others", "--exclude-standard")
		if out, err := cmd.Output(); err == nil {
			var files []string
			for _, f := range strings.Split(string(out), "\x00") {
				if f != "" {
					files = append(files, f)
				}
			}
			return files
		}
	}
	var files []string
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		rel = filepath.ToSlash(rel)
		if d.IsDir() {
			if rel == ".git" || rel == ".decree" || rel == "dist" {
				return filepath.SkipDir
			}
			return nil
		}
		if d.Type().IsRegular() && rel != "decree-go" {
			files = append(files, rel)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return files
}

// TestAcceptanceBuiltBinaryChecksExample is the third acceptance
// criterion of 07 and the first of 11: the binary `go build
// ./cmd/decree-go` makes prints a version line starting with decree-go,
// and validates example/.decree/decree-go.yml with -check, in a temp
// project with a stub decree.
func TestAcceptanceBuiltBinaryChecksExample(t *testing.T) {
	gobin, err := exec.LookPath("go")
	if err != nil {
		t.Skip("go is not on PATH, so the binary cannot be built here")
	}
	bin := filepath.Join(t.TempDir(), "decree-go")
	build := exec.Command(gobin, "build", "-o", bin, ".")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("go build ./cmd/decree-go: %v\n%s", err, out)
	}
	version, err := exec.Command(bin, "-version").Output()
	if err != nil {
		t.Fatalf("decree-go -version: %v", err)
	}
	if !strings.HasPrefix(string(version), "decree-go ") {
		t.Errorf("-version printed %q, want a line starting with decree-go", version)
	}
	path, stub := exampleProject(t)
	cmd := exec.Command(bin, "-check", "-config", path)
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	if err := cmd.Run(); err != nil {
		t.Fatalf("decree-go -check: %v\nstdout %q\nstderr %q", err, stdout.String(), stderr.String())
	}
	if got := stdout.String(); got != "config ok: 5 endpoints\n" {
		t.Errorf("stdout %q, want \"config ok: 5 endpoints\\n\"", got)
	}
	if calls := stub.Calls(t); len(calls) != 2 {
		t.Errorf("decree calls = %q, want --version and check", calls)
	}

	// The event endpoint's own secret is part of the check.
	t.Setenv("DECREE_GO_APPROVE_SECRET", "too-short")
	cmd = exec.Command(bin, "-check", "-config", path)
	stderr.Reset()
	cmd.Stderr = &stderr
	if err := cmd.Run(); err == nil {
		t.Fatal("-check passed with a short reply secret")
	}
	if !strings.Contains(stderr.String(), "DECREE_GO_APPROVE_SECRET is 9 characters") {
		t.Errorf("stderr %q, want the short approve secret named", stderr.String())
	}
}

// TestServeRefusesMissingEventSecret: an event endpoint's missing secret
// is a startup error; nothing serves.
func TestServeRefusesMissingEventSecret(t *testing.T) {
	path, _ := exampleProject(t)
	os.Unsetenv("DECREE_GO_APPROVE_SECRET")
	code, _, errOut := runCLI("-config", path)
	if code != 1 {
		t.Fatalf("exit %d, want 1; stderr %q", code, errOut)
	}
	if !strings.Contains(errOut, "endpoint /approve/{wait_id}: secrets: DECREE_GO_APPROVE_SECRET is not set") {
		t.Errorf("stderr %q, want the missing approve secret named", errOut)
	}
}
