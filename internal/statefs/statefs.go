// Package statefs resolves and lists what a read endpoint serves from one
// machine's state/ folder (SPEC.md §14), the same over HTTP and NATS:
// segments of [A-Za-z0-9._-]+ without a leading dot, resolved after
// symlinks and contained in the folder, regular files and directories
// only.
package statefs

import (
	"encoding/hex"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/jtmckay/decree-go/internal/config"
)

// MaxListing is the most entries a directory listing holds; a listing cut
// there says "truncated": true.
const MaxListing = 1000

// Listing is the JSON a read endpoint answers for a directory.
type Listing struct {
	Path      string  `json:"path"`
	Items     []Entry `json:"items"`
	Truncated bool    `json:"truncated,omitempty"`
}

// Entry is one entry of a Listing.
type Entry struct {
	Name string `json:"name"`
	// Type is "file" or "directory".
	Type string `json:"type"`
	// Size is a file's size in bytes; a directory has none.
	Size     *int64 `json:"size,omitempty"`
	Modified string `json:"modified"`
	// Href is how to request the entry, ending in / for a directory; ""
	// when nothing below the listed directory is served.
	Href string `json:"href,omitempty"`
}

// CheckSegments returns why a slash-separated path is not one a read
// endpoint serves, or "" when every segment is valid. "" itself is valid.
// what names the path in the message.
func CheckSegments(p, what string) string {
	if p == "" {
		return ""
	}
	for _, seg := range strings.Split(p, "/") {
		if !config.ValidSegment(seg) {
			return what + " must be made of segments that match [A-Za-z0-9._-]+ and do not start with a dot"
		}
	}
	return ""
}

// Resolve is the file or directory at rel and then rest, both checked by
// CheckSegments already, below stateDir: resolved after symlinks, and
// contained in stateDir's own resolved path. ok is false for anything a
// read endpoint answers as missing, root is stateDir resolved.
func Resolve(stateDir, rel, rest string) (path string, fi os.FileInfo, root string, ok bool) {
	root, err := filepath.EvalSymlinks(stateDir)
	if err != nil {
		return "", nil, "", false
	}
	target := filepath.Join(root, filepath.FromSlash(rel), filepath.FromSlash(rest))
	path, fi, ok = Contained(root, target)
	return path, fi, root, ok
}

// Contained resolves target's symlinks and reports whether the result is
// a regular file or a directory inside root, none of whose names below
// root starts with a dot. Anything else is answered as missing, so that
// a symlink reveals nothing outside root.
func Contained(root, target string) (string, os.FileInfo, bool) {
	resolved, err := filepath.EvalSymlinks(target)
	if err != nil {
		return "", nil, false
	}
	rel, err := filepath.Rel(root, resolved)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || filepath.IsAbs(rel) {
		return "", nil, false
	}
	if rel != "." {
		for _, seg := range strings.Split(rel, string(filepath.Separator)) {
			if strings.HasPrefix(seg, ".") {
				return "", nil, false
			}
		}
	}
	fi, err := os.Stat(resolved)
	if err != nil || !(fi.Mode().IsRegular() || fi.IsDir()) {
		return "", nil, false
	}
	return resolved, fi, true
}

// contentTypes are the Content-Types of files by extension; any other is
// application/octet-stream.
var contentTypes = map[string]string{
	".json": "application/json",
	".md":   "text/markdown; charset=utf-8",
	".txt":  "text/plain; charset=utf-8",
	".log":  "text/plain; charset=utf-8",
	".yml":  "text/plain; charset=utf-8",
	".yaml": "text/plain; charset=utf-8",
}

// ContentType is the Content-Type a read endpoint serves a file name with,
// by its extension, case-insensitively.
func ContentType(name string) string {
	if ct, ok := contentTypes[strings.ToLower(filepath.Ext(name))]; ok {
		return ct
	}
	return "application/octet-stream"
}

// ETag is the strong entity tag of a SHA-256 sum: its hex, quoted.
func ETag(sum []byte) string {
	return `"` + hex.EncodeToString(sum) + `"`
}

// List is the listing of dir, a directory Resolve returned below root:
// the entries a read endpoint would serve, sorted by name, at most
// MaxListing. dirPath is the listing's path, and href, when not nil,
// gives each entry its href.
func List(dir, root, dirPath string, href func(name string, isDir bool) string) (Listing, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return Listing{}, err
	}
	out := Listing{Path: dirPath, Items: []Entry{}}
	for _, de := range entries {
		name := de.Name()
		if !config.ValidSegment(name) {
			// A dotfile is never listed, and a name no request can
			// spell is not served.
			continue
		}
		fi, ok := listable(root, filepath.Join(dir, name), de)
		if !ok {
			continue
		}
		if len(out.Items) == MaxListing {
			out.Truncated = true
			break
		}
		item := Entry{Name: name, Type: "file", Modified: fi.ModTime().UTC().Format(time.RFC3339)}
		if fi.IsDir() {
			item.Type = "directory"
		} else {
			size := fi.Size()
			item.Size = &size
		}
		if href != nil {
			item.Href = href(name, fi.IsDir())
		}
		out.Items = append(out.Items, item)
	}
	return out, nil
}

// listable returns the info of a directory entry a read endpoint would
// serve: a regular file or directory, or a symlink to one inside root.
func listable(root, path string, de fs.DirEntry) (os.FileInfo, bool) {
	switch t := de.Type(); {
	case t.IsRegular(), t.IsDir():
		fi, err := de.Info()
		return fi, err == nil
	case t&fs.ModeSymlink != 0:
		_, fi, ok := Contained(root, path)
		return fi, ok
	}
	return nil, false
}
