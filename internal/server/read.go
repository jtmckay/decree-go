package server

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"net/http"
	"os"
	"strconv"
	"strings"

	"github.com/jtmckay/decree-go/internal/config"
	"github.com/jtmckay/decree-go/internal/statefs"
)

// MaxListing is the most entries a directory listing holds.
const MaxListing = statefs.MaxListing

// listing is the JSON a read endpoint answers for a directory.
type listing = statefs.Listing

type listingEntry = statefs.Entry

// ContentType is the Content-Type a read endpoint serves a file name with.
func ContentType(name string) string { return statefs.ContentType(name) }

// readFailed is the body of every 500 from a read endpoint; the reason is
// logged, without the file's name.
const readFailed = "could not read the state"

// serveRead is SPEC.md §4 steps 6–7 for a read endpoint: it serves the
// file or directory the request names under the machine's state/ folder.
// Authentication, the budget and the parameters were checked already.
func (s *Server) serveRead(w http.ResponseWriter, r *http.Request, e *endpoint, values map[string]string) {
	rel := e.readPath
	if len(e.params) > 0 {
		rel = config.Substitute(rel, values)
	}
	// A parameter's pattern may allow what a segment must not hold, such
	// as a dot first or an encoded slash.
	if msg := statefs.CheckSegments(rel, "a parameter"); msg != "" {
		writeError(w, http.StatusBadRequest, msg)
		return
	}
	var rest string
	if len(e.params) == 0 {
		// Set only by the <path>/{rest...} route: ServeHTTP strips a
		// trailing slash, so it is never empty there.
		rest = r.PathValue(config.RestParam)
	}
	if msg := statefs.CheckSegments(rest, "the path below the endpoint"); msg != "" {
		writeError(w, http.StatusBadRequest, msg)
		return
	}

	resolved, fi, root, ok := statefs.Resolve(e.stateDir, rel, rest)
	if !ok {
		writeError(w, http.StatusNotFound, "not found")
		return
	}
	switch {
	case fi.Mode().IsRegular():
		s.serveFile(w, r, e, resolved, fi)
	case fi.IsDir():
		u := r.URL.Path
		if len(e.params) == 0 {
			u = e.route
			if rest != "" {
				u += "/" + rest
			}
		}
		s.serveListing(w, r, e, resolved, root, u, len(e.params) == 0)
	default:
		writeError(w, http.StatusNotFound, "not found")
	}
}

// serveFile serves one regular file with http.ServeContent, which handles
// HEAD, Range and the conditional headers, under a strong ETag of its
// content's SHA-256.
func (s *Server) serveFile(w http.ResponseWriter, r *http.Request, e *endpoint, path string, fi os.FileInfo) {
	f, err := os.Open(path)
	if err != nil {
		s.readError(w, e, err)
		return
	}
	defer f.Close()
	// What was opened must be what was checked: a regular file, not a
	// FIFO or device swapped in since.
	ofi, err := f.Stat()
	if err != nil {
		s.readError(w, e, err)
		return
	}
	if !ofi.Mode().IsRegular() || !os.SameFile(fi, ofi) {
		writeError(w, http.StatusNotFound, "not found")
		return
	}
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		s.readError(w, e, err)
		return
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		s.readError(w, e, err)
		return
	}
	hdr := w.Header()
	hdr.Set("Content-Type", ContentType(fi.Name()))
	hdr.Set("ETag", statefs.ETag(h.Sum(nil)))
	hdr.Set("Cache-Control", "no-cache")
	hdr.Set("X-Content-Type-Options", "nosniff")
	http.ServeContent(&jsonErrorWriter{ResponseWriter: w}, r, "", ofi.ModTime(), f)
}

// jsonErrorWriter turns the plain-text errors http.ServeContent writes,
// such as a 416, into the JSON every error response is.
type jsonErrorWriter struct {
	http.ResponseWriter
	failed bool
}

func (w *jsonErrorWriter) WriteHeader(code int) {
	if code < http.StatusBadRequest {
		w.ResponseWriter.WriteHeader(code)
		return
	}
	w.failed = true
	w.Header().Del("Content-Length")
	writeError(w.ResponseWriter, code, strings.ToLower(http.StatusText(code)))
}

func (w *jsonErrorWriter) Write(b []byte) (int, error) {
	if w.failed {
		return len(b), nil
	}
	return w.ResponseWriter.Write(b)
}

// serveListing answers a directory with its listing: the entries a read
// endpoint would serve, sorted by name, at most MaxListing. href says
// whether entries get an href, below dirURL.
func (s *Server) serveListing(w http.ResponseWriter, r *http.Request, e *endpoint, dir, root, dirURL string, href bool) {
	var hrefOf func(string, bool) string
	if href {
		hrefOf = func(name string, isDir bool) string {
			h := dirURL + "/" + name
			if isDir {
				h += "/"
			}
			return h
		}
	}
	out, err := statefs.List(dir, root, dirURL, hrefOf)
	if err != nil {
		s.readError(w, e, err)
		return
	}
	body, err := json.Marshal(out)
	if err != nil {
		s.readError(w, e, err)
		return
	}
	body = append(body, '\n')
	sum := sha256.Sum256(body)
	etag := statefs.ETag(sum[:])
	hdr := w.Header()
	hdr.Set("ETag", etag)
	hdr.Set("Cache-Control", "no-cache")
	if etagMatch(r.Header.Get("If-None-Match"), etag) {
		w.WriteHeader(http.StatusNotModified)
		return
	}
	hdr.Set("Content-Type", "application/json")
	hdr.Set("X-Content-Type-Options", "nosniff")
	hdr.Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(http.StatusOK)
	if r.Method != http.MethodHead {
		w.Write(body)
	}
}

// etagMatch is the weak comparison of If-None-Match (RFC 9110 §13.1.2):
// whether the header lists etag, or is *.
func etagMatch(header, etag string) bool {
	if header == "" {
		return false
	}
	for _, t := range strings.Split(header, ",") {
		t = strings.TrimSpace(t)
		if t == "*" || strings.TrimPrefix(t, "W/") == etag {
			return true
		}
	}
	return false
}

// readError answers an I/O failure inside the state folder with a 500. It
// logs the route and the failure, never the file's name.
func (s *Server) readError(w http.ResponseWriter, e *endpoint, err error) {
	var pe *fs.PathError
	if errors.As(err, &pe) {
		err = pe.Err
	}
	s.Logger.Error("read failed", "route", e.route, "reason", err.Error())
	writeError(w, http.StatusInternalServerError, readFailed)
}
