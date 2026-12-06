package natsingress

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go/micro"

	"github.com/jtmckay/decree-go/internal/config"
	"github.com/jtmckay/decree-go/internal/runstatus"
	"github.com/jtmckay/decree-go/internal/statefs"
)

// The NATS service the status and read endpoints are (SPEC.md §15,
// Requests): `nats micro ls` finds it.
const (
	// ServiceName names the service: $SRV.INFO.decree-go.
	ServiceName = "decree-go"
	// ServiceVersion is the version of the requests and replies the
	// service answers, as the services API requires a SemVer.
	ServiceVersion     = "1.0.0"
	serviceDescription = "decree-go: a run's status, and files of a machine's state/ folder"
)

// Error codes of the service's replies, in its Nats-Service-Error-Code
// header: the HTTP status that means the same thing.
const (
	codeBadRequest = "400"
	codeNotFound   = "404"
	codeTooLarge   = "413"
	codeFailed     = "500"
)

// flushTimeout bounds the wait for the server to confirm the service's
// subscriptions.
const flushTimeout = 5 * time.Second

// request is what one status or read endpoint answers, by its subject. A
// reload replaces it without restarting the service, unless the
// endpoints' subjects or actions changed.
type request struct {
	// name is nats:<subject>, what logs name.
	name    string
	action  string
	subject string
	// decree and projectDir run `decree status` (status).
	decree, projectDir string
	// machine, stateDir and readPath are what a read endpoint serves:
	// readPath under stateDir, the machine's state/ folder.
	machine, stateDir, readPath string
}

// requests builds the request of each NATS status and read endpoint of a
// validated config, by subject.
func requests(c *config.Config) (map[string]*request, error) {
	out := map[string]*request{}
	var decree string
	for _, e := range c.Endpoints {
		if !e.IsNATSRequest() {
			continue
		}
		r := &request{name: e.Name(), action: e.Action, subject: e.NATS.Subject, projectDir: c.ProjectDir}
		switch e.Action {
		case config.ActionStatus:
			if decree == "" {
				bin := c.DecreeBinary()
				p, err := exec.LookPath(bin)
				if err != nil {
					return nil, fmt.Errorf("endpoint %s: cannot find %s: %w", r.name, bin, err)
				}
				decree = p
			}
			r.decree = decree
		case config.ActionRead:
			if e.Read == nil {
				return nil, fmt.Errorf("endpoint %s: action: read without read", r.name)
			}
			r.machine = e.Read.Machine
			r.stateDir = config.StateDir(c.ProjectDir, e.Read.Machine)
			r.readPath = e.Read.Path
		}
		out[r.subject] = r
	}
	return out, nil
}

// signature is what the service's endpoints are: each subject and its
// action. A reload that keeps it keeps the service.
func signature(reqs map[string]*request) string {
	keys := make([]string, 0, len(reqs))
	for subj, r := range reqs {
		keys = append(keys, subj+"\x00"+r.action)
	}
	sort.Strings(keys)
	return strings.Join(keys, "\n")
}

// endpointNameRE is what the services API takes as an endpoint name.
var endpointNameRE = regexp.MustCompile(`[^A-Za-z0-9_-]`)

// endpointName is a service endpoint's name: its subject, with each
// character the services API does not take in a name written as _.
func endpointName(subject string) string {
	return endpointNameRE.ReplaceAllString(subject, "_")
}

// service is the running NATS service and the request each of its
// endpoints answers.
type service struct {
	svc micro.Service
	sig string
	// cur holds each endpoint's request, by subject.
	cur map[string]*atomic.Pointer[request]
}

// applyService runs the status and read endpoints of c as one NATS
// service: started when the first is configured, stopped when the last
// goes, and started again when their subjects or actions change. A change
// of what an endpoint reads applies without restarting it. in.mu is held.
func (in *Ingress) applyService(c *config.Config) error {
	next, err := requests(c)
	if err != nil {
		return err
	}
	sig := signature(next)
	if in.svc != nil && in.svc.sig == sig {
		for subj, r := range next {
			in.svc.cur[subj].Store(r)
		}
		return nil
	}
	if in.svc != nil {
		if err := in.svc.svc.Stop(); err != nil {
			in.Logger.Warn("stopping the NATS service", "error", err.Error())
		}
		in.svc = nil
		in.Logger.Info("NATS service stopped", "service", ServiceName)
	}
	if len(next) == 0 {
		return nil
	}
	s, err := in.startService(next, sig)
	if err != nil {
		return err
	}
	in.svc = s
	// The server knows the subscriptions once this returns, while
	// connected; while not, they are sent when the connection is up.
	if in.nc.IsConnected() {
		if err := in.nc.FlushTimeout(flushTimeout); err != nil {
			in.Logger.Warn("flushing the NATS service's subscriptions", "error", err.Error())
		}
	}
	return nil
}

// startService adds the service and one endpoint per request, in subject
// order.
func (in *Ingress) startService(reqs map[string]*request, sig string) (*service, error) {
	svc, err := micro.AddService(in.nc, micro.Config{
		Name:        ServiceName,
		Version:     ServiceVersion,
		Description: serviceDescription,
		ErrorHandler: func(_ micro.Service, err *micro.NATSError) {
			in.Logger.Warn("NATS service error", "service", ServiceName, "error", err.Description)
		},
	})
	if err != nil {
		return nil, fmt.Errorf("NATS service %s: %w", ServiceName, err)
	}
	s := &service{svc: svc, sig: sig, cur: map[string]*atomic.Pointer[request]{}}
	subjects := make([]string, 0, len(reqs))
	for subj := range reqs {
		subjects = append(subjects, subj)
	}
	sort.Strings(subjects)
	names := map[string]bool{}
	for _, subj := range subjects {
		r := reqs[subj]
		cur := &atomic.Pointer[request]{}
		cur.Store(r)
		s.cur[subj] = cur
		name := endpointName(subj)
		for i := 2; names[name]; i++ {
			name = endpointName(subj) + "-" + strconv.Itoa(i)
		}
		names[name] = true
		err := svc.AddEndpoint(name, micro.HandlerFunc(func(req micro.Request) { in.serveRequest(req, cur.Load()) }),
			micro.WithEndpointSubject(subj),
			micro.WithEndpointMetadata(map[string]string{"action": r.action}))
		if err != nil {
			svc.Stop()
			return nil, fmt.Errorf("endpoint %s: %w", r.name, err)
		}
		in.Logger.Info("NATS endpoint started", "endpoint", r.name, "action", r.action, "machine", r.machine)
	}
	return s, nil
}

// stopService stops the service, if one runs. in.mu is held.
func (in *Ingress) stopService() {
	if in.svc == nil {
		return
	}
	if err := in.svc.svc.Stop(); err != nil {
		in.Logger.Warn("stopping the NATS service", "error", err.Error())
	}
	in.svc = nil
}

// serveRequest answers one request, and logs it by its endpoint, its
// action and the code answered, never its payload.
func (in *Ingress) serveRequest(req micro.Request, r *request) {
	start := time.Now()
	var code string
	switch r.action {
	case config.ActionStatus:
		code = in.serveStatus(req, r)
	case config.ActionRead:
		code = in.serveRead(req, r)
	default:
		code = in.fail(req, r, codeFailed, "unknown action", fmt.Errorf("action %q", r.action))
	}
	in.Logger.Info("NATS request", "endpoint", r.name, "action", r.action, "code", code,
		"duration_ms", time.Since(start).Milliseconds())
}

// answerError replies with the services API's error headers, and returns
// code.
func (in *Ingress) answerError(req micro.Request, r *request, code, description string) string {
	if err := req.Error(code, description, nil); err != nil {
		in.Logger.Warn("NATS reply failed", "endpoint", r.name, "error", err.Error())
	}
	return code
}

// fail answers a failure with description, and logs why with the
// endpoint, never a run id or file name.
func (in *Ingress) fail(req micro.Request, r *request, code, description string, why error) string {
	var pe *os.PathError
	if errors.As(why, &pe) {
		why = pe.Err
	}
	in.Logger.Error("NATS request failed", "endpoint", r.name, "action", r.action, "reason", why.Error())
	return in.answerError(req, r, code, description)
}

// respond sends a reply with headers, answering 413 when it is larger
// than the server's max_payload.
func (in *Ingress) respond(req micro.Request, r *request, data []byte, headers micro.Headers) string {
	// nats.go refuses a message whose data and headers exceed
	// max_payload; the services API wraps that error without it, so the
	// size is checked first.
	if max := in.nc.MaxPayload(); int64(len(data)+headerLen(headers)) > max {
		return in.answerError(req, r, codeTooLarge, fmt.Sprintf("the reply is larger than the server's max_payload of %d bytes", max))
	}
	err := req.Respond(data, micro.WithHeaders(headers))
	switch {
	case err == nil:
		return "200"
	default:
		in.Logger.Warn("NATS reply failed", "endpoint", r.name, "error", err.Error())
		return codeFailed
	}
}

// headerLen is the size of headers as NATS sends them: a NATS/1.0 line,
// a line per value and a blank line.
func headerLen(headers micro.Headers) int {
	n := len("NATS/1.0\r\n") + len("\r\n")
	for k, vs := range headers {
		for _, v := range vs {
			n += len(k) + len(": ") + len(v) + len("\r\n")
		}
	}
	return n
}

// payload decodes a request's payload: one JSON object whose keys are
// among keys, each a string. Anything else is why, for a 400.
func payload(data []byte, keys ...string) (map[string]string, string) {
	dec := json.NewDecoder(bytes.NewReader(data))
	var raw map[string]json.RawMessage
	if err := dec.Decode(&raw); err != nil || raw == nil {
		return nil, "the payload must be a JSON object"
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return nil, "the payload must be a single JSON object"
	}
	out := make(map[string]string, len(raw))
	for k, v := range raw {
		known := false
		for _, want := range keys {
			known = known || k == want
		}
		if !known {
			return nil, fmt.Sprintf("the payload takes only %s", strings.Join(keys, " and "))
		}
		var s string
		if bytes.Equal(bytes.TrimSpace(v), []byte("null")) || json.Unmarshal(v, &s) != nil {
			return nil, k + " must be a string"
		}
		out[k] = s
	}
	return out, ""
}

// runIDRE is the shape of a run id a status request may name, as a
// status endpoint's path parameter's default pattern is.
var runIDRE = regexp.MustCompile(`^(?:` + config.RunIDPattern + `)$`)

// serveStatus answers { "id": "<run id>" } with the run's status: what
// `decree status <id> --format json` prints, unchanged.
func (in *Ingress) serveStatus(req micro.Request, r *request) string {
	p, why := payload(req.Data(), "id")
	if why != "" {
		return in.answerError(req, r, codeBadRequest, why)
	}
	id, ok := p["id"]
	if !ok || !runIDRE.MatchString(id) {
		return in.answerError(req, r, codeBadRequest, "id must be a run id, matching "+config.RunIDPattern)
	}
	run := runstatus.Runner{Decree: r.decree, ProjectDir: r.projectDir, Timeout: in.StatusTimeout}
	out, err := run.Status(context.Background(), id)
	switch {
	case errors.Is(err, runstatus.ErrNotFound):
		return in.answerError(req, r, codeNotFound, "no such run")
	case err != nil:
		return in.fail(req, r, codeFailed, "could not read the run's status", err)
	}
	return in.respond(req, r, out, micro.Headers{"Content-Type": {"application/json"}})
}

// readFailed is the description of every 500 from a read endpoint.
const readFailed = "could not read the state"

// serveRead answers { "path": "<rest>" } with the file or directory at
// <rest> below read.path, under the machine's state/ folder, by the
// containment rules of SPEC.md §14: a file's bytes, with Content-Type,
// ETag and Last-Modified headers, or a directory's listing. path is
// optional; one trailing / is ignored, so a directory's href can be sent
// as it is.
func (in *Ingress) serveRead(req micro.Request, r *request) string {
	p, why := payload(req.Data(), "path")
	if why != "" {
		return in.answerError(req, r, codeBadRequest, why)
	}
	rest := p["path"]
	if len(rest) > 1 {
		rest = strings.TrimSuffix(rest, "/")
	}
	if msg := statefs.CheckSegments(rest, "path"); msg != "" {
		return in.answerError(req, r, codeBadRequest, msg)
	}
	resolved, fi, root, ok := statefs.Resolve(r.stateDir, r.readPath, rest)
	if !ok {
		return in.answerError(req, r, codeNotFound, "not found")
	}
	if fi.IsDir() {
		return in.serveListing(req, r, resolved, root, rest)
	}
	return in.serveFile(req, r, resolved, fi)
}

// serveFile answers one regular file's bytes, or 413 when they are more
// than the server's max_payload.
func (in *Ingress) serveFile(req micro.Request, r *request, path string, fi os.FileInfo) string {
	if max := in.nc.MaxPayload(); fi.Size() > max {
		return in.answerError(req, r, codeTooLarge, fmt.Sprintf("the file is larger than the server's max_payload of %d bytes", max))
	}
	f, err := os.Open(path)
	if err != nil {
		return in.fail(req, r, codeFailed, readFailed, err)
	}
	defer f.Close()
	// What was opened must be what was checked: a regular file, not a
	// FIFO or device swapped in since.
	ofi, err := f.Stat()
	if err != nil {
		return in.fail(req, r, codeFailed, readFailed, err)
	}
	if !ofi.Mode().IsRegular() || !os.SameFile(fi, ofi) {
		return in.answerError(req, r, codeNotFound, "not found")
	}
	max := in.nc.MaxPayload()
	data, err := io.ReadAll(io.LimitReader(f, max+1))
	if err != nil {
		return in.fail(req, r, codeFailed, readFailed, err)
	}
	if int64(len(data)) > max {
		return in.answerError(req, r, codeTooLarge, fmt.Sprintf("the file is larger than the server's max_payload of %d bytes", max))
	}
	sum := sha256.Sum256(data)
	return in.respond(req, r, data, micro.Headers{
		"Content-Type":  {statefs.ContentType(fi.Name())},
		"ETag":          {statefs.ETag(sum[:])},
		"Last-Modified": {ofi.ModTime().UTC().Format(http.TimeFormat)},
	})
}

// serveListing answers a directory's listing. Its path is the request's
// path, "" at read.path itself, and each entry's href the path that
// requests it, a directory's ending in /.
func (in *Ingress) serveListing(req micro.Request, r *request, dir, root, rest string) string {
	l, err := statefs.List(dir, root, rest, func(name string, isDir bool) string {
		h := name
		if rest != "" {
			h = rest + "/" + name
		}
		if isDir {
			h += "/"
		}
		return h
	})
	if err != nil {
		return in.fail(req, r, codeFailed, readFailed, err)
	}
	body, err := json.Marshal(l)
	if err != nil {
		return in.fail(req, r, codeFailed, readFailed, err)
	}
	sum := sha256.Sum256(body)
	return in.respond(req, r, body, micro.Headers{
		"Content-Type": {"application/json"},
		"ETag":         {statefs.ETag(sum[:])},
	})
}
