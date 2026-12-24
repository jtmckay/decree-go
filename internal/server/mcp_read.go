package server

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/santhosh-tekuri/jsonschema/v6"

	"github.com/jtmckay/decree-go/internal/config"
	"github.com/jtmckay/decree-go/internal/statefs"
)

// maxReadToolBytes bounds a file a read tool answers: a result is one
// JSON document a model reads whole, unlike an HTTP response.
const maxReadToolBytes = 1 << 20

// readNotFound is a read tool's error for a file that is not there. A
// machine writes its state over time, so it does not say never to call
// again.
const readNotFound = "not found: nothing is there now, though the machine may write it later"

// mcpRead is the tool of one HTTP read endpoint.
type mcpRead struct {
	tool   *mcp.Tool
	e      *endpoint
	schema *jsonschema.Schema
}

// readFile is a read tool's result for a file: its text, or, when it is
// not UTF-8, its bytes in base64.
type readFile struct {
	Path        string  `json:"path"`
	ContentType string  `json:"content_type"`
	Size        int     `json:"size"`
	Modified    string  `json:"modified"`
	Text        *string `json:"text,omitempty"`
	Base64      *string `json:"base64,omitempty"`
}

// readToolDescription describes the tool of a read endpoint.
func readToolDescription(e *endpoint) string {
	what := "a file or directory"
	if e.readPath != "" {
		what = e.readPath
	}
	d := fmt.Sprintf("Read %s in the state folder of decree's machine %s, as GET %s does. Read-only. "+
		"A file is answered as its text, a directory as a listing.", what, e.machine, e.route)
	if len(e.params) == 0 {
		d += " Pass an entry's href as path to read it."
	}
	return withMachineDescription(d, e)
}

// readSchema is a read tool's input: one property per path parameter, or,
// for an endpoint without any, the optional path below it.
func readSchema(e *endpoint) map[string]any {
	props := map[string]any{}
	required := []any{}
	for _, p := range e.params {
		props[p.name] = map[string]any{
			"type":        "string",
			"description": fmt.Sprintf("Path parameter {%s}.", p.name),
			"pattern":     p.re.String(),
			"maxLength":   MaxParamBytes,
		}
		required = append(required, p.name)
	}
	if len(e.params) == 0 {
		props["path"] = map[string]any{
			"type":        "string",
			"description": "What to read below the tool's folder, such as an entry's href; the folder or file itself when absent.",
		}
	}
	return map[string]any{
		"type":                 "object",
		"additionalProperties": false,
		"properties":           props,
		"required":             required,
	}
}

// callRead is a read tool: the file or directory its endpoint would
// serve, by the same rules (SPEC.md §14).
func (m *MCP) callRead(_ context.Context, req *mcp.CallToolRequest) (res *mcp.CallToolResult, err error) {
	start := time.Now()
	name := req.Params.Name
	defer func() { m.logCall(name, start, res, "") }()
	st := m.state.Load()
	t := st.reads[name]
	if t == nil {
		return refused("no tool " + name), nil
	}
	e := t.e
	args, bad := arguments(req.Params.Arguments, t.schema)
	if bad != nil {
		return bad, nil
	}
	values, msg := e.argValues(args)
	if msg != "" {
		return refused(msg), nil
	}
	rel := e.readPath
	if len(e.params) > 0 {
		rel = config.Substitute(rel, values)
	}
	if msg := statefs.CheckSegments(rel, "a parameter"); msg != "" {
		return refused(msg), nil
	}
	var rest string
	if len(e.params) == 0 {
		rest, _ = args["path"].(string)
		// A directory's href ends in /.
		rest = strings.TrimSuffix(rest, "/")
	}
	if msg := statefs.CheckSegments(rest, "path"); msg != "" {
		return refused(msg), nil
	}

	resolved, fi, root, ok := statefs.Resolve(e.stateDir, rel, rest)
	if !ok {
		return toolError(MCPCodeRefused, readNotFound), nil
	}
	if fi.IsDir() {
		var href func(string, bool) string
		if len(e.params) == 0 {
			href = func(name string, isDir bool) string {
				h := name
				if rest != "" {
					h = rest + "/" + name
				}
				if isDir {
					h += "/"
				}
				return h
			}
		}
		l, err := statefs.List(resolved, root, rest, href)
		if err != nil {
			return m.readToolFailed(st, name, err), nil
		}
		return toolResult(l)
	}
	return m.readToolFile(st, name, rest, resolved, fi)
}

// readToolFile answers one regular file.
func (m *MCP) readToolFile(st *mcpState, name, rest, path string, fi os.FileInfo) (*mcp.CallToolResult, error) {
	tooLarge := fmt.Sprintf("the file is larger than %d bytes", maxReadToolBytes)
	f, err := os.Open(path)
	if err != nil {
		return m.readToolFailed(st, name, err), nil
	}
	defer f.Close()
	// What was opened must be what was checked: a regular file, not a
	// FIFO or device swapped in since.
	ofi, err := f.Stat()
	if err != nil {
		return m.readToolFailed(st, name, err), nil
	}
	if !ofi.Mode().IsRegular() || !os.SameFile(fi, ofi) {
		return toolError(MCPCodeRefused, readNotFound), nil
	}
	data, err := io.ReadAll(io.LimitReader(f, maxReadToolBytes+1))
	if err != nil {
		return m.readToolFailed(st, name, err), nil
	}
	if len(data) > maxReadToolBytes {
		return refused(tooLarge), nil
	}
	out := readFile{
		Path:        rest,
		ContentType: statefs.ContentType(fi.Name()),
		Size:        len(data),
		Modified:    ofi.ModTime().UTC().Format(time.RFC3339),
	}
	if utf8.Valid(data) {
		s := string(data)
		out.Text = &s
	} else {
		s := base64.StdEncoding.EncodeToString(data)
		out.Base64 = &s
	}
	return toolResult(out)
}

// readToolFailed is the tool error of an I/O failure inside the state
// folder. It logs the tool and the failure, never the file's name.
func (m *MCP) readToolFailed(st *mcpState, tool string, err error) *mcp.CallToolResult {
	var pe *fs.PathError
	if errors.As(err, &pe) {
		err = pe.Err
	}
	m.logger().Error("read failed", "route", st.s.mcpRoute, "tool", tool, "reason", err.Error())
	return retryLater(readFailed + "; try again later")
}
