// Package tracectx reads W3C Trace Context (traceparent and tracestate)
// from request or message headers, so a run joins its caller's trace.
package tracectx

import (
	"net/http"
	"regexp"
	"strings"
)

// FromHeader is the request's traceparent and tracestate when they are
// valid W3C Trace Context, else "" (SPEC.md §4 step 6, §15).
func FromHeader(h http.Header) (parent, state string) {
	tp, ok := Parent(h)
	if !ok {
		return "", ""
	}
	ts, _ := stateOf(h)
	return tp, ts
}

var (
	traceparentRE = regexp.MustCompile(`^([0-9a-f]{2})-([0-9a-f]{32})-([0-9a-f]{16})-([0-9a-f]{2})(-.*)?$`)
	tracestateKey = regexp.MustCompile(`^(?:[a-z0-9][_0-9a-z\-*/]{0,255}|[a-z0-9][_0-9a-z\-*/]{0,240}@[a-z][_0-9a-z\-*/]{0,13})$`)
	tracestateVal = regexp.MustCompile(`^[\x20-\x2b\x2d-\x3c\x3e-\x7e]{0,255}[\x21-\x2b\x2d-\x3c\x3e-\x7e]$`)
)

// Parent returns the request's traceparent header when it is one
// valid W3C Trace Context value.
func Parent(h http.Header) (string, bool) {
	vs := h.Values("Traceparent")
	if len(vs) != 1 {
		return "", false
	}
	v := strings.TrimSpace(vs[0])
	m := traceparentRE.FindStringSubmatch(v)
	if m == nil {
		return "", false
	}
	version, traceID, parentID, extra := m[1], m[2], m[3], m[5]
	switch {
	case version == "ff":
		return "", false
	case version == "00" && extra != "":
		return "", false
	case traceID == strings.Repeat("0", 32), parentID == strings.Repeat("0", 16):
		return "", false
	}
	return v, true
}

// stateOf returns the request's tracestate headers, combined, when they
// are a valid W3C list of at most 32 members.
func stateOf(h http.Header) (string, bool) {
	vs := h.Values("Tracestate")
	if len(vs) == 0 {
		return "", false
	}
	var members []string
	seen := map[string]bool{}
	for _, v := range vs {
		for _, m := range strings.Split(v, ",") {
			m = strings.Trim(m, " \t")
			if m == "" {
				continue
			}
			k, val, ok := strings.Cut(m, "=")
			if !ok || !tracestateKey.MatchString(k) || !tracestateVal.MatchString(val) || seen[k] {
				return "", false
			}
			seen[k] = true
			members = append(members, m)
		}
	}
	if len(members) == 0 || len(members) > 32 {
		return "", false
	}
	return strings.Join(members, ","), true
}

// TraceID is the trace-id field of a valid traceparent.
func TraceID(traceparent string) string {
	return traceparentRE.FindStringSubmatch(traceparent)[2]
}
