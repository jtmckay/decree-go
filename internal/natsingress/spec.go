package natsingress

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"regexp"
	"strconv"
	"sync/atomic"

	"github.com/jtmckay/decree-go/internal/config"
)

// spec is what one NATS endpoint does with a message. A reload replaces
// it without stopping the endpoint's consumer, unless its source or
// action changed.
type spec struct {
	// name is nats:<stream>/<consumer>, what logs name.
	name   string
	action string
	src    config.NATSSource
	// machine and params are what an emit endpoint queues.
	machine string
	params  []param
}

// param is one emit param: a literal, converted when the config loads, or
// a subject token, checked against its pattern and converted per message.
type param struct {
	key     string
	literal any
	// fromToken is whether the value is the subject token at index.
	fromToken bool
	index     int
	re        *regexp.Regexp
	typ       string
}

// key is the endpoint's identity across reloads: its stream and consumer.
func (s *spec) key() string { return s.src.Stream + "\x00" + s.src.Consumer }

// sameSource reports whether s and o fetch the same way, so a reload can
// swap one for the other without stopping the consumer.
func (s *spec) sameSource(o *spec) bool {
	return s.src == o.src && s.action == o.action
}

// specs builds the spec of each NATS emit and reply endpoint of a
// validated config. The types of each machine's data are read now, as the
// HTTP endpoints read them.
func specs(c *config.Config) (map[string]*spec, error) {
	out := map[string]*spec{}
	for _, e := range c.Endpoints {
		if e.NATS == nil || e.IsNATSRequest() {
			continue // HTTP, or a status or read endpoint: the service answers it
		}
		s := &spec{name: e.Name(), action: e.Action, src: *e.NATS}
		if e.Action == config.ActionEmit {
			if e.Message == nil {
				return nil, fmt.Errorf("endpoint %s: action: emit without message", s.name)
			}
			s.machine = e.Message.Machine
			types, err := config.MachineTypes(c.ProjectDir, s.machine)
			if err != nil {
				return nil, fmt.Errorf("endpoint %s: %w", s.name, err)
			}
			for _, p := range e.Message.Params {
				sp, err := buildParam(p, types[p.Key])
				if err != nil {
					return nil, fmt.Errorf("endpoint %s: params.%s: %w", s.name, p.Key, err)
				}
				s.params = append(s.params, sp)
			}
		}
		out[s.key()] = s
	}
	return out, nil
}

func buildParam(p config.Param, typ string) (param, error) {
	src, err := p.Source()
	if err != nil {
		return param{}, err
	}
	if src != nil {
		re, err := regexp.Compile(`^(?:` + src.Pattern + `)$`)
		if err != nil {
			return param{}, err
		}
		return param{key: p.Key, fromToken: true, index: src.Index, re: re, typ: typ}, nil
	}
	text, _, err := config.ParamText(p.Value)
	if err != nil {
		return param{}, err
	}
	v, ok := config.ConvertParam(typ, text)
	if !ok {
		return param{}, fmt.Errorf("does not convert to %s", typ)
	}
	return param{key: p.Key, literal: v}, nil
}

// paramsFor are the emit's params for a message on subject: each token
// param must fully match its pattern and convert to its data's type.
// Otherwise it returns why, never repeating the token: the message is
// refused as decree refuses invalid params (-32602).
func (s *spec) paramsFor(subject string) (map[string]any, string) {
	if len(s.params) == 0 {
		return nil, ""
	}
	tokens := config.SubjectTokens(subject)
	out := make(map[string]any, len(s.params))
	for _, p := range s.params {
		if !p.fromToken {
			out[p.key] = p.literal
			continue
		}
		if p.index >= len(tokens) {
			return nil, fmt.Sprintf("param %s: the subject has no token %d", p.key, p.index)
		}
		tok := tokens[p.index]
		if !p.re.MatchString(tok) {
			return nil, fmt.Sprintf("param %s: subject token %d does not match its pattern", p.key, p.index)
		}
		v, ok := config.ConvertParam(p.typ, tok)
		if !ok {
			return nil, fmt.Sprintf("param %s must be of type %s", p.key, p.typ)
		}
		out[p.key] = v
	}
	return out, ""
}

// MsgIDHeader is JetStream's deduplication header.
const MsgIDHeader = "Nats-Msg-Id"

// IdempotencyKey is a NATS emit's idempotency_key: nats:<stream>:<id>,
// id the message's Nats-Msg-Id when it has one, else its stream sequence.
// An id that would push the key past 255 bytes, or holds a character
// outside printable ASCII, is replaced by its SHA-256 in hex. So a
// redelivery, after a lost ack, has the key of its first delivery.
func IdempotencyKey(stream, msgID string, seq uint64) string {
	prefix := config.NATSIdempotencyPrefix + stream + ":"
	if msgID == "" {
		return prefix + strconv.FormatUint(seq, 10)
	}
	if len(prefix)+len(msgID) > config.MaxIdempotencyKey || !printableASCII(msgID) {
		sum := sha256.Sum256([]byte(msgID))
		msgID = hex.EncodeToString(sum[:])
	}
	return prefix + msgID
}

func printableASCII(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] < ' ' || s[i] > '~' {
			return false
		}
	}
	return true
}

// atomicSpec holds an endpoint's current spec.
type atomicSpec struct{ p atomic.Pointer[spec] }

func (a *atomicSpec) Load() *spec   { return a.p.Load() }
func (a *atomicSpec) Store(s *spec) { a.p.Store(s) }
