package redis_ipc

import (
	"fmt"
	"strconv"
	"sync"

	"github.com/redis/go-redis/v9"
)

// FaultReporter couples a fault set, the events:faults stream, and the
// per-group pubsub notification into a single primitive. Raise/Clear emit
// SADD/SREM, an XADD to the events stream, and a PUBLISH on the group
// channel — set and stream cannot drift because no-op state changes skip the
// stream entry entirely.
//
// Calls are serialized by an internal mutex so a concurrent Clear cannot
// land between this caller's SADD and the follow-up XADD (and vice versa).
// LibreScoot only has one writer per fault group, so cross-process races
// aren't covered.
type FaultReporter struct {
	client  *Client
	group   string
	setKey  string
	channel string
	payload string
	stream  string
	maxLen  int64
	mu      sync.Mutex
}

type faultReporterOptions struct {
	setKey  string
	channel string
	payload string
	stream  string
	maxLen  int64
}

// FaultReporterOption configures a FaultReporter.
type FaultReporterOption func(*faultReporterOptions)

// WithFaultSetKey overrides the fault set key. Default: "<group>:fault".
func WithFaultSetKey(key string) FaultReporterOption {
	return func(o *faultReporterOptions) { o.setKey = key }
}

// WithFaultChannel overrides the pubsub channel. Default: "<group>".
func WithFaultChannel(ch string) FaultReporterOption {
	return func(o *faultReporterOptions) { o.channel = ch }
}

// WithFaultPayload overrides the pubsub payload. Default: "fault".
func WithFaultPayload(p string) FaultReporterOption {
	return func(o *faultReporterOptions) { o.payload = p }
}

// WithFaultStream overrides the events stream name. Default: "events:faults".
func WithFaultStream(s string) FaultReporterOption {
	return func(o *faultReporterOptions) { o.stream = s }
}

// WithFaultMaxLen overrides the stream MAXLEN. Default: 1000 (approximate).
func WithFaultMaxLen(n int64) FaultReporterOption {
	return func(o *faultReporterOptions) { o.maxLen = n }
}

// NewFaultReporter creates a FaultReporter for the given group. Defaults
// follow the LibreScoot convention:
//
//	set key:  "<group>:fault"
//	channel:  "<group>"
//	payload:  "fault"
//	stream:   "events:faults"
//	MAXLEN:   ~1000
func (c *Client) NewFaultReporter(group string, opts ...FaultReporterOption) *FaultReporter {
	o := &faultReporterOptions{
		setKey:  group + ":fault",
		channel: group,
		payload: "fault",
		stream:  "events:faults",
		maxLen:  1000,
	}
	for _, opt := range opts {
		opt(o)
	}
	return &FaultReporter{
		client:  c,
		group:   group,
		setKey:  o.setKey,
		channel: o.channel,
		payload: o.payload,
		stream:  o.stream,
		maxLen:  o.maxLen,
	}
}

// Raise marks code as present. Idempotent: returns nil and emits no stream
// entry if the code is already in the set. On a state change, emits SADD
// then a pipelined XADD + PUBLISH.
func (fr *FaultReporter) Raise(code int, description string) error {
	fr.mu.Lock()
	defer fr.mu.Unlock()

	ctx := fr.client.Context()
	added, err := fr.client.redis.SAdd(ctx, fr.setKey, code).Result()
	if err != nil {
		return fmt.Errorf("fault raise SADD: %w", err)
	}
	if added == 0 {
		return nil
	}

	pipe := fr.client.redis.Pipeline()
	pipe.XAdd(ctx, &redis.XAddArgs{
		Stream: fr.stream,
		MaxLen: fr.maxLen,
		Approx: true,
		ID:     "*",
		Values: map[string]any{
			"group":       fr.group,
			"code":        code,
			"description": description,
		},
	})
	pipe.Publish(ctx, fr.channel, fr.payload)
	if _, err := pipe.Exec(ctx); err != nil {
		return fmt.Errorf("fault raise XADD/PUBLISH: %w", err)
	}
	return nil
}

// Clear marks code as absent. Idempotent: returns nil and emits no stream
// entry if the code is not in the set. On a state change, emits SREM then
// a pipelined XADD (with -code) + PUBLISH.
func (fr *FaultReporter) Clear(code int) error {
	fr.mu.Lock()
	defer fr.mu.Unlock()

	ctx := fr.client.Context()
	removed, err := fr.client.redis.SRem(ctx, fr.setKey, code).Result()
	if err != nil {
		return fmt.Errorf("fault clear SREM: %w", err)
	}
	if removed == 0 {
		return nil
	}

	pipe := fr.client.redis.Pipeline()
	pipe.XAdd(ctx, &redis.XAddArgs{
		Stream: fr.stream,
		MaxLen: fr.maxLen,
		Approx: true,
		ID:     "*",
		Values: map[string]any{
			"group": fr.group,
			"code":  -code,
		},
	})
	pipe.Publish(ctx, fr.channel, fr.payload)
	if _, err := pipe.Exec(ctx); err != nil {
		return fmt.Errorf("fault clear XADD/PUBLISH: %w", err)
	}
	return nil
}

// Has reports whether the given fault code is currently in the set.
func (fr *FaultReporter) Has(code int) (bool, error) {
	return fr.client.redis.SIsMember(fr.client.Context(), fr.setKey, code).Result()
}

// All returns all fault codes currently in the set, parsed as ints.
// Returns an error if any member can't be parsed as an integer.
func (fr *FaultReporter) All() ([]int, error) {
	members, err := fr.client.redis.SMembers(fr.client.Context(), fr.setKey).Result()
	if err != nil {
		return nil, err
	}
	codes := make([]int, 0, len(members))
	for _, m := range members {
		c, err := strconv.Atoi(m)
		if err != nil {
			return nil, fmt.Errorf("non-integer fault code %q in set %s: %w", m, fr.setKey, err)
		}
		codes = append(codes, c)
	}
	return codes, nil
}

// Group returns the group name.
func (fr *FaultReporter) Group() string { return fr.group }
