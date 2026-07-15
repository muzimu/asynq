// Copyright 2026. All rights reserved.
// Use of this source code is governed by a MIT license
// that can be found in the LICENSE file.

package aredis

import (
	"context"
	"crypto/sha1"
	"encoding/hex"
	"io"
	"strings"
)

// Script encapsulates a Lua script and prefers EVALSHA with EVAL fallback.
// Behavior matches go-redis redis.Script for non-pipeline execution.
type Script struct {
	src  string
	hash string
}

// NewScript returns a Script for the given Lua source.
func NewScript(src string) *Script {
	h := sha1.New()
	_, _ = io.WriteString(h, src)
	return &Script{
		src:  src,
		hash: hex.EncodeToString(h.Sum(nil)),
	}
}

// Hash returns the SHA1 hex digest of the script source.
func (s *Script) Hash() string {
	return s.hash
}

// Src returns the Lua source.
func (s *Script) Src() string {
	return s.src
}

// Run executes the script via EVALSHA, falling back to EVAL on NOSCRIPT.
func (s *Script) Run(ctx context.Context, c Scripter, keys []string, args ...interface{}) (interface{}, error) {
	res, err := c.EvalSha(ctx, s.hash, keys, args...)
	if err != nil && isNoScript(err) {
		return c.Eval(ctx, s.src, keys, args...)
	}
	return res, err
}

// Load loads the script into the Redis script cache (SCRIPT LOAD).
func (s *Script) Load(ctx context.Context, c Scripter) error {
	_, err := c.ScriptLoad(ctx, s.src)
	return err
}

// RunPipe queues EVALSHA on a pipeline. Call Load on the Client first so
// NOSCRIPT cannot occur inside the pipeline (same constraint as go-redis).
func (s *Script) RunPipe(ctx context.Context, p Pipeliner, keys []string, args ...interface{}) Cmder {
	return p.EvalSha(ctx, s.hash, keys, args...)
}

func isNoScript(err error) bool {
	if err == nil {
		return false
	}
	// go-redis: "NOSCRIPT No matching script. Please use EVAL."
	// redigo: similar substring
	msg := err.Error()
	return strings.Contains(msg, "NOSCRIPT")
}
