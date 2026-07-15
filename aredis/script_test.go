// Copyright 2026. All rights reserved.
// Use of this source code is governed by a MIT license
// that can be found in the LICENSE file.

package aredis

import (
	"context"
	"errors"
	"testing"
)

func TestNewScript_HashStable(t *testing.T) {
	s1 := NewScript(`return 1`)
	s2 := NewScript(`return 1`)
	if s1.Hash() == "" || s1.Hash() != s2.Hash() {
		t.Fatalf("hash mismatch: %q vs %q", s1.Hash(), s2.Hash())
	}
	if s1.Src() != `return 1` {
		t.Fatalf("src: %q", s1.Src())
	}
}

type stubScripter struct {
	evalShaCalls int
	evalCalls    int
	loadCalls    int
	evalShaErr   error
	evalResult   interface{}
	evalShaRes   interface{}
	loadHash     string
}

func (s *stubScripter) Eval(ctx context.Context, script string, keys []string, args ...interface{}) (interface{}, error) {
	s.evalCalls++
	return s.evalResult, nil
}

func (s *stubScripter) EvalSha(ctx context.Context, sha1 string, keys []string, args ...interface{}) (interface{}, error) {
	s.evalShaCalls++
	if s.evalShaErr != nil {
		return nil, s.evalShaErr
	}
	return s.evalShaRes, nil
}

func (s *stubScripter) ScriptLoad(ctx context.Context, script string) (string, error) {
	s.loadCalls++
	return s.loadHash, nil
}

func TestScript_Run_FallbackOnNOSCRIPT(t *testing.T) {
	st := &stubScripter{
		evalShaErr: errors.New("NOSCRIPT No matching script. Please use EVAL."),
		evalResult: int64(42),
	}
	script := NewScript(`return 42`)
	res, err := script.Run(context.Background(), st, nil)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if res != int64(42) {
		t.Fatalf("result: %#v", res)
	}
	if st.evalShaCalls != 1 || st.evalCalls != 1 {
		t.Fatalf("calls evalSha=%d eval=%d", st.evalShaCalls, st.evalCalls)
	}
}

func TestScript_Run_NoFallbackOnOtherError(t *testing.T) {
	st := &stubScripter{
		evalShaErr: errors.New("connection refused"),
	}
	script := NewScript(`return 1`)
	_, err := script.Run(context.Background(), st, nil)
	if err == nil {
		t.Fatal("expected error")
	}
	if st.evalCalls != 0 {
		t.Fatalf("should not EVAL on non-NOSCRIPT: evalCalls=%d", st.evalCalls)
	}
}

func TestScript_Load(t *testing.T) {
	st := &stubScripter{loadHash: "abc"}
	script := NewScript(`return 1`)
	if err := script.Load(context.Background(), st); err != nil {
		t.Fatalf("Load: %v", err)
	}
	if st.loadCalls != 1 {
		t.Fatalf("loadCalls=%d", st.loadCalls)
	}
}

type stubPipe struct {
	evalSha []struct {
		sha  string
		keys []string
		args []interface{}
	}
}

func (p *stubPipe) SAdd(ctx context.Context, key string, members ...interface{}) Cmder { return nil }
func (p *stubPipe) Eval(ctx context.Context, script string, keys []string, args ...interface{}) Cmder {
	return nil
}
func (p *stubPipe) EvalSha(ctx context.Context, sha1 string, keys []string, args ...interface{}) Cmder {
	p.evalSha = append(p.evalSha, struct {
		sha  string
		keys []string
		args []interface{}
	}{sha1, keys, args})
	return &staticCmder{val: int64(1)}
}
func (p *stubPipe) Exec(ctx context.Context) ([]Cmder, error) { return nil, nil }

type staticCmder struct {
	val interface{}
	err error
}

func (c *staticCmder) Err() error { return c.err }
func (c *staticCmder) Result() (interface{}, error) {
	return c.val, c.err
}

func TestScript_RunPipe_QueuesEvalSha(t *testing.T) {
	p := &stubPipe{}
	script := NewScript(`return 1`)
	cmd := script.RunPipe(context.Background(), p, []string{"k"}, "a")
	if cmd == nil {
		t.Fatal("nil cmder")
	}
	if len(p.evalSha) != 1 || p.evalSha[0].sha != script.Hash() {
		t.Fatalf("queued: %+v", p.evalSha)
	}
	v, err := cmd.Result()
	if err != nil || v != int64(1) {
		t.Fatalf("result: %v %v", v, err)
	}
}
