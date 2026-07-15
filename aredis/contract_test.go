// Copyright 2026. All rights reserved.
// Use of this source code is governed by a MIT license
// that can be found in the LICENSE file.

package aredis_test

import (
	"context"
	"errors"
	"sort"
	"testing"
	"time"

	"github.com/hibiken/asynq/aredis"
)

// clientFactory builds a fresh Client against a clean Redis DB for contract tests.
// Set by adapter test packages via TestMain / init registration pattern, or
// overridden by providing factories in this file when adapters are available.
var clientFactory func(t *testing.T) aredis.Client

func requireClient(t *testing.T) aredis.Client {
	t.Helper()
	if clientFactory == nil {
		t.Skip("no aredis.Client factory registered; run with goredis adapter tests")
	}
	return clientFactory(t)
}

func TestContract_Ping(t *testing.T) {
	c := requireClient(t)
	defer c.Close()
	if err := c.Ping(context.Background()); err != nil {
		t.Fatalf("Ping: %v", err)
	}
}

func TestContract_GetSetDel_ErrNil(t *testing.T) {
	c := requireClient(t)
	defer c.Close()
	ctx := context.Background()

	_, err := c.Get(ctx, "missing")
	if !errors.Is(err, aredis.ErrNil) {
		t.Fatalf("Get missing: want ErrNil, got %v", err)
	}

	if err := c.Set(ctx, "k", "v", time.Minute); err != nil {
		t.Fatalf("Set: %v", err)
	}
	v, err := c.Get(ctx, "k")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if v != "v" {
		t.Fatalf("Get: want v, got %q", v)
	}

	n, err := c.Del(ctx, "k")
	if err != nil || n != 1 {
		t.Fatalf("Del: n=%d err=%v", n, err)
	}
	_, err = c.Get(ctx, "k")
	if !errors.Is(err, aredis.ErrNil) {
		t.Fatalf("Get after Del: want ErrNil, got %v", err)
	}
}

func TestContract_SetNX_Exists_TTL(t *testing.T) {
	c := requireClient(t)
	defer c.Close()
	ctx := context.Background()

	ok, err := c.SetNX(ctx, "nx", "1", time.Minute)
	if err != nil || !ok {
		t.Fatalf("SetNX first: ok=%v err=%v", ok, err)
	}
	ok, err = c.SetNX(ctx, "nx", "2", time.Minute)
	if err != nil || ok {
		t.Fatalf("SetNX second: ok=%v err=%v", ok, err)
	}
	n, err := c.Exists(ctx, "nx")
	if err != nil || n != 1 {
		t.Fatalf("Exists: n=%d err=%v", n, err)
	}
	ttl, err := c.TTL(ctx, "nx")
	if err != nil || ttl <= 0 || ttl > time.Minute {
		t.Fatalf("TTL: %v err=%v", ttl, err)
	}
}

func TestContract_Hash(t *testing.T) {
	c := requireClient(t)
	defer c.Close()
	ctx := context.Background()

	n, err := c.HSet(ctx, "h", "f1", "v1", "f2", "v2")
	if err != nil || n != 2 {
		t.Fatalf("HSet: n=%d err=%v", n, err)
	}
	v, err := c.HGet(ctx, "h", "f1")
	if err != nil || v != "v1" {
		t.Fatalf("HGet: v=%q err=%v", v, err)
	}
	_, err = c.HGet(ctx, "h", "missing")
	if !errors.Is(err, aredis.ErrNil) {
		t.Fatalf("HGet missing: want ErrNil, got %v", err)
	}
	all, err := c.HGetAll(ctx, "h")
	if err != nil || all["f1"] != "v1" || all["f2"] != "v2" {
		t.Fatalf("HGetAll: %v err=%v", all, err)
	}
	vals, err := c.HVals(ctx, "h")
	if err != nil || len(vals) != 2 {
		t.Fatalf("HVals: %v err=%v", vals, err)
	}
}

func TestContract_List(t *testing.T) {
	c := requireClient(t)
	defer c.Close()
	ctx := context.Background()

	// Seed via Eval to avoid requiring LPUSH on the port for this contract.
	_, err := c.Eval(ctx, `return redis.call("RPUSH", KEYS[1], ARGV[1], ARGV[2])`, []string{"lst"}, "a", "b")
	if err != nil {
		t.Fatalf("seed list: %v", err)
	}
	vals, err := c.LRange(ctx, "lst", 0, -1)
	if err != nil {
		t.Fatalf("LRange: %v", err)
	}
	if len(vals) != 2 || vals[0] != "a" || vals[1] != "b" {
		t.Fatalf("LRange: got %v", vals)
	}
}

func TestContract_SetOps(t *testing.T) {
	c := requireClient(t)
	defer c.Close()
	ctx := context.Background()

	n, err := c.SAdd(ctx, "s", "m1", "m2")
	if err != nil || n != 2 {
		t.Fatalf("SAdd: n=%d err=%v", n, err)
	}
	ok, err := c.SIsMember(ctx, "s", "m1")
	if err != nil || !ok {
		t.Fatalf("SIsMember: ok=%v err=%v", ok, err)
	}
	members, err := c.SMembers(ctx, "s")
	if err != nil {
		t.Fatalf("SMembers: %v", err)
	}
	sort.Strings(members)
	if len(members) != 2 {
		t.Fatalf("SMembers: %v", members)
	}
	n, err = c.SRem(ctx, "s", "m1")
	if err != nil || n != 1 {
		t.Fatalf("SRem: n=%d err=%v", n, err)
	}
}

func TestContract_ZSet(t *testing.T) {
	c := requireClient(t)
	defer c.Close()
	ctx := context.Background()

	n, err := c.ZAdd(ctx, "z", aredis.Z{Score: 1, Member: "a"}, aredis.Z{Score: 2, Member: "b"})
	if err != nil || n != 2 {
		t.Fatalf("ZAdd: n=%d err=%v", n, err)
	}
	// XX should not add new member
	n, err = c.ZAddXX(ctx, "z", aredis.Z{Score: 3, Member: "c"})
	if err != nil || n != 0 {
		t.Fatalf("ZAddXX new: n=%d err=%v", n, err)
	}
	n, err = c.ZAddXX(ctx, "z", aredis.Z{Score: 10, Member: "a"})
	if err != nil || n != 0 {
		// ZAdd XX updates score; added count is 0
		t.Fatalf("ZAddXX update: n=%d err=%v", n, err)
	}
	score, err := c.ZScore(ctx, "z", "a")
	if err != nil || score != 10 {
		t.Fatalf("ZScore: %v err=%v", score, err)
	}
	card, err := c.ZCard(ctx, "z")
	if err != nil || card != 2 {
		t.Fatalf("ZCard: %d err=%v", card, err)
	}
	rangeMembers, err := c.ZRange(ctx, "z", 0, -1)
	if err != nil || len(rangeMembers) != 2 {
		t.Fatalf("ZRange: %v err=%v", rangeMembers, err)
	}
	withScores, err := c.ZRangeWithScores(ctx, "z", 0, -1)
	if err != nil || len(withScores) != 2 {
		t.Fatalf("ZRangeWithScores: %v err=%v", withScores, err)
	}
	rev, err := c.ZRevRangeWithScores(ctx, "z", 0, 0)
	if err != nil || len(rev) != 1 || rev[0].Member != "a" {
		t.Fatalf("ZRevRangeWithScores: %v err=%v", rev, err)
	}
	n, err = c.ZRem(ctx, "z", "a")
	if err != nil || n != 1 {
		t.Fatalf("ZRem: n=%d err=%v", n, err)
	}
	_, err = c.ZScore(ctx, "z", "a")
	if !errors.Is(err, aredis.ErrNil) {
		t.Fatalf("ZScore missing: want ErrNil, got %v", err)
	}
}

func TestContract_Script_EvalShaFallback(t *testing.T) {
	c := requireClient(t)
	defer c.Close()
	ctx := context.Background()

	script := aredis.NewScript(`return ARGV[1]`)
	// Fresh script hash likely not loaded → NOSCRIPT → EVAL fallback
	res, err := script.Run(ctx, c, nil, "hello")
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if res != "hello" {
		t.Fatalf("Run result: got %#v", res)
	}

	if err := script.Load(ctx, c); err != nil {
		t.Fatalf("Load: %v", err)
	}
	res, err = c.EvalSha(ctx, script.Hash(), nil, "world")
	if err != nil {
		t.Fatalf("EvalSha after Load: %v", err)
	}
	if res != "world" {
		t.Fatalf("EvalSha result: got %#v", res)
	}
}

func TestContract_Pipeline_SAddAndScript(t *testing.T) {
	c := requireClient(t)
	defer c.Close()
	ctx := context.Background()

	script := aredis.NewScript(`return redis.call("SADD", KEYS[1], ARGV[1])`)
	if err := script.Load(ctx, c); err != nil {
		t.Fatalf("Load: %v", err)
	}

	pipe := c.Pipeline()
	pipe.SAdd(ctx, "ps", "x")
	script.RunPipe(ctx, pipe, []string{"ps"}, "y")
	cmds, err := pipe.Exec(ctx)
	if err != nil {
		t.Fatalf("Exec: %v", err)
	}
	if len(cmds) != 2 {
		t.Fatalf("Exec cmds len: %d", len(cmds))
	}
	for i, cmd := range cmds {
		if cmd.Err() != nil {
			t.Fatalf("cmd[%d]: %v", i, cmd.Err())
		}
	}

	ok, err := c.SIsMember(ctx, "ps", "y")
	if err != nil || !ok {
		t.Fatalf("member y: ok=%v err=%v", ok, err)
	}
}

func TestContract_PubSub(t *testing.T) {
	c := requireClient(t)
	defer c.Close()
	ctx := context.Background()

	ps, err := c.Subscribe(ctx, "aredis:test:ch")
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	defer ps.Close()

	// Give subscription time to register
	time.Sleep(50 * time.Millisecond)

	n, err := c.Publish(ctx, "aredis:test:ch", "payload")
	if err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if n < 1 {
		t.Fatalf("Publish receivers: %d", n)
	}

	select {
	case msg := <-ps.Channel():
		if msg == nil {
			t.Fatal("nil message")
		}
		if msg.Channel != "aredis:test:ch" || msg.Payload != "payload" {
			t.Fatalf("msg: %+v", msg)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting for pubsub message")
	}
}

func TestContract_Keys(t *testing.T) {
	c := requireClient(t)
	defer c.Close()
	ctx := context.Background()

	_ = c.Set(ctx, "prefix:1", "a", 0)
	_ = c.Set(ctx, "prefix:2", "b", 0)
	keys, err := c.Keys(ctx, "prefix:*")
	if err != nil {
		t.Fatalf("Keys: %v", err)
	}
	if len(keys) < 2 {
		t.Fatalf("Keys: got %v", keys)
	}
}

func TestContract_Info(t *testing.T) {
	c := requireClient(t)
	defer c.Close()
	info, err := c.Info(context.Background(), "server")
	if err != nil {
		// Cluster-only deployments might still support INFO
		t.Fatalf("Info: %v", err)
	}
	if info == "" {
		t.Fatal("Info: empty")
	}
}
