// Copyright 2026. All rights reserved.
// Use of this source code is governed by a MIT license
// that can be found in the LICENSE file.

package goredis_test

import (
	"context"
	"errors"
	"flag"
	"sync"
	"testing"
	"time"

	"github.com/hibiken/asynq/aredis"
	"github.com/hibiken/asynq/aredis/goredis"
	"github.com/redis/go-redis/v9"
)

var (
	redisAddr = flag.String("redis_addr", "localhost:6379", "redis address")
	redisDB   = flag.Int("redis_db", 14, "redis db")
)

func newClient(t *testing.T) aredis.Client {
	t.Helper()
	rc := redis.NewClient(&redis.Options{Addr: *redisAddr, DB: *redisDB})
	if err := rc.Ping(context.Background()).Err(); err != nil {
		t.Skipf("redis not available: %v", err)
	}
	if err := rc.FlushDB(context.Background()).Err(); err != nil {
		t.Fatalf("FlushDB: %v", err)
	}
	t.Cleanup(func() { _ = rc.Close() })
	return goredis.Wrap(rc)
}

func TestWrap_ImplementsClient(t *testing.T) {
	var _ aredis.Client = goredis.Wrap(redis.NewClient(&redis.Options{}))
}

func TestAdapter_GetSetDel_ErrNil(t *testing.T) {
	c := newClient(t)
	ctx := context.Background()

	_, err := c.Get(ctx, "missing")
	if !errors.Is(err, aredis.ErrNil) {
		t.Fatalf("want ErrNil, got %v", err)
	}
	if err := c.Set(ctx, "k", "v", time.Minute); err != nil {
		t.Fatal(err)
	}
	v, err := c.Get(ctx, "k")
	if err != nil || v != "v" {
		t.Fatalf("got %q %v", v, err)
	}
}

func TestAdapter_ScriptFallbackAndPipeline(t *testing.T) {
	c := newClient(t)
	ctx := context.Background()

	script := aredis.NewScript(`return tonumber(ARGV[1]) + 1`)
	res, err := script.Run(ctx, c, nil, 41)
	if err != nil {
		t.Fatal(err)
	}
	if res != int64(42) {
		t.Fatalf("got %#v", res)
	}

	if err := script.Load(ctx, c); err != nil {
		t.Fatal(err)
	}
	pipe := c.Pipeline()
	script.RunPipe(ctx, pipe, nil, 1)
	cmds, err := pipe.Exec(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(cmds) != 1 {
		t.Fatalf("cmds: %d", len(cmds))
	}
	v, err := cmds[0].Result()
	if err != nil || v != int64(2) {
		t.Fatalf("result %#v %v", v, err)
	}
}

func TestAdapter_PubSub(t *testing.T) {
	c := newClient(t)
	ctx := context.Background()

	ps, err := c.Subscribe(ctx, "goredis:test")
	if err != nil {
		t.Fatal(err)
	}
	defer ps.Close()

	if _, err := c.Publish(ctx, "goredis:test", "hi"); err != nil {
		t.Fatal(err)
	}
	select {
	case msg := <-ps.Channel():
		if msg.Payload != "hi" {
			t.Fatalf("payload %q", msg.Payload)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timeout")
	}
}

func TestAdapter_PubSub_ConcurrentChannelSameInstance(t *testing.T) {
	c := newClient(t)
	ctx := context.Background()

	ps, err := c.Subscribe(ctx, "goredis:concurrent")
	if err != nil {
		t.Fatal(err)
	}
	defer ps.Close()

	const n = 16
	chs := make([]<-chan *aredis.Message, n)
	var wg sync.WaitGroup
	wg.Add(n)
	for i := 0; i < n; i++ {
		go func(i int) {
			defer wg.Done()
			chs[i] = ps.Channel()
		}(i)
	}
	wg.Wait()

	for i := 1; i < n; i++ {
		if chs[i] != chs[0] {
			t.Fatalf("Channel() returned different channels under concurrent calls")
		}
	}

	if _, err := c.Publish(ctx, "goredis:concurrent", "once"); err != nil {
		t.Fatal(err)
	}
	select {
	case msg := <-chs[0]:
		if msg.Payload != "once" {
			t.Fatalf("payload %q", msg.Payload)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timeout")
	}
}

func TestAdapter_PubSub_CloseBeforeChannelAndIdempotent(t *testing.T) {
	c := newClient(t)
	ctx := context.Background()

	ps, err := c.Subscribe(ctx, "goredis:close-first")
	if err != nil {
		t.Fatal(err)
	}
	// Close without calling Channel — must not panic; pump already started by Subscribe.
	if err := ps.Close(); err != nil {
		t.Fatalf("first Close: %v", err)
	}
	if err := ps.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	// Channel after Close should still return a (closed or empty) channel without panicking.
	ch := ps.Channel()
	select {
	case _, ok := <-ch:
		if ok {
			// draining any residual is fine
		}
	case <-time.After(100 * time.Millisecond):
		// no message expected
	}
}

func TestAdapter_ZSetAndHash(t *testing.T) {
	c := newClient(t)
	ctx := context.Background()

	if _, err := c.ZAdd(ctx, "z", aredis.Z{Score: 1.5, Member: "m"}); err != nil {
		t.Fatal(err)
	}
	score, err := c.ZScore(ctx, "z", "m")
	if err != nil || score != 1.5 {
		t.Fatalf("%v %v", score, err)
	}
	if _, err := c.HSet(ctx, "h", "f", "v"); err != nil {
		t.Fatal(err)
	}
	v, err := c.HGet(ctx, "h", "f")
	if err != nil || v != "v" {
		t.Fatalf("%q %v", v, err)
	}
}
