// Copyright 2026. All rights reserved.
// Use of this source code is governed by a MIT license
// that can be found in the LICENSE file.

package aredis_test

import (
	"context"
	"flag"
	"os"
	"strconv"
	"testing"

	"github.com/hibiken/asynq/aredis"
	"github.com/hibiken/asynq/aredis/goredis"
	"github.com/redis/go-redis/v9"
)

var (
	contractRedisAddr = flag.String("redis_addr", "localhost:6379", "redis address for contract tests")
	contractRedisDB   = flag.Int("redis_db", 14, "redis db for contract tests")
)

// TestMain registers the go-redis adapter as the contract Client factory.
func TestMain(m *testing.M) {
	flag.Parse()
	clientFactory = func(t *testing.T) aredis.Client {
		t.Helper()
		rc := redis.NewClient(&redis.Options{
			Addr: *contractRedisAddr,
			DB:   *contractRedisDB,
		})
		if err := rc.Ping(context.Background()).Err(); err != nil {
			t.Skipf("redis not available: %v", err)
		}
		if err := rc.FlushDB(context.Background()).Err(); err != nil {
			t.Fatalf("FlushDB: %v", err)
		}
		// Do not Close underlying client on aredis.Client.Close during tests that
		// call Close — Wrap closes the client. Cleanup also closes (idempotent).
		t.Cleanup(func() { _ = rc.Close() })
		return goredis.Wrap(rc)
	}
	os.Exit(m.Run())
}

// silence unused strconv if we expand later
var _ = strconv.Itoa
