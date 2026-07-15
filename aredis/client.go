// Copyright 2026. All rights reserved.
// Use of this source code is governed by a MIT license
// that can be found in the LICENSE file.

// Package aredis defines the Redis driver port used by asynq.
//
// Production code in internal/rdb depends only on these interfaces.
// Concrete drivers (go-redis, freetk FkRedis, etc.) live in subpackages
// or in consuming applications.
package aredis

import (
	"context"
	"time"
)

// Client is the Redis storage driver port for asynq.
// Implementations may wrap go-redis, redigo/FkRedis, or other clients.
//
// Methods that would return redis.Nil in go-redis must return ErrNil.
// Optional cluster/ops methods may return ErrNotSupported.
type Client interface {
	// Lifecycle
	Ping(ctx context.Context) error
	Close() error

	// Key / String
	Get(ctx context.Context, key string) (string, error)
	Set(ctx context.Context, key string, value interface{}, expiration time.Duration) error
	SetNX(ctx context.Context, key string, value interface{}, expiration time.Duration) (bool, error)
	Del(ctx context.Context, keys ...string) (int64, error)
	Exists(ctx context.Context, keys ...string) (int64, error)
	TTL(ctx context.Context, key string) (time.Duration, error)
	Keys(ctx context.Context, pattern string) ([]string, error)

	// Hash
	HGet(ctx context.Context, key, field string) (string, error)
	HSet(ctx context.Context, key string, values ...interface{}) (int64, error)
	HGetAll(ctx context.Context, key string) (map[string]string, error)
	HVals(ctx context.Context, key string) ([]string, error)

	// List
	LPush(ctx context.Context, key string, values ...interface{}) (int64, error)
	LLen(ctx context.Context, key string) (int64, error)
	LRange(ctx context.Context, key string, start, stop int64) ([]string, error)

	// Set
	SAdd(ctx context.Context, key string, members ...interface{}) (int64, error)
	SRem(ctx context.Context, key string, members ...interface{}) (int64, error)
	SMembers(ctx context.Context, key string) ([]string, error)
	SIsMember(ctx context.Context, key string, member interface{}) (bool, error)

	// ZSet
	ZAdd(ctx context.Context, key string, members ...Z) (int64, error)
	ZAddXX(ctx context.Context, key string, members ...Z) (int64, error)
	ZRem(ctx context.Context, key string, members ...interface{}) (int64, error)
	ZScore(ctx context.Context, key, member string) (float64, error)
	ZCard(ctx context.Context, key string) (int64, error)
	ZRange(ctx context.Context, key string, start, stop int64) ([]string, error)
	ZRangeWithScores(ctx context.Context, key string, start, stop int64) ([]Z, error)
	ZRevRangeWithScores(ctx context.Context, key string, start, stop int64) ([]Z, error)

	// PubSub
	Publish(ctx context.Context, channel string, message interface{}) (int64, error)
	Subscribe(ctx context.Context, channels ...string) (PubSub, error)

	// Pipeline queues commands for a single round-trip (BatchEnqueue).
	Pipeline() Pipeliner

	// Script: EVAL / EVALSHA / SCRIPT LOAD
	Eval(ctx context.Context, script string, keys []string, args ...interface{}) (interface{}, error)
	EvalSha(ctx context.Context, sha1 string, keys []string, args ...interface{}) (interface{}, error)
	ScriptLoad(ctx context.Context, script string) (string, error)

	// Ops (optional; may return ErrNotSupported)
	Info(ctx context.Context, section ...string) (string, error)
	ClusterInfo(ctx context.Context) (string, error)
	ClusterKeySlot(ctx context.Context, key string) (int64, error)
	ClusterSlots(ctx context.Context) ([]ClusterSlot, error)
}

// Pipeliner queues commands and executes them in one round-trip.
// Only methods required by asynq BatchEnqueue (and equivalent) are included.
type Pipeliner interface {
	SAdd(ctx context.Context, key string, members ...interface{}) Cmder
	Eval(ctx context.Context, script string, keys []string, args ...interface{}) Cmder
	EvalSha(ctx context.Context, sha1 string, keys []string, args ...interface{}) Cmder
	Exec(ctx context.Context) ([]Cmder, error)
}

// Cmder is a queued or completed pipeline command result.
type Cmder interface {
	Err() error
	// Result returns the command reply. For integer replies the value is int64.
	Result() (interface{}, error)
}

// PubSub is a subscription handle for cancelation (and similar) channels.
type PubSub interface {
	// Channel returns a stream of messages. Implementations must:
	//   - return the same channel on concurrent/repeated calls;
	//   - close that channel when Close is called or the connection drops.
	// Close is safe to call multiple times and may be called without Channel.
	Channel() <-chan *Message
	Close() error
}

// Scripter is implemented by Client for immediate script execution.
type Scripter interface {
	Eval(ctx context.Context, script string, keys []string, args ...interface{}) (interface{}, error)
	EvalSha(ctx context.Context, sha1 string, keys []string, args ...interface{}) (interface{}, error)
	ScriptLoad(ctx context.Context, script string) (string, error)
}
