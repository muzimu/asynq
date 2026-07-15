// Copyright 2026. All rights reserved.
// Use of this source code is governed by a MIT license
// that can be found in the LICENSE file.

// Package goredis adapts github.com/redis/go-redis/v9 to aredis.Client.
package goredis

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/hibiken/asynq/aredis"
	"github.com/redis/go-redis/v9"
)

// Wrap returns an aredis.Client backed by the given go-redis UniversalClient.
// Close on the returned client closes the underlying UniversalClient.
func Wrap(c redis.UniversalClient) aredis.Client {
	return &adapter{c: c}
}

type adapter struct {
	c redis.UniversalClient
}

func (a *adapter) Ping(ctx context.Context) error {
	return a.c.Ping(ctx).Err()
}

func (a *adapter) Close() error {
	return a.c.Close()
}

func (a *adapter) Get(ctx context.Context, key string) (string, error) {
	v, err := a.c.Get(ctx, key).Result()
	return v, mapErr(err)
}

func (a *adapter) Set(ctx context.Context, key string, value interface{}, expiration time.Duration) error {
	return mapErr(a.c.Set(ctx, key, value, expiration).Err())
}

func (a *adapter) SetNX(ctx context.Context, key string, value interface{}, expiration time.Duration) (bool, error) {
	ok, err := a.c.SetNX(ctx, key, value, expiration).Result()
	return ok, mapErr(err)
}

func (a *adapter) Del(ctx context.Context, keys ...string) (int64, error) {
	n, err := a.c.Del(ctx, keys...).Result()
	return n, mapErr(err)
}

func (a *adapter) Exists(ctx context.Context, keys ...string) (int64, error) {
	n, err := a.c.Exists(ctx, keys...).Result()
	return n, mapErr(err)
}

func (a *adapter) TTL(ctx context.Context, key string) (time.Duration, error) {
	d, err := a.c.TTL(ctx, key).Result()
	return d, mapErr(err)
}

func (a *adapter) Keys(ctx context.Context, pattern string) ([]string, error) {
	keys, err := a.c.Keys(ctx, pattern).Result()
	return keys, mapErr(err)
}

func (a *adapter) HGet(ctx context.Context, key, field string) (string, error) {
	v, err := a.c.HGet(ctx, key, field).Result()
	return v, mapErr(err)
}

func (a *adapter) HSet(ctx context.Context, key string, values ...interface{}) (int64, error) {
	n, err := a.c.HSet(ctx, key, values...).Result()
	return n, mapErr(err)
}

func (a *adapter) HGetAll(ctx context.Context, key string) (map[string]string, error) {
	m, err := a.c.HGetAll(ctx, key).Result()
	return m, mapErr(err)
}

func (a *adapter) HVals(ctx context.Context, key string) ([]string, error) {
	v, err := a.c.HVals(ctx, key).Result()
	return v, mapErr(err)
}

func (a *adapter) LPush(ctx context.Context, key string, values ...interface{}) (int64, error) {
	n, err := a.c.LPush(ctx, key, values...).Result()
	return n, mapErr(err)
}

func (a *adapter) LLen(ctx context.Context, key string) (int64, error) {
	n, err := a.c.LLen(ctx, key).Result()
	return n, mapErr(err)
}

func (a *adapter) LRange(ctx context.Context, key string, start, stop int64) ([]string, error) {
	v, err := a.c.LRange(ctx, key, start, stop).Result()
	return v, mapErr(err)
}

func (a *adapter) SAdd(ctx context.Context, key string, members ...interface{}) (int64, error) {
	n, err := a.c.SAdd(ctx, key, members...).Result()
	return n, mapErr(err)
}

func (a *adapter) SRem(ctx context.Context, key string, members ...interface{}) (int64, error) {
	n, err := a.c.SRem(ctx, key, members...).Result()
	return n, mapErr(err)
}

func (a *adapter) SMembers(ctx context.Context, key string) ([]string, error) {
	v, err := a.c.SMembers(ctx, key).Result()
	return v, mapErr(err)
}

func (a *adapter) SIsMember(ctx context.Context, key string, member interface{}) (bool, error) {
	ok, err := a.c.SIsMember(ctx, key, member).Result()
	return ok, mapErr(err)
}

func (a *adapter) ZAdd(ctx context.Context, key string, members ...aredis.Z) (int64, error) {
	n, err := a.c.ZAdd(ctx, key, toRedisZ(members)...).Result()
	return n, mapErr(err)
}

func (a *adapter) ZAddXX(ctx context.Context, key string, members ...aredis.Z) (int64, error) {
	n, err := a.c.ZAddXX(ctx, key, toRedisZ(members)...).Result()
	return n, mapErr(err)
}

func (a *adapter) ZRem(ctx context.Context, key string, members ...interface{}) (int64, error) {
	n, err := a.c.ZRem(ctx, key, members...).Result()
	return n, mapErr(err)
}

func (a *adapter) ZScore(ctx context.Context, key, member string) (float64, error) {
	s, err := a.c.ZScore(ctx, key, member).Result()
	return s, mapErr(err)
}

func (a *adapter) ZCard(ctx context.Context, key string) (int64, error) {
	n, err := a.c.ZCard(ctx, key).Result()
	return n, mapErr(err)
}

func (a *adapter) ZRange(ctx context.Context, key string, start, stop int64) ([]string, error) {
	v, err := a.c.ZRange(ctx, key, start, stop).Result()
	return v, mapErr(err)
}

func (a *adapter) ZRangeWithScores(ctx context.Context, key string, start, stop int64) ([]aredis.Z, error) {
	v, err := a.c.ZRangeWithScores(ctx, key, start, stop).Result()
	return fromRedisZ(v), mapErr(err)
}

func (a *adapter) ZRevRangeWithScores(ctx context.Context, key string, start, stop int64) ([]aredis.Z, error) {
	v, err := a.c.ZRevRangeWithScores(ctx, key, start, stop).Result()
	return fromRedisZ(v), mapErr(err)
}

func (a *adapter) Publish(ctx context.Context, channel string, message interface{}) (int64, error) {
	n, err := a.c.Publish(ctx, channel, message).Result()
	return n, mapErr(err)
}

func (a *adapter) Subscribe(ctx context.Context, channels ...string) (aredis.PubSub, error) {
	ps := a.c.Subscribe(ctx, channels...)
	// Wait for subscription confirmation so Publish is not lost.
	if _, err := ps.Receive(ctx); err != nil {
		_ = ps.Close()
		return nil, mapErr(err)
	}
	// Start the message pump immediately after confirmation so callers do not
	// race a gap between Subscribe returning and Channel() being invoked.
	p := newPubSubAdapter(ps)
	p.start()
	return p, nil
}

func (a *adapter) Pipeline() aredis.Pipeliner {
	return &pipeAdapter{pipe: a.c.Pipeline()}
}

func (a *adapter) Eval(ctx context.Context, script string, keys []string, args ...interface{}) (interface{}, error) {
	v, err := a.c.Eval(ctx, script, keys, args...).Result()
	return v, mapErr(err)
}

func (a *adapter) EvalSha(ctx context.Context, sha1 string, keys []string, args ...interface{}) (interface{}, error) {
	v, err := a.c.EvalSha(ctx, sha1, keys, args...).Result()
	return v, mapErr(err)
}

func (a *adapter) ScriptLoad(ctx context.Context, script string) (string, error) {
	v, err := a.c.ScriptLoad(ctx, script).Result()
	return v, mapErr(err)
}

func (a *adapter) Info(ctx context.Context, section ...string) (string, error) {
	v, err := a.c.Info(ctx, section...).Result()
	return v, mapErr(err)
}

func (a *adapter) ClusterInfo(ctx context.Context) (string, error) {
	v, err := a.c.ClusterInfo(ctx).Result()
	return v, mapErr(err)
}

func (a *adapter) ClusterKeySlot(ctx context.Context, key string) (int64, error) {
	n, err := a.c.ClusterKeySlot(ctx, key).Result()
	return n, mapErr(err)
}

func (a *adapter) ClusterSlots(ctx context.Context) ([]aredis.ClusterSlot, error) {
	slots, err := a.c.ClusterSlots(ctx).Result()
	if err != nil {
		return nil, mapErr(err)
	}
	out := make([]aredis.ClusterSlot, len(slots))
	for i, s := range slots {
		nodes := make([]aredis.ClusterNode, len(s.Nodes))
		for j, n := range s.Nodes {
			nodes[j] = aredis.ClusterNode{ID: n.ID, Addr: n.Addr}
		}
		out[i] = aredis.ClusterSlot{Start: s.Start, End: s.End, Nodes: nodes}
	}
	return out, nil
}

func mapErr(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, redis.Nil) {
		return aredis.ErrNil
	}
	return err
}

func toRedisZ(in []aredis.Z) []redis.Z {
	out := make([]redis.Z, len(in))
	for i, z := range in {
		out[i] = redis.Z{Score: z.Score, Member: z.Member}
	}
	return out
}

func fromRedisZ(in []redis.Z) []aredis.Z {
	out := make([]aredis.Z, len(in))
	for i, z := range in {
		out[i] = aredis.Z{Score: z.Score, Member: z.Member}
	}
	return out
}

// --- PubSub ---

type pubSubAdapter struct {
	ps        *redis.PubSub
	ch        chan *aredis.Message
	done      chan struct{}
	startOnce sync.Once
	closeOnce sync.Once
}

func newPubSubAdapter(ps *redis.PubSub) *pubSubAdapter {
	return &pubSubAdapter{
		ps:   ps,
		done: make(chan struct{}),
	}
}

// start launches a single message pump. Safe for concurrent callers.
func (p *pubSubAdapter) start() {
	p.startOnce.Do(func() {
		out := make(chan *aredis.Message, 10)
		p.ch = out
		go p.pump(out)
	})
}

func (p *pubSubAdapter) pump(out chan *aredis.Message) {
	defer close(out)
	// go-redis Channel is itself Once-initialized; we only call it from this single pump.
	src := p.ps.Channel()
	for {
		select {
		case <-p.done:
			return
		case msg, ok := <-src:
			if !ok {
				return
			}
			if msg == nil {
				continue
			}
			select {
			case out <- &aredis.Message{Channel: msg.Channel, Payload: msg.Payload}:
			case <-p.done:
				return
			}
		}
	}
}

func (p *pubSubAdapter) Channel() <-chan *aredis.Message {
	p.start()
	return p.ch
}

func (p *pubSubAdapter) Close() error {
	var err error
	p.closeOnce.Do(func() {
		close(p.done)
		err = p.ps.Close()
	})
	return err
}

// --- Pipeline ---

type pipeAdapter struct {
	pipe redis.Pipeliner
	cmds []redis.Cmder
}

func (p *pipeAdapter) SAdd(ctx context.Context, key string, members ...interface{}) aredis.Cmder {
	cmd := p.pipe.SAdd(ctx, key, members...)
	p.cmds = append(p.cmds, cmd)
	return &cmderAdapter{cmd: cmd}
}

func (p *pipeAdapter) Eval(ctx context.Context, script string, keys []string, args ...interface{}) aredis.Cmder {
	cmd := p.pipe.Eval(ctx, script, keys, args...)
	p.cmds = append(p.cmds, cmd)
	return &cmderAdapter{cmd: cmd}
}

func (p *pipeAdapter) EvalSha(ctx context.Context, sha1 string, keys []string, args ...interface{}) aredis.Cmder {
	cmd := p.pipe.EvalSha(ctx, sha1, keys, args...)
	p.cmds = append(p.cmds, cmd)
	return &cmderAdapter{cmd: cmd}
}

func (p *pipeAdapter) Exec(ctx context.Context) ([]aredis.Cmder, error) {
	cmds, err := p.pipe.Exec(ctx)
	if err != nil && !errors.Is(err, redis.Nil) {
		// Pipeline may return redis.Nil if any cmd is nil; map carefully.
		// go-redis returns non-nil err for first error; individual cmds still hold results.
		if !isPipelinePartialOK(err) {
			return wrapCmders(cmds), mapErr(err)
		}
	}
	return wrapCmders(cmds), nil
}

func isPipelinePartialOK(err error) bool {
	// When all commands succeed, err is nil.
	// When some fail, Exec still returns cmds; treat redis.Nil specially at cmder level.
	return errors.Is(err, redis.Nil)
}

func wrapCmders(cmds []redis.Cmder) []aredis.Cmder {
	out := make([]aredis.Cmder, len(cmds))
	for i, c := range cmds {
		out[i] = &cmderAdapter{cmd: c}
	}
	return out
}

type cmderAdapter struct {
	cmd redis.Cmder
}

func (c *cmderAdapter) Err() error {
	return mapErr(c.cmd.Err())
}

func (c *cmderAdapter) Result() (interface{}, error) {
	// Prefer typed Result when available.
	switch cmd := c.cmd.(type) {
	case *redis.Cmd:
		v, err := cmd.Result()
		return v, mapErr(err)
	case *redis.IntCmd:
		v, err := cmd.Result()
		return v, mapErr(err)
	case *redis.StatusCmd:
		v, err := cmd.Result()
		return v, mapErr(err)
	case *redis.StringCmd:
		v, err := cmd.Result()
		return v, mapErr(err)
	case *redis.BoolCmd:
		v, err := cmd.Result()
		return v, mapErr(err)
	default:
		if err := c.cmd.Err(); err != nil {
			return nil, mapErr(err)
		}
		// Fallback: try interface via reflection-free path
		if ic, ok := c.cmd.(interface{ Val() interface{} }); ok {
			return ic.Val(), nil
		}
		return nil, nil
	}
}
