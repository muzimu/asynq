// Copyright 2026. All rights reserved.
// Use of this source code is governed by a MIT license
// that can be found in the LICENSE file.

package aredis

import "errors"

// ErrNil indicates that a key or member does not exist.
// It aligns with go-redis redis.Nil and redigo redis.ErrNil.
var ErrNil = errors.New("aredis: nil")

// ErrNotSupported indicates that the client implementation does not support
// the requested operation (e.g. Redis Cluster commands on a standalone adapter).
var ErrNotSupported = errors.New("aredis: not supported")
