package session

import "crypto/sha256"

// ShardCount is part of the persisted partitioning scheme. Changing it also
// requires migrating sessions.shard_id and the labels on existing workers.
const ShardCount = 16

func Shard(id string) int { return int(sha256.Sum256([]byte(id))[0]) % ShardCount }
