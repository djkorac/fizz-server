package hash

// FNV32a computes an FNV-1a hash directly on string bytes with no allocations.
// This is hand-rolled instead of using hash/fnv because the stdlib version
// requires a string→[]byte conversion (allocation) and uses the hash.Hash
// interface (heap-escaping). This function is called on every WebSocket message
// for shard lookups, so the zero-allocation property is performance-critical.
func FNV32a(s string) uint32 {
	var h uint32 = 2166136261 // FNV-1a 32-bit offset basis
	for i := 0; i < len(s); i++ {
		h ^= uint32(s[i])
		h *= 16777619 // FNV-1a 32-bit prime
	}
	return h
}
