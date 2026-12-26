package etcdcli

import (
	"encoding/binary"
	"math/bits"
)

// MurmurHash3X64_128 returns the two words in the same order as atframe_utils.
func MurmurHash3X64_128(data []byte, seed uint32) (uint64, uint64) {
	const (
		wordBytes             = 8
		blockBytes            = 2 * wordBytes
		c1             uint64 = 0x87c37b91114253d5
		c2             uint64 = 0x4cf5ad432745937f
		keyRotate1            = 31
		keyRotate2            = 33
		hashRotate1           = 27
		hashRotate2           = 31
		hashMultiplier        = 5
		hashAdd1              = 0x52dce729
		hashAdd2              = 0x38495ab5
	)
	h1, h2 := uint64(seed), uint64(seed)
	size := uint64(len(data))
	for len(data) >= blockBytes {
		k1 := binary.LittleEndian.Uint64(data)
		k2 := binary.LittleEndian.Uint64(data[wordBytes:])
		h1 ^= bits.RotateLeft64(k1*c1, keyRotate1) * c2
		h1 = (bits.RotateLeft64(h1, hashRotate1)+h2)*hashMultiplier + hashAdd1
		h2 ^= bits.RotateLeft64(k2*c2, keyRotate2) * c1
		h2 = (bits.RotateLeft64(h2, hashRotate2)+h1)*hashMultiplier + hashAdd2
		data = data[blockBytes:]
	}
	var tail [blockBytes]byte
	copy(tail[:], data)
	h1 ^= bits.RotateLeft64(binary.LittleEndian.Uint64(tail[:])*c1, keyRotate1) * c2
	h2 ^= bits.RotateLeft64(binary.LittleEndian.Uint64(tail[wordBytes:])*c2, keyRotate2) * c1
	h1 ^= size
	h2 ^= size
	h1 += h2
	h2 += h1
	h1 = mix64(h1)
	h2 = mix64(h2)
	h1 += h2
	return h1, h2 + h1
}

func mix64(x uint64) uint64 {
	const (
		mixShift       = 33
		mixMultiplier1 = 0xff51afd7ed558ccd
		mixMultiplier2 = 0xc4ceb9fe1a85ec53
	)
	x ^= x >> mixShift
	x *= mixMultiplier1
	x ^= x >> mixShift
	x *= mixMultiplier2
	return x ^ (x >> mixShift)
}
