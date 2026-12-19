//this is different from the runtime sampler because the runtime sampler uses probability to decide whether to start recording a trace
// this sampler uses the trace ID to make a deterministic decision

//we need this because spans from one single trace might end up coming in different batches
//for example -- batch 1 contains the gateway span
// batch  2 contains the search span
// batch  3 contains the catalog span
//all the above 3 batches must make the same decision

package collector

import (
	"encoding/binary"
	"errors"
	"hash/fnv"
	"math"
)

//the same TraceID must always produce the same sampling decision, regardless of which daemon batch contains its spans

type HashSampler struct {
	probability float64
}

func NewHashSampler(probability float64) (*HashSampler, error) {
	if math.IsNaN(probability) || probability < 0 || probability > 1 {
		return nil, errors.New("sampling probability must be between 0 and 1")
	}

	return &HashSampler{
		probability: probability,
	}, nil
}

func (s *HashSampler) ShouldCollect(traceID uint64) bool {
	if s.probability == 0 {
		return false
	}

	if s.probability == 1 {
		return true
	}

	var data [8]byte //encode the traceID as 8 bytes
	binary.BigEndian.PutUint64(data[:], traceID)

	hasher := fnv.New64a() //deterministic hash
	_, _ = hasher.Write(data[:])

	hash := hasher.Sum64()

	bucket := hash >> 11
	value := float64(bucket) / (1 << 53)

	return value < s.probability
}
