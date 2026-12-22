package runtime

import (
	"errors"
	"math"
	"math/rand/v2"
)

type Sampler struct {
	probability float64
}

func NewSampler(probability float64) (*Sampler, error) {
	if math.IsNaN(probability) || probability < 0 || probability > 1 {
		return nil, errors.New("sampling probability must be between 0 and 1")
	}

	return &Sampler{
		probability: probability,
	}, nil
}

// according to the paper, the tradeoff is worth it for google. plus the sampler runs in conditions with millions of requests anyways, not somewhere where the sample size is small
func (s *Sampler) ShouldSample() bool {
	return rand.Float64() < s.probability
}
