package runtime

import (
	"math"
	"testing"
)

func TestNewSamplerValidation(t *testing.T) {
	tests := []struct {
		name        string
		probability float64
		wantErr     bool
	}{
		{"negative", -0.1, true},
		{"above one", 1.1, true},
		{"NaN", math.NaN(), true},
		{"zero", 0, false},
		{"one", 1, false},
		{"valid intermediate", 0.5, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := NewSampler(tt.probability)

			if (err != nil) != tt.wantErr {
				t.Fatalf("expected error=%v, got %v", tt.wantErr, err)
			}
		})
	}
}

func TestSamplerZeroProbability(t *testing.T) {
	sampler, err := NewSampler(0)
	if err != nil {
		t.Fatal(err)
	}

	for i := 0; i < 1000; i++ {
		if sampler.ShouldSample() {
			t.Fatal("sampler with probability 0 sampled a trace")
		}
	}
}

func TestSamplerFullProbability(t *testing.T) {
	sampler, err := NewSampler(1)
	if err != nil {
		t.Fatal(err)
	}

	for i := 0; i < 1000; i++ {
		if !sampler.ShouldSample() {
			t.Fatal("sampler with probability 1 discarded a trace")
		}
	}
}

func TestSamplerIntermediateProbability(t *testing.T) {
	const (
		probability = 0.25
		samples     = 100_000
		tolerance   = 0.02
	)

	sampler, err := NewSampler(probability)
	if err != nil {
		t.Fatal(err)
	}

	selected := 0

	for i := 0; i < samples; i++ {
		if sampler.ShouldSample() {
			selected++
		}
	}

	actual := float64(selected) / samples

	if math.Abs(actual-probability) > tolerance {
		t.Fatalf(
			"expected sampling rate near %.2f, got %.4f",
			probability,
			actual,
		)
	}
}
