//go:build !linux && !windows

package metrics

func newSampler() Sampler { return unknown{} }
