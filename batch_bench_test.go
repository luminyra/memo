package memo

import (
	"context"
	"testing"
)

func BenchmarkGetManyDuplicateMisses(b *testing.B) {
	cache, err := New(Config[int, int]{Capacity: 1, Loader: func(context.Context, []int) (map[int]int, error) {
		return nil, nil
	}})
	if err != nil {
		b.Fatal(err)
	}
	keys := make([]int, 4096)
	for i := range keys {
		keys[i] = i % 2048
	}
	for b.Loop() {
		if _, err := cache.GetMany(b.Context(), keys); err != nil {
			b.Fatal(err)
		}
	}
}
