package PoW

import (
	"math/rand"
	"time"
)

func GetPoWDuration(base int64) time.Duration {
	deltas := []int64{-3000, -2000, -1000, 0, 1000, 2000, 3000}
	weights := []int{1, 4, 10, 70, 10, 4, 1}

	rng := rand.New(rand.NewSource(time.Now().UnixNano()))

	totalWeight := 0
	for _, w := range weights {
		totalWeight += w
	}

	r := rng.Intn(totalWeight)
	accum := 0
	var chosenDelta int64
	for i, w := range weights {
		accum += w
		if r < accum {
			chosenDelta = deltas[i]
			break
		}
	}

	return time.Duration(base+chosenDelta) * time.Millisecond
}
