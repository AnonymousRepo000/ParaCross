package PoW

import (
	"blockEmulator/params"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"math"
	"math/rand"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	baseDifficultyBits = 22
	targetBlockTime    = 15
	minDifficultyBits  = 20
	maxDifficultyBits  = 23
)

var (
	difficultyBits  = baseDifficultyBits
	lastBlockTime   = time.Now()
	difficultyScale = 0.5
	sumBlockTime    = 0.0
	blockIdx        = 0.0
)

func calculateHash(data string) string {
	hash := sha256.Sum256([]byte(data))
	return hex.EncodeToString(hash[:])
}

func hashToBinary(hash string) string {
	decoded, _ := hex.DecodeString(hash)
	binaryStr := ""
	for _, b := range decoded {
		binaryStr += fmt.Sprintf("%08b", b)
	}
	return binaryStr
}

func findNonce(difficultyBits int, wg *sync.WaitGroup, done chan struct{}) {
	targetPrefix := strings.Repeat("0", difficultyBits)

	for {
		select {
		case <-done:
			return
		default:
			nonce := strconv.Itoa(rand.Int())
			hash := calculateHash(nonce)
			binaryHash := hashToBinary(hash)

			if strings.HasPrefix(binaryHash, targetPrefix) {
				fmt.Println("Nonce:", nonce, "Binary Hash:", binaryHash[:difficultyBits+5])
				close(done)
				wg.Done()
				return
			}
		}
	}
}

func adjustDifficulty(avgTime float64) {
	timeRatio := avgTime / targetBlockTime
	adjustment := int(math.Round(math.Log2(timeRatio) * difficultyScale))

	newDifficulty := difficultyBits - adjustment
	if newDifficulty < minDifficultyBits {
		newDifficulty = minDifficultyBits
	} else if newDifficulty > maxDifficultyBits {
		newDifficulty = maxDifficultyBits
	}

	fmt.Printf("difficultyBits: %d → %d\n", difficultyBits, newDifficulty)
	difficultyBits = newDifficulty
}

func Mine() {
	var wg sync.WaitGroup
	wg.Add(1)
	done := make(chan struct{})

	for i := 0; i < params.NodesInShard; i++ {
		go findNonce(difficultyBits, &wg, done)
	}

	wg.Wait()

	actualBlockTime := time.Since(lastBlockTime).Seconds()
	sumBlockTime += actualBlockTime
	blockIdx++
	fmt.Printf("actual: %.2f s; avg: %.2f s\n", actualBlockTime, sumBlockTime/blockIdx)

	adjustDifficulty(sumBlockTime / blockIdx)
	lastBlockTime = time.Now()
}
