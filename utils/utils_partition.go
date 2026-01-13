package utils

import (
	"blockEmulator/params"
	"log"
	"math/big"
	"math/rand"
	"strconv"
	"sync"
	"time"
)

// the default method
func Addr2Shard(addr Address) int {
	last16_addr := addr[len(addr)-8:]
	num, err := strconv.ParseUint(last16_addr, 16, 64)
	if err != nil {
		log.Panic(err)
	}
	return int(num) % params.ShardNum
}

func Addr2DstShard(addr Address) int {
	last16_addr := addr[len(addr)-8:]
	num, err := strconv.ParseUint(last16_addr, 16, 64)
	if err != nil {
		log.Panic(err)
	}
	return int(num) % (len(params.IPmap_nodeTable[1^params.ChainNo]) - 2)
}

func SelectDstCommitteeRandomly() int {
	dstCommitteeNum := len(params.IPmap_nodeTable[1^params.ChainNo][params.DeciderShard-1])
	return rand.New(rand.NewSource(time.Now().UnixNano())).Intn(dstCommitteeNum)
}

var (
	baseCommitteeIdx     []int
	baseCommitteeIdxInit sync.Once
)

func SelectDstCommitteeSpecifically(num int, nonce uint64) int {
	baseCommitteeIdxInit.Do(func() {
		baseCommitteeIdx = make([]int, len(params.CommitteePartition))
		cnt := 0
		for i, v := range params.CommitteePartition {
			baseCommitteeIdx[i] = cnt
			cnt += v
		}
	})

	dstCommitteeNum := params.CommitteePartition[num]
	return baseCommitteeIdx[num] + int(nonce%uint64(dstCommitteeNum))
}

// mod method
func ModBytes(data []byte, mod uint) uint {
	num := new(big.Int).SetBytes(data)
	result := new(big.Int).Mod(num, big.NewInt(int64(mod)))
	return uint(result.Int64())
}
