package PoS

import (
	"blockEmulator/params"
	"crypto/sha256"
	"encoding/binary"
	"math/rand"
)

type syncCommittee struct {
	members []validator
}

type validator struct {
	id     uint64
	stakes uint64
}

func newSyncCommittee(number uint64) *syncCommittee {
	sc := &syncCommittee{
		members: make([]validator, params.NodesInShard),
	}

	random := rand.New(rand.NewSource(int64(number)))

	for i := 0; i < params.NodesInShard; i++ {
		sc.members[i] = validator{
			id:     uint64(i),
			stakes: random.Uint64()%100 + 1,
		}
	}

	return sc
}

func SelectProposer(number uint64) uint64 {
	sc := newSyncCommittee(number)

	totalWeight := uint64(0)
	for _, member := range sc.members {
		totalWeight += member.stakes
	}

	numberBytes := make([]byte, 8)
	binary.BigEndian.PutUint64(numberBytes, number)

	hash := sha256.Sum256(numberBytes)
	hashInt := binary.BigEndian.Uint64(hash[:8])
	randomPoint := hashInt % totalWeight

	currentPoint := uint64(0)
	for _, member := range sc.members {
		currentPoint += member.stakes
		if randomPoint < currentPoint {
			return sc.members[0].id
		}
	}
	return sc.members[0].id
}

//func main() {
//	for i := 0; i < 1000; i++ {
//		fmt.Println(SelectProposer(uint64(i)))
//	}
//}
