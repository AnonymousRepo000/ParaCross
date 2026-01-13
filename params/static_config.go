package params

import (
	"blockEmulator/crosschain_committee"
	"blockEmulator/logTool"
	"math/big"
	"sync"
)

type ChainConfig struct {
	ChainID        uint64
	NodeID         uint64
	ShardID        uint64
	Nodes_perShard uint64
	ShardNums      uint64
	BlockSize      uint64
	BlockInterval  uint64
	InjectSpeed    uint64

	// used in transaction relaying, useless in brokerchain mechanism
	MaxRelayBlockSize uint64
}

var (
	DeciderShard      = uint64(0xffffffff)
	Init_Balance, _   = new(big.Int).SetString("100000000000000000000000000000000000000000000", 10)
	IPmap_nodeTable   = make([]map[uint64]map[uint64]string, 2)
	CommitteeInfo     = make(map[string]*crosschain_committee.Committee)
	CommitteeInfoLock = new(sync.RWMutex)
	//ProofInfo        = make(map[string]crosschain_committee.ProofInfo)
	CommitteeMethod  = []string{"CLPA_Broker", "CLPA", "Broker", "Relay"}
	MeasureBrokerMod = []string{"Tx_Details"}
	MeasureRelayMod  = []string{"Tx_Details"}
	ChainNo          = 0
	SourceIP         = ""
	TargetIP         = ""
	TLog             *logTool.TestLog
)
