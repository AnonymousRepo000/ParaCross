package params

import "time"

var (
	Block_Interval           = 5000   // generate new block interval
	MaxBlockSize_global      = 2000   // the block contains the maximum number of transactions
	InjectSpeed              = 2000   // the transaction inject speed
	TotalDataSize            = 300000 // the total number of txs
	BatchSize                = 16000  // supervisor read a batch of txs then send them, it should be larger than inject speed
	BrokerNum                = 10
	NodesInShard             = 4
	ShardNum                 = 4
	SubCommitteeNum          = 16                // (CC)
	CommitteePartition       = []int{4, 4, 4, 4} // (CC)
	IsRandomSelectCCommittee = false             // (CC)
	IsDynamicCommitteeSwitch = false             // (CC)
	CommitteeMemberNum       = 250               // (CC)
	CommitteeMemberNum2      = 8                 // (CC)
	CommitteeSwitchBlock     = 100               // (CC)
	CrossChainSelectGap      = 10                // (CTx)
	CrossChainSelectNumInGap = 10                // (CTx)
	MinRunningTime           = time.Minute * 20  // (STOP)
	MaxRunningTime           = time.Hour * 6     // (STOP)
	MaxEmptyBlock            = 20                // (STOP)
	ConfirmationLength       = 6
	ConsensusType            = IsPBFT
	IsRelay                  = false
	DataWrite_path           = "./result/"              // measurement data result output path
	LogWrite_path            = "./log"                  // log output path
	SupervisorAddr           = "127.0.0.1:18800"        // supervisor ip address
	FileInput                = `./selectedTxs_300K.csv` //the raw BlockTransaction data path
)

const (
	IsPBFT = iota
	IsPoS
	IsPoW
)
