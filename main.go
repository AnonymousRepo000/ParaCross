package main

import (
	"blockEmulator/build"
	"blockEmulator/params"
	"github.com/spf13/pflag"
	"strconv"
)

var (
	shardNum     int
	nodeNum      int
	shardID      int
	nodeID       int
	modID        int
	isSupervisor bool
	isWallet     bool
	isGen        bool
	chainNo      int
	supervisorNo int
)

func main() {
	pflag.IntVarP(&shardNum, "shardNum", "S", 2, "indicate that how many shards are deployed")
	pflag.IntVarP(&nodeNum, "nodeNum", "N", 4, "indicate how many nodes of each shard are deployed")
	pflag.IntVarP(&shardID, "shardID", "s", 0, "id of the shard to which this node belongs, for example, 0")
	pflag.IntVarP(&nodeID, "nodeID", "n", 0, "id of this node, for example, 0")
	pflag.IntVarP(&modID, "modID", "m", 3, "choice Committee Method,for example, 0, [CLPA_Broker,CLPA,Broker,Relay] ")
	pflag.BoolVarP(&isSupervisor, "supervisor", "c", false, "whether this node is a supervisor")
	pflag.BoolVarP(&isWallet, "wallet/pureclient", "w", false, "whether this node is a pure client / wallet")
	pflag.BoolVarP(&isGen, "gen", "g", false, "generation bat")
	pflag.IntVarP(&chainNo, "chainNo", "i", 1, "indicate the no of the chain")
	pflag.IntVarP(&supervisorNo, "supervisorNo", "p", 1, "indicate the no of the supervisor")
	pflag.Parse()

	if isGen {
		if chainNo == 0 {
			shardNum, nodeNum, modID = 4, 8, 3
		} else {
			shardNum, nodeNum, modID = 4, 8, 3
		}
		//build.GenerateBatFile(nodeNum, shardNum, modID, chainNo)
		build.GenerateShellFile(nodeNum, shardNum, modID, chainNo)
		return
	}

	// set the chain no
	params.ChainNo = chainNo
	switch modID {
	case 0:
	case 1:
	case 2:
		params.ConsensusType = params.IsPoS
	case 3:
		params.ConsensusType = params.IsPoW
		params.IsRelay = true
	}

	switch params.ConsensusType {
	case params.IsPBFT:
	case params.IsPoS:
		params.MaxBlockSize_global = 4000
		params.Block_Interval = 5000
		params.ConfirmationLength = 18
	case params.IsPoW:
		params.MaxBlockSize_global = 4000
		params.Block_Interval = 15000
		params.ConfirmationLength = 6
	}
	//params.TLog = logTool.NewTestLog()
	params.DataWrite_path = params.DataWrite_path + strconv.FormatUint(uint64(params.ChainNo), 10) + "/"
	params.LogWrite_path = params.LogWrite_path + "/" + strconv.FormatUint(uint64(params.ChainNo), 10)

	if isSupervisor {
		build.BuildCrossSupervisor(uint64(nodeNum), uint64(shardNum), uint64(modID))
	} else if isWallet {
		build.BuildClient(uint64(nodeID), uint64(nodeNum), uint64(shardID))
	} else {
		build.BuildNewPbftNode(uint64(nodeID), uint64(nodeNum), uint64(shardID), uint64(shardNum), uint64(modID))
	}
}
