package build

import (
	"blockEmulator/client"
	"blockEmulator/consensus_shard/pbft_all"
	"blockEmulator/crosschain_committee"
	"blockEmulator/params"
	"blockEmulator/supervisor"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strconv"
	"time"
)

func readIPMapConfig(chainNo int) map[uint64]map[uint64]string {

	// TODO: read ip_map config
	// open file
	//str, _ := filepath.Abs("./chain_info/chainNo" + strconv.Itoa(chainNo) + "_IPmap.json")
	//fmt.Printf("file place = %s\n", str)
	file, err := os.Open("./chain_info/chainNo" + strconv.Itoa(chainNo) + "_IPmap.json")
	if err != nil {
		fmt.Println("open err:", err)
		return nil
	}
	defer file.Close()

	// read file
	fileData, err := io.ReadAll(file)
	if err != nil {
		fmt.Println("read err:", err)
		return nil
	}

	// unmarshal json to map[uint64]map[uint64]string
	var data map[uint64]map[uint64]string
	err = json.Unmarshal(fileData, &data)
	if err != nil {
		fmt.Println("unmarshal err:", err)
		return nil
	}

	return data
}

func generateLogicNetTopo(nnm, snm uint64) {
	params.IPmap_nodeTable[0] = readIPMapConfig(0)
	params.IPmap_nodeTable[1] = readIPMapConfig(1)

	params.ShardNum = len(params.IPmap_nodeTable[params.ChainNo]) - 2
	params.NodesInShard = len(params.IPmap_nodeTable[params.ChainNo][0])
	params.SupervisorAddr = params.IPmap_nodeTable[params.ChainNo][params.DeciderShard][0]

	params.SubCommitteeNum = len(params.IPmap_nodeTable[params.ChainNo][params.DeciderShard-1])
	for _, v := range params.IPmap_nodeTable[params.ChainNo][params.DeciderShard-1] {
		params.CommitteeInfo[v], _ = crosschain_committee.LoadCommitteeKeys(v)
	}
}

func initConfig(nid, nnm, sid, snm uint64) *params.ChainConfig {
	generateLogicNetTopo(nnm, snm)
	pcc := &params.ChainConfig{
		ChainID:        uint64(params.ChainNo),
		NodeID:         nid,
		ShardID:        sid,
		Nodes_perShard: uint64(params.NodesInShard),
		ShardNums:      uint64(params.ShardNum),
		BlockSize:      uint64(params.MaxBlockSize_global),
		BlockInterval:  uint64(params.Block_Interval),
		InjectSpeed:    uint64(params.InjectSpeed),
	}
	return pcc
}

func BuildSupervisor(nnm, snm, mod uint64) {
	var measureMod []string
	if mod == 0 || mod == 2 {
		measureMod = params.MeasureBrokerMod
	} else {
		measureMod = params.MeasureRelayMod
	}

	lsn := new(supervisor.Supervisor)
	lsn.NewSupervisor(params.SupervisorAddr, initConfig(123, nnm, 123, snm), params.CommitteeMethod[mod], 0, measureMod...)
	go func() {
		time.Sleep(time.Second * 10)
		go lsn.CCTcpListen()
		go lsn.SupervisorTxHandling()
	}()
	lsn.TcpListen()
	return
}

func BuildCrossSupervisor(nnm, snm, mod uint64) {
	//var measureMod []string
	//if mod == 0 || mod == 2 {
	//	measureMod = params.MeasureBrokerMod
	//} else {
	//	measureMod = params.MeasureRelayMod
	//}

	BuildSupervisor(nnm, snm, mod)

	//for sid := 0; sid < len(params.IPmap_nodeTable[params.ChainNo][params.DeciderShard-1]); sid++ {
	//	lsn := new(supervisor.Supervisor)
	//	lsn.NewSupervisor(params.IPmap_nodeTable[params.ChainNo][params.DeciderShard-1][uint64(sid)], initConfig(123, nnm, 123, snm), params.CommitteeMethod[mod], uint64(sid), measureMod...)
	//	fmt.Println("new committee ip:", params.IPmap_nodeTable[params.ChainNo][params.DeciderShard-1][uint64(sid)])
	//	time.Sleep(10000 * time.Millisecond)
	//	go lsn.CCTcpListen()
	//}
}

func BuildNewPbftNode(nid, nnm, sid, snm, mod uint64) {
	worker := pbft_all.NewPbftNode(sid, nid, initConfig(nid, nnm, sid, snm), params.CommitteeMethod[mod])
	switch params.ConsensusType {
	case params.IsPBFT:
		if nid == 0 {
			go worker.Propose()
		}
	case params.IsPoW:
		if nid == 0 {
			go worker.ProofOfWork()
		}
	case params.IsPoS:
		if nid == 0 {
			go worker.ProofOfStake()
		}
	}
	fmt.Println("build new pbft node at:", worker.RunningNode.IPaddr)
	worker.TcpListen()
}

func BuildClient(nnm, snm, mod uint64) {
	initConfig(123, nnm, 123, snm)
	if mod != 2 && mod != 3 {
		return
	}
	client := client.NewClient("127.0.0.1:17777")
	go client.SendTx2Worker()
	go func() {
		client.SendTxProofRequest2Worker()
		time.Sleep(25 * time.Second)
		client.SendTxProofRequest2Worker()
		client.SendAccountStateRequest2Worker("23156132")
	}()
	client.ClientListen()
}

func BuildCrossClient(nid, nnm, sid, snm uint64) {
	initConfig(nid, nnm, sid, snm)

	client := client.NewClient(params.IPmap_nodeTable[params.ChainNo][sid][nid])
	go client.SendTx2Committee(sid)
	client.ClientListen()
}
