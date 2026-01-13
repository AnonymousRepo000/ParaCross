package main

import (
	"blockEmulator/crosschain_committee"
	"blockEmulator/params"
	"encoding/json"
	"fmt"
	"os"
	"strconv"
)

func writeinto(chainNo int) {
	//ChainID        uint64
	//NodeID         uint64
	//ShardID        uint64
	//Nodes_perShard uint64
	//ShardNums      uint64
	//BlockSize      uint64
	//BlockInterval  uint64
	//InjectSpeed    uint64
	//
	//MaxRelayBlockSize uint64

	// TODO: write config(committee and ip_map of the chain) into the json file

	ips := make(map[uint64]map[uint64]string)
	//Source（COMMITTEE：4，Shard：16）,Target（COMMITTEE：8，Shard：32）

	var snm, nnm, cnm uint64 // shard_num, node_num, committee_num
	var start_s, start_c int
	var IP_i, IP_o string

	// no0: 16, 4, 4; no1: 32, 4, 8
	// no0: 28800, 18800; no1: 38800, 18900
	if chainNo == 0 {
		snm, nnm, cnm = 4, 8, uint64(params.SubCommitteeNum)
		start_s, start_c = 28800, 18800
		IP_i = "xxx:"
		IP_o = "xxx:"
	} else {
		snm, nnm, cnm = 4, 8, uint64(params.SubCommitteeNum)
		start_s, start_c = 38800, 18900
		IP_i = "xxx:"
		IP_o = "xxx:"
	}

	for i := uint64(0); i < snm; i++ {
		ips[i] = make(map[uint64]string)
		for j := uint64(0); j < nnm; j++ {
			ips[i][j] = IP_i + strconv.Itoa(start_s+int(i)*100+int(j))
		}
	}

	ips[uint64(0xffffffff-1)] = make(map[uint64]string)
	for i := uint64(0); i < cnm; i++ {
		committeeIP := IP_o + strconv.Itoa(start_c+1+int(i)) // committee
		ips[uint64(0xffffffff-1)][i] = committeeIP
		committee := crosschain_committee.NewCommittee(uint64(params.CommitteeMemberNum))
		committee.SaveCommitteeKeys(committeeIP)
	}

	ips[uint64(0xffffffff)] = make(map[uint64]string)
	ips[uint64(0xffffffff)][0] = IP_i + strconv.Itoa(start_c) // supervisor

	fmt.Println(ips)

	// open file
	file, err := os.Create(fmt.Sprint("./chain_info/chainNo", chainNo, "_IPmap.json"))
	if err != nil {
		fmt.Println("create err:", err)
		return
	}
	defer file.Close()

	// write
	encoder := json.NewEncoder(file)
	encoder.SetIndent("", "  ")
	err = encoder.Encode(ips)
	if err != nil {
		fmt.Println("write err:", err)
		return
	}

	fmt.Println("ip map ok!")
}

func main() {
	writeinto(0)
	writeinto(1)
}
