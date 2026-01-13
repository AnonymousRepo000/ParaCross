package main

import (
	"blockEmulator/core"
	"blockEmulator/crosschain_committee"
	"fmt"
	"math/big"
	"time"
)

func main() {
	committee := crosschain_committee.NewCommittee(2160)
	msg := core.NewTransaction("0", "0", big.NewInt(0), 0).Encode()

	// gen
	t := time.Now()
	for i := 0; i < 10; i++ {
		committee.AggregateSignInSingleCommittee(msg)
	}
	fmt.Println(time.Since(t).Seconds())
	//aggPkBytes, _ := proofInfo.AggPk.MarshalBinary()
	//
	//ProofBodySend := crosschain_committee.ProofBody{
	//	Msg:    proofInfo.Msg,
	//	AggSig: proofInfo.AggSig,
	//	AggPk:  aggPkBytes,
	//}
	//
	//// marshal
	//proofBytes, err := json.Marshal(ProofBodySend)
	//if err != nil {
	//	fmt.Println("err in marshal")
	//}
	//
	//// unmarshal
	//var ProofBodyReceive crosschain_committee.ProofBody
	//
	//err = json.Unmarshal(proofBytes, &ProofBodyReceive)
	//if err != nil {
	//	fmt.Println("err in unmarshal")
	//}
	//
	//// verify
	//suite := pairing.NewSuiteBn256()
	//aggPk := suite.G2().Point()
	//_ = aggPk.UnmarshalBinary(ProofBodyReceive.AggPk)
	//
	//fmt.Println("start")
	//err = bls.Verify(suite, aggPk, ProofBodyReceive.Msg, ProofBodyReceive.AggSig)
	//fmt.Println("end")
	//
	//if err != nil {
	//	fmt.Println("err in verify")
	//}
}
