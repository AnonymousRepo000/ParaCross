package main

import (
	"blockEmulator/crosschain_committee"
	"fmt"
	"time"
)

func main() {
	committee := crosschain_committee.NewCommittee(649)
	committee.SaveCommitteeKeys("1.1.1.1:1111")
	committee, err := crosschain_committee.LoadCommitteeKeys("1.1.1.1:1111")
	if err != nil {
		fmt.Println("LoadCommitteeKeys err:", err)
		return
	}

	msg := []byte("123123")
	var totalSignTime, totalVerifyTime time.Duration

	const N = 10000
	for i := 0; i < N; i++ {
		t0 := time.Now()
		proof := committee.AggregateSignInParallelCommittee(msg)
		t1 := time.Now()
		signTime := t1.Sub(t0)
		totalSignTime += signTime

		err = committee.VerifyAggregateSignatureInCommittee(msg, proof.AggSig)
		t2 := time.Now()
		verifyTime := t2.Sub(t1)
		totalVerifyTime += verifyTime

		if err != nil {
			fmt.Println("VerifyAggregateSignatureInCommittee err:", err)
		} else {
			// fmt.Println("VerifyAggregateSignatureInCommittee ok") // 可选打印
		}
	}

	avgSignTime := totalSignTime / N
	avgVerifyTime := totalVerifyTime / N

	fmt.Printf("Average sign time: %v\n", avgSignTime)
	fmt.Printf("Average verify time: %v\n", avgVerifyTime)
}
