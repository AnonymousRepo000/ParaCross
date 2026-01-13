package core

import (
	"blockEmulator/networks"
	"encoding/json"
	"log"
)

type CCTransaction struct {
	CCTxNo   uint64
	SrcSid   int
	DstSid   int
	CCTxBody *Transaction
}

func NewCCTx(txNo uint64, sSid, dSid int, txBody *Transaction) *CCTransaction {
	return &CCTransaction{
		CCTxNo:   txNo,
		SrcSid:   sSid,
		DstSid:   dSid,
		CCTxBody: txBody,
	}
}

func SendCCTxsToDstIPs(ips2cctxs map[string][]*CCTransaction) {
	for ip, cctxs := range ips2cctxs {
		txByte, err := json.Marshal(cctxs)
		if err != nil {
			log.Panic(err)
		}
		go networks.TcpDial(txByte, ip)
	}
}
