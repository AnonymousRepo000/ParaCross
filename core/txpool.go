// the define and some operation of txpool

package core

import (
	"blockEmulator/crosschain_committee"
	"blockEmulator/params"
	"blockEmulator/utils"
	"sync"
	"sync/atomic"
	"time"
)

type TxPool struct {
	TxQueue   []*Transaction            // transaction Queue
	RelayPool map[uint64][]*Transaction //designed for sharded blockchain, from Monoxide
	lock      sync.Mutex
	// The pending list is ignored
	cl *crosschain_committee.CrosschainLog
}

func NewTxPool(sid uint64) *TxPool {
	return &TxPool{
		TxQueue:   make([]*Transaction, 0),
		RelayPool: make(map[uint64][]*Transaction),
		cl:        crosschain_committee.NewCrossChainLog(sid, uint64(100), params.LogWrite_path+"/txpool_log"),
	}
}

// Add a transaction to the pool (consider the queue only)
func (txpool *TxPool) AddTx2Pool(tx *Transaction) {
	// set time stamps
	if tx.IsCCTx {
		switch tx.CCTxStatus {
		case IsLock:
			tx.Time.SetTInjectSrc(time.Now())
		case IsMint:
			tx.Time.SetTInjectDst(time.Now())
		}
	} else {
		tx.Time.SetTInjectSrc(time.Now())
	}

	txpool.lock.Lock()
	txpool.TxQueue = append(txpool.TxQueue, tx)
	txpool.lock.Unlock()
}

// Add a list of transactions to the pool
func (txpool *TxPool) AddTxs2Pool(txs []*Transaction) {
	for _, tx := range txs {
		// set time stamps
		if tx.IsCCTx {
			switch tx.CCTxStatus {
			case IsLock:
				tx.Time.SetTInjectSrc(time.Now())
			case IsMint:
				tx.Time.SetTInjectDst(time.Now())
			}
		} else {
			tx.Time.SetTInjectSrc(time.Now())
		}

		txpool.lock.Lock()
		txpool.TxQueue = append(txpool.TxQueue, tx)
		txpool.lock.Unlock()
	}
}

// add transactions into the pool head
func (txpool *TxPool) AddTxs2Pool_Head(tx []*Transaction) {
	txpool.lock.Lock()
	defer txpool.lock.Unlock()
	txpool.TxQueue = append(tx, txpool.TxQueue...)
}

var total atomic.Uint64
var no atomic.Uint64

// Pack transactions for a proposal
func (txpool *TxPool) PackTxs(max_txs uint64) []*Transaction {
	txpool.lock.Lock()
	defer txpool.lock.Unlock()
	txNum := max_txs
	if uint64(len(txpool.TxQueue)) < txNum {
		txNum = uint64(len(txpool.TxQueue))
	}
	txs_Packed := txpool.TxQueue[:txNum]
	//dstIPs2CCTxs := txpool.HandleTxs(txs_Packed)
	txpool.TxQueue = txpool.TxQueue[txNum:]
	return txs_Packed
}

func (txpool *TxPool) HandleTxs(txs []*Transaction) map[string][]*CCTransaction {
	dstIPs2CCTxs, dstIPs2LockedCCTxs := make(map[string][]*CCTransaction), make(map[string][]*CCTransaction)
	//var ccTxs2delete map[string]struct{} // 标记要去除的交易

	for _, tx := range txs {
		if !tx.IsCCTx {
			continue
		}

		var srcSid, dstSid, dstCid int
		srcSid = utils.Addr2Shard(tx.Sender)
		dstSid = utils.Addr2DstShard(tx.Recipient)
		if params.IsRandomSelectCCommittee {
			dstCid = utils.SelectDstCommitteeRandomly()
		} else {
			dstCid = utils.SelectDstCommitteeSpecifically(dstSid, tx.Nonce)
		}
		dstCommitteeIP := params.IPmap_nodeTable[1^params.ChainNo][params.DeciderShard-1][uint64(dstCid)]

		tx.DstCommitteeNo = dstCid
		cctx := NewCCTx(no.Load(), srcSid, dstSid, tx)
		//txpool.cl.CCLog.Println("is cctx:", cctx.CcTxBody.IsCCTx)
		no.Add(1)

		dstIPs2CCTxs[dstCommitteeIP] = append(dstIPs2CCTxs[dstCommitteeIP], cctx)
	}

	// send all txs to opposite committee
	// --update (2024Mar7)
	for dstIP, cctxs := range dstIPs2CCTxs {
		//txpool.cl.CCLog.Println("total cctx:", total.Load())
		pendingCCTxs2send, pendingCCTxs2verify := make([]*CCTransaction, 0), make([]*CCTransaction, 0)
		for _, cctx := range cctxs {
			if !cctx.CCTxBody.IsCCTx {
				continue
			}

			if cctx.CCTxBody.CCTxStatus == IsLock {
				cctx.CCTxBody.CCTxStatus = IsMint
				pendingCCTxs2send = append(pendingCCTxs2send, cctx)
			} else {
				pendingCCTxs2verify = append(pendingCCTxs2verify, cctx)
			}
		}

		dstIPs2LockedCCTxs[dstIP] = pendingCCTxs2send

		var wg sync.WaitGroup
		wg.Add(2)

		// send goroutine
		go func() {
			defer wg.Done()

			// send txs to dst committee when packing

			//txpool.cl.CCLog.Println("for sending")
			//total.Add(uint64(len(pendingCCTxs2send)))
			//txByte, err := json.Marshal(pendingCCTxs2send)
			//if err != nil {
			//	log.Panic(err)
			//}
			//txpool.cl.CCLog.Println("sending cctx to", dstIP, "sending cctx num:", total.Load())
			//go networks.TcpDial(txByte, dstIP)
		}()

		// verify goroutine
		go func() {
			defer wg.Done()

			//txpool.cl.CCLog.Println("for verifying")
			for range pendingCCTxs2verify {
				// add ok to check whether proof can generate
				//_, ok := params.ProofInfo[string(cctx.CcTxBody.TxHash)]
				//
				//if !ok {
				//	txpool.cl.CCLog.Println("verify proof: proof not exist")
				//	// 这里可能需要根据具体情况处理 proof 不存在的情况
				//	ccTxs2delete[string(cctx.CcTxBody.TxHash)] = struct{}{}
				//	continue // 如果没有 proof，继续下一个循环
				//}

				//for _, c := range params.CommitteeInfo {
				//	if c.AggPk != proof.AggPk {
				//		continue
				//	}
				//
				//	if c.VerifyAggregateSignatureInCommittee(proof.Msg, proof.AggSig) != nil { // invalid proof
				//		// 需要将proof不正确的跨链交易从打包列表中去除
				//		//（txs_Packed=txs_Packed-invalid_tx）
				//		ccTxs2delete[string(cctx.CcTxBody.TxHash)] = struct{}{}
				//	}
				//	break
				//}

				//suite := pairing.NewSuiteBn256()
				//
				//cctxBytes, err := json.Marshal(cctx)
				//if err != nil {
				//	txpool.cl.CCLog.Panic("verify err:", err)
				//}
				//
				//err = bls.Verify(suite, proofInfo.AggPk, cctxBytes, proofInfo.AggSig)
				//if err != nil {
				//	txpool.cl.CCLog.Println("verify err:", err)
				//	ccTxs2delete[string(cctx.CcTxBody.TxHash)] = struct{}{}
				//}
			}

			//for idx := 0; idx < len(txs_Packed); idx++ {
			//	if _, ok := ccTxs2delete[string(txs_Packed[idx].TxHash)]; ok {
			//		txs_Packed = append(txs_Packed[:idx], txs_Packed[idx+1:]...)
			//		txpool.TxQueue = append(txpool.TxQueue, txs_Packed[idx])
			//	}
			//}

			//txpool.cl.CCLog.Println("--------")
		}()

		wg.Wait()

		txpool.cl.CCLog.Println("Handle Txs in block succeed!")
	}
	// --end

	//txpool.cl.CCLog.Println("total cctx is ", total.Load())
	//for _, tx := range txs_Packed {
	//	txByte, err := json.Marshal(*tx)
	//	if err != nil {
	//		log.Panic(err)
	//	}
	//
	//	sid := utils.Addr2Shard(tx.Sender)
	//	committeeNum := len(params.IPmap_nodeTable[1^params.ChainNo][params.DeciderShard-1])
	//	desCommitteeIP := params.IPmap_nodeTable[1^params.ChainNo][params.DeciderShard-1][uint64(sid%committeeNum)]
	//	log.Println("sending cctx to", desCommitteeIP)
	//	networks.TcpDial(txByte, desCommitteeIP)
	//}

	//for idx, tx := range txs_Packed {
	//	if !tx.IsCCTx {
	//		continue
	//	}
	//
	//	if tx.CCTxStatus == IsLock { // Lock tx
	//		// send tx to the opposite committee
	//		tx.CCTxStatus = IsMint
	//
	//		txByte, err := json.Marshal(*tx)
	//		if err != nil {
	//			log.Panic(err)
	//		}
	//
	//		sid := utils.Addr2Shard(tx.Sender)
	//		committeeNum := len(params.IPmap_nodeTable[1^params.ChainNo][params.DeciderShard-1])
	//		desCommitteeIP := params.IPmap_nodeTable[1^params.ChainNo][params.DeciderShard-1][uint64(sid%committeeNum)]
	//		log.Println("sending cctx to", desCommitteeIP)
	//		networks.TcpDial(txByte, desCommitteeIP)
	//	} else { // Mint tx
	//		proof := params.Proof[string(tx.TxHash)]
	//
	//		for _, c := range params.CommitteeInfo {
	//			if c.AggPk != proof.AggPk {
	//				continue
	//			}
	//
	//			if c.VerifyAggregateSignatureInCommittee(proof.Msg, proof.AggSig) != nil { // invalid proof
	//				txs_Packed = append(txs_Packed[:idx], txs_Packed[idx+1:]...)
	//			}
	//			break
	//		}
	//	}
	//}

	return dstIPs2LockedCCTxs
}

// Relay transactions
func (txpool *TxPool) AddRelayTx(tx *Transaction, shardID uint64) {
	txpool.lock.Lock()
	defer txpool.lock.Unlock()
	_, ok := txpool.RelayPool[shardID]
	if !ok {
		txpool.RelayPool[shardID] = make([]*Transaction, 0)
	}
	txpool.RelayPool[shardID] = append(txpool.RelayPool[shardID], tx)
}

// txpool get locked
func (txpool *TxPool) GetLocked() {
	txpool.lock.Lock()
}

// txpool get unlocked
func (txpool *TxPool) GetUnlocked() {
	txpool.lock.Unlock()
}

// get the length of tx queue
func (txpool *TxPool) GetTxQueueLen() int {
	txpool.lock.Lock()
	defer txpool.lock.Unlock()
	return len(txpool.TxQueue)
}

// get the length of ClearRelayPool
func (txpool *TxPool) ClearRelayPool() {
	txpool.lock.Lock()
	defer txpool.lock.Unlock()
	txpool.RelayPool = nil
}

// abort ! Pack relay transactions from relay pool
func (txpool *TxPool) PackRelayTxs(shardID, minRelaySize, maxRelaySize uint64) ([]*Transaction, bool) {
	txpool.lock.Lock()
	defer txpool.lock.Unlock()
	if _, ok := txpool.RelayPool[shardID]; !ok {
		return nil, false
	}
	if len(txpool.RelayPool[shardID]) < int(minRelaySize) {
		return nil, false
	}
	txNum := maxRelaySize
	if uint64(len(txpool.RelayPool[shardID])) < txNum {
		txNum = uint64(len(txpool.RelayPool[shardID]))
	}
	relayTxPacked := txpool.RelayPool[shardID][:txNum]
	txpool.RelayPool[shardID] = txpool.RelayPool[shardID][txNum:]
	return relayTxPacked, true
}

// abort ! Transfer transactions when re-sharding
func (txpool *TxPool) TransferTxs(addr utils.Address) []*Transaction {
	txpool.lock.Lock()
	defer txpool.lock.Unlock()
	txTransfered := make([]*Transaction, 0)
	newTxQueue := make([]*Transaction, 0)
	for _, tx := range txpool.TxQueue {
		if tx.Sender == addr {
			txTransfered = append(txTransfered, tx)
		} else {
			newTxQueue = append(newTxQueue, tx)
		}
	}
	newRelayPool := make(map[uint64][]*Transaction)
	for shardID, shardPool := range txpool.RelayPool {
		for _, tx := range shardPool {
			if tx.Sender == addr {
				txTransfered = append(txTransfered, tx)
			} else {
				if _, ok := newRelayPool[shardID]; !ok {
					newRelayPool[shardID] = make([]*Transaction, 0)
				}
				newRelayPool[shardID] = append(newRelayPool[shardID], tx)
			}
		}
	}
	txpool.TxQueue = newTxQueue
	txpool.RelayPool = newRelayPool
	return txTransfered
}
