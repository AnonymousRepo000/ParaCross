package committee

import (
	"blockEmulator/core"
	"blockEmulator/message"
	"blockEmulator/networks"
	"blockEmulator/params"
	"blockEmulator/supervisor/signal"
	"blockEmulator/supervisor/supervisor_log"
	"blockEmulator/utils"
	"encoding/csv"
	"encoding/json"
	"io"
	"log"
	"math/big"
	"math/rand"
	"os"
	"sync"
	"time"
)

type RelayCommitteeModule struct {
	csvPath      string
	dataTotalNum int
	nowDataNum   int
	batchDataNum int
	IpNodeTable  map[uint64]map[uint64]string
	sl           *supervisor_log.SupervisorLog
	Ss           *signal.StopSignal // to control the stop message sending
	superno      uint64

	// sending control
	txSendingQueue     []*core.Transaction
	txSendingQueueLock *sync.Mutex
	txSendingLock      *sync.Mutex
	txSendingCond      *sync.Cond
	txSendingStatus    bool
}

func NewRelayCommitteeModule(Ip_nodeTable map[uint64]map[uint64]string, Ss *signal.StopSignal, slog *supervisor_log.SupervisorLog, csvFilePath string, dataNum, batchNum int, supervisorID uint64) *RelayCommitteeModule {

	txSendingQueue := make([]*core.Transaction, 0)
	txSendingQueueLock := new(sync.Mutex)
	txSendingLock := new(sync.Mutex)

	return &RelayCommitteeModule{
		csvPath:            csvFilePath,
		dataTotalNum:       dataNum,
		batchDataNum:       batchNum,
		nowDataNum:         0,
		IpNodeTable:        Ip_nodeTable,
		Ss:                 Ss,
		sl:                 slog,
		superno:            supervisorID,
		txSendingQueue:     txSendingQueue,
		txSendingQueueLock: txSendingQueueLock,
		txSendingLock:      txSendingLock,
		txSendingCond:      sync.NewCond(txSendingLock),
		txSendingStatus:    false,
	}
}

// transfrom, data to transaction
// check whether it is a legal txs meesage. if so, read txs and put it into the txlist
func data2tx(data []string, nonce uint64) (*core.Transaction, bool) {
	if data[6] == "0" && data[7] == "0" && len(data[3]) > 16 && len(data[4]) > 16 && data[3] != data[4] {
		val, ok := new(big.Int).SetString(data[8], 10)
		if !ok {
			log.Panic("new int failed\n")
		}
		tx := core.NewTransaction(data[3][2:], data[4][2:], val, nonce)
		return tx, true
	}
	return &core.Transaction{}, false
}

func (rthm *RelayCommitteeModule) HandleOtherMessage([]byte) {}

func (rthm *RelayCommitteeModule) txSending(txlist []*core.Transaction) {
	defer func() {
		rthm.txSendingLock.Lock()
		rthm.txSendingStatus = false
		rthm.txSendingCond.Broadcast()
		rthm.txSendingLock.Unlock()
	}()

	// the txs will be sent
	sendToShard := make(map[uint64][]*core.Transaction)

	for idx := 0; idx <= len(txlist); idx++ {
		if idx > 0 && (idx%params.InjectSpeed == 0 || idx == len(txlist)) {
			// send to shard
			for sid := uint64(0); sid < uint64(params.ShardNum); sid++ {
				it := message.InjectTxs{
					Txs:       sendToShard[sid],
					ToShardID: sid,
				}
				itByte, err := json.Marshal(it)
				if err != nil {
					log.Panic(err)
				}
				send_msg := message.MergeMessage(message.CInject, itByte)
				go networks.TcpDial(send_msg, rthm.IpNodeTable[sid][0])
			}
			sendToShard = make(map[uint64][]*core.Transaction)
			time.Sleep(time.Second)
		}
		if idx == len(txlist) {
			break
		}
		tx := txlist[idx]
		sendersid := uint64(utils.Addr2Shard(tx.Sender))
		sendToShard[sendersid] = append(sendToShard[sendersid], tx)
	}
}

func (rthm *RelayCommitteeModule) TxSending(stop *bool) {
	for !*stop {
		rthm.txSendingLock.Lock()
		for rthm.txSendingStatus {
			rthm.txSendingCond.Wait()
		}

		rthm.txSendingStatus = true
		rthm.txSendingQueueLock.Lock()
		txs_send := rthm.txSendingQueue
		rthm.txSendingQueue = nil
		rthm.txSendingQueueLock.Unlock()

		go rthm.txSending(txs_send)
		rthm.txSendingLock.Unlock()
	}
}

func (rthm *RelayCommitteeModule) AddTx2Queue(txlist ...*core.Transaction) {
	rthm.txSendingQueueLock.Lock()
	defer rthm.txSendingQueueLock.Unlock()

	rthm.txSendingQueue = append(rthm.txSendingQueue, txlist...)
	return
}

// read transactions, the Number of the transactions is - batchDataNum
func (rthm *RelayCommitteeModule) MsgSendingControl() {
	txfile, err := os.Open(rthm.csvPath)
	if err != nil {
		log.Panic(err)
	}
	defer txfile.Close()
	reader := csv.NewReader(txfile)
	txlist := make([]*core.Transaction, 0) // save the txs in this epoch (round)
	cctxNum := 0
	selectedMap := make(map[int]bool)
	for i := 0; ; i++ {
		data, err := reader.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			log.Panic(err)
		}
		if tx, ok := data2tx(data, uint64(rthm.nowDataNum)); ok {
			idxInGap := i % params.CrossChainSelectGap
			if idxInGap == 0 {
				selectedMap = make(map[int]bool)
				selectedIdx := rand.Perm(params.CrossChainSelectGap)[:params.CrossChainSelectNumInGap]
				for _, idx := range selectedIdx {
					selectedMap[idx] = true
				}
			}
			if selectedMap[idxInGap] {
				tx.IsCCTx = true
				tx.CCTxStatus = core.IsLock
				cctxNum++
			}
			txlist = append(txlist, tx)
			rthm.nowDataNum++
		}
		//rthm.sl.Slog.Println("MsgSendingControl: input cctx num:", cctxNum)

		// re-shard condition, enough edges
		if len(txlist) == int(rthm.batchDataNum) || rthm.nowDataNum == rthm.dataTotalNum {
			rthm.txSending(txlist)
			// reset the variants about tx sending
			txlist = make([]*core.Transaction, 0)
			rthm.Ss.StopGap_Reset()
		}

		if rthm.nowDataNum == rthm.dataTotalNum {
			break
		}
	}
}

// no operation here
func (rthm *RelayCommitteeModule) HandleBlockInfo(b *message.BlockInfoMsg) {
	rthm.sl.Slog.Printf("received from shard %d in epoch %d.\n", b.SenderShardID, b.Epoch)
}
