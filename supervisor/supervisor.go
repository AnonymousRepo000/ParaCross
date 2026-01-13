// Supervisor is an abstract role in this simulator that may read txs, generate partition infos,
// and handle history data.

package supervisor

import (
	"blockEmulator/core"
	"blockEmulator/crosschain_committee"
	"blockEmulator/message"
	"blockEmulator/networks"
	"blockEmulator/params"
	"blockEmulator/supervisor/committee"
	"blockEmulator/supervisor/measure"
	"blockEmulator/supervisor/signal"
	"blockEmulator/supervisor/supervisor_log"
	"bufio"
	"encoding/hex"
	"encoding/json"
	"io"
	"log"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type Supervisor struct {
	// basic infos
	IPaddr       string // ip address of this Supervisor
	ChainConfig  *params.ChainConfig
	Ip_nodeTable map[uint64]map[uint64]string

	// tcp controll
	listenStop bool
	tcpLn      net.Listener
	tcpLock    sync.Mutex
	// logger module
	sl *supervisor_log.SupervisorLog

	// control components
	Ss *signal.StopSignal // to control the stop message sending

	// supervisor and committee components
	comMod committee.CommitteeModule

	// measure components
	testMeasureMods []measure.MeasureModule

	// diy, add more structures or classes here ...

	// cccommittee tcp listener
	CCTcpLn       map[string]net.Listener
	CommitteeLogs [][]*crosschain_committee.CrosschainLog
}

func (d *Supervisor) NewSupervisor(ip string, pcc *params.ChainConfig, committeeMethod string, supervisorID uint64, mearsureModNames ...string) {
	d.IPaddr = ip
	d.ChainConfig = pcc

	// if is source: choose the table_source
	// else: choose the table_target
	d.Ip_nodeTable = params.IPmap_nodeTable[params.ChainNo]

	d.sl = supervisor_log.NewSupervisorLog()
	d.Ss = signal.NewStopSignal(params.MaxEmptyBlock)

	// cc
	d.CCTcpLn = make(map[string]net.Listener)

	oppositeShardNum := len(params.IPmap_nodeTable[1^params.ChainNo]) - 2
	d.CommitteeLogs = make([][]*crosschain_committee.CrosschainLog, oppositeShardNum)
	for sid := 0; sid < oppositeShardNum; sid++ {
		d.CommitteeLogs[sid] = make([]*crosschain_committee.CrosschainLog, 0)
		for cid := 0; cid < params.SubCommitteeNum; cid++ {
			d.CommitteeLogs[sid] = append(d.CommitteeLogs[sid], crosschain_committee.NewCrossChainLog(uint64(sid), uint64(cid), params.LogWrite_path+"/committee_log"))
		}
	}

	switch committeeMethod {
	case "CLPA_Broker":
		d.comMod = committee.NewCLPACommitteeMod_Broker(d.Ip_nodeTable, d.Ss, d.sl, params.FileInput, params.TotalDataSize, params.BatchSize, 80)
	case "CLPA":
		d.comMod = committee.NewCLPACommitteeModule(d.Ip_nodeTable, d.Ss, d.sl, params.FileInput, params.TotalDataSize, params.BatchSize, 80)
	case "Broker":
		d.comMod = committee.NewBrokerCommitteeMod(d.Ip_nodeTable, d.Ss, d.sl, params.FileInput, params.TotalDataSize, params.BatchSize)
	default:
		d.comMod = committee.NewRelayCommitteeModule(d.Ip_nodeTable, d.Ss, d.sl, params.FileInput, params.TotalDataSize, params.BatchSize, supervisorID)
	}

	d.testMeasureMods = make([]measure.MeasureModule, 0)
	for _, mModName := range mearsureModNames {
		switch mModName {
		case "Tx_Details":
			d.testMeasureMods = append(d.testMeasureMods, measure.NewTestTxDetail())
		default:
		}
	}
}

var (
	BlockCntListen  = false
	FirstCCTxHandle = sync.Once{}
	CommitteeSwitch = sync.Once{}
	BlockCnt        = 0
)

// Supervisor received the block informatino from the leaders, and handle these
// message to measure the performances.
func (d *Supervisor) handleBlockInfos(content []byte) {
	bim := new(message.BlockInfoMsg)

	err := json.Unmarshal(content, bim)
	if err != nil {
		log.Panic()
	}
	// StopSignal check
	if bim.BlockBodyLength == 0 {
		d.Ss.StopGap_Inc()
	} else {
		d.Ss.StopGap_Reset()
	}

	d.comMod.HandleBlockInfo(bim)

	// measure update
	for _, measureMod := range d.testMeasureMods {
		measureMod.UpdateMeasureRecord(bim)
	}

	// committee update
	if params.IsDynamicCommitteeSwitch && BlockCntListen {
		BlockCnt++

		if BlockCnt >= params.CommitteeSwitchBlock*params.ShardNum {
			CommitteeSwitch.Do(func() {
				params.CommitteeInfoLock.Lock()
				defer params.CommitteeInfoLock.Unlock()

				for _, v := range params.IPmap_nodeTable[params.ChainNo][params.DeciderShard-1] {
					params.CommitteeInfo[v].UpdateCommittee(uint64(params.CommitteeMemberNum2))
					err := params.CommitteeInfo[v].SaveCommitteeKeys(v)
					if err != nil {
						log.Panic(err)
					}
				}
			})

			BlockCntListen = false
		}
	}
	// add codes here ...
}

// read transactions from dataFile. When the number of data is enough,
// the Supervisor will do re-partition and send partitionMSG and txs to leaders.
func (d *Supervisor) SupervisorTxHandling() {
	if params.ChainNo == 0 {
		d.comMod.MsgSendingControl()
	} else {
		//time.Sleep(20 * time.Second)
	}
	go d.comMod.TxSending(&d.listenStop)
	time.Sleep(50 * time.Second)

	// TxHandling is end
	maxTimeChan := time.After(params.MaxRunningTime)
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()

checkStop:
	for { // wait all txs to be handled
		select {
		case <-maxTimeChan:
			break checkStop
		case <-ticker.C:
			if ok, output := d.Ss.GapEnough(); !ok {
				d.sl.Slog.Println(output)
			} else {
				break checkStop
			}
		}
	}

	// for end, now stop
	time.Sleep(time.Second * 20)
	// send stop message
	stopmsg := message.MergeMessage(message.CStop, []byte("this is a stop message~"))
	d.sl.Slog.Println("Supervisor: now sending cstop message to all nodes")
	for sid := uint64(0); sid < d.ChainConfig.ShardNums; sid++ {
		for nid := uint64(0); nid < d.ChainConfig.Nodes_perShard; nid++ {
			networks.TcpDial(stopmsg, d.Ip_nodeTable[sid][nid])
		}
	}
	d.sl.Slog.Println("Supervisor: now Closing")
	d.listenStop = true
	//d.outputCCTxPool()
	d.CloseSupervisor()
}

func (d *Supervisor) outputCCTxPool() {
	d.sl.Slog.Println(len(CCTxPoolInfo))
	fileName := "CCTxPool_Details"
	measureName := []string{
		"TxHash (Byte -> Big Int)",
		"nonce",
		"ccTIS", // inject src
		"ccTL",  // lock
		"ccTLC", // lock confirm
		"ccTLS", // listen src
		"ccTSD", // send dst
		"ccTID", // inject dst
		"ccTM",  // mint
		"ccTMC", // mint confirm
	}
	measureVals := make([][]string, 0)
	for _, v := range CCTxPoolInfo {
		csvLine := make([]string, 0)

		csvLine = append(csvLine, hex.EncodeToString(v.CCTxBody.TxHash))
		csvLine = append(csvLine, strconv.FormatInt(int64(v.CCTxBody.Nonce), 10))
		csvLine = append(csvLine, measure.TimestampsToStrings(v.CCTxBody.Time.GetAllTimeStamps()...)...)

		measureVals = append(measureVals, csvLine)
	}
	measure.WriteMetricsToCSV(fileName, measureName, measureVals)
}

var ccLsnMapLock sync.Mutex

func (d *Supervisor) CCTcpListen() {
	t0 := time.Now().UnixMicro()
	var cctxCount atomic.Uint64

	// committee ip
	d.sl.Slog.Println("CCTcpListen: committee listen:", params.IPmap_nodeTable[params.ChainNo][params.DeciderShard-1])
	for i := 0; i < len(params.IPmap_nodeTable[params.ChainNo][params.DeciderShard-1]); i++ {
		go d.ccCommitteeTcpListen(params.IPmap_nodeTable[params.ChainNo][params.DeciderShard-1][uint64(i)], &cctxCount, t0, i)
	}

	go func() {
		for {
			time.Sleep(3 * time.Second)
			d.sl.Slog.Println("total tx num:", cctxCount.Load())
			d.sl.Slog.Println("now tps:", float64(cctxCount.Load())/(float64(time.Now().UnixMicro()-t0)*1e-6))
		}
	}()
}

func (d *Supervisor) ccCommitteeTcpListen(ip string, cctxCount *atomic.Uint64, t0 int64, cid int) {
	d.sl.Slog.Println("ccCommitteeTcpListen: start to listen cctx at:", ip)
	ln, err := net.Listen("tcp", strings.Join([]string{"0.0.0.0", strings.Split(ip, ":")[1]}, ":"))
	d.sl.Slog.Println("ccCommitteeTcpListen: over listen at:", ip)
	if err != nil {
		d.sl.Slog.Println("ccCommitteeTcpListen: fail listen at:", ip)
		log.Panic(err)
	}
	ccLsnMapLock.Lock()
	d.sl.Slog.Println("ccCommitteeTcpListen: success listen at:", ip)
	d.CCTcpLn[ip] = ln
	ccLsnMapLock.Unlock()

	sid := 0
	ccHandleLock := &sync.Mutex{}
	for {
		d.sl.Slog.Println("ccCommitteeTcpListen: listening at", ip)
		conn, err := d.CCTcpLn[ip].Accept()
		if err != nil {
			d.sl.Slog.Println("committee listen err:", err)
			return
		} else {
			d.sl.Slog.Println("listen from", conn.RemoteAddr())
		}
		go d.handleCCTransaction(conn, ip, cctxCount, t0, cid, sid, ccHandleLock)
		sid++
	}
}

var (
	ccCommitteeListenLock = sync.Mutex{}
	ccCommitteeSendLock   = sync.Mutex{}
	CCTxPoolInfo          = make([]*core.CCTransaction, 0)
	CCTxPoolMap           = make(map[string]struct{})
	CCTxPoolMapLock       = new(sync.RWMutex)
	CCTxPoolListenInfo    = make(map[string]time.Time)
	CCTxPoolSendInfo      = make(map[string]time.Time)
	ccTxPoolListenLock    = sync.Mutex{}
	CCTxPoolSendLock      = sync.Mutex{}
)

func (d *Supervisor) handleCCTransaction(conn net.Conn, committeeIp string, cnt *atomic.Uint64, t0 int64, cid int, sid int, ccHandleLock *sync.Mutex) {
	// get transaction from conn and transform to tx struct
	defer conn.Close()
	cctxReader := bufio.NewReader(conn)

	ccTxPool := core.NewCCTxPool()

	go d.handleCCTxsInCCTxPool(ccTxPool, committeeIp, ccHandleLock)

	for {
		//ccCommitteeListenLock.Lock()
		msg, err := cctxReader.ReadBytes('\n')

		FirstCCTxHandle.Do(func() {
			BlockCntListen = true
		})

		d.sl.Slog.Println("handleCCTransaction: start to read cctx at:", committeeIp, len(msg))
		if err != nil {
			//d.sl.Slog.Println("handleCCTransaction: err conn at:", committeeIp)
			log.Panic(err)
		}
		tListen := time.Now()
		//d.sl.Slog.Println("handleCCTransaction: success read cctx at:", committeeIp)

		var cctxs []*core.CCTransaction
		err = json.Unmarshal(msg, &cctxs)
		if err != nil {
			d.sl.Slog.Println("handleCCTransaction: err unmarshal at:", committeeIp)
			log.Panic(err)
			return
		}
		//ccCommitteeListenLock.Unlock()

		ccTxPool.PushCCTxs(tListen, cctxs)

		cnt.Add(uint64(len(cctxs)))

		//ccTxPoolListenLock.Lock()
		//for _, v := range cctxs {
		//	CCTxPoolInfo = append(CCTxPoolInfo, v)
		//}
		//ccTxPoolListenLock.Unlock()

		d.sl.Slog.Println("handleCCTransaction: success unmarshal at:", committeeIp, "number of cctxs:", uint64(len(cctxs)))
	}
}

func (d *Supervisor) handleCCTxsInCCTxPool(ccTxPool *core.CCTxPool, committeeIp string, ccHandleLock *sync.Mutex) {
	// --update (2024Jul28)
	for {
		tListen, cctxs, err := ccTxPool.PopCCTxs()
		if err != nil {
			//d.sl.Slog.Println(err)
			continue
		}

		//pendingCCTxs := make([]*core.Transaction, 0)
		//pendingCcProofs := make([]crosschain_committee.ProofInfo, 0)

		// you can add batch txs proof here

		//CCTxPoolSendLock.Lock()
		ccHandleLock.Lock()
		for _, cctx := range cctxs {
			CCTxPoolMapLock.RLock()
			if _, ok := CCTxPoolMap[string(cctx.CCTxBody.TxHash)]; ok {
				CCTxPoolMapLock.RUnlock()
				continue
			}
			CCTxPoolMapLock.RUnlock()

			CCTxPoolMapLock.Lock()
			CCTxPoolMap[string(cctx.CCTxBody.TxHash)] = struct{}{}
			CCTxPoolMapLock.Unlock()

			cctx.CCTxBody.Time.SetTListenSrc(tListen)
			//d.sl.Slog.Println("receive cctx:", cctx)
			//d.CommitteeLogs[sid][cid].CCLog.Println("receive from", conn.RemoteAddr(), "cctx:", *cctx.CCTxBody)

			if cctx.CCTxBody.IsCCTx {
				cctxBytes, err := json.Marshal(cctx)
				if err != nil {
					d.sl.Slog.Panic(err)
				}

				params.CommitteeInfoLock.RLock()
				curCommittee := params.CommitteeInfo[committeeIp]
				params.CommitteeInfoLock.RUnlock()
				proofInfo := curCommittee.AggregateSignInParallelCommittee(cctxBytes)
				TSign := time.Now()
				aggPkBytes, _ := proofInfo.AggPk.MarshalBinary()

				// 20240401 add proof delivery
				// 20250221 add timeSend in proof
				proof := crosschain_committee.Proof{
					ProofHeader: cctx.CCTxBody.TxHash,
					ProofBody: crosschain_committee.ProofBody{
						Msg:    proofInfo.Msg, // cctxBytes
						AggSig: proofInfo.AggSig,
						AggPk:  aggPkBytes,
					},
					TSign: TSign,
					TSend: time.Now(),
				}

				proofBytes, err := json.Marshal(proof)
				if err != nil {
					d.sl.Slog.Panic(err)
				}

				msgProof := message.MergeMessage(message.CCProof, proofBytes)
				//d.sl.Slog.Println(sid, d.Ip_nodeTable[uint64(sid)][0])
				go networks.TcpDial(msgProof, d.Ip_nodeTable[uint64(cctx.DstSid)][0])

				//pendingCCTxs = append(pendingCCTxs, cctx.CCTxBody)

				//tSend := time.Now()
				//cctx.CCTxBody.Time.SetTSendDst(tSend) 20250221: modify this time when proof verified (messageHandle.go)

				//ccTxPool.UpdateLoggerOfSendCCTxs(tSend)
				//CCTxPoolSendInfo[hex.EncodeToString(cctx.CCTxBody.TxHash)] = tSend
				//go d.comMod.AddTx2Queue(cctx.CCTxBody)
				//d.sl.Slog.Println("handleCCTransaction: sending cctx from:", committeeIp)
			}
		}
		//CCTxPoolSendLock.Unlock()
		ccHandleLock.Unlock()

		//ccCommitteeSendLock.Lock()
		//d.comMod.TxSending(pendingCCTxs...)
		d.sl.Slog.Println("handleCCTransaction: sending cctx done at:", committeeIp)
		//ccCommitteeSendLock.Unlock()

		// --end

		//if tx.IsCCTx {
		//curCommittee := params.CommitteeInfo[committeeIp]
		//proof := curCommittee.AggregateSignInCommittee(msg)
		//params.Proof[string(tx.TxHash)] = proof
		//
		//d.comMod.TxSending([]*core.CCTransaction{&tx})
		//d.sl.Slog.Println("handleCCTransaction: sending cctx form:", committeeIp)
		//}
	}
}

// handle message. only one message to be handled now
func (d *Supervisor) handleMessage(msg []byte) {
	msgType, content := message.SplitMessage(msg)
	switch msgType {
	case message.CBlockInfo:
		d.handleBlockInfos(content)
		// add codes for more functionality

	case message.CTimeInfo:
		tim := new(message.TimeInfoMsg)
		err := json.Unmarshal(content, tim)
		if err != nil {
			log.Panic()
		}
		for _, measureMod := range d.testMeasureMods {
			measureMod.UpdateTxTime(tim)
		}

	default:
		d.comMod.HandleOtherMessage(msg)
		for _, mm := range d.testMeasureMods {
			mm.HandleExtraMessage(msg)
		}
	}
}

func (d *Supervisor) handleClientRequest(con net.Conn) {
	defer con.Close()
	clientReader := bufio.NewReader(con)
	for {
		clientRequest, err := clientReader.ReadBytes('\n')
		switch err {
		case nil:
			d.tcpLock.Lock()
			d.handleMessage(clientRequest)
			d.tcpLock.Unlock()
		case io.EOF:
			log.Println("client closed the connection by terminating the process")
			return
		default:
			log.Printf("error: %v\n", err)
			return
		}
	}
}

func (d *Supervisor) TcpListen() {
	ln, err := net.Listen("tcp", d.IPaddr)
	if err != nil {
		log.Panic(err)
	}
	d.tcpLn = ln
	for {
		conn, err := d.tcpLn.Accept()
		if err != nil {
			return
		}
		go d.handleClientRequest(conn)
	}
}

// tcp listen for Supervisor
func (d *Supervisor) OldTcpListen() {
	ipaddr, err := net.ResolveTCPAddr("tcp", d.IPaddr)
	if err != nil {
		log.Panic(err)
	}
	ln, err := net.ListenTCP("tcp", ipaddr)
	d.tcpLn = ln
	if err != nil {
		log.Panic(err)
	}
	d.sl.Slog.Printf("Supervisor begins listening：%s\n", d.IPaddr)

	for {
		conn, err := d.tcpLn.Accept()
		if err != nil {
			if d.listenStop {
				return
			}
			log.Panic(err)
		}
		b, err := io.ReadAll(conn)
		if err != nil {
			log.Panic(err)
		}
		d.handleMessage(b)
		conn.(*net.TCPConn).SetLinger(0)
		defer conn.Close()
	}
}

// close Supervisor, and record the data in .csv file
func (d *Supervisor) CloseSupervisor() {
	d.sl.Slog.Println("Closing...")
	for _, measureMod := range d.testMeasureMods {
		d.sl.Slog.Println(measureMod.OutputMetricName())
		d.sl.Slog.Println(measureMod.OutputRecord())
		println()
	}
	networks.CloseAllConnInPool()
	d.tcpLn.Close()
}
