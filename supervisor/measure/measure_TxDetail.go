package measure

import (
	"blockEmulator/core"
	"blockEmulator/message"
	"encoding/hex"
	"strconv"
)

type txMetricDetailTime struct {
	// normal tx time
	//TxProposeTimestamp, BlockProposeTimestamp, TxCommitTimestamp time.Time

	// relay tx time
	//Relay1CommitTimestamp, Relay2CommitTimestamp time.Time

	// broker tx time
	//Broker1CommitTimestamp, Broker2CommitTimestamp time.Time

	// cc tx time
	CCTimestamps core.TimeStamps

	// tx nonce
	Nonce uint64

	// tx type
	Type string

	// cctx dst committee
	DstCommitteeNo int // inner tx: -1
}

// to test Tx detail
type TestTxDetail struct {
	txHash2DetailTime map[string]*txMetricDetailTime
}

func NewTestTxDetail() *TestTxDetail {
	return &TestTxDetail{
		txHash2DetailTime: make(map[string]*txMetricDetailTime),
	}
}

func (ttd *TestTxDetail) OutputMetricName() string {
	return "Tx_Details"
}

func (ttd *TestTxDetail) UpdateMeasureRecord(b *message.BlockInfoMsg) {
	if b.BlockBodyLength == 0 { // empty block
		return
	}

	for _, tx := range b.CCTxs {
		hash := hex.EncodeToString(tx.TxHash)
		if _, ok := ttd.txHash2DetailTime[hash]; !ok {
			ttd.txHash2DetailTime[hash] = new(txMetricDetailTime)
		}
		ttd.txHash2DetailTime[hash].CCTimestamps = tx.Time
		ttd.txHash2DetailTime[hash].Nonce = tx.Nonce
		if tx.IsCCTx {
			switch tx.CCTxStatus {
			case core.IsMint:
				ttd.txHash2DetailTime[hash].Type = "mintCCTx"
			case core.IsLock:
				ttd.txHash2DetailTime[hash].Type = "lockCCTx"
			}
			ttd.txHash2DetailTime[hash].DstCommitteeNo = tx.DstCommitteeNo
		} else {
			ttd.txHash2DetailTime[hash].Type = "innerTx"
		}
	}
}

func (ttd *TestTxDetail) UpdateTxTime(t *message.TimeInfoMsg) {
	for _, hash := range t.TxHashList {
		if _, ok := ttd.txHash2DetailTime[hash]; !ok {
			ttd.txHash2DetailTime[hash] = new(txMetricDetailTime)
		}
		switch t.TimeType {
		case message.IsTIS:
			ttd.txHash2DetailTime[hash].CCTimestamps.TInjectSrc = t.Time
		case message.IsTL:
			ttd.txHash2DetailTime[hash].CCTimestamps.TLock = t.Time
		case message.IsTLC:
			ttd.txHash2DetailTime[hash].CCTimestamps.TLockConfirm = t.Time
		case message.IsTLS:
			ttd.txHash2DetailTime[hash].CCTimestamps.TListenSrc = t.Time
		case message.IsTPG:
			ttd.txHash2DetailTime[hash].CCTimestamps.TProofGen = t.Time
		case message.IsTSD:
			ttd.txHash2DetailTime[hash].CCTimestamps.TSendDst = t.Time
		case message.IsTPR:
			ttd.txHash2DetailTime[hash].CCTimestamps.TProofRecv = t.Time
		case message.IsTPV:
			ttd.txHash2DetailTime[hash].CCTimestamps.TProofVer = t.Time
		case message.IsTID:
			ttd.txHash2DetailTime[hash].CCTimestamps.TInjectDst = t.Time
		case message.IsTM:
			ttd.txHash2DetailTime[hash].CCTimestamps.TMint = t.Time
		case message.IsTMC:
			ttd.txHash2DetailTime[hash].CCTimestamps.TMintConfirm = t.Time
		default:
		}
	}
}

func (ttd *TestTxDetail) HandleExtraMessage([]byte) {}

func (ttd *TestTxDetail) OutputRecord() (perEpochCTXs []float64, totTxNum float64) {
	ttd.writeToCSV()
	return []float64{}, 0
}

func (ttd *TestTxDetail) writeToCSV() {
	fileName := ttd.OutputMetricName()
	measureName := []string{
		"TxHash (Byte -> Big Int)",
		"nonce",
		"type",
		"dstCommitteeNo",
		"ccTIS", // inject src
		"ccTL",  // lock
		"ccTLC", // lock confirm
		"ccTLS", // listen src
		"ccTPG", // proof generate
		"ccTSD", // send dst
		"ccTPR", // proof receive
		"ccTPV", // proof verify
		"ccTID", // inject dst
		"ccTM",  // mint
		"ccTMC", // mint confirm
		"Confirmed latency of this tx (ms)",
	}
	measureVals := make([][]string, 0)

	for key, val := range ttd.txHash2DetailTime {
		csvLine := make([]string, 0)

		csvLine = append(csvLine, key)
		csvLine = append(csvLine, strconv.FormatInt(int64(val.Nonce), 10))
		csvLine = append(csvLine, val.Type)
		csvLine = append(csvLine, strconv.FormatInt(int64(val.DstCommitteeNo), 10))
		csvLine = append(csvLine, TimestampsToStrings(val.CCTimestamps.GetAllTimeStamps()...)...)
		csvLine = append(csvLine, strconv.FormatInt(int64(val.CCTimestamps.TMintConfirm.Sub(val.CCTimestamps.TInjectSrc).Milliseconds()), 10))

		measureVals = append(measureVals, csvLine)
	}

	WriteMetricsToCSV(fileName, measureName, measureVals)
}
