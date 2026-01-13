package committee

import (
	"blockEmulator/core"
	"blockEmulator/message"
)

type CommitteeModule interface {
	HandleBlockInfo(*message.BlockInfoMsg)
	MsgSendingControl()
	HandleOtherMessage([]byte)
	TxSending(stopSignal *bool)
	AddTx2Queue(txlist ...*core.Transaction)
}
