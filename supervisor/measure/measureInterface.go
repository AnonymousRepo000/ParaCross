package measure

import "blockEmulator/message"

type MeasureModule interface {
	UpdateMeasureRecord(*message.BlockInfoMsg)
	UpdateTxTime(*message.TimeInfoMsg)
	HandleExtraMessage([]byte)
	OutputMetricName() string
	OutputRecord() ([]float64, float64)
}
