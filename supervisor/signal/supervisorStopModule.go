package signal

import (
	"blockEmulator/params"
	"fmt"
	"sync"
	"time"
)

// to judge when the listener to send the stop message to the leaders
type StopSignal struct {
	stoplock sync.Mutex // check the stopGap will not be modified by other processes

	stopGap       int // record how many empty txLists from leaders in a row
	stopThreshold int // the threshold
}

var timeStart time.Time

func NewStopSignal(stop_Threshold int) *StopSignal {
	timeStart = time.Now()
	return &StopSignal{
		stopGap:       0,
		stopThreshold: stop_Threshold,
	}
}

// when receiving a message with an empty txList, then call this function to increase stopGap
func (ss *StopSignal) StopGap_Inc() {
	ss.stoplock.Lock()
	defer ss.stoplock.Unlock()
	ss.stopGap++
}

// when receiving a message with txs excuted, then call this function to reset stopGap
func (ss *StopSignal) StopGap_Reset() {
	ss.stoplock.Lock()
	defer ss.stoplock.Unlock()
	ss.stopGap = 0
}

// Check the stopGap is enough or not
// if StopGap is not less than stopThreshold, then the stop message should be sent to leaders.
func (ss *StopSignal) GapEnough() (bool, string) {
	ss.stoplock.Lock()
	defer ss.stoplock.Unlock()
	if params.ChainNo == 0 {
		return false, ""
	}
	if time.Since(timeStart) < params.MinRunningTime {
		output := fmt.Sprintf("StopSignal: RunningTime[%f/%f]\n", time.Now().Sub(timeStart).Hours(), params.MinRunningTime.Hours())
		return false, output
	}
	output := fmt.Sprintf("StopSignal: EmptyBlock[%d/%d]\n", ss.stopGap, ss.stopThreshold)
	return ss.stopGap >= ss.stopThreshold, output
}
