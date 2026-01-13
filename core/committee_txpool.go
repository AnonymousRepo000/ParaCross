package core

import (
	"errors"
	"fmt"
	"sync"
	"time"
)

var (
	errEmptyCCTxPool   = errors.New("empty committee tx pool")
	errPopFromCCTxPool = errors.New("pop from committee tx pool err")
)

type CCTxPool struct {
	ccTxsQueue []ccTxs
	ccTxsLock  sync.Mutex
	//ccTxsPoolLog ccTxPoolLog
}

type ccTxs struct {
	listenTime time.Time
	ccTxs      []*CCTransaction
}

type ccTxPoolLog struct {
	ccTxPoolSizeList map[time.Time]int
	ccTxPoolSizeLock sync.Mutex
}

func NewCCTxPool() *CCTxPool {
	return &CCTxPool{
		ccTxsQueue: make([]ccTxs, 0),
		ccTxsLock:  sync.Mutex{},
		//ccTxsPoolLog: ccTxPoolLog{
		//	ccTxPoolSizeList: make(map[time.Time]int),
		//	ccTxPoolSizeLock: sync.Mutex{},
		//},
	}
}

func (cp *CCTxPool) IsEmpty() error {
	if cp.ccTxsQueue == nil || len(cp.ccTxsQueue) == 0 {
		return errEmptyCCTxPool
	}
	return nil
}

func (cp *CCTxPool) PushCCTxs(t time.Time, cctxs []*CCTransaction) {
	cp.ccTxsLock.Lock()
	defer cp.ccTxsLock.Unlock()

	time2cctxs := ccTxs{
		listenTime: t,
		ccTxs:      cctxs,
	}
	cp.ccTxsQueue = append(cp.ccTxsQueue, time2cctxs)

	//cp.updateLoggerOfListenCCTxs(t, len(cctxs))
}

func (cp *CCTxPool) PopCCTxs() (time.Time, []*CCTransaction, error) {
	cp.ccTxsLock.Lock()
	defer cp.ccTxsLock.Unlock()

	if err := cp.IsEmpty(); err != nil {
		return time.Time{}, nil, fmt.Errorf("%w: %w", errPopFromCCTxPool, err)
	}

	res := cp.ccTxsQueue[0]
	cp.ccTxsQueue = cp.ccTxsQueue[1:]

	return res.listenTime, res.ccTxs, nil
}

//func (cp *CCTxPool) updateLoggerOfListenCCTxs(t time.Time, len int) {
//	cp.ccTxsPoolLog.ccTxPoolSizeLock.Lock()
//	defer cp.ccTxsPoolLog.ccTxPoolSizeLock.Unlock()
//
//	if _, ok := cp.ccTxsPoolLog.ccTxPoolSizeList[t]; !ok {
//		cp.ccTxsPoolLog.ccTxPoolSizeList[t] = 0
//	}
//	cp.ccTxsPoolLog.ccTxPoolSizeList[t] += len
//}
//
//func (cp *CCTxPool) UpdateLoggerOfSendCCTxs(t time.Time) {
//	cp.ccTxsPoolLog.ccTxPoolSizeLock.Lock()
//	defer cp.ccTxsPoolLog.ccTxPoolSizeLock.Unlock()
//
//	if _, ok := cp.ccTxsPoolLog.ccTxPoolSizeList[t]; !ok {
//		cp.ccTxsPoolLog.ccTxPoolSizeList[t] = 0
//	}
//	cp.ccTxsPoolLog.ccTxPoolSizeList[t]--
//}
//
//func (cp *CCTxPool) GetSizeList() map[time.Time]int {
//	cp.ccTxsPoolLog.ccTxPoolSizeLock.Lock()
//	defer cp.ccTxsPoolLog.ccTxPoolSizeLock.Unlock()
//
//	return cp.ccTxsPoolLog.ccTxPoolSizeList
//}
