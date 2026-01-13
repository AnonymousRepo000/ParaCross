package core

import (
	"reflect"
	"time"
)

type TimeStamps struct {
	TInjectSrc   time.Time
	TLock        time.Time
	TLockConfirm time.Time
	TListenSrc   time.Time
	TSendDst     time.Time
	TProofGen    time.Time
	TProofRecv   time.Time
	TProofVer    time.Time
	TInjectDst   time.Time
	TMint        time.Time
	TMintConfirm time.Time
}

func (ts *TimeStamps) SetTimeStamps(_ts TimeStamps) {
	v := reflect.ValueOf(_ts)

	for i := 0; i < v.NumField(); i++ {
		field := v.Field(i)
		if field.IsValid() && field.CanSet() {
			fieldName := v.Type().Field(i).Name

			setMethod := reflect.ValueOf(ts).MethodByName("Set" + fieldName)
			if setMethod.IsValid() {
				setMethod.Call([]reflect.Value{field})
			}
		}
	}
}

func (ts *TimeStamps) SetTInjectSrc(_t time.Time) {
	if ts.TInjectSrc.Compare(_t) >= 0 {
		return
	}
	ts.TInjectSrc = _t
}

func (ts *TimeStamps) SetTLock(_t time.Time) {
	if ts.TLock.Compare(_t) >= 0 {
		return
	}
	ts.TLock = _t
}

func (ts *TimeStamps) SetTLockConfirm(_t time.Time) {
	if ts.TLockConfirm.Compare(_t) >= 0 {
		return
	}
	ts.TLockConfirm = _t
}

func (ts *TimeStamps) SetTListenSrc(_t time.Time) {
	if ts.TListenSrc.Compare(_t) >= 0 {
		return
	}
	ts.TListenSrc = _t
}

func (ts *TimeStamps) SetTProofGen(_t time.Time) {
	if ts.TProofGen.Compare(_t) >= 0 {
		return
	}
	ts.TProofGen = _t
}

func (ts *TimeStamps) SetTSendDst(_t time.Time) {
	if ts.TSendDst.Compare(_t) >= 0 {
		return
	}
	ts.TSendDst = _t
}

func (ts *TimeStamps) SetTProofRecv(_t time.Time) {
	if ts.TProofRecv.Compare(_t) >= 0 {
		return
	}
	ts.TProofRecv = _t
}

func (ts *TimeStamps) SetTProofVer(_t time.Time) {
	if ts.TProofVer.Compare(_t) >= 0 {
		return
	}
	ts.TProofVer = _t
}

func (ts *TimeStamps) SetTInjectDst(_t time.Time) {
	if ts.TInjectDst.Compare(_t) >= 0 {
		return
	}
	ts.TInjectDst = _t
}

func (ts *TimeStamps) SetTMint(_t time.Time) {
	if ts.TMint.Compare(_t) >= 0 {
		return
	}
	ts.TMint = _t
}

func (ts *TimeStamps) SetTMintConfirm(_t time.Time) {
	if ts.TMintConfirm.Compare(_t) >= 0 {
		return
	}
	ts.TMintConfirm = _t
}

func (ts *TimeStamps) GetAllTimeStamps() []time.Time {
	return []time.Time{
		ts.TInjectSrc,
		ts.TLock,
		ts.TLockConfirm,
		ts.TListenSrc,
		ts.TProofGen,
		ts.TSendDst,
		ts.TProofRecv,
		ts.TProofVer,
		ts.TInjectDst,
		ts.TMint,
		ts.TMintConfirm,
	}
}
