package crosschain_committee

import (
	"io"
	"log"
	"os"
	"strconv"
)

type CrosschainLog struct {
	CCLog *log.Logger
}

func NewCrossChainLog(sid uint64, cid uint64, dirpath string) *CrosschainLog {
	writer1 := os.Stdout

	err := os.MkdirAll(dirpath, os.ModePerm)
	if err != nil {
		log.Panic(err)
	}
	var writer2 *os.File
	if cid != 100 {
		writer2, err = os.OpenFile(dirpath+"/S"+strconv.Itoa(int(sid))+"C"+strconv.Itoa(int(cid))+".log", os.O_WRONLY|os.O_CREATE, 0755)
	} else { // 100 x
		writer2, err = os.OpenFile(dirpath+"/S"+strconv.Itoa(int(sid))+".log", os.O_WRONLY|os.O_CREATE, 0755)
	}
	if err != nil {
		log.Panic(err)
	}
	pl := log.New(io.MultiWriter(writer1, writer2), "Committee: ", log.Lshortfile|log.Ldate|log.Ltime)
	return &CrosschainLog{
		CCLog: pl,
	}
}
