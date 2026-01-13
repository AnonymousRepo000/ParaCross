package build

import (
	"blockEmulator/params"
	"io"
	"log"
	"os"
)

type TestLog struct {
	Tl *log.Logger
}

func NewTestLog() *TestLog {
	writer1 := os.Stdout

	dirpath := params.LogWrite_path
	err := os.MkdirAll(dirpath, os.ModePerm)
	if err != nil {
		log.Panic(err)
	}
	writer2, err := os.OpenFile(dirpath+"/testInfo.log", os.O_WRONLY|os.O_CREATE, 0755)
	if err != nil {
		log.Panic(err)
	}
	pl := log.New(io.MultiWriter(writer1, writer2), "info: ", log.Lshortfile|log.Ldate|log.Ltime)
	return &TestLog{
		Tl: pl,
	}
}
