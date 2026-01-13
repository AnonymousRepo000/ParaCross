package main

import (
	"encoding/json"
	"fmt"
)

type person struct {
	Name string
	Sex  bool
}

func main() {
	p := person{Name: "111", Sex: true}
	data := struct {
		No  uint64
		Per person
	}{No: 1, Per: p}
	fmt.Println("data before marshal:", data)

	byteData, err := json.Marshal(data)
	if err != nil {
		fmt.Println("marshal err:", err)
	}

	var unmalshalData struct {
		No  uint64
		Per person
	}
	err = json.Unmarshal(byteData, &unmalshalData)
	if err != nil {
		fmt.Println("unmarshal err:", err)
	}

	fmt.Println("data after marshal", unmalshalData)
}
