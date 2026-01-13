package chain

import (
	"blockEmulator/core"

	"github.com/ethereum/go-ethereum/trie"
)

func isSmartContractTx(tx *core.Transaction) bool {
	return false
}

func UpdateBySmartContract(tx *core.Transaction, tr *trie.Trie) {

}
