package crosschain_committee

import (
	"go.dedis.ch/kyber/v3"
	"time"
)

type ProofInfo struct {
	Msg    []byte
	AggSig []byte
	AggPk  kyber.Point
}

type ProofBody struct {
	Msg    []byte
	AggSig []byte
	AggPk  []byte
}

type Proof struct {
	ProofHeader []byte
	ProofBody   ProofBody
	TSign       time.Time
	TSend       time.Time
}

type KeyData struct {
	PrivateKey string `json:"private_key"`
	PublicKey  string `json:"public_key"`
}

type AggregatedData struct {
	Keys  []KeyData `json:"keys"`
	AggPk string    `json:"aggregated_public_key"`
}
