package crosschain_committee

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"go.dedis.ch/kyber/v3"
	"go.dedis.ch/kyber/v3/pairing"
	"go.dedis.ch/kyber/v3/sign/bls"
	"os"
	"strings"
	"sync"
)

type Committee struct {
	MemberNum uint64
	Suite     string
	Sk2Pk     map[kyber.Scalar]kyber.Point
	AggPk     kyber.Point
}

func NewCommittee(memberNum uint64) *Committee {
	suite := pairing.NewSuiteBn256()
	sk2pk := make(map[kyber.Scalar]kyber.Point)
	pks := make([]kyber.Point, 0)
	for i := uint64(0); i < memberNum; i++ {
		sk := suite.Scalar().Pick(suite.RandomStream())
		pk := suite.Point().Mul(sk, nil)
		sk2pk[sk] = pk
		pks = append(pks, pk)
	}
	aggPk := bls.AggregatePublicKeys(suite, pks...)

	return &Committee{
		MemberNum: memberNum,
		Suite:     "bn256",
		Sk2Pk:     sk2pk,
		AggPk:     aggPk,
	}
}

func (c *Committee) UpdateCommittee(memberNum uint64) {
	suite := pairing.NewSuiteBn256()
	sk2pk := make(map[kyber.Scalar]kyber.Point)
	pks := make([]kyber.Point, 0)

	for i := uint64(0); i < memberNum; i++ {
		sk := suite.Scalar().Pick(suite.RandomStream())
		pk := suite.Point().Mul(sk, nil)
		sk2pk[sk] = pk
		pks = append(pks, pk)
	}

	aggPk := bls.AggregatePublicKeys(suite, pks...)

	c.MemberNum = memberNum
	c.Sk2Pk = sk2pk
	c.AggPk = aggPk
}

func (c *Committee) SaveCommitteeKeys(IP string) error {
	keyDataList := make([]KeyData, 0)

	for sk, pk := range c.Sk2Pk {
		skBytes, _ := sk.MarshalBinary()
		skHex := hex.EncodeToString(skBytes)
		pkBytes, err := pk.MarshalBinary()
		if err != nil {
			return fmt.Errorf("marshal pk err: %w", err)
		}
		pkHex := hex.EncodeToString(pkBytes)

		keyDataList = append(keyDataList, KeyData{
			PrivateKey: skHex,
			PublicKey:  pkHex,
		})
	}

	// Marshal aggPk
	aggPkBytes, err := c.AggPk.MarshalBinary()
	if err != nil {
		return fmt.Errorf("marshal aggPk err: %w", err)
	}
	aggPkHex := hex.EncodeToString(aggPkBytes)

	aggData := AggregatedData{
		Keys:  keyDataList,
		AggPk: aggPkHex,
	}

	// save key data
	file, err := os.Create("./chain_info/committee_keys_info/aggregated_keys/" + strings.ReplaceAll(IP, ":", "_") + ".json")
	if err != nil {
		return fmt.Errorf("create file err: %w", err)
	}
	defer file.Close()

	// write to the file
	encoder := json.NewEncoder(file)
	encoder.SetIndent("", "  ")
	err = encoder.Encode(aggData)
	if err != nil {
		return fmt.Errorf("write file err: %w", err)
	}

	return nil
}

func LoadCommitteeKeys(IP string) (*Committee, error) {
	suite := pairing.NewSuiteBn256()

	// Open file
	file, err := os.Open("./chain_info/committee_keys_info/aggregated_keys/" + strings.ReplaceAll(IP, ":", "_") + ".json")
	if err != nil {
		return nil, fmt.Errorf("open file err: %w", err)
	}
	defer file.Close()

	// Unmarshal json
	var aggData AggregatedData
	decoder := json.NewDecoder(file)
	err = decoder.Decode(&aggData)
	if err != nil {
		return nil, fmt.Errorf("unmarshal aggregated data err: %w", err)
	}

	sk2pk := make(map[kyber.Scalar]kyber.Point)
	for _, keyData := range aggData.Keys {
		// Unmarshal sk
		skBytes, err := hex.DecodeString(keyData.PrivateKey)
		if err != nil {
			return nil, fmt.Errorf("decode sk err: %w", err)
		}
		sk := suite.Scalar()
		sk.SetBytes(skBytes)

		// Unmarshal pk
		pkBytes, err := hex.DecodeString(keyData.PublicKey)
		if err != nil {
			return nil, fmt.Errorf("decode pk err: %w", err)
		}
		pk := suite.Point()
		err = pk.UnmarshalBinary(pkBytes)
		if err != nil {
			return nil, fmt.Errorf("unmarshal pk err: %w", err)
		}

		sk2pk[sk] = pk
	}

	// Unmarshal aggPk
	aggPkBytes, err := hex.DecodeString(aggData.AggPk)
	if err != nil {
		return nil, fmt.Errorf("decode aggPk err: %w", err)
	}
	aggPk := suite.Point()
	err = aggPk.UnmarshalBinary(aggPkBytes)
	if err != nil {
		return nil, fmt.Errorf("unmarshal aggPk err: %w", err)
	}

	return &Committee{
		MemberNum: uint64(len(aggData.Keys)),
		Suite:     "bn256",
		Sk2Pk:     sk2pk,
		AggPk:     aggPk,
	}, nil
}

func (c *Committee) AggregateSignInParallelCommittee(msg []byte) *ProofInfo {
	var wg sync.WaitGroup
	var lock sync.Mutex

	suite := pairing.NewSuiteBn256()
	sigs := make([][]byte, 0)
	wg.Add(len(c.Sk2Pk))
	for k := range c.Sk2Pk {
		go func(sk kyber.Scalar) {
			defer wg.Done()
			sig, _ := bls.Sign(suite, sk, msg)
			lock.Lock()
			sigs = append(sigs, sig)
			lock.Unlock()
		}(k)
	}

	wg.Wait()
	aggSig, _ := bls.AggregateSignatures(suite, sigs...)
	return &ProofInfo{
		Msg:    msg,
		AggSig: aggSig,
		AggPk:  c.AggPk,
	}
}

func (c *Committee) AggregateSignInSingleCommittee(msg []byte) *ProofInfo {
	suite := pairing.NewSuiteBn256()
	sigs := make([][]byte, 0)

	for sk := range c.Sk2Pk {
		sig, _ := bls.Sign(suite, sk, msg)
		sigs = append(sigs, sig)
	}

	aggSig, _ := bls.AggregateSignatures(suite, sigs...)
	return &ProofInfo{
		Msg:    msg,
		AggSig: aggSig,
		AggPk:  c.AggPk,
	}
}

func (c *Committee) VerifyAggregateSignatureInCommittee(msg, aggSig []byte) error {
	suite := pairing.NewSuiteBn256()
	return bls.Verify(suite, c.AggPk, msg, aggSig)
}

// an example to verify the aggregate signature
// for _, v := range params.CommitteeInfo {
// 	if v.AggPk == aggPk {
// 		err := v.VerifyAggregateSignatureInCommittee(msg, aggSig)
// 	}
// }
