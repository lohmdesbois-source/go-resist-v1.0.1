// Copyright 2025 The go-tht Authors
// This file is part of the go-ethereum library.
//
// The go-ethereum library is free software: you can redistribute it and/or modify
// it under the terms of the GNU Lesser General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// The go-ethereum library is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
// GNU Lesser General Public License for more details.
//
// You should have received a copy of the GNU Lesser General Public License
// along with the go-ethereum library. If not, see <http://www.gnu.org/licenses/>.

package randomx

import (
	"errors"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/core/types"
)

// API exposes randomx related methods for the RPC interface.
type API struct {
	randomx *RandomX
}

// GetWork returns a work package for external miner.
func (api *API) GetWork() ([4]string, error) {
	if api.randomx.remote == nil {
		return [4]string{}, errors.New("not supported")
	}
	var (
		workCh = make(chan [4]string, 1)
		errc   = make(chan error, 1)
	)
	select {
	case api.randomx.remote.fetchWorkCh <- &sealWork{res: workCh, errc: errc}:
	case <-api.randomx.remote.exitCh:
		return [4]string{}, errors.New("randomx stopped")
	}
	select {
	case work := <-workCh:
		return work, nil
	case err := <-errc:
		return [4]string{}, err
	}
}

// SubmitWork can be used by external miner to submit their POW solution.
func (api *API) SubmitWork(nonce types.BlockNonce, hash, digest common.Hash) bool {
	if api.randomx.remote == nil {
		return false
	}
	var (
		errc = make(chan error, 1)
	)
	select {
	case api.randomx.remote.submitWorkCh <- &mineResult{
		nonce:     nonce,
		mixDigest: digest,
		hash:      hash,
		errc:      errc,
	}:
	case <-api.randomx.remote.exitCh:
		return false
	}
	err := <-errc
	return err == nil
}

// SubmitHashrate can be used for remote miners to submit their hash rate.
func (api *API) SubmitHashrate(rate hexutil.Uint64, id common.Hash) bool {
	if api.randomx.remote == nil {
		return false
	}
	var (
		done = make(chan struct{}, 1)
	)
	select {
	case api.randomx.remote.submitRateCh <- &hashrate{
		rate: uint64(rate),
		id:   id,
		done: done,
	}:
	case <-api.randomx.remote.exitCh:
		return false
	}
	// Block until the submission is processed
	<-done
	return true
}

// GetHashrate returns the current hashrate of the miner.
func (api *API) GetHashrate() uint64 {
	return uint64(api.randomx.Hashrate())
}