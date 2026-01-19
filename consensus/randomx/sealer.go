// Copyright 2017 The go-ethereum Authors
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
	"bytes"
	"context"
	crand "crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"math"
	"math/big"
	"math/rand"
	"net/http"
	"runtime"
	"sync"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/consensus"
	"github.com/ethereum/go-ethereum/core/types"
	rx "github.com/ethereum/go-ethereum/consensus/rx"
)

const (
	staleThreshold = 7
)

var (
	errNoMiningWork      = errors.New("no mining work available yet")
	errInvalidSealResult = errors.New("invalid or stale proof-of-work solution")
)

func (r *RandomX) Seal(chain consensus.ChainHeaderReader, block *types.Block, results chan<- *types.Block, stop <-chan struct{}) error {
	if r.config.PowMode == ModeFake || r.config.PowMode == ModeFullFake {
		header := block.Header()
		header.Nonce, header.MixDigest = types.BlockNonce{}, common.Hash{}
		select {
		case results <- block.WithSeal(header):
		default:
			r.config.Log.Warn("Sealing result is not read by miner", "mode", "fake", "sealhash", r.SealHash(block.Header()))
		}
		return nil
	}
	abort := make(chan struct{})

	r.lock.Lock()
	threads := r.threads
	if r.rand == nil {
		seed, err := crand.Int(crand.Reader, big.NewInt(math.MaxInt64))
		if err != nil {
			r.lock.Unlock()
			return err
		}
		r.rand = rand.New(rand.NewSource(seed.Int64()))
	}
	r.lock.Unlock()
	if threads == 0 {
		threads = runtime.NumCPU()
	}
	if threads < 0 {
		threads = 0
	}
	if r.remote != nil {
		r.remote.workCh <- &sealTask{block: block, results: results}
	}

	// --- PREPARATION DU DATASET PARTAGÉ ---
	// On le fait UNE FOIS avant de lancer les threads de minage.
	// Comme ça, ils n'essaient pas tous de le créer en même temps.
	if _, _, err := r.ensureMiningReady(block.NumberU64()); err != nil {
		return err
	}
	// --------------------------------------

	var (
		pend   sync.WaitGroup
		locals = make(chan *types.Block)
	)
	for i := 0; i < threads; i++ {
		pend.Add(1)
		go func(id int, nonce uint64) {
			defer pend.Done()
			r.mine(block, id, nonce, abort, locals)
		}(i, uint64(r.rand.Int63()))
	}
	go func() {
		var result *types.Block
		select {
		case <-stop:
			close(abort)
		case result = <-locals:
			select {
			case results <- result:
			default:
				r.config.Log.Warn("Sealing result is not read by miner", "mode", "local", "sealhash", r.SealHash(block.Header()))
			}
			close(abort)
		case <-r.update:
			close(abort)
			if err := r.Seal(chain, block, results, stop); err != nil {
				r.config.Log.Error("Failed to restart sealing after update", "err", err)
			}
		}
		pend.Wait()
	}()
	return nil
}

func (r *RandomX) mine(block *types.Block, id int, seed uint64, abort chan struct{}, found chan *types.Block) {
	var (
		header = block.Header()
		hash   = r.SealHash(header).Bytes()
		target = new(big.Int).Div(two256, header.Difficulty)
	)

	// Récupération sécurisée des ressources partagées
	r.lock.Lock()
	dataset := r.rxDataset
	cache := r.rxCache
	r.lock.Unlock()

	// Chaque thread crée sa propre VM FAST, mais utilise le Dataset PARTAGÉ.
	// C'est léger en RAM pour chaque thread supplémentaire.
	fastFlags := rx.FlagFullMEM | rx.FlagJIT | rx.FlagHardAES
	vm, err := rx.NewVM(cache, dataset, fastFlags)
	if err != nil {
		vm, err = rx.NewVM(cache, dataset, rx.FlagFullMEM) // Fallback
		if err != nil {
			r.config.Log.Error("Failed to create RandomX VM", "miner", id, "err", err)
			return
		}
	}
	defer vm.Close()

	var (
		attempts = int64(0)
		nonce    = seed
		powBuffer = new(big.Int)
	)
	// Pas besoin de log "started" pour tous les threads, ça pollue
	if id == 0 {
		r.config.Log.Trace("Started RandomX mining", "threads", r.threads)
	}

search:
	for {
		select {
		case <-abort:
			if id == 0 { r.hashrate.Mark(attempts) }
			break search

		default:
			attempts++
			if (attempts % (1 << 16)) == 0 {
				r.hashrate.Mark(attempts)
				// r.config.Log.Info("⛏️", "hashrate", r.hashrate.Rate1()) // Décommente pour voir le hashrate en live
				attempts = 0
			}

			// Optimisation : calcul du nonce directement dans le buffer
			// (Évite quelques allocations, même si Go est bon pour ça)
			nonceBuf := make([]byte, 8+32)
			copy(nonceBuf[0:32], hash)
			binary.LittleEndian.PutUint64(nonceBuf[32:], nonce)
			
			// RandomX hash du blob (header hash + nonce)
			// Attention: RandomX standard concatène souvent différemment, 
			// mais tant qu'on est cohérent entre mine() et verifySeal(), c'est bon.
			// Ici on fait hash(header) + nonce, c'est standard.
			result := vm.CalculateHash(nonceBuf[0:40]) // 32 + 8 = 40 bytes

			if powBuffer.SetBytes(result).Cmp(target) <= 0 {
				header = types.CopyHeader(header)
				header.Nonce = types.EncodeNonce(nonce)
				header.MixDigest = common.BytesToHash(result)

				select {
				case found <- block.WithSeal(header):
					r.config.Log.Info("🔥 BLOCK MINED FOR RESIST! 🔥", "nonce", nonce, "hash", common.BytesToHash(result).Hex())
				case <-abort:
				}
				break search
			}
			nonce++
		}
	}
}

// This is the timeout for HTTP requests to notify external miners.
const remoteSealerTimeout = 1 * time.Second

type remoteSealer struct {
	works        map[common.Hash]*types.Block
	rates        map[common.Hash]hashrate
	currentBlock *types.Block
	currentWork  [4]string
	notifyCtx    context.Context
	cancelNotify context.CancelFunc
	reqWG        sync.WaitGroup

	randomx      *RandomX
	noverify     bool
	notifyURLs   []string
	results      chan<- *types.Block
	workCh       chan *sealTask
	fetchWorkCh  chan *sealWork
	submitWorkCh chan *mineResult
	fetchRateCh  chan chan uint64
	submitRateCh chan *hashrate
	requestExit  chan struct{}
	exitCh       chan struct{}
}

type sealTask struct {
	block   *types.Block
	results chan<- *types.Block
}

type mineResult struct {
	nonce     types.BlockNonce
	mixDigest common.Hash
	hash      common.Hash
	errc      chan error
}

type hashrate struct {
	id   common.Hash
	ping time.Time
	rate uint64
	done chan struct{}
}

type sealWork struct {
	errc chan error
	res  chan [4]string
}

func startRemoteSealer(randomx *RandomX, urls []string, noverify bool) *remoteSealer {
	ctx, cancel := context.WithCancel(context.Background())
	s := &remoteSealer{
		randomx:      randomx,
		noverify:     noverify,
		notifyURLs:   urls,
		notifyCtx:    ctx,
		cancelNotify: cancel,
		works:        make(map[common.Hash]*types.Block),
		rates:        make(map[common.Hash]hashrate),
		workCh:       make(chan *sealTask),
		fetchWorkCh:  make(chan *sealWork),
		submitWorkCh: make(chan *mineResult),
		fetchRateCh:  make(chan chan uint64),
		submitRateCh: make(chan *hashrate),
		requestExit:  make(chan struct{}),
		exitCh:       make(chan struct{}),
	}
	go s.loop()
	return s
}

func (s *remoteSealer) loop() {
	defer func() {
		s.randomx.config.Log.Trace("RandomX remote sealer is exiting")
		s.cancelNotify()
		s.reqWG.Wait()
		close(s.exitCh)
	}()
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case work := <-s.workCh:
			s.results = work.results
			s.makeWork(work.block)
			s.notifyWork()
		case work := <-s.fetchWorkCh:
			if s.currentBlock == nil {
				work.errc <- errNoMiningWork
			} else {
				work.res <- s.currentWork
			}
		case result := <-s.submitWorkCh:
			if s.submitWork(result.nonce, result.mixDigest, result.hash) {
				result.errc <- nil
			} else {
				result.errc <- errInvalidSealResult
			}
		case result := <-s.submitRateCh:
			s.rates[result.id] = hashrate{rate: result.rate, ping: time.Now()}
			close(result.done)
		case req := <-s.fetchRateCh:
			var total uint64
			for _, rate := range s.rates {
				total += rate.rate
			}
			req <- total
		case <-ticker.C:
			for id, rate := range s.rates {
				if time.Since(rate.ping) > 10*time.Second {
					delete(s.rates, id)
				}
			}
			if s.currentBlock != nil {
				for hash, block := range s.works {
					if block.NumberU64()+staleThreshold <= s.currentBlock.NumberU64() {
						delete(s.works, hash)
					}
				}
			}
		case <-s.requestExit:
			return
		}
	}
}

func (s *remoteSealer) makeWork(block *types.Block) {
	hash := s.randomx.SealHash(block.Header())
	s.currentWork[0] = hash.Hex()
	s.currentWork[1] = common.BytesToHash(SeedHash(block.NumberU64())).Hex()
	s.currentWork[2] = common.BytesToHash(new(big.Int).Div(two256, block.Difficulty()).Bytes()).Hex()
	s.currentWork[3] = hexutil.EncodeBig(block.Number())
	s.currentBlock = block
	s.works[hash] = block
}

func (s *remoteSealer) notifyWork() {
	work := s.currentWork
	var blob []byte
	if s.randomx.config.NotifyFull {
		blob, _ = json.Marshal(s.currentBlock.Header())
	} else {
		blob, _ = json.Marshal(work)
	}
	s.reqWG.Add(len(s.notifyURLs))
	for _, url := range s.notifyURLs {
		go s.sendNotification(s.notifyCtx, url, blob, work)
	}
}

func (s *remoteSealer) sendNotification(ctx context.Context, url string, json []byte, work [4]string) {
	defer s.reqWG.Done()
	req, err := http.NewRequest("POST", url, bytes.NewReader(json))
	if err != nil {
		s.randomx.config.Log.Warn("Can't create remote miner notification", "err", err)
		return
	}
	ctx, cancel := context.WithTimeout(ctx, remoteSealerTimeout)
	defer cancel()
	req = req.WithContext(ctx)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		s.randomx.config.Log.Warn("Failed to notify remote miner", "err", err)
	} else {
		s.randomx.config.Log.Trace("Notified remote miner", "miner", url, "hash", work[0], "target", work[2])
		resp.Body.Close()
	}
}

func (s *remoteSealer) submitWork(nonce types.BlockNonce, mixDigest common.Hash, sealhash common.Hash) bool {
	if s.currentBlock == nil {
		s.randomx.config.Log.Error("Pending work without block", "sealhash", sealhash)
		return false
	}
	block := s.works[sealhash]
	if block == nil {
		s.randomx.config.Log.Warn("Work submitted but none pending", "sealhash", sealhash, "curnumber", s.currentBlock.NumberU64())
		return false
	}
	header := block.Header()
	header.Nonce = nonce
	header.MixDigest = mixDigest
	start := time.Now()
	if !s.noverify {
		if err := s.randomx.verifySeal(nil, header, true); err != nil {
			s.randomx.config.Log.Warn("Invalid proof-of-work submitted", "sealhash", sealhash, "elapsed", common.PrettyDuration(time.Since(start)), "err", err)
			return false
		}
	}
	if s.results == nil {
		s.randomx.config.Log.Warn("RandomX result channel is empty, submitted mining result is rejected")
		return false
	}
	s.randomx.config.Log.Trace("Verified correct proof-of-work", "sealhash", sealhash, "elapsed", common.PrettyDuration(time.Since(start)))
	solution := block.WithSeal(header)
	if solution.NumberU64()+staleThreshold > s.currentBlock.NumberU64() {
		select {
		case s.results <- solution:
			s.randomx.config.Log.Debug("Work submitted is acceptable", "number", solution.NumberU64(), "sealhash", sealhash, "hash", solution.Hash())
			return true
		default:
			s.randomx.config.Log.Warn("Sealing result is not read by miner", "mode", "remote", "sealhash", sealhash)
			return false
		}
	}
	s.randomx.config.Log.Warn("Work submitted is too old", "number", solution.NumberU64(), "sealhash", sealhash, "hash", solution.Hash())
	return false
}