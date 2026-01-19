// Copyright 2025 The go-tht Authors
// This file is part of the go-tht library.

package randomx

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math/big"
	"math/rand"
	"runtime"
	"sync"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/consensus"
	"github.com/ethereum/go-ethereum/consensus/rx"
	"github.com/ethereum/go-ethereum/log"
	"github.com/ethereum/go-ethereum/metrics"
	"github.com/ethereum/go-ethereum/rpc"
	"golang.org/x/crypto/sha3"
)

var (
	two256 = new(big.Int).Exp(big.NewInt(2), big.NewInt(256), big.NewInt(0))
)

const (
	epochLength = 30000
)

type Mode uint

const (
	ModeNormal Mode = iota
	ModeShared
	ModeTest
	ModeFake
	ModeFullFake
)

type Config struct {
	PowMode    Mode
	Log        log.Logger `toml:"-"`
	NotifyFull bool
}

type RandomX struct {
	config Config

	// Shared RandomX resources
	rxCache    *rx.Cache
	rxDataset  *rx.Dataset // Le gros morceau partagé (2GB+)
	rxVM       *rx.VM      // VM pour la vérification (Light mode)
	currentKey []byte      // Seed actuelle pour savoir quand recréer
	lock       sync.Mutex  // Protège l'accès à ces ressources partagées

	rand      *rand.Rand
	threads   int
	update    chan struct{}
	hashrate  metrics.Meter
	remote    *remoteSealer

	fakeFail  uint64
	fakeDelay time.Duration

	closeOnce sync.Once
}

func New(config Config, notify []string, noverify bool) *RandomX {
	if config.Log == nil {
		config.Log = log.Root()
	}
	rxEngine := &RandomX{
		config:   config,
		update:   make(chan struct{}),
		hashrate: metrics.NewMeterForced(),
	}
	rxEngine.remote = startRemoteSealer(rxEngine, notify, noverify)
	return rxEngine
}

// ensureMiningReady prépare le Dataset partagé si nécessaire.
// C'est LA fonction clé pour éviter les OOM.
func (r *RandomX) ensureMiningReady(blockNum uint64) (*rx.Dataset, *rx.Cache, error) {
	r.lock.Lock()
	defer r.lock.Unlock()

	seed := SeedHash(blockNum)

	// Si on a déjà le bon dataset pour cette seed, on le retourne direct !
	if bytes.Equal(r.currentKey, seed) && r.rxDataset != nil {
		return r.rxDataset, r.rxCache, nil
	}

	// Sinon, c'est une nouvelle epoch (ou le premier démarrage), on initialise.
	r.config.Log.Info("Initializing shared RandomX Dataset...", "seed", common.Bytes2Hex(seed[:8]))

	// Nettoyage des anciennes ressources
	if r.rxVM != nil {
		r.rxVM.Close()
		r.rxVM = nil
	}
	if r.rxDataset != nil {
		r.rxDataset.Close()
		r.rxDataset = nil
	}
	if r.rxCache != nil {
		r.rxCache.Close()
		r.rxCache = nil
	}

	// 1. Nouveau Cache
	cache, err := rx.NewCache(seed)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to create cache: %v", err)
	}
	r.rxCache = cache

	// 2. Nouveau Dataset (Fast Mode)
	ds, err := rx.NewDataset(rx.FlagDefault)
	if err != nil {
		cache.Close()
		return nil, nil, fmt.Errorf("failed to allocate dataset: %v", err)
	}

	// Initialisation parallèle
	start := time.Now()
	ds.Init(cache, runtime.NumCPU())
	r.config.Log.Info("Shared RandomX Dataset ready 🚀", "elapsed", common.PrettyDuration(time.Since(start)))

	r.rxDataset = ds
	r.currentKey = make([]byte, len(seed))
	copy(r.currentKey, seed)

	return r.rxDataset, r.rxCache, nil
}

func NewTester(notify []string, noverify bool) *RandomX {
	return New(Config{PowMode: ModeTest}, notify, noverify)
}

func NewFaker() *RandomX {
	return &RandomX{
		config: Config{
			PowMode: ModeFake,
			Log:     log.Root(),
		},
	}
}

func (r *RandomX) Close() error {
	r.lock.Lock()
	defer r.lock.Unlock()
	if r.rxVM != nil {
		r.rxVM.Close()
	}
	if r.rxDataset != nil {
		r.rxDataset.Close()
	}
	if r.rxCache != nil {
		r.rxCache.Close()
	}
	return r.StopRemoteSealer()
}

func (r *RandomX) StopRemoteSealer() error {
	r.closeOnce.Do(func() {
		if r.remote == nil {
			return
		}
		close(r.remote.requestExit)
		<-r.remote.exitCh
	})
	return nil
}

func (r *RandomX) Threads() int {
	r.lock.Lock()
	defer r.lock.Unlock()
	return r.threads
}

func (r *RandomX) SetThreads(threads int) {
	r.lock.Lock()
	defer r.lock.Unlock()
	r.threads = threads
	select {
	case r.update <- struct{}{}:
	default:
	}
}

func (r *RandomX) Hashrate() float64 {
	if r.config.PowMode != ModeNormal && r.config.PowMode != ModeTest {
		return r.hashrate.Rate1()
	}
	var res = make(chan uint64, 1)
	select {
	case r.remote.fetchRateCh <- res:
	case <-r.remote.exitCh:
		return r.hashrate.Rate1()
	}
	return r.hashrate.Rate1() + float64(<-res)
}

func (r *RandomX) APIs(chain consensus.ChainHeaderReader) []rpc.API {
	return []rpc.API{
		{
			Namespace: "randomx",
			Service:   &API{r},
		},
	}
}

func SeedHash(block uint64) []byte {
	return seedHash(block)
}

func seedHash(block uint64) []byte {
	epoch := block / epochLength
	seed := make([]byte, 32)
	binary.LittleEndian.PutUint64(seed[:8], epoch)

	hasher := sha3.NewLegacyKeccak256()
	hasher.Write(seed)
	finalSeed := make([]byte, 32)
	hasher.Sum(finalSeed[:0])

	return finalSeed
}