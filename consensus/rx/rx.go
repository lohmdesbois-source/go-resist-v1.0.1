package rx

/*
#cgo CFLAGS: -I.
// On dit à l'éditeur de liens d'inclure NOTRE librandomx.a locale.
// ${SRCDIR} est une variable magique qui pointe vers le dossier contenant ce fichier rx.go.
// On ajoute -lstdc++ et -lm car le lien statique ne les tire pas automatiquement.
#cgo LDFLAGS: ${SRCDIR}/librandomx.a -lstdc++ -lm
#include <stdlib.h>
#include <stdint.h>

// Définitions manuelles pour éviter de dépendre d'un randomx.h externe si mal installé
#define RANDOMX_HASH_SIZE 32
#define RANDOMX_DATASET_ITEM_SIZE 64

typedef enum {
  RANDOMX_FLAG_DEFAULT = 0,
  RANDOMX_FLAG_LARGE_PAGES = 1,
  RANDOMX_FLAG_HARD_AES = 2,
  RANDOMX_FLAG_FULL_MEM = 4,
  RANDOMX_FLAG_JIT = 8,
  RANDOMX_FLAG_SECURE = 16,
  RANDOMX_FLAG_ARGON2_SSSE3 = 32,
  RANDOMX_FLAG_ARGON2_AVX2 = 64,
  RANDOMX_FLAG_ARGON2 = 96
} randomx_flags;

typedef struct randomx_dataset randomx_dataset;
typedef struct randomx_cache randomx_cache;
typedef struct randomx_vm randomx_vm;

extern randomx_flags randomx_get_flags(void);
extern randomx_cache *randomx_alloc_cache(randomx_flags flags);
extern void randomx_init_cache(randomx_cache *cache, const void *key, size_t keySize);
extern void randomx_release_cache(randomx_cache *cache);
extern randomx_dataset *randomx_alloc_dataset(randomx_flags flags);
extern unsigned long randomx_dataset_item_count(void);
extern void randomx_init_dataset(randomx_dataset *dataset, randomx_cache *cache, unsigned long startItem, unsigned long itemCount);
extern void *randomx_get_dataset_memory(randomx_dataset *dataset);
extern void randomx_release_dataset(randomx_dataset *dataset);
extern randomx_vm *randomx_create_vm(randomx_flags flags, randomx_cache *cache, randomx_dataset *dataset);
extern void randomx_vm_set_cache(randomx_vm *machine, randomx_cache* cache);
extern void randomx_vm_set_dataset(randomx_vm *machine, randomx_dataset *dataset);
extern void randomx_destroy_vm(randomx_vm *machine);
extern void randomx_calculate_hash(randomx_vm *machine, const void *input, size_t inputSize, void *output);

*/
import "C"
import (
	"errors"
	"runtime"
	"sync"
	"unsafe"
)

type Flag int

const (
	FlagDefault Flag = 0
	FlagJIT     Flag = C.RANDOMX_FLAG_JIT
	FlagHardAES Flag = C.RANDOMX_FLAG_HARD_AES
	FlagFullMEM Flag = C.RANDOMX_FLAG_FULL_MEM // Le flag magique pour le mode FAST
)

// --- CACHE ---
type Cache struct {
	ptr *C.randomx_cache
}

func NewCache(key []byte) (*Cache, error) {
	if len(key) == 0 {
		return nil, errors.New("key cannot be empty")
	}
	flags := C.randomx_get_flags()
	// On essaie d'allouer avec JIT si possible pour accélérer l'init
	ptr := C.randomx_alloc_cache(flags | C.RANDOMX_FLAG_JIT)
	if ptr == nil {
		ptr = C.randomx_alloc_cache(flags) // Fallback
	}
	if ptr == nil {
		return nil, errors.New("failed to allocate randomx cache")
	}
	C.randomx_init_cache(ptr, unsafe.Pointer(&key[0]), C.size_t(len(key)))
	return &Cache{ptr: ptr}, nil
}

func (c *Cache) Close() {
	if c.ptr != nil {
		C.randomx_release_cache(c.ptr)
		c.ptr = nil
	}
}

// --- DATASET (Nouveau !) ---
type Dataset struct {
	ptr *C.randomx_dataset
}

func NewDataset(flags Flag) (*Dataset, error) {
	// On ajoute souvent LARGE_PAGES pour la vitesse si dispo sur l'OS, sinon tant pis
	ptr := C.randomx_alloc_dataset(C.randomx_flags(flags) | C.RANDOMX_FLAG_LARGE_PAGES)
	if ptr == nil {
		// Fallback sans large pages
		ptr = C.randomx_alloc_dataset(C.randomx_flags(flags))
	}
	if ptr == nil {
		return nil, errors.New("failed to allocate randomx dataset (need ~2GB RAM)")
	}
	return &Dataset{ptr: ptr}, nil
}

// Count renvoie le nombre d'items dans le dataset
func (d *Dataset) Count() uint64 {
	return uint64(C.randomx_dataset_item_count())
}

// Init initialise le dataset en parallèle (très important pour la vitesse de démarrage)
func (d *Dataset) Init(c *Cache, threads int) {
	if threads <= 0 {
		threads = runtime.NumCPU()
	}
	count := uint64(C.randomx_dataset_item_count())
	var wg sync.WaitGroup
	itemsPerThread := count / uint64(threads)

	for i := 0; i < threads; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			start := uint64(id) * itemsPerThread
			num := itemsPerThread
			if id == threads-1 {
				num = count - start // Le dernier thread prend le reste
			}
			C.randomx_init_dataset(d.ptr, c.ptr, C.ulong(start), C.ulong(num))
		}(i)
	}
	wg.Wait()
}

func (d *Dataset) Close() {
	if d.ptr != nil {
		C.randomx_release_dataset(d.ptr)
		d.ptr = nil
	}
}

// --- VM ---
type VM struct {
	ptr *C.randomx_vm
}

// NewVM mis à jour pour accepter un Dataset optionnel
func NewVM(cache *Cache, dataset *Dataset, flags Flag) (*VM, error) {
	sysFlags := C.randomx_get_flags()
	var dPtr *C.randomx_dataset
	if dataset != nil {
		dPtr = dataset.ptr
	}

	vm := C.randomx_create_vm(sysFlags|C.randomx_flags(flags), cache.ptr, dPtr)
	if vm == nil {
		return nil, errors.New("failed to create randomx vm")
	}
	return &VM{ptr: vm}, nil
}

func (v *VM) Close() {
	if v.ptr != nil {
		C.randomx_destroy_vm(v.ptr)
		v.ptr = nil
	}
}

func (v *VM) CalculateHash(data []byte) []byte {
	hash := make([]byte, C.RANDOMX_HASH_SIZE)
	C.randomx_calculate_hash(v.ptr, unsafe.Pointer(&data[0]), C.size_t(len(data)), unsafe.Pointer(&hash[0]))
	return hash
}