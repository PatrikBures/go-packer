package packer

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"sync/atomic"
	"time"
)

type Packager struct {
	metadataStore MetadataStore
	dataStore     DataStore

	rotateLock atomicLock
}


type atomicLock struct {
	locked atomic.Bool
}

// returns true if it gained the lock
func (al *atomicLock) TryLock() bool {
	return al.locked.CompareAndSwap(false, true)
}

func (al *atomicLock) Unlock() {
	al.locked.Store(false)
}


func New(ms MetadataStore, ds DataStore) *Packager {
	return &Packager{
		metadataStore: ms,
		dataStore:     ds,
	}
}

func (p *Packager) Init() error {
	if err := p.metadataStore.Init(); err != nil {
		return fmt.Errorf("initializing metadataStore: %w", err)
	}

	if err := p.dataStore.Init(); errors.Is(err, ErrNewPack) {
		newPackID, err := p.metadataStore.AllocatePack()
		if err != nil {
			return fmt.Errorf("allocating pack: %w", err)
		}
		if err := p.dataStore.SwitchPack(newPackID); err != nil {
			return fmt.Errorf("switching pack to %d: %w", newPackID, err)
		}
	} else if err != nil {
		return fmt.Errorf("initializing dataStore: %w", err)
	}

	return nil
}

func (p *Packager) Close() error {
	return errors.Join(p.metadataStore.Close(), p.dataStore.Close())
}

// Puts a pack with a unique id. Returns early if the id already exists in metadataStore.
func (p *Packager) Put(ctx context.Context, id []byte, data []byte) error {
	if exists, err := p.metadataStore.Exists(id); err != nil {
		return fmt.Errorf("checking if chunk already exists: %w", err)
	} else if exists {
		return nil
	}

	if normalizedPackSize := int64(p.dataStore.NormalizePackSize(uint64(len(data)), 1)); p.dataStore.MaxPackSize() < normalizedPackSize {
		return fmt.Errorf("chunk with size %d exceeds pack capacity by %d bytes", len(data), normalizedPackSize-p.dataStore.MaxPackSize())
	}

	var attempt int
	for attempt = 0 ; ; attempt++{

		startPackID := p.dataStore.CurrentPackID()

		var merr error
		ci, err := p.dataStore.Put(data)
		if err == nil {
			if merr = p.metadataStore.Put(id, ci); merr == nil {
				return nil // only exits if dataStore and metadataStore had no errors
			} else if !errors.Is(merr, ErrNewPack) {
				return fmt.Errorf("failed adding chunk to metadata store: %w", merr)
			}
			// metadata says new pack is needed
		} else if !errors.Is(err, ErrNewPack) {
			return fmt.Errorf("failed writing chunk to pack: %w", err)
		}

		// only runs if either DS or MS returned ErrNewPack
		rotated, err := p.rotatePackLocked(startPackID, int64(len(data)))
		if err != nil {
			return fmt.Errorf("rotating to new pack: %w", err)
		}

		if rotated {
			continue
		}
		backoff := min(4<<attempt, 150)
		jitter := rand.IntN(backoff)
		delay := backoff>>1 + jitter

		select {
		case <-time.After(time.Millisecond * time.Duration(delay)):
			continue
		case <-ctx.Done():
			return fmt.Errorf("context done on attempt %d", attempt+1)
		}
	}
}

// Puts a pack with a unique id. Returns early if the id already exists in metadataStore.
func (p *Packager) PutReader(ctx context.Context, id []byte, r io.Reader, size int64) error {
	if exists, err := p.metadataStore.Exists(id); err != nil {
		return fmt.Errorf("checking if chunk already exists: %w", err)
	} else if exists {
		return nil
	}

	if normalizedPackSize := int64(p.dataStore.NormalizePackSize(uint64(size), 1)); p.dataStore.MaxPackSize() < normalizedPackSize {
		return fmt.Errorf("chunk with size %d exceeds pack capacity by %d bytes", size, normalizedPackSize-p.dataStore.MaxPackSize())
	}

	var attempt int
	for attempt = 0 ; ; attempt++{

		startPackID := p.dataStore.CurrentPackID()

		var merr error
		ci, err := p.dataStore.PutReader(r, size)
		if err == nil {
			if merr = p.metadataStore.Put(id, ci); merr == nil {
				return nil // only exits if dataStore and metadataStore had no errors
			} else if !errors.Is(merr, ErrNewPack) {
				return fmt.Errorf("failed adding chunk to metadata store: %w", merr)
			}
			// metadata says new pack is needed
		} else if !errors.Is(err, ErrNewPack) {
			return fmt.Errorf("failed writing chunk to pack: %w", err)
		}

		// only runs if either DS or MS returned ErrNewPack
		rotated, err := p.rotatePackLocked(startPackID, size)
		if err != nil {
			return fmt.Errorf("rotating to new pack: %w", err)
		}

		if rotated {
			continue
		}
		backoff := min(4<<attempt, 150)
		jitter := rand.IntN(backoff)
		delay := backoff>>1 + jitter

		select {
		case <-time.After(time.Millisecond * time.Duration(delay)):
			continue
		case <-ctx.Done():
			return fmt.Errorf("context done on attempt %d", attempt+1)
		}
	}
}

func (p *Packager) rotatePackLocked(startPackID uint64, minSize int64) (bool, error) {

	if !p.rotateLock.TryLock() {
		return false, nil
	}
	defer p.rotateLock.Unlock()

	oldPackID := p.dataStore.CurrentPackID()

	// if the pack has changed, it probably has room for the chunk
	if startPackID != oldPackID {
		return false, nil
	}

	// when a new pack is needed, like when the current one is full,
	// it first checks if there is an existing one it can continue on,
	// otherwise it allocates a new one.
	if err := p.dataStore.SwitchPackExisting(minSize); errors.Is(err, ErrNewPack) {
		newPackID, err := p.metadataStore.AllocatePack()
		if err != nil {
			return false, fmt.Errorf("allocating new pack: %w", err)
		}
		if err := p.dataStore.SwitchPack(newPackID); err != nil {
			return false, fmt.Errorf("switching pack %d: %w", newPackID, err)
		}
	} else if err != nil {
		return false, fmt.Errorf("switching pack to an existing one: %w", err)
	}

	if err := p.metadataStore.MarkCompleted(oldPackID); err != nil {
		return false, fmt.Errorf("marking pack %d as completed: %w", oldPackID, err)
	}
	return true, nil
}

// Gets content of chunk.
func (p *Packager) Get(id []byte, buf []byte) ([]byte, error) {
	ci, err := p.metadataStore.Get(id)
	if err != nil {
		return nil, fmt.Errorf("getting id from metadataStore: %w", err)
	}

	data, err := p.dataStore.Get(ci, buf)
	if err != nil {
		return nil, fmt.Errorf("getting data from dataStore: %w", err)
	}

	return data, nil
}

// Gets reader for chunk.
func (p *Packager) GetReader(id []byte) (io.Reader, error) {
	ci, err := p.metadataStore.Get(id)
	if err != nil {
		return nil, fmt.Errorf("getting id from metadataStore: %w", err)
	}

	r, err := p.dataStore.GetReader(ci)
	if err != nil {
		return nil, fmt.Errorf("getting data from dataStore: %w", err)
	}

	return r, nil
}

// Deletes multiple chunks
func (p *Packager) Delete(ids [][]byte) error {
	return p.metadataStore.Delete(ids)
}

// Get all chunk metadata in provided packs
func (p *Packager) Chunks(packIDs []uint64) ([]ChunkInfo, error) {
	return p.metadataStore.Chunks(packIDs)
}

// Get all chunk ids
func (p *Packager) ChunkIDsAll() ([][]byte, error) {
	return p.metadataStore.ChunkIDsAll()
}

// Get PackInfo for packs. Normalizes pack sizes.
func (p *Packager) PackInfo(packIDs []uint64) (map[uint64]PackInfo, error) {
	packs, err := p.metadataStore.PackInfo(packIDs)
	if err != nil {
		return nil, err
	}
	p.NormalizePacks(packs)
	return packs, nil
}

// Get PackInfo for all packs. Normalizes pack sizes.
func (p *Packager) PackInfoAll() (map[uint64]PackInfo, error) {
	packs, err := p.metadataStore.PackInfoAll()
	if err != nil {
		return nil, err
	}
	p.NormalizePacks(packs)
	return packs, nil
}

func (p *Packager) NormalizePacks(packs map[uint64]PackInfo) {
	for k, v := range packs {
		v.Size = p.dataStore.NormalizePackSize(v.Size, v.ChunkCount)
		packs[k] = v
	}
}

// Gets all packs with their chunks to be relocated to new packs.
// Should be passed to CompactNext in a loop
func (p *Packager) CompactablePackChunks() ([]ChunkInfoWithID, error) {
	packs, err := p.metadataStore.PackInfoAll()
	if err != nil {
		return nil, fmt.Errorf("getting all packs: %w", err)
	}
	if err := p.dataStore.FilterCompactable(packs); err != nil {
		return nil, err
	}

	if len(packs) == 0 {
		return nil, nil
	}

	chunks, err := p.metadataStore.ChunksForPacks(packs)
	if err != nil {
		return nil, fmt.Errorf("getting chunks for each pack: %w", err)
	}
	return chunks, nil
}

// Takes chunks from chunks and if the sizes are enough it creates a new pack with them.
//
// The returned slice should be passed again to this method in a loop.
// It should break out of the loop when CompactInfo.PacksCreated = 0.
func (p *Packager) CompactNext(chunks []ChunkInfoWithID) ([]ChunkInfoWithID, CompactInfo, error) {
	chunksRest, chunksNewPack := p.dataStore.FillNewPack(chunks)
	if chunksNewPack == nil {
		return chunksRest, CompactInfo{}, nil
	}

	newPackID, err := p.metadataStore.AllocatePack()
	if err != nil {
		return nil, CompactInfo{}, fmt.Errorf("allocating new pack: %w", err)
	}

	compInfo, err := p.dataStore.CompactToPack(newPackID, chunksNewPack)
	if err != nil {
		return nil, CompactInfo{}, fmt.Errorf("compacting next pack: %w", err)
	}
	if err := p.metadataStore.PutChunks(chunksNewPack); err != nil {
		if _, derr := p.dataStore.DeletePacks([]uint64{newPackID}); derr != nil {
			return nil, CompactInfo{}, fmt.Errorf("updating chunks failed (%w) and cleanup of pack %d also failed: %w", err, newPackID, derr)
		}
		return nil, CompactInfo{}, fmt.Errorf("updating %d chunks: %w", len(chunksNewPack), err)
	}
	if err := p.metadataStore.MarkCompleted(newPackID); err != nil {
		return nil, CompactInfo{}, fmt.Errorf("marking compacted pack %d as completed: %w", newPackID, err)
	}

	return chunksRest, compInfo, nil
}

// Compacts all chunks using CompactablePackChunks, CompactNext and DeleteUnreferencedPacks
func (p *Packager) Compact() (CompactInfo, error) {
	chunks, err := p.CompactablePackChunks()
	if err != nil {
		return CompactInfo{}, err
	}


	var compInfoAll CompactInfo
	for i := 0; ; i++ {
		newChunks, compInfo, err := p.CompactNext(chunks)
		if err != nil {
			return CompactInfo{}, err
		}
		chunks = newChunks
		if compInfo.PacksCreated == 0 {
			break
		}
		compInfoAll.Merge(compInfo)
	}
	duInfo, err := p.DeleteUnreferencedPacks()
	if err != nil {
		return compInfoAll, err
	}
	compInfoAll.Merge(duInfo)

	return compInfoAll, nil
}

// Returns the packs to be compacted
func (p *Packager) WouldCompact() (map[uint64]PackInfo, error) {
	packs, err := p.metadataStore.PackInfoAll()
	if err != nil {
		return nil, fmt.Errorf("getting all packs: %w", err)
	}
	if err := p.dataStore.FilterCompactable(packs); err != nil {
		return nil, err
	}
	return packs, nil
}

// Deletes packs from dataStore which are not referenced in metadataStore
func (p *Packager) DeleteUnreferencedPacks() (CompactInfo, error) {
	var info CompactInfo
	for {
		packs, err := p.metadataStore.PacksDeleteBatch()
		if err != nil {
			return CompactInfo{}, err
		}
		if len(packs) == 0 {
			break
		}

		bytesRemoved, err := p.dataStore.DeletePacks(packs)
		if err != nil {
			return CompactInfo{}, err
		}

		info.PacksRemoved += len(packs)
		info.PackBytesRemoved += bytesRemoved
	}
	return info, nil
}
