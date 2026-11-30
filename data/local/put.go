package data

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"os"

	"go.pabu.dev/packer"
	"go.pabu.dev/packer/data/local/internal/pulser"
)

type packPack struct {
	f *os.File
	offset int64
	packID uint64
	pulse *pulser.Pulse
}

func (ds *dataStore) Put(data []byte) (packer.ChunkInfo, error) {

	pp, err := ds.allocatePack(int64(len(data)))
	if err != nil {
		return packer.ChunkInfo{}, err
	}

	ds.writePackMu.RLock()
	defer ds.writePackMu.RUnlock()

	ci, err := putChunk(pp.packID, data, pp.f, pp.offset)
	if err != nil {
		return packer.ChunkInfo{}, err
	}

	if ds.packWrite.Dec(pp.packID) && pp.packID != ds.currentPackID {
		if ds.movePackCompleted(pp.packID, pp.f, pp.pulse); err != nil {
			return packer.ChunkInfo{}, fmt.Errorf("closing pack write file: %w", err)
		}
	}

	return ci, nil
}

// Writes data starting at offset to file.
// Prepends the prefix and its data before the chunk.
//
// packID is just used for the returning ChunkInfo.
func putChunk(packID uint64, data []byte, f *os.File, offset int64) (packer.ChunkInfo, error) {
	if len(data) > math.MaxUint32 {
		return packer.ChunkInfo{}, errors.New("data is larger than MaxUint32")
	}

	sizeU32 := uint32(len(data))

	var prefixBytes [prefixLen]byte
	binary.LittleEndian.PutUint32(prefixBytes[:], sizeU32)

	// write size prefix
	if _, err := f.WriteAt(prefixBytes[:], offset); err != nil {
		return packer.ChunkInfo{}, fmt.Errorf("writing size: %w", err)
	}
	// write data
	if _, err := f.WriteAt(data, offset+prefixLen); err != nil {
		return packer.ChunkInfo{}, fmt.Errorf("writing data: %w", err)
	}

	if err := f.Sync(); err != nil {
		return packer.ChunkInfo{}, fmt.Errorf("syncing chunk: %w", err)
	}

	return packer.ChunkInfo{
		PackID: packID,
		Offset: uint64(offset),
		Size:   sizeU32,
	}, nil
}

func (ds *dataStore) allocatePack(size int64) (*packPack, error) {
	if size > math.MaxUint32 {
		return nil, errors.New("data is larger than MaxUint32")
	}

	if size < 0 {
		return nil, errors.New("can not allocate pack with negative size")
	}

	ds.writePackMu.Lock()
	defer ds.writePackMu.Unlock()

	totalSize := size + prefixLen

	if ds.currentPackOffset+totalSize >= ds.maxPackSize {
		return nil, packer.ErrNewPack
	}

	pp := packPack{
		f: ds.currentPackFile,
		offset: ds.currentPackOffset,
		packID: ds.currentPackID,
		pulse: ds.packPulse,
	}

	ds.currentPackOffset += totalSize

	// it is ran within the writePackMu lock, to ensure that
	// antoher routine does not close the file.
	ds.packWrite.Add(pp.packID)

	return &pp, nil
}

func (ds *dataStore) PutReader(r io.Reader, size int64) (packer.ChunkInfo, error) {
	pp, err := ds.allocatePack(size)
	if err != nil {
		return packer.ChunkInfo{}, err
	}

	ds.writePackMu.RLock()
	defer ds.writePackMu.RUnlock()


	sizeU32 := uint32(size)

	var prefixBytes [prefixLen]byte
	binary.LittleEndian.PutUint32(prefixBytes[:], sizeU32)

	// write size prefix
	if _, err := pp.f.WriteAt(prefixBytes[:], pp.offset); err != nil {
		return packer.ChunkInfo{}, fmt.Errorf("writing size: %w", err)
	}
	// write data
	if n, err := io.CopyN(io.NewOffsetWriter(pp.f, pp.offset+prefixLen), r, int64(size)); err != nil {
		return packer.ChunkInfo{}, err
	} else if n != int64(size) {
		return packer.ChunkInfo{}, fmt.Errorf("wrote %d bytes, expected to write %d", n, size)
	}

	if err := pp.f.Sync(); err != nil {
		return packer.ChunkInfo{}, fmt.Errorf("syncing chunk: %w", err)
	}

	if ds.packWrite.Dec(pp.packID) && pp.packID != ds.currentPackID {
		if ds.movePackCompleted(pp.packID, pp.f, pp.pulse); err != nil {
			return packer.ChunkInfo{}, fmt.Errorf("closing pack write file: %w", err)
		}
	}

	return packer.ChunkInfo{
		PackID: pp.packID,
		Offset: uint64(pp.offset),
		Size:   sizeU32,
	}, nil
}


