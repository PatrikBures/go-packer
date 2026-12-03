package metadata

import (
	"encoding/binary"
	"fmt"

	bolt "go.etcd.io/bbolt"
	"go.pabu.dev/packer"
)

func (ms *metadataStore) Get(id []byte) (packer.ChunkInfo, error) {
	var ci packer.ChunkInfo

	if err := ms.db.View(func(tx *bolt.Tx) error {
		bucket := tx.Bucket(bucketChunks)
		if bucket == nil {
			return ErrBucketNotFound
		}

		v := bucket.Get(id)
		if v == nil {
			return fmt.Errorf("%w: metadataStore %x", packer.ErrChunkNotFound, id)
		}

		vci, err := packer.BytesToChunkInfo(v)
		if err != nil {
			return err
		}
		ci = vci

		return nil
	}); err != nil {
		return ci, err
	}

	return ci, nil
}

func (ms *metadataStore) Exists(id []byte) (bool, error) {
	var exists bool

	if err := ms.db.View(func(tx *bolt.Tx) error {
		bc := tx.Bucket(bucketChunks)
		if bc == nil {
			return ErrBucketNotFound
		}

		if bc.Get(id) != nil {
			exists = true
		}

		return nil
	}); err != nil {
		return false, err
	}

	return exists, nil
}


func (ms *metadataStore) SizeOfChunks(ids [][]byte) (int64, error) {
	var size int64

	if err := ms.db.View(func(tx *bolt.Tx) error {
		bc := tx.Bucket(bucketChunks)
		if bc == nil {
			return ErrBucketNotFound
		}
		for _, id := range ids {
			v := bc.Get(id)
			if v == nil {
				return packer.ErrChunkNotFound
			}
			if len(v) < packer.ChunkInfoSize {
				return fmt.Errorf("value too small")
			}
			size += int64(binary.LittleEndian.Uint32(v[packer.CI3Size:packer.ChunkInfoSize]))
		}
		return nil
	}); err != nil {
		return 0, err
	}

	return size, nil
}
