package nodeagent

import (
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"strings"
)

// Read only metadata; tensor weights are never paged in by discovery.
func instanceTrainedContext(path string) (int, error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, err
	}
	defer f.Close()
	stat, err := f.Stat()
	if err != nil {
		return 0, err
	}
	r := &instanceMetadataReader{f: f, size: stat.Size()}
	var magic [4]byte
	if _, err = io.ReadFull(f, magic[:]); err != nil || string(magic[:]) != "GGUF" {
		return 0, fmt.Errorf("invalid GGUF header")
	}
	version, err := r.u32()
	if err != nil || (version != 2 && version != 3) {
		return 0, fmt.Errorf("unsupported GGUF version")
	}
	if _, err = r.u64(); err != nil {
		return 0, err
	}
	count, err := r.u64()
	if err != nil || count > 1000000 {
		return 0, fmt.Errorf("invalid metadata count")
	}
	for i := uint64(0); i < count; i++ {
		key, err := r.str()
		if err != nil {
			return 0, err
		}
		kind, err := r.u32()
		if err != nil {
			return 0, err
		}
		if strings.HasSuffix(key, ".context_length") {
			var n uint64
			if kind == 4 {
				v, e := r.u32()
				n = uint64(v)
				err = e
			} else if kind == 10 {
				n, err = r.u64()
			} else {
				return 0, fmt.Errorf("unsupported context metadata type")
			}
			if err != nil {
				return 0, err
			}
			if n == 0 || n > 1<<30 {
				return 0, fmt.Errorf("invalid trained context")
			}
			return int(n), nil
		}
		if err = r.skip(kind, 0); err != nil {
			return 0, err
		}
	}
	return 0, fmt.Errorf("GGUF trained context unavailable")
}

type instanceMetadataReader struct {
	f    *os.File
	size int64
}

func (r *instanceMetadataReader) u32() (uint32, error) {
	var v uint32
	err := binary.Read(r.f, binary.LittleEndian, &v)
	return v, err
}
func (r *instanceMetadataReader) u64() (uint64, error) {
	var v uint64
	err := binary.Read(r.f, binary.LittleEndian, &v)
	return v, err
}
func (r *instanceMetadataReader) str() (string, error) {
	n, err := r.u64()
	if err != nil {
		return "", err
	}
	if n > 64<<20 {
		return "", fmt.Errorf("metadata string exceeds bound")
	}
	b := make([]byte, int(n))
	_, err = io.ReadFull(r.f, b)
	return string(b), err
}
func (r *instanceMetadataReader) seek(n uint64) error {
	offset, err := r.f.Seek(0, io.SeekCurrent)
	if err != nil {
		return err
	}
	if n > uint64(r.size) || offset > r.size-int64(n) {
		return io.ErrUnexpectedEOF
	}
	_, err = r.f.Seek(int64(n), io.SeekCurrent)
	return err
}
func (r *instanceMetadataReader) skip(kind uint32, depth int) error {
	if depth > 8 {
		return fmt.Errorf("metadata nesting exceeds bound")
	}
	sizes := map[uint32]uint64{0: 1, 1: 1, 2: 2, 3: 2, 4: 4, 5: 4, 6: 4, 7: 1, 10: 8, 11: 8, 12: 8}
	if n := sizes[kind]; n > 0 {
		return r.seek(n)
	}
	switch kind {
	case 8:
		n, err := r.u64()
		if err != nil {
			return err
		}
		return r.seek(n)
	case 9:
		subtype, err := r.u32()
		if err != nil {
			return err
		}
		n, err := r.u64()
		if err != nil {
			return err
		}
		if n > 100000000 {
			return fmt.Errorf("metadata array exceeds bound")
		}
		if size := sizes[subtype]; size > 0 {
			return r.seek(n * size)
		}
		for i := uint64(0); i < n; i++ {
			if err := r.skip(subtype, depth+1); err != nil {
				return err
			}
		}
		return nil
	}
	return fmt.Errorf("unknown metadata type %d", kind)
}
