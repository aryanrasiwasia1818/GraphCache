package disklog

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"

	"graphcache/internal/model"
)

// Record framing:
//
//	[u32 payloadLen][u32 crc32(payload)][payload]
//
// payload:
//
//	[u8 op] followed by op-specific fields; integers are little-endian,
//	strings and maps are length-prefixed.
//
// A CRC per record lets recovery detect a torn tail write (process killed
// mid-append) and truncate the log to the last consistent record instead
// of refusing to start.

type opCode uint8

const (
	opObjectPut opCode = iota + 1
	opObjectDelete
	opAssocPut
	opAssocDelete
)

var errCorrupt = errors.New("disklog: corrupt record")

const maxRecordSize = 16 << 20 // 16 MiB sanity bound

// record is the union of everything a WAL entry can carry.
type record struct {
	op    opCode
	obj   model.Object
	objID model.ObjectID
	assoc model.Assoc
	id1   model.ObjectID
	atype model.AssocType
	id2   model.ObjectID
}

// --- encoding ---

type encoder struct{ buf []byte }

func (e *encoder) reset()       { e.buf = e.buf[:0] }
func (e *encoder) u8(v uint8)   { e.buf = append(e.buf, v) }
func (e *encoder) u64(v uint64) { e.buf = binary.LittleEndian.AppendUint64(e.buf, v) }
func (e *encoder) i64(v int64)  { e.u64(uint64(v)) }
func (e *encoder) str(s string) {
	if len(s) > math.MaxUint16 {
		s = s[:math.MaxUint16]
	}
	e.buf = binary.LittleEndian.AppendUint16(e.buf, uint16(len(s)))
	e.buf = append(e.buf, s...)
}

func (e *encoder) kv(m map[string]string) {
	e.buf = binary.LittleEndian.AppendUint16(e.buf, uint16(len(m)))
	for k, v := range m {
		e.str(k)
		e.str(v)
	}
}

func (e *encoder) encode(r record) []byte {
	e.reset()
	e.u8(uint8(r.op))
	switch r.op {
	case opObjectPut:
		e.u64(uint64(r.obj.ID))
		e.str(string(r.obj.Type))
		e.i64(r.obj.CreatedAt)
		e.i64(r.obj.UpdatedAt)
		e.kv(r.obj.Data)
	case opObjectDelete:
		e.u64(uint64(r.objID))
	case opAssocPut:
		e.u64(uint64(r.assoc.ID1))
		e.str(string(r.assoc.Type))
		e.u64(uint64(r.assoc.ID2))
		e.i64(r.assoc.Time)
		e.kv(r.assoc.Data)
	case opAssocDelete:
		e.u64(uint64(r.id1))
		e.str(string(r.atype))
		e.u64(uint64(r.id2))
	}
	return e.buf
}

// writeFramed writes one framed record to w.
func writeFramed(w io.Writer, payload []byte) error {
	var hdr [8]byte
	binary.LittleEndian.PutUint32(hdr[0:4], uint32(len(payload)))
	binary.LittleEndian.PutUint32(hdr[4:8], crc32.ChecksumIEEE(payload))
	if _, err := w.Write(hdr[:]); err != nil {
		return err
	}
	_, err := w.Write(payload)
	return err
}

// --- decoding ---

type decoder struct {
	buf []byte
	off int
}

func (d *decoder) u8() (uint8, error) {
	if d.off+1 > len(d.buf) {
		return 0, errCorrupt
	}
	v := d.buf[d.off]
	d.off++
	return v, nil
}

func (d *decoder) u64() (uint64, error) {
	if d.off+8 > len(d.buf) {
		return 0, errCorrupt
	}
	v := binary.LittleEndian.Uint64(d.buf[d.off:])
	d.off += 8
	return v, nil
}

func (d *decoder) i64() (int64, error) {
	v, err := d.u64()
	return int64(v), err
}

func (d *decoder) str() (string, error) {
	if d.off+2 > len(d.buf) {
		return "", errCorrupt
	}
	n := int(binary.LittleEndian.Uint16(d.buf[d.off:]))
	d.off += 2
	if d.off+n > len(d.buf) {
		return "", errCorrupt
	}
	s := string(d.buf[d.off : d.off+n])
	d.off += n
	return s, nil
}

func (d *decoder) kv() (map[string]string, error) {
	if d.off+2 > len(d.buf) {
		return nil, errCorrupt
	}
	n := int(binary.LittleEndian.Uint16(d.buf[d.off:]))
	d.off += 2
	if n == 0 {
		return nil, nil
	}
	m := make(map[string]string, n)
	for i := 0; i < n; i++ {
		k, err := d.str()
		if err != nil {
			return nil, err
		}
		v, err := d.str()
		if err != nil {
			return nil, err
		}
		m[k] = v
	}
	return m, nil
}

func decodeRecord(payload []byte) (record, error) {
	d := decoder{buf: payload}
	op, err := d.u8()
	if err != nil {
		return record{}, err
	}
	r := record{op: opCode(op)}
	switch r.op {
	case opObjectPut:
		id, err := d.u64()
		if err != nil {
			return r, err
		}
		typ, err := d.str()
		if err != nil {
			return r, err
		}
		created, err := d.i64()
		if err != nil {
			return r, err
		}
		updated, err := d.i64()
		if err != nil {
			return r, err
		}
		data, err := d.kv()
		if err != nil {
			return r, err
		}
		r.obj = model.Object{ID: model.ObjectID(id), Type: model.ObjectType(typ), CreatedAt: created, UpdatedAt: updated, Data: data}
	case opObjectDelete:
		id, err := d.u64()
		if err != nil {
			return r, err
		}
		r.objID = model.ObjectID(id)
	case opAssocPut:
		id1, err := d.u64()
		if err != nil {
			return r, err
		}
		typ, err := d.str()
		if err != nil {
			return r, err
		}
		id2, err := d.u64()
		if err != nil {
			return r, err
		}
		t, err := d.i64()
		if err != nil {
			return r, err
		}
		data, err := d.kv()
		if err != nil {
			return r, err
		}
		r.assoc = model.Assoc{ID1: model.ObjectID(id1), Type: model.AssocType(typ), ID2: model.ObjectID(id2), Time: t, Data: data}
	case opAssocDelete:
		id1, err := d.u64()
		if err != nil {
			return r, err
		}
		typ, err := d.str()
		if err != nil {
			return r, err
		}
		id2, err := d.u64()
		if err != nil {
			return r, err
		}
		r.id1, r.atype, r.id2 = model.ObjectID(id1), model.AssocType(typ), model.ObjectID(id2)
	default:
		return r, fmt.Errorf("%w: unknown op %d", errCorrupt, op)
	}
	return r, nil
}

// readFramed reads the next framed record. It returns io.EOF on a clean
// end and errCorrupt (wrapped) on a torn/damaged record.
func readFramed(br *bufio.Reader) ([]byte, error) {
	var hdr [8]byte
	if _, err := io.ReadFull(br, hdr[:]); err != nil {
		if errors.Is(err, io.ErrUnexpectedEOF) {
			return nil, errCorrupt
		}
		return nil, err // io.EOF for clean end
	}
	n := binary.LittleEndian.Uint32(hdr[0:4])
	sum := binary.LittleEndian.Uint32(hdr[4:8])
	if n > maxRecordSize {
		return nil, errCorrupt
	}
	payload := make([]byte, n)
	if _, err := io.ReadFull(br, payload); err != nil {
		return nil, errCorrupt
	}
	if crc32.ChecksumIEEE(payload) != sum {
		return nil, errCorrupt
	}
	return payload, nil
}
