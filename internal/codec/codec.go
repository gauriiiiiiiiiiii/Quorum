// Package codec has the small binary encoding used for log records, commands
// and snapshots. Equal values always encode to equal bytes.
package codec

import (
	"encoding/binary"
	"errors"
)

var errMalformed = errors.New("codec: malformed data")

func AppendUint(b []byte, v uint64) []byte { return binary.AppendUvarint(b, v) }

func AppendBytes(b, v []byte) []byte {
	return append(AppendUint(b, uint64(len(v))), v...)
}

func AppendString(b []byte, v string) []byte {
	return append(AppendUint(b, uint64(len(v))), v...)
}

func AppendBool(b []byte, v bool) []byte {
	if v {
		return append(b, 1)
	}
	return append(b, 0)
}

// Reader decodes values in the order they were appended. After the first
// error every call returns a zero value, so callers check once, with Finish.
type Reader struct {
	rest []byte
	err  error
}

func NewReader(b []byte) *Reader { return &Reader{rest: b} }

func (r *Reader) Uint() uint64 {
	if r.err != nil {
		return 0
	}
	v, n := binary.Uvarint(r.rest)
	if n <= 0 {
		r.err = errMalformed
		return 0
	}
	r.rest = r.rest[n:]
	return v
}

// Bytes returns a slice of the input, not a copy.
func (r *Reader) Bytes() []byte {
	n := r.Uint()
	if r.err != nil {
		return nil
	}
	if n > uint64(len(r.rest)) {
		r.err = errMalformed
		return nil
	}
	v := r.rest[:n:n]
	r.rest = r.rest[n:]
	return v
}

func (r *Reader) String() string { return string(r.Bytes()) }
func (r *Reader) Bool() bool     { return r.Uint() != 0 }

// Finish returns an error if any value was malformed or input is left over.
func (r *Reader) Finish() error {
	if r.err == nil && len(r.rest) > 0 {
		return errMalformed
	}
	return r.err
}

// Failed reports whether a value was malformed. Loops over a decoded count
// need it to stop early.
func (r *Reader) Failed() bool { return r.err != nil }
