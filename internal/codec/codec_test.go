package codec

import "testing"

func TestRoundTrip(t *testing.T) {
	var b []byte
	b = AppendUint(b, 300)
	b = AppendString(b, "hello")
	b = AppendBool(b, true)
	b = AppendBytes(b, nil)

	r := NewReader(b)
	if n, s, ok, empty := r.Uint(), r.String(), r.Bool(), r.Bytes(); n != 300 || s != "hello" || !ok || len(empty) != 0 {
		t.Errorf("got %d %q %v %v", n, s, ok, empty)
	}
	if err := r.Finish(); err != nil {
		t.Error(err)
	}
}

func TestBadInputIsAnError(t *testing.T) {
	full := AppendString(AppendUint(nil, 7), "hello")
	for cut := range full {
		r := NewReader(full[:cut])
		r.Uint()
		_ = r.String()
		if r.Finish() == nil {
			t.Errorf("no error with %d of %d bytes", cut, len(full))
		}
	}
	r := NewReader(append(full, 0))
	r.Uint()
	_ = r.String()
	if r.Finish() == nil {
		t.Error("trailing bytes were accepted")
	}
	r = NewReader(AppendUint(nil, 1<<62)) // a length far beyond the input
	if r.Bytes(); r.Finish() == nil {
		t.Error("a huge length was accepted")
	}
}
