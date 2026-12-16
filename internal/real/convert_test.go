package real

import (
	"reflect"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/gauriiiiiiiiiiii/quorum/internal/raft"
	"github.com/gauriiiiiiiiiiii/quorum/internal/real/raftpb"
)

// fill sets every field to a distinct non-zero value, so the test fails when
// someone adds a field to raft.Message and forgets the wire format.
func fill(v reflect.Value, next *uint64) {
	*next++
	switch v.Kind() {
	case reflect.Struct:
		for i := range v.NumField() {
			fill(v.Field(i), next)
		}
	case reflect.Pointer:
		v.Set(reflect.New(v.Type().Elem()))
		fill(v.Elem(), next)
	case reflect.Slice:
		v.Set(reflect.MakeSlice(v.Type(), 2, 2))
		for i := range v.Len() {
			fill(v.Index(i), next)
		}
	case reflect.Bool:
		v.SetBool(true)
	default:
		v.SetUint(*next)
	}
}

func TestWireFormatCarriesEveryField(t *testing.T) {
	var want raft.Message
	var next uint64
	fill(reflect.ValueOf(&want).Elem(), &next)

	b, err := proto.Marshal(toWire(want))
	if err != nil {
		t.Fatal(err)
	}
	var w raftpb.Message
	if err := proto.Unmarshal(b, &w); err != nil {
		t.Fatal(err)
	}
	if got := fromWire(&w); !reflect.DeepEqual(got, want) {
		t.Errorf("got  %+v\nwant %+v", got, want)
	}
}

func TestWireFormatKeepsNoOps(t *testing.T) {
	want := raft.Message{Type: raft.AppendEntries, Entries: []raft.Entry{{Index: 1, Term: 1}}}
	if got := fromWire(toWire(want)); !reflect.DeepEqual(got, want) {
		t.Errorf("got %+v, want %+v", got, want)
	}
}
