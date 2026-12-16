package bugs

import "testing"

func TestParse(t *testing.T) {
	if f, err := Parse(""); err != nil || f != (Flags{}) {
		t.Errorf(`Parse("") = %+v, %v; want no bugs`, f, err)
	}
	if _, err := Parse("no-such-bug"); err == nil {
		t.Error("an unknown name was accepted")
	}
	seen := map[Flags]string{{}: "(none)"}
	for _, name := range Names() {
		f, err := Parse(name)
		if err != nil {
			t.Errorf("Parse(%q): %v", name, err)
		}
		if other, dup := seen[f]; dup {
			t.Errorf("%q sets the same flags as %q", name, other)
		}
		seen[f] = name
	}
}
