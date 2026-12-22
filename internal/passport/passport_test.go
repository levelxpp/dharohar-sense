package passport

import (
	"encoding/json"
	"testing"
	"time"
)

func chain(t *testing.T) []Entry {
	now := time.Date(2027, 1, 5, 10, 0, 0, 0, time.UTC)
	var out []Entry
	var prev *Entry
	for i, b := range []string{`{"design":"DFH-1","plinth_cm":110}`, `{"by":"field-eng-7","ok":true}`, `{"part":"bamboo post","cost_inr":1800}`} {
		kind := []string{"built", "inspection", "repair"}[i]
		e, err := Next("MAJ-V01-0001", prev, kind, json.RawMessage(b), now.Add(time.Duration(i)*time.Hour))
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, *e)
		prev = e
	}
	return out
}

func TestVerifyIntact(t *testing.T) {
	if r := Verify(chain(t)); !r.OK || r.Entries != 3 {
		t.Fatalf("%+v", r)
	}
}

func TestCanonicalIgnoresFormatting(t *testing.T) {
	a, _ := Canonical([]byte(`{"b":1, "a":[1,2,{"z":true,"y":null}]}`))
	b, _ := Canonical([]byte("{\n \"a\": [1, 2, {\"y\": null, \"z\": true}],\n \"b\": 1\n}"))
	if string(a) != string(b) {
		t.Fatalf("%s != %s", a, b)
	}
}

func TestDetectsEdit(t *testing.T) {
	c := chain(t)
	c[1].Body = json.RawMessage(`{"by":"field-eng-7","ok":false}`) // someone hides a failed inspection
	r := Verify(c)
	if r.OK || r.BrokenAt != 1 {
		t.Fatalf("%+v", r)
	}
}

func TestDetectsRehash(t *testing.T) {
	// Editing an entry AND recomputing its hash still breaks the next link.
	c := chain(t)
	c[1].Body = json.RawMessage(`{"by":"field-eng-7","ok":false}`)
	c[1].Hash, _ = ComputeHash(&c[1])
	r := Verify(c)
	if r.OK || r.BrokenAt != 2 {
		t.Fatalf("%+v", r)
	}
}

func TestDetectsDeletion(t *testing.T) {
	c := chain(t)
	c = append(c[:1], c[2:]...)
	if r := Verify(c); r.OK {
		t.Fatalf("%+v", r)
	}
}

func TestMerkleRoot(t *testing.T) {
	a := MerkleRoot(map[string]string{"h1": "aa", "h2": "bb", "h3": "cc"})
	b := MerkleRoot(map[string]string{"h3": "cc", "h1": "aa", "h2": "bb"})
	c := MerkleRoot(map[string]string{"h1": "aa", "h2": "bX", "h3": "cc"})
	if a != b || a == c || len(a) != 64 {
		t.Fatalf("%s %s %s", a, b, c)
	}
}
