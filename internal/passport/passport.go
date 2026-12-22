// Package passport implements the QR "Resilience Passport": an append-only,
// hash-chained record per house, plus a daily Merkle root over all houses.
//
//	hash_i = SHA-256( prev_hash || house_id || idx || kind || created_at || canonical(body) )
//	hash_0's prev_hash = 64 zeros
//
// Editing any old entry changes its hash, which no longer matches the prev_hash stored
// in the next entry, so /verify finds the exact entry that was tampered with. The daily
// root is published outside the database (e.g. committed to a public git repo), so even
// someone with full database access cannot rewrite history without the published root
// changing.
package passport

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"time"
)

// Genesis is the prev_hash of a house's first entry.
const Genesis = "0000000000000000000000000000000000000000000000000000000000000000"

// Entry is one passport record.
type Entry struct {
	HouseID   string          `json:"house_id"`
	Idx       int             `json:"idx"`
	Kind      string          `json:"kind"`
	Body      json.RawMessage `json:"body"`
	CreatedAt time.Time       `json:"created_at"`
	PrevHash  string          `json:"prev_hash"`
	Hash      string          `json:"hash"`
}

// Kinds that may be recorded.
var Kinds = map[string]bool{"built": true, "inspection": true, "repair": true, "monsoon_summary": true, "note": true}

// Canonical re-encodes JSON with sorted keys and no insignificant whitespace,
// so the same content always hashes the same no matter how it was formatted.
func Canonical(raw []byte) ([]byte, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, err
	}
	var buf bytes.Buffer
	if err := writeCanonical(&buf, v); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func writeCanonical(buf *bytes.Buffer, v any) error {
	switch t := v.(type) {
	case map[string]any:
		keys := make([]string, 0, len(t))
		for k := range t {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		buf.WriteByte('{')
		for i, k := range keys {
			if i > 0 {
				buf.WriteByte(',')
			}
			kb, _ := json.Marshal(k)
			buf.Write(kb)
			buf.WriteByte(':')
			if err := writeCanonical(buf, t[k]); err != nil {
				return err
			}
		}
		buf.WriteByte('}')
	case []any:
		buf.WriteByte('[')
		for i, e := range t {
			if i > 0 {
				buf.WriteByte(',')
			}
			if err := writeCanonical(buf, e); err != nil {
				return err
			}
		}
		buf.WriteByte(']')
	default:
		b, err := json.Marshal(t)
		if err != nil {
			return err
		}
		buf.Write(b)
	}
	return nil
}

// ComputeHash returns the entry's hash from its fields.
func ComputeHash(e *Entry) (string, error) {
	body, err := Canonical(e.Body)
	if err != nil {
		return "", err
	}
	h := sha256.New()
	for _, part := range [][]byte{
		[]byte(e.PrevHash), {0}, []byte(e.HouseID), {0}, []byte(strconv.Itoa(e.Idx)), {0},
		[]byte(e.Kind), {0}, []byte(e.CreatedAt.UTC().Format(time.RFC3339Nano)), {0}, body,
	} {
		h.Write(part)
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

// Next builds the entry that follows prev (nil for the first entry) and seals it.
func Next(house string, prev *Entry, kind string, body json.RawMessage, now time.Time) (*Entry, error) {
	if !Kinds[kind] {
		return nil, fmt.Errorf("unknown kind %q", kind)
	}
	canon, err := Canonical(body)
	if err != nil {
		return nil, fmt.Errorf("body is not valid JSON: %w", err)
	}
	e := &Entry{HouseID: house, Kind: kind, Body: canon, CreatedAt: now.UTC().Truncate(time.Microsecond), PrevHash: Genesis}
	if prev != nil {
		e.Idx = prev.Idx + 1
		e.PrevHash = prev.Hash
	}
	e.Hash, err = ComputeHash(e)
	return e, err
}

// VerifyResult says whether a chain is intact and, if not, where it breaks.
type VerifyResult struct {
	OK       bool   `json:"ok"`
	Entries  int    `json:"entries"`
	BrokenAt int    `json:"broken_at,omitempty"`
	Problem  string `json:"problem,omitempty"`
	Head     string `json:"head,omitempty"`
}

// Verify checks a house's entries (ordered by idx).
func Verify(entries []Entry) VerifyResult {
	prev := Genesis
	for i := range entries {
		e := &entries[i]
		if e.Idx != i {
			return VerifyResult{Entries: len(entries), BrokenAt: e.Idx, Problem: fmt.Sprintf("entry %d is missing", i)}
		}
		if e.PrevHash != prev {
			return VerifyResult{Entries: len(entries), BrokenAt: e.Idx, Problem: "prev_hash does not match the previous entry"}
		}
		h, err := ComputeHash(e)
		if err != nil || h != e.Hash {
			return VerifyResult{Entries: len(entries), BrokenAt: e.Idx, Problem: "content does not match its hash (entry was edited)"}
		}
		prev = e.Hash
	}
	return VerifyResult{OK: true, Entries: len(entries), Head: prev}
}

// MerkleRoot computes a SHA-256 Merkle root over leaves "house_id:head_hash",
// sorted by house id. An odd node is promoted unchanged to the next level.
func MerkleRoot(heads map[string]string) string {
	if len(heads) == 0 {
		return ""
	}
	ids := make([]string, 0, len(heads))
	for id := range heads {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	level := make([][]byte, len(ids))
	for i, id := range ids {
		h := sha256.New()
		h.Write([]byte{0x00}) // leaf prefix, guards against second-preimage tricks
		h.Write([]byte(id + ":" + heads[id]))
		level[i] = h.Sum(nil)
	}
	for len(level) > 1 {
		var next [][]byte
		for i := 0; i < len(level); i += 2 {
			if i+1 == len(level) {
				next = append(next, level[i])
				continue
			}
			h := sha256.New()
			h.Write([]byte{0x01})
			h.Write(level[i])
			h.Write(level[i+1])
			next = append(next, h.Sum(nil))
		}
		level = next
	}
	return hex.EncodeToString(level[0])
}
