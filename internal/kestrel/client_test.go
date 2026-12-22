package kestrel

import (
	"encoding/binary"
	"hash/crc32"
	"testing"
)

func encode(off uint64, ts int64, key, val string) []byte {
	var body []byte
	body = binary.BigEndian.AppendUint64(body, uint64(ts))
	body = binary.BigEndian.AppendUint32(body, uint32(len(key)))
	body = append(body, key...)
	body = binary.BigEndian.AppendUint32(body, uint32(len(val)))
	body = append(body, val...)
	var out []byte
	out = binary.BigEndian.AppendUint64(out, off)
	out = binary.BigEndian.AppendUint32(out, uint32(len(body)))
	out = binary.BigEndian.AppendUint32(out, crc32.ChecksumIEEE(body))
	return append(out, body...)
}

func TestDecodeRecords(t *testing.T) {
	raw := append(encode(7, 1000, "h1", "a"), encode(8, 1001, "h2", "bb")...)
	recs, err := DecodeRecords(raw)
	if err != nil || len(recs) != 2 {
		t.Fatalf("got %v %v", recs, err)
	}
	if recs[1].Offset != 8 || string(recs[1].Key) != "h2" || string(recs[1].Value) != "bb" || recs[1].Timestamp != 1001 {
		t.Fatalf("bad record %+v", recs[1])
	}
	// A truncated tail is ignored, not an error.
	recs, err = DecodeRecords(raw[:len(raw)-3])
	if err != nil || len(recs) != 1 {
		t.Fatalf("truncated: %v %v", recs, err)
	}
	// Corruption is detected.
	bad := append([]byte(nil), raw...)
	bad[len(bad)-1] ^= 0xff
	if _, err := DecodeRecords(bad); err == nil {
		t.Fatal("expected CRC error")
	}
}

func TestFNV1aMatchesBroker(t *testing.T) {
	// Values from the reference FNV-1a 64 definition.
	if FNV1a("") != 0xcbf29ce484222325 {
		t.Fatal("empty")
	}
	if FNV1a("a") != 0xaf63dc4c8601ec8c {
		t.Fatal("a")
	}
}
