package main

import (
	"bytes"
	"encoding/hex"
	"errors"
	"io"
	"net"
	"strings"
	"testing"
	"time"
)

func unhex(t *testing.T, s string) []byte {
	t.Helper()
	p, err := hex.DecodeString(strings.ReplaceAll(s, " ", ""))
	if err != nil {
		t.Fatal(err)
	}
	return p
}
func TestRequestBytes(t *testing.T) {
	got, err := apiVersionsRequest(42)
	if err != nil {
		t.Fatal(err)
	}
	want := unhex(t, "0000000c 0012 0000 0000002a 0002 6331")
	if !bytes.Equal(got, want) || len(got) != 16 {
		t.Fatalf("got %x, want %x", got, want)
	}
	got, err = metadataRequest(43, "orders")
	if err != nil {
		t.Fatal(err)
	}
	want = unhex(t, "00000019 0003 0007 0000002b 0002 6331 00000001 0006 6f7264657273 00")
	if !bytes.Equal(got, want) {
		t.Fatalf("got %x, want %x", got, want)
	}
	if _, err := metadataRequest(1, strings.Repeat("x", 32768)); err == nil {
		t.Fatal("accepted oversized STRING")
	}
}

// Synthetic ApiVersions v0 response in the article. Not captured traffic.
const versionsHex = "0000001c 0000002a 0000 00000003 0001 0004 0012 0003 0000 000d 0012 0000 0004"

func TestApiVersions(t *testing.T) {
	p := unhex(t, versionsHex)
	body, err := readResponse(bytes.NewReader(p), 42)
	if err != nil {
		t.Fatal(err)
	}
	got, err := decodeApiVersions(body)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 3 || got[3] != (apiRange{0, 13}) || got[1] != (apiRange{4, 18}) {
		t.Fatalf("%v", got)
	}
	for n := 0; n < len(body); n++ {
		if _, err := decodeApiVersions(body[:n]); err == nil {
			t.Fatalf("accepted truncated body %d", n)
		}
	}
	for _, bad := range []string{
		"0000 ffffffff", "0000 7fffffff", // invalid counts
		"0000 00000001 0003 0008 0007",                // inverted range
		"0000 00000002 0003 0000 000d 0003 0000 000d", // duplicate key
		"0023 00000000",                               // broker error
	} {
		if _, err := decodeApiVersions(unhex(t, bad)); err == nil {
			t.Fatalf("accepted %s", bad)
		}
	}
	if _, err := decodeApiVersions(append(body, 0)); err == nil {
		t.Fatal("accepted trailing byte")
	}
}

// Independent, literal Metadata v7 body: one broker and orders-0, epoch 8.
// This small decoder fixture is synthetic; the three-broker lab tests real replies.
const metadataHex = "00000000 00000001 00000003 0002 6233 000098b4 ffff ffff 00000001 00000001 0000 0006 6f7264657273 00 00000001 0000 00000000 00000003 00000008 00000001 00000003 00000001 00000003 00000000"

func TestMetadata(t *testing.T) {
	p := unhex(t, metadataHex)
	m, err := decodeMetadata(p)
	if err != nil {
		t.Fatal(err)
	}
	if m.Brokers[3] != "b3:39092" {
		t.Fatalf("%v", m.Brokers)
	}
	part := m.Partitions[topicPartition{"orders", 0}]
	if part.Leader != 3 || part.Epoch != 8 || len(part.ISR) != 1 || part.ISR[0] != 3 {
		t.Fatalf("%+v", part)
	}
	for n := 0; n < len(p); n++ {
		if _, err := decodeMetadata(p[:n]); err == nil {
			t.Fatalf("accepted truncation at %d", n)
		}
	}
	for _, bad := range [][]byte{
		unhex(t, "00000000 ffffffff"), unhex(t, "00000000 7fffffff"),
		append(append([]byte{}, p...), 0),
	} {
		if _, err := decodeMetadata(bad); err == nil {
			t.Fatal("accepted malformed metadata")
		}
	}
	// Make partition leader 4, absent from the broker table.
	q := append([]byte{}, p...)
	q[len(q)-28+3] = 4
	if _, err := decodeMetadata(q); err == nil {
		t.Fatal("accepted unresolved leader")
	}
}

type shortWriter struct {
	bytes.Buffer
	zero bool
	fail bool
}

func (w *shortWriter) Write(p []byte) (int, error) {
	if w.zero {
		return 0, nil
	}
	if w.fail {
		return 0, io.ErrClosedPipe
	}
	if len(p) > 2 {
		p = p[:2]
	}
	return w.Buffer.Write(p)
}

type byteReader struct{ *bytes.Reader }

func (r byteReader) Read(p []byte) (int, error) {
	if len(p) > 1 {
		p = p[:1]
	}
	return r.Reader.Read(p)
}
func TestSocketFraming(t *testing.T) {
	p := unhex(t, versionsHex)
	var w shortWriter
	if err := writeFull(&w, p); err != nil || !bytes.Equal(w.Bytes(), p) {
		t.Fatalf("short writes: %v", err)
	}
	if err := writeFull(&shortWriter{zero: true}, p); !errors.Is(err, io.ErrNoProgress) {
		t.Fatal(err)
	}
	if err := writeFull(&shortWriter{fail: true}, p); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatal(err)
	}
	if _, err := readResponse(byteReader{bytes.NewReader(p)}, 42); err != nil {
		t.Fatal(err)
	}
	if _, err := readResponse(bytes.NewReader(p), 43); err == nil {
		t.Fatal("accepted wrong correlation")
	}
	for n := 0; n < len(p); n++ {
		if _, err := readResponse(bytes.NewReader(p[:n]), 42); err == nil {
			t.Fatalf("accepted truncated frame %d", n)
		}
	}
	for _, prefix := range []string{"ffffffff", "00000003", "00800001", "7fffffff"} {
		if _, err := readResponse(bytes.NewReader(unhex(t, prefix)), 42); err == nil {
			t.Fatalf("accepted length %s", prefix)
		}
	}
	// Read one frame only; bytes for a following frame stay in the stream.
	r := bytes.NewReader(append(append([]byte{}, p...), p...))
	if _, err := readResponse(r, 42); err != nil || r.Len() != len(p) {
		t.Fatalf("frame boundary: %v, %d", err, r.Len())
	}
}
func TestExchangeDeadline(t *testing.T) {
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()
	// The peer never reads, so even a write must be bounded by the deadline.
	_, err := exchange(client, []byte{1}, 42, 20*time.Millisecond)
	var ne net.Error
	if !errors.As(err, &ne) || !ne.Timeout() {
		t.Fatalf("expected timeout, got %v", err)
	}
}
func FuzzDecoders(f *testing.F) {
	f.Add([]byte{0, 0, 0, 0, 0, 0})
	f.Fuzz(func(t *testing.T, p []byte) { _, _ = decodeApiVersions(p); _, _ = decodeMetadata(p) })
}
