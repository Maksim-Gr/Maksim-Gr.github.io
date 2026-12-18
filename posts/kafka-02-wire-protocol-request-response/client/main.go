// An educational plaintext Kafka discovery client. No third-party dependencies.
package main

import (
	"bytes"
	"encoding/binary"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"net"
	"os"
	"sort"
	"strconv"
	"time"
)

const maxFrame = 8 << 20 // An explicit educational-client limit, not a Kafka limit.
var be = binary.BigEndian

// encoder only writes bounded in-memory primitives; bytes.Buffer writes cannot fail.
type encoder struct{ bytes.Buffer }

func (e *encoder) i16(v int16) { _ = binary.Write(&e.Buffer, be, v) }
func (e *encoder) i32(v int32) { _ = binary.Write(&e.Buffer, be, v) }
func (e *encoder) str(v string) error {
	if len(v) > math.MaxInt16 {
		return errors.New("string exceeds INT16 length")
	}
	e.i16(int16(len(v)))
	e.WriteString(v)
	return nil
}

// Header v1: key, version, correlation, nullable STRING client ID (non-null here).
func request(key, version int16, correlation int32, clientID string, body []byte) ([]byte, error) {
	var e encoder
	e.i16(key)
	e.i16(version)
	e.i32(correlation)
	if err := e.str(clientID); err != nil {
		return nil, err
	}
	e.Write(body)
	if e.Len() > maxFrame {
		return nil, errors.New("request too large")
	}
	var out encoder
	out.i32(int32(e.Len()))
	out.Write(e.Bytes())
	return out.Bytes(), nil
}
func apiVersionsRequest(correlation int32) ([]byte, error) {
	return request(18, 0, correlation, "c1", nil)
}
func metadataRequest(correlation int32, topic string) ([]byte, error) {
	var body encoder
	body.i32(1)
	if err := body.str(topic); err != nil {
		return nil, err
	}
	body.WriteByte(0) // AllowAutoTopicCreation=false; Metadata v7.
	return request(3, 7, correlation, "c1", body.Bytes())
}

func writeFull(w io.Writer, p []byte) error {
	for len(p) > 0 {
		n, err := w.Write(p)
		if n < 0 || n > len(p) {
			return errors.New("invalid write count")
		}
		p = p[n:]
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrNoProgress
		}
	}
	return nil
}
func readResponse(r io.Reader, correlation int32) ([]byte, error) {
	var prefix [4]byte
	if _, err := io.ReadFull(r, prefix[:]); err != nil {
		return nil, err
	}
	n := int32(be.Uint32(prefix[:]))
	if n < 4 || n > maxFrame {
		return nil, fmt.Errorf("invalid response size %d", n)
	}
	p := make([]byte, int(n))
	if _, err := io.ReadFull(r, p); err != nil {
		return nil, err
	}
	if got := int32(be.Uint32(p[:4])); got != correlation {
		return nil, fmt.Errorf("correlation mismatch: got %d, want %d", got, correlation)
	}
	return p[4:], nil // Response header v0 has no tags.
}
func exchange(c net.Conn, packet []byte, correlation int32, timeout time.Duration) ([]byte, error) {
	if err := c.SetDeadline(time.Now().Add(timeout)); err != nil {
		return nil, err
	}
	if err := writeFull(c, packet); err != nil {
		return nil, err
	}
	return readResponse(c, correlation)
}

// Sticky errors let the decoder keep field order visible. Every allocation is
// bounded by remaining frame bytes; malformed input cannot drive an unbounded loop.
type decoder struct {
	*bytes.Reader
	err error
}

func newDecoder(p []byte) *decoder { return &decoder{Reader: bytes.NewReader(p)} }
func (d *decoder) read(v any) {
	if d.err == nil {
		d.err = binary.Read(d.Reader, be, v)
	}
}
func (d *decoder) i16() (v int16) { d.read(&v); return }
func (d *decoder) i32() (v int32) { d.read(&v); return }
func (d *decoder) boolean() bool {
	var v uint8
	d.read(&v)
	if d.err == nil && v > 1 {
		d.err = errors.New("invalid BOOL")
	}
	return v == 1
}
func (d *decoder) str(nullable bool) string {
	n := d.i16()
	if d.err != nil {
		return ""
	}
	if n == -1 && nullable {
		return ""
	} // Null rack/cluster ID not used in routing.
	if n < 0 || int(n) > d.Len() {
		d.err = errors.New("invalid STRING length")
		return ""
	}
	p := make([]byte, int(n))
	_, d.err = io.ReadFull(d.Reader, p)
	return string(p)
}
func (d *decoder) count(minElementBytes int) int {
	n := d.i32()
	if d.err != nil {
		return 0
	}
	if n < 0 || int64(n) > int64(d.Len()/minElementBytes) {
		d.err = errors.New("invalid ARRAY count")
		return 0
	}
	return int(n)
}
func (d *decoder) ids() []int32 {
	n := d.count(4)
	out := make([]int32, 0, n)
	for i := 0; i < n; i++ {
		out = append(out, d.i32())
	}
	return out
}
func (d *decoder) done() error {
	if d.err != nil {
		return d.err
	}
	if d.Len() != 0 {
		return fmt.Errorf("%d trailing bytes", d.Len())
	}
	return nil
}

type apiRange struct{ Min, Max int16 }

func decodeApiVersions(p []byte) (map[int16]apiRange, error) {
	d := newDecoder(p)
	code := d.i16()
	if code != 0 {
		return nil, fmt.Errorf("ApiVersions error %d", code)
	}
	n := d.count(6)
	ranges := make(map[int16]apiRange, n)
	for i := 0; i < n; i++ {
		key, min, max := d.i16(), d.i16(), d.i16()
		if min < 0 || min > max {
			return nil, errors.New("invalid API range")
		}
		if _, ok := ranges[key]; ok {
			return nil, errors.New("duplicate API key")
		}
		ranges[key] = apiRange{min, max}
	}
	if err := d.done(); err != nil {
		return nil, err
	}
	return ranges, nil
}

type topicPartition struct {
	Topic     string
	Partition int32
}
type partition struct {
	Leader, Epoch          int32
	Replicas, ISR, Offline []int32
}
type metadata struct {
	Brokers    map[int32]string
	Partitions map[topicPartition]partition
}

func decodeMetadata(p []byte) (metadata, error) {
	d := newDecoder(p)
	m := metadata{Brokers: map[int32]string{}, Partitions: map[topicPartition]partition{}}
	_ = d.i32() // ThrottleTimeMs
	nb := d.count(10)
	for i := 0; i < nb; i++ {
		id, host, port := d.i32(), d.str(false), d.i32()
		_ = d.str(true) // Rack
		if d.err == nil && (id < 0 || host == "" || port < 1 || port > 65535) {
			d.err = errors.New("invalid broker")
		}
		if _, ok := m.Brokers[id]; ok {
			d.err = errors.New("duplicate broker")
		}
		m.Brokers[id] = net.JoinHostPort(host, strconv.Itoa(int(port)))
	}
	_ = d.str(true) // ClusterId
	_ = d.i32()     // ControllerId; not a data routing target.
	nt := d.count(9)
	for i := 0; i < nt; i++ {
		code, name := d.i16(), d.str(false)
		_ = d.boolean() // IsInternal
		if code != 0 {
			return m, fmt.Errorf("topic %q error %d", name, code)
		}
		np := d.count(26)
		for j := 0; j < np; j++ {
			code, id, leader, epoch := d.i16(), d.i32(), d.i32(), d.i32()
			replicas, isr, offline := d.ids(), d.ids(), d.ids()
			if code != 0 {
				return m, fmt.Errorf("%s-%d error %d", name, id, code)
			}
			tp := topicPartition{name, id}
			if _, ok := m.Partitions[tp]; ok {
				return m, errors.New("duplicate partition")
			}
			m.Partitions[tp] = partition{leader, epoch, replicas, isr, offline}
		}
	}
	if err := d.done(); err != nil {
		return m, err
	}
	for tp, part := range m.Partitions {
		if _, ok := m.Brokers[part.Leader]; !ok {
			return m, fmt.Errorf("%v has unresolved leader %d", tp, part.Leader)
		}
	}
	return m, nil
}

func discover(address, topic string, timeout time.Duration) (metadata, error) {
	c, err := net.DialTimeout("tcp", address, timeout)
	if err != nil {
		return metadata{}, err
	}
	defer c.Close()
	req, err := apiVersionsRequest(42)
	if err != nil {
		return metadata{}, err
	}
	fmt.Printf("%s ApiVersions v0 request: % X\n", address, req)
	body, err := exchange(c, req, 42, timeout)
	if err != nil {
		return metadata{}, err
	}
	ranges, err := decodeApiVersions(body)
	if err != nil {
		return metadata{}, err
	}
	supported, ok := ranges[3]
	if !ok || supported.Min > 7 || supported.Max < 7 {
		return metadata{}, errors.New("broker does not support Metadata v7")
	}
	fmt.Printf("%s Metadata supported: %d..%d; selecting v7\n", address, supported.Min, supported.Max)
	req, err = metadataRequest(43, topic)
	if err != nil {
		return metadata{}, err
	}
	body, err = exchange(c, req, 43, timeout)
	if err != nil {
		return metadata{}, err
	}
	return decodeMetadata(body)
}
func run() error {
	bootstrap := flag.String("bootstrap", "127.0.0.1:19092", "one reachable bootstrap endpoint")
	topic := flag.String("topic", "orders", "existing topic")
	timeout := flag.Duration("timeout", 5*time.Second, "deadline per connection/exchange")
	flag.Parse()
	if *timeout <= 0 {
		return errors.New("timeout must be positive")
	}
	m, err := discover(*bootstrap, *topic, *timeout)
	if err != nil {
		return err
	}
	ids := make([]int, 0, len(m.Brokers))
	for id := range m.Brokers {
		ids = append(ids, int(id))
	}
	sort.Ints(ids)
	for _, id := range ids {
		fmt.Printf("broker %d -> %s\n", id, m.Brokers[int32(id)])
	}
	tps := make([]topicPartition, 0, len(m.Partitions))
	for tp := range m.Partitions {
		tps = append(tps, tp)
	}
	sort.Slice(tps, func(i, j int) bool {
		if tps[i].Topic != tps[j].Topic {
			return tps[i].Topic < tps[j].Topic
		}
		return tps[i].Partition < tps[j].Partition
	})
	for _, tp := range tps {
		p := m.Partitions[tp]
		fmt.Printf("%s-%d -> broker %d epoch %d replicas %v ISR %v\n", tp.Topic, tp.Partition, p.Leader, p.Epoch, p.Replicas, p.ISR)
	}
	// Verify actual advertised endpoints, not just the bootstrap address.
	for _, id := range ids {
		address := m.Brokers[int32(id)]
		if _, err := discover(address, *topic, *timeout); err != nil {
			return fmt.Errorf("advertised broker %d: %w", id, err)
		}
	}
	return nil
}
func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
