package bansync

import (
	"encoding/binary"
	"errors"
	"math"
	"sort"
	"time"
)

const (
	wireVersionMagic = 0xb1
	wireEventsMagic  = 0xb2
	wireFormat       = 1
)

var errMalformedWire = errors.New("bansync: malformed wire payload")

func encodeVersionVector(version VersionVector) []byte {
	origins := make([]NodeID, 0, len(version))
	for origin := range version {
		origins = append(origins, origin)
	}
	sort.Slice(origins, func(i, j int) bool { return origins[i] < origins[j] })

	data := []byte{wireVersionMagic, wireFormat}
	data = appendUvarint(data, uint64(len(origins)))
	for _, origin := range origins {
		data = appendString(data, string(origin))
		data = appendUvarint(data, version[origin])
	}
	return data
}

func decodeVersionVector(data []byte) (VersionVector, error) {
	reader := wireReader{data: data}
	magic, err := reader.byte()
	if err != nil || magic != wireVersionMagic {
		return nil, errMalformedWire
	}
	format, err := reader.byte()
	if err != nil || format != wireFormat {
		return nil, errMalformedWire
	}
	count, err := reader.uvarint()
	if err != nil {
		return nil, err
	}
	if count > uint64(len(data)) {
		return nil, errMalformedWire
	}
	version := make(VersionVector, count)
	for i := uint64(0); i < count; i++ {
		origin, err := reader.string()
		if err != nil {
			return nil, err
		}
		seq, err := reader.uvarint()
		if err != nil {
			return nil, err
		}
		version[NodeID(origin)] = seq
	}
	if !reader.eof() {
		return nil, errMalformedWire
	}
	return version, nil
}

func encodeEvents(events []Event) []byte {
	data := []byte{wireEventsMagic, wireFormat}
	data = appendUvarint(data, uint64(len(events)))
	for _, event := range events {
		data = appendByte(data, byte(event.Action))
		data = appendString(data, string(event.ID.Origin))
		data = appendUvarint(data, event.ID.Seq)
		data = appendUvarint(data, event.Lamport)
		data = appendString(data, string(event.Player))
		data = appendString(data, event.Reason)
		data = appendTime(data, event.CreatedAt)
		data = appendTime(data, event.ExpiresAt)
		data = appendUvarint(data, uint64(len(event.Evidence)))
		for _, signal := range event.Evidence {
			data = appendString(data, string(signal.Kind))
			data = appendFloat64(data, signal.Confidence)
			data = appendString(data, signal.Detail)
			data = appendTime(data, signal.ObservedAt)
		}
	}
	return data
}

func decodeEvents(data []byte) ([]Event, error) {
	reader := wireReader{data: data}
	magic, err := reader.byte()
	if err != nil || magic != wireEventsMagic {
		return nil, errMalformedWire
	}
	format, err := reader.byte()
	if err != nil || format != wireFormat {
		return nil, errMalformedWire
	}
	count, err := reader.uvarint()
	if err != nil {
		return nil, err
	}
	if count > uint64(len(data)) {
		return nil, errMalformedWire
	}
	events := make([]Event, 0, count)
	for i := uint64(0); i < count; i++ {
		action, err := reader.byte()
		if err != nil {
			return nil, err
		}
		origin, err := reader.string()
		if err != nil {
			return nil, err
		}
		seq, err := reader.uvarint()
		if err != nil {
			return nil, err
		}
		lamport, err := reader.uvarint()
		if err != nil {
			return nil, err
		}
		player, err := reader.string()
		if err != nil {
			return nil, err
		}
		reason, err := reader.string()
		if err != nil {
			return nil, err
		}
		createdAt, err := reader.time()
		if err != nil {
			return nil, err
		}
		expiresAt, err := reader.time()
		if err != nil {
			return nil, err
		}
		evidenceCount, err := reader.uvarint()
		if err != nil {
			return nil, err
		}
		if evidenceCount > uint64(len(data)) {
			return nil, errMalformedWire
		}
		var evidence []Signal
		if evidenceCount > 0 {
			evidence = make([]Signal, 0, evidenceCount)
		}
		for j := uint64(0); j < evidenceCount; j++ {
			kind, err := reader.string()
			if err != nil {
				return nil, err
			}
			confidence, err := reader.float64()
			if err != nil || math.IsNaN(confidence) {
				return nil, errMalformedWire
			}
			detail, err := reader.string()
			if err != nil {
				return nil, err
			}
			observedAt, err := reader.time()
			if err != nil {
				return nil, err
			}
			evidence = append(evidence, Signal{
				Kind:       SignalKind(kind),
				Confidence: clampConfidence(confidence),
				Detail:     detail,
				ObservedAt: observedAt,
			})
		}
		event := Event{
			ID:        EventID{Origin: NodeID(origin), Seq: seq},
			Player:    PlayerID(player),
			Action:    Action(action),
			Reason:    reason,
			Evidence:  evidence,
			Lamport:   lamport,
			CreatedAt: createdAt,
			ExpiresAt: expiresAt,
		}
		if event.ID.Origin == "" || event.ID.Seq == 0 || event.Player == "" || !event.Action.valid() {
			return nil, errMalformedWire
		}
		events = append(events, event)
	}
	if !reader.eof() {
		return nil, errMalformedWire
	}
	return events, nil
}

func appendByte(dst []byte, value byte) []byte {
	return append(dst, value)
}

func appendUvarint(dst []byte, value uint64) []byte {
	var buf [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(buf[:], value)
	return append(dst, buf[:n]...)
}

func appendString(dst []byte, value string) []byte {
	dst = appendUvarint(dst, uint64(len(value)))
	return append(dst, value...)
}

func appendTime(dst []byte, value time.Time) []byte {
	if value.IsZero() {
		return appendUvarint(dst, 0)
	}
	return appendUvarint(dst, uint64(value.UnixNano()+1))
}

func appendFloat64(dst []byte, value float64) []byte {
	var buf [8]byte
	binary.LittleEndian.PutUint64(buf[:], math.Float64bits(value))
	return append(dst, buf[:]...)
}

type wireReader struct {
	data []byte
	pos  int
}

func (r *wireReader) eof() bool {
	return r.pos == len(r.data)
}

func (r *wireReader) byte() (byte, error) {
	if r.pos >= len(r.data) {
		return 0, errMalformedWire
	}
	value := r.data[r.pos]
	r.pos++
	return value, nil
}

func (r *wireReader) uvarint() (uint64, error) {
	value, n := binary.Uvarint(r.data[r.pos:])
	if n <= 0 {
		return 0, errMalformedWire
	}
	r.pos += n
	return value, nil
}

func (r *wireReader) string() (string, error) {
	length, err := r.uvarint()
	if err != nil {
		return "", err
	}
	if length > uint64(len(r.data)-r.pos) {
		return "", errMalformedWire
	}
	value := string(r.data[r.pos : r.pos+int(length)])
	r.pos += int(length)
	return value, nil
}

func (r *wireReader) time() (time.Time, error) {
	encoded, err := r.uvarint()
	if err != nil {
		return time.Time{}, err
	}
	if encoded == 0 {
		return time.Time{}, nil
	}
	return time.Unix(0, int64(encoded-1)), nil
}

func (r *wireReader) float64() (float64, error) {
	if len(r.data)-r.pos < 8 {
		return 0, errMalformedWire
	}
	value := math.Float64frombits(binary.LittleEndian.Uint64(r.data[r.pos : r.pos+8]))
	r.pos += 8
	return value, nil
}
