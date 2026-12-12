package anet

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
)

// Configurable framing constants.
const (
	// DefaultHeaderSize is the default correlation/message header size in bytes.
	// It matches v1.0.0 framing and the Thales payShield 9000 default (04).
	DefaultHeaderSize = 4

	// MaxHeaderSize is the maximum supported fixed header size in bytes.
	// It matches the Thales payShield 9000 v3.4 Host Programmer's Manual (1-255).
	MaxHeaderSize = 255

	// NoHeader disables the correlation/message header (0 bytes on the wire),
	// selecting raw [Length][Payload] framing. Use this sentinel explicitly
	// because a zero FrameConfig.HeaderSize defaults to DefaultHeaderSize (4)
	// for backward compatibility.
	NoHeader = -1

	// defaultMaxBinary4MessageSize caps LengthBinary4 frames when
	// FrameConfig.MaxMessageSize is zero so a malformed or hostile 4-byte
	// length prefix cannot trigger an unbounded allocation.
	defaultMaxBinary4MessageSize = 16 * 1024 * 1024

	maxBinary2MessageSize = (1 << 16) - 1
	maxASCII4MessageSize  = 9999
	maxBinary4MessageSize = math.MaxInt32

	maxLengthPrefixSize = 4
	maxDecimalDigits    = 19
	hexDigits           = "0123456789ABCDEF"
)

// ErrInvalidFrameConfig indicates that a FrameConfig (or its combination with
// BrokerConfig/ServerConfig options, such as Multiplex with NoHeader) is invalid.
var ErrInvalidFrameConfig = errors.New("invalid frame config")

// LengthEncoding selects the wire format of the transport length prefix.
type LengthEncoding uint8

const (
	// LengthBinary2 encodes the frame body length as a 2-byte big-endian
	// unsigned integer (max 65535 bytes). Default; matches anet v1.0.0 and
	// Thales payShield 9000 TCP/IP framing.
	LengthBinary2 LengthEncoding = iota

	// LengthBinary4 encodes the frame body length as a 4-byte big-endian
	// unsigned integer.
	LengthBinary4

	// LengthASCII4 encodes the frame body length as 4 zero-padded ASCII
	// decimal digits ("0000".."9999", max 9999 bytes).
	LengthASCII4
)

// String returns a human-readable name for the length encoding.
func (enc LengthEncoding) String() string {
	switch enc {
	case LengthBinary2:
		return "binary2"
	case LengthBinary4:
		return "binary4"
	case LengthASCII4:
		return "ascii4"
	default:
		return fmt.Sprintf("LengthEncoding(%d)", uint8(enc))
	}
}

// Size returns the wire size in bytes of the length prefix (2 or 4).
// Returns 0 for unrecognized encodings.
func (enc LengthEncoding) Size() int {
	switch enc {
	case LengthBinary2:
		return 2
	case LengthBinary4, LengthASCII4:
		return 4
	default:
		return 0
	}
}

// wireMax returns the hard upper bound representable by enc on the wire.
func (enc LengthEncoding) wireMax() int {
	switch enc {
	case LengthBinary2:
		return maxBinary2MessageSize
	case LengthBinary4:
		return maxBinary4MessageSize
	case LengthASCII4:
		return maxASCII4MessageSize
	default:
		return 0
	}
}

// defaultMax returns the default MaxMessageSize when FrameConfig.MaxMessageSize is 0.
func (enc LengthEncoding) defaultMax() int {
	switch enc {
	case LengthBinary2:
		return maxBinary2MessageSize
	case LengthBinary4:
		return defaultMaxBinary4MessageSize
	case LengthASCII4:
		return maxASCII4MessageSize
	default:
		return 0
	}
}

// PutLength encodes payloadLen into dst (whose length must be at least enc.Size()).
func (enc LengthEncoding) PutLength(dst []byte, payloadLen int) error {
	if payloadLen < 0 {
		return ErrInvalidMsgLength
	}
	switch enc {
	case LengthBinary2:
		if payloadLen > maxBinary2MessageSize {
			return ErrMaxLenExceeded
		}
		if len(dst) < 2 {
			return ErrInvalidMsgLength
		}
		binary.BigEndian.PutUint16(dst[:2], uint16(payloadLen))
		return nil
	case LengthBinary4:
		if payloadLen > maxBinary4MessageSize {
			return ErrMaxLenExceeded
		}
		if len(dst) < 4 {
			return ErrInvalidMsgLength
		}
		binary.BigEndian.PutUint32(dst[:4], uint32(payloadLen))
		return nil
	case LengthASCII4:
		if payloadLen > maxASCII4MessageSize {
			return ErrMaxLenExceeded
		}
		if len(dst) < 4 {
			return ErrInvalidMsgLength
		}
		dst[0] = byte('0' + (payloadLen/1000)%10)
		dst[1] = byte('0' + (payloadLen/100)%10)
		dst[2] = byte('0' + (payloadLen/10)%10)
		dst[3] = byte('0' + payloadLen%10)
		return nil
	default:
		return fmt.Errorf("%w: unsupported length encoding %v", ErrInvalidFrameConfig, enc)
	}
}

// AppendLength appends the encoded length prefix for payloadLen to dst.
func (enc LengthEncoding) AppendLength(dst []byte, payloadLen int) ([]byte, error) {
	if payloadLen < 0 {
		return dst, ErrInvalidMsgLength
	}
	switch enc {
	case LengthBinary2:
		if payloadLen > maxBinary2MessageSize {
			return dst, ErrMaxLenExceeded
		}
		return append(dst, byte(payloadLen>>8), byte(payloadLen)), nil
	case LengthBinary4:
		if payloadLen > maxBinary4MessageSize {
			return dst, ErrMaxLenExceeded
		}
		return append(dst,
			byte(payloadLen>>24),
			byte(payloadLen>>16),
			byte(payloadLen>>8),
			byte(payloadLen),
		), nil
	case LengthASCII4:
		if payloadLen > maxASCII4MessageSize {
			return dst, ErrMaxLenExceeded
		}
		return append(dst,
			byte('0'+(payloadLen/1000)%10),
			byte('0'+(payloadLen/100)%10),
			byte('0'+(payloadLen/10)%10),
			byte('0'+payloadLen%10),
		), nil
	default:
		return dst, fmt.Errorf("%w: unsupported length encoding %v", ErrInvalidFrameConfig, enc)
	}
}

// DecodeLength decodes a length prefix from hdr (which must have length enc.Size()).
func (enc LengthEncoding) DecodeLength(hdr []byte) (int, error) {
	switch enc {
	case LengthBinary2:
		if len(hdr) != 2 {
			return 0, ErrInvalidMsgLength
		}
		return int(binary.BigEndian.Uint16(hdr)), nil
	case LengthBinary4:
		if len(hdr) != 4 {
			return 0, ErrInvalidMsgLength
		}
		v := binary.BigEndian.Uint32(hdr)
		if v > maxBinary4MessageSize {
			return 0, ErrMaxLenExceeded
		}
		return int(v), nil
	case LengthASCII4:
		if len(hdr) != 4 {
			return 0, ErrInvalidMsgLength
		}
		var n int
		for i := 0; i < 4; i++ {
			c := hdr[i]
			if c < '0' || c > '9' {
				return 0, ErrInvalidMsgLength
			}
			n = n*10 + int(c-'0')
		}
		return n, nil
	default:
		return 0, fmt.Errorf("%w: unsupported length encoding %v", ErrInvalidFrameConfig, enc)
	}
}

// HeaderEncoding selects how Broker generates and validates correlation headers.
// Server treats incoming headers as opaque bytes and echoes them unmodified.
type HeaderEncoding uint8

const (
	// HeaderBinary encodes the correlation counter as big-endian binary bytes
	// (left-padded with 0x00 after HeaderPrefix when the counter region exceeds
	// 8 bytes). Default; matches anet v1.0.0 for 4-byte headers.
	HeaderBinary HeaderEncoding = iota

	// HeaderASCIIHex encodes the correlation counter as uppercase ASCII
	// hexadecimal digits ('0'-'9', 'A'-'F'), left-padded with '0' after
	// HeaderPrefix. Printable ASCII, compatible with Thales payShield HSMs.
	HeaderASCIIHex

	// HeaderASCIIDecimal encodes the correlation counter as ASCII decimal
	// digits ('0'-'9'), left-padded with '0' after HeaderPrefix. Printable
	// ASCII, matching the payShield 9000 manual examples (e.g. "0001").
	HeaderASCIIDecimal
)

// String returns a human-readable name for the header encoding.
func (enc HeaderEncoding) String() string {
	switch enc {
	case HeaderBinary:
		return "binary"
	case HeaderASCIIHex:
		return "ascii-hex"
	case HeaderASCIIDecimal:
		return "ascii-decimal"
	default:
		return fmt.Sprintf("HeaderEncoding(%d)", uint8(enc))
	}
}

// FrameConfig configures wire framing shared by ServerConfig, BrokerConfig,
// and the FrameConfig Read/Write helpers.
//
// The zero value is valid and preserves v1.0.0 wire compatibility:
// 2-byte big-endian binary length prefix, 4-byte big-endian binary header,
// 65535-byte max frame body.
type FrameConfig struct {
	// HeaderSize is the fixed correlation/message header size in bytes.
	//   0            -> DefaultHeaderSize (4 bytes)
	//   NoHeader (-1)-> 0 bytes (raw [Length][Payload], no header stripped/echoed)
	//   1..255       -> exact fixed header length in bytes
	HeaderSize int

	// LengthEncoding selects the transport length prefix format.
	// Default is LengthBinary2 (2-byte big-endian uint16).
	LengthEncoding LengthEncoding

	// HeaderEncoding selects how Broker encodes and parses correlation headers.
	// Ignored by Server, which echoes incoming header bytes unchanged.
	// Default is HeaderBinary.
	HeaderEncoding HeaderEncoding

	// HeaderPrefix is an optional static prefix placed at the start of the
	// Broker's m-byte header; the remaining (EffectiveHeaderSize - len(HeaderPrefix))
	// bytes hold the correlation counter. Ignored by Server.
	// Must satisfy len(HeaderPrefix) <= EffectiveHeaderSize.
	HeaderPrefix []byte

	// MaxMessageSize bounds the wire frame body length (Header + Payload,
	// excluding the length prefix). Zero uses the default for LengthEncoding:
	// 65535 for LengthBinary2, 9999 for LengthASCII4, and 16 MiB for LengthBinary4.
	// Negative values are invalid.
	MaxMessageSize int
}

// Validate checks that fc specifies a valid wire framing configuration.
func (fc FrameConfig) Validate() error {
	if fc.HeaderSize < NoHeader || fc.HeaderSize > MaxHeaderSize {
		return fmt.Errorf("%w: header size %d out of range (use NoHeader, 0 for default, or 1..%d)",
			ErrInvalidFrameConfig, fc.HeaderSize, MaxHeaderSize)
	}

	if fc.LengthEncoding.Size() == 0 {
		return fmt.Errorf("%w: unsupported length encoding %v", ErrInvalidFrameConfig, fc.LengthEncoding)
	}

	switch fc.HeaderEncoding {
	case HeaderBinary, HeaderASCIIHex, HeaderASCIIDecimal:
	default:
		return fmt.Errorf("%w: unsupported header encoding %v", ErrInvalidFrameConfig, fc.HeaderEncoding)
	}

	hdrSize := fc.EffectiveHeaderSize()
	if len(fc.HeaderPrefix) > hdrSize {
		return fmt.Errorf("%w: header prefix length %d exceeds header size %d",
			ErrInvalidFrameConfig, len(fc.HeaderPrefix), hdrSize)
	}

	if fc.MaxMessageSize < 0 {
		return fmt.Errorf("%w: max message size %d must be non-negative",
			ErrInvalidFrameConfig, fc.MaxMessageSize)
	}

	wireMax := fc.LengthEncoding.wireMax()
	if fc.MaxMessageSize > wireMax {
		return fmt.Errorf("%w: max message size %d exceeds %s limit %d",
			ErrInvalidFrameConfig, fc.MaxMessageSize, fc.LengthEncoding, wireMax)
	}

	if fc.MaxMessageSize > 0 && fc.MaxMessageSize < hdrSize {
		return fmt.Errorf("%w: max message size %d is smaller than header size %d",
			ErrInvalidFrameConfig, fc.MaxMessageSize, hdrSize)
	}

	return nil
}

// EffectiveHeaderSize returns the active wire header length in bytes:
// 0 when HeaderSize == NoHeader, DefaultHeaderSize (4) when HeaderSize == 0,
// or HeaderSize when in 1..MaxHeaderSize.
func (fc FrameConfig) EffectiveHeaderSize() int {
	if fc.HeaderSize == NoHeader {
		return 0
	}
	if fc.HeaderSize == 0 {
		return DefaultHeaderSize
	}
	return fc.HeaderSize
}

// LengthPrefixSize returns the length prefix size in bytes (2 or 4).
func (fc FrameConfig) LengthPrefixSize() int {
	return fc.LengthEncoding.Size()
}

// EffectiveMaxMessageSize returns the active maximum frame body size in bytes
// (Header + Payload, excluding the length prefix).
func (fc FrameConfig) EffectiveMaxMessageSize() int {
	if fc.MaxMessageSize > 0 {
		return fc.MaxMessageSize
	}
	return fc.LengthEncoding.defaultMax()
}

// Write frames in as [length prefix][in] according to fc.LengthEncoding and
// fc.EffectiveMaxMessageSize(), staging into the buffer pool for zero-alloc writes.
func (fc FrameConfig) Write(w io.Writer, in []byte) error {
	if err := fc.Validate(); err != nil {
		return err
	}
	payloadLen := len(in)
	if payloadLen > fc.EffectiveMaxMessageSize() {
		return ErrMaxLenExceeded
	}
	lenSize := fc.LengthEncoding.Size()
	totalLen := lenSize + payloadLen

	buf := GetBuffer(totalLen)
	if err := fc.LengthEncoding.PutLength(buf[:lenSize], payloadLen); err != nil {
		PutBuffer(buf)
		return err
	}
	copy(buf[lenSize:], in)
	_, err := w.Write(buf)
	PutBuffer(buf)
	return err
}

// Read reads one [length prefix][body] frame using fc.LengthEncoding and
// enforces fc.EffectiveMaxMessageSize(). The returned slice is caller-owned.
func (fc FrameConfig) Read(r io.Reader) ([]byte, error) {
	if err := fc.Validate(); err != nil {
		return nil, err
	}
	lenSize := fc.LengthEncoding.Size()
	var hdr [maxLengthPrefixSize]byte
	if _, err := io.ReadFull(r, hdr[:lenSize]); err != nil {
		return nil, err
	}
	length, err := fc.LengthEncoding.DecodeLength(hdr[:lenSize])
	if err != nil {
		return nil, err
	}
	if length > fc.EffectiveMaxMessageSize() {
		return nil, ErrMaxLenExceeded
	}
	if length == 0 {
		return []byte{}, nil
	}
	payload := make([]byte, length)
	if _, err := io.ReadFull(r, payload); err != nil {
		return nil, err
	}
	return payload, nil
}

// ReadPooled reads one [length prefix][body] frame into a buffer drawn from
// the global buffer pool. The caller must return non-empty buffers with PutBuffer.
func (fc FrameConfig) ReadPooled(r io.Reader) ([]byte, error) {
	if err := fc.Validate(); err != nil {
		return nil, err
	}
	lenSize := fc.LengthEncoding.Size()
	var hdr [maxLengthPrefixSize]byte
	if _, err := io.ReadFull(r, hdr[:lenSize]); err != nil {
		return nil, err
	}
	length, err := fc.LengthEncoding.DecodeLength(hdr[:lenSize])
	if err != nil {
		return nil, err
	}
	if length > fc.EffectiveMaxMessageSize() {
		return nil, ErrMaxLenExceeded
	}
	if length == 0 {
		return []byte{}, nil
	}
	buf := GetBuffer(length)
	if _, err := io.ReadFull(r, buf); err != nil {
		PutBuffer(buf)
		return nil, err
	}
	return buf, nil
}

// frameSpec is the pre-validated, allocation-free framing descriptor embedded
// inside broker.
type frameSpec struct {
	lengthEnc    LengthEncoding
	lengthSize   int
	headerSize   int
	headerEnc    HeaderEncoding
	headerPrefix []byte
	counterBytes int
	idMask       uint64 // non-zero bitmask for binary/hex counters narrower than 64 bits
	idMod        uint64 // non-zero decimal modulus for HeaderASCIIDecimal
	maxMsgSize   int
	maxPayload   int
}

func compileFrameSpec(fc FrameConfig) (frameSpec, error) {
	if err := fc.Validate(); err != nil {
		return frameSpec{}, err
	}
	hdrSize := fc.EffectiveHeaderSize()
	maxMsg := fc.EffectiveMaxMessageSize()
	prefix := bytes.Clone(fc.HeaderPrefix)
	counterBytes := hdrSize - len(prefix)

	spec := frameSpec{
		lengthEnc:    fc.LengthEncoding,
		lengthSize:   fc.LengthEncoding.Size(),
		headerSize:   hdrSize,
		headerEnc:    fc.HeaderEncoding,
		headerPrefix: prefix,
		counterBytes: counterBytes,
		maxMsgSize:   maxMsg,
		maxPayload:   maxMsg - hdrSize,
	}

	if counterBytes > 0 {
		switch fc.HeaderEncoding {
		case HeaderBinary:
			if counterBytes < 8 {
				spec.idMask = (uint64(1) << (8 * counterBytes)) - 1
			}
		case HeaderASCIIHex:
			if counterBytes < 16 {
				spec.idMask = (uint64(1) << (4 * counterBytes)) - 1
			}
		case HeaderASCIIDecimal:
			digits := counterBytes
			if digits > maxDecimalDigits {
				digits = maxDecimalDigits
			}
			mod := uint64(1)
			for range digits {
				mod *= 10
			}
			spec.idMod = mod
		}
	}

	return spec, nil
}

// normalizeID folds a monotonic counter into the exact range representable by
// the wire header so encodeHeader and decodeHeader are exact inverses.
func (fs *frameSpec) normalizeID(raw uint64) uint64 {
	if fs.counterBytes == 0 {
		return 0
	}
	if fs.idMod != 0 {
		return raw % fs.idMod
	}
	if fs.idMask != 0 {
		return raw & fs.idMask
	}
	return raw
}

// encodeHeader writes the m-byte header (prefix + encoded counter) into dst,
// whose length must equal fs.headerSize. Zero allocations.
func (fs *frameSpec) encodeHeader(dst []byte, id uint64) {
	// Fast path for the v1.0.0 default (4-byte unprefixed binary uint32).
	if fs.headerEnc == HeaderBinary && len(fs.headerPrefix) == 0 && fs.headerSize == 4 {
		binary.BigEndian.PutUint32(dst, uint32(id))
		return
	}

	if len(fs.headerPrefix) > 0 {
		copy(dst, fs.headerPrefix)
	}
	rem := dst[len(fs.headerPrefix):]
	if len(rem) == 0 {
		return
	}

	switch fs.headerEnc {
	case HeaderBinary:
		pad := 0
		if len(rem) > 8 {
			pad = len(rem) - 8
			clear(rem[:pad])
		}
		v := id
		for i := len(rem) - 1; i >= pad; i-- {
			rem[i] = byte(v)
			v >>= 8
		}
	case HeaderASCIIHex:
		pad := 0
		if len(rem) > 16 {
			pad = len(rem) - 16
			for i := 0; i < pad; i++ {
				rem[i] = '0'
			}
		}
		v := id
		for i := len(rem) - 1; i >= pad; i-- {
			rem[i] = hexDigits[v&0x0F]
			v >>= 4
		}
	case HeaderASCIIDecimal:
		pad := 0
		if len(rem) > maxDecimalDigits {
			pad = len(rem) - maxDecimalDigits
			for i := 0; i < pad; i++ {
				rem[i] = '0'
			}
		}
		v := id
		for i := len(rem) - 1; i >= pad; i-- {
			rem[i] = byte('0' + v%10)
			v /= 10
		}
	}
}

// decodeHeader validates the prefix/padding and decodes the correlation ID
// from src (whose length must equal fs.headerSize). Zero allocations.
func (fs *frameSpec) decodeHeader(src []byte) (uint64, bool) {
	// Fast path for the v1.0.0 default (4-byte unprefixed binary uint32).
	if fs.headerEnc == HeaderBinary && len(fs.headerPrefix) == 0 && fs.headerSize == 4 {
		return uint64(binary.BigEndian.Uint32(src)), true
	}

	if len(fs.headerPrefix) > 0 && !bytes.Equal(src[:len(fs.headerPrefix)], fs.headerPrefix) {
		return 0, false
	}
	rem := src[len(fs.headerPrefix):]
	if len(rem) == 0 {
		return 0, true
	}

	switch fs.headerEnc {
	case HeaderBinary:
		pad := 0
		if len(rem) > 8 {
			pad = len(rem) - 8
			for i := 0; i < pad; i++ {
				if rem[i] != 0 {
					return 0, false
				}
			}
		}
		var id uint64
		for i := pad; i < len(rem); i++ {
			id = (id << 8) | uint64(rem[i])
		}
		return id, true

	case HeaderASCIIHex:
		pad := 0
		if len(rem) > 16 {
			pad = len(rem) - 16
			for i := 0; i < pad; i++ {
				if rem[i] != '0' {
					return 0, false
				}
			}
		}
		var id uint64
		for i := pad; i < len(rem); i++ {
			c := rem[i]
			var nib uint64
			switch {
			case c >= '0' && c <= '9':
				nib = uint64(c - '0')
			case c >= 'A' && c <= 'F':
				nib = uint64(c - 'A' + 10)
			default:
				return 0, false
			}
			id = (id << 4) | nib
		}
		return id, true

	case HeaderASCIIDecimal:
		pad := 0
		if len(rem) > maxDecimalDigits {
			pad = len(rem) - maxDecimalDigits
			for i := 0; i < pad; i++ {
				if rem[i] != '0' {
					return 0, false
				}
			}
		}
		var id uint64
		for i := pad; i < len(rem); i++ {
			c := rem[i]
			if c < '0' || c > '9' {
				return 0, false
			}
			id = id*10 + uint64(c-'0')
		}
		return id, true

	default:
		return 0, false
	}
}
