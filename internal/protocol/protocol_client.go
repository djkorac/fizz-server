package protocol

import (
	"encoding/binary"
	"fmt"
)

// Message is the decoded result of a binary frame.
type Message struct {
	Type      uint8
	EmojiID   uint16 // only set when Type == TypeEmoji
	ErrorCode uint8  // only set when Type == TypeError
}

// EncodeEmoji builds a client→server or server→client emoji frame.
// Not used by the server; provided as a client-side helper and for tests.
//
//	[version:1][type:1][emoji_id:2 big-endian]
func EncodeEmoji(id uint16) [EmojiFrameSize]byte {
	var buf [EmojiFrameSize]byte
	buf[0] = Version
	buf[1] = TypeEmoji
	binary.BigEndian.PutUint16(buf[headerLen:EmojiFrameSize], id)
	return buf
}

// EncodeAuth builds a client→server auth frame.
// Not used by the server; provided as a client-side helper and for tests.
//
//	[version:1][type:1][token:16 ASCII digits] = 18 bytes
func EncodeAuth(token string) [AuthFrameSize]byte {
	const tokenLen = AuthFrameSize - headerLen
	if len(token) != tokenLen {
		panic(fmt.Sprintf("protocol: EncodeAuth requires a %d-byte token, got %d", tokenLen, len(token)))
	}
	var buf [AuthFrameSize]byte
	buf[0] = Version
	buf[1] = TypeAuth
	copy(buf[headerLen:], token)
	return buf
}

// Decode parses an inbound frame received by a client (TypeEmoji or TypeError).
// Not used by the server. To decode an auth frame, use DecodeAuthFrame instead.
func Decode(data []byte) (Message, error) {
	if len(data) < headerLen {
		return Message{}, ErrBadLength
	}
	if data[0] != Version {
		return Message{}, fmt.Errorf("%w: %d", ErrBadVersion, data[0])
	}
	switch data[1] {
	case TypeEmoji:
		if len(data) < EmojiFrameSize {
			return Message{}, ErrBadLength
		}
		return Message{
			Type:    TypeEmoji,
			EmojiID: binary.BigEndian.Uint16(data[headerLen:EmojiFrameSize]),
		}, nil
	case TypeError:
		if len(data) < ErrorFrameSize {
			return Message{}, ErrBadLength
		}
		return Message{
			Type:      TypeError,
			ErrorCode: data[headerLen],
		}, nil
	default:
		return Message{}, fmt.Errorf("%w: 0x%02x", ErrBadType, data[1])
	}
}
