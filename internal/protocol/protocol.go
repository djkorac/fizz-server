package protocol

import (
	"encoding/binary"
	"errors"
	"fmt"
)

const Version = 1

const (
	TypeEmoji uint8 = 0x01
	TypeError uint8 = 0x02
	TypeAuth  uint8 = 0x03
)

const (
	ErrCodeRateLimited  uint8 = 1
	ErrCodeNotInGroup   uint8 = 2
	ErrCodeInvalidMsg   uint8 = 3
	ErrCodeUnauthorized uint8 = 4
)

const (
	// headerLen is the byte length of the fixed [version:1][type:1] prefix.
	headerLen = 2

	// EmojiFrameSize is the total byte length of an emoji frame.
	// Wire format:
	//
	//  [version:1][type:1][emoji_id:2]
	EmojiFrameSize = 4

	// ErrorFrameSize is the total byte length of an error frame.
	// Wire format:
	//
	//  [version:1][type:1][code:1][reserved:1]
	ErrorFrameSize = 4

	// AuthFrameSize is the total byte length of an auth frame.
	// Wire format:
	//
	//  [version:1][type:1][token:16]
	AuthFrameSize = 18
)

var (
	ErrBadLength    = errors.New("wrong frame length")
	ErrBadVersion   = errors.New("unsupported protocol version")
	ErrBadType      = errors.New("unknown message type")
	ErrUnknownEmoji = errors.New("unknown emoji ID")
)

// EncodeError builds a server→client error frame.
//
//	[version:1][type:1][code:1][reserved:1]
func EncodeError(code uint8) [ErrorFrameSize]byte {
	return [ErrorFrameSize]byte{Version, TypeError, code, 0}
}

// ValidateEmojiFrame checks that data is a well-formed emoji frame and returns
// the canonical 4-byte frame slice. The validator function should return true
// if the emoji ID is known.
func ValidateEmojiFrame(data []byte, validator func(uint16) bool) ([]byte, error) {
	if len(data) != EmojiFrameSize {
		return nil, ErrBadLength
	}
	if data[0] != Version {
		return nil, fmt.Errorf("%w: %d", ErrBadVersion, data[0])
	}
	if data[1] != TypeEmoji {
		return nil, fmt.Errorf("%w: 0x%02x", ErrBadType, data[1])
	}
	id := binary.BigEndian.Uint16(data[headerLen:EmojiFrameSize])
	if !validator(id) {
		return nil, fmt.Errorf("%w: %d", ErrUnknownEmoji, id)
	}
	return data[:EmojiFrameSize], nil
}

// DecodeAuthFrame parses a client→server auth frame and returns the raw token.
//
//	[version:1][type:1][token:16 ASCII digits] = 18 bytes
//
// Returns an error if the frame is malformed or the token is not exactly
// 16 ASCII digits.
func DecodeAuthFrame(data []byte) (string, error) {
	if len(data) != AuthFrameSize {
		return "", ErrBadLength
	}
	if data[0] != Version {
		return "", fmt.Errorf("%w: %d", ErrBadVersion, data[0])
	}
	if data[1] != TypeAuth {
		return "", fmt.Errorf("%w: 0x%02x", ErrBadType, data[1])
	}
	tok := string(data[headerLen:AuthFrameSize])
	for _, c := range tok {
		if c < '0' || c > '9' {
			return "", errors.New("auth frame: token must be 16 ASCII digits")
		}
	}
	return tok, nil
}
