package protocol

import (
	"encoding/binary"
	"errors"
	"testing"
)

const (
	testEmojiA     = uint16(42)
	testEmojiB     = uint16(999)
	testEmojiC     = uint16(123)
	badVersionByte = byte(0xFF)
)

func TestValidateEmojiFrame_KnownID(t *testing.T) {
	knownID := testEmojiA
	validator := func(id uint16) bool { return id == knownID }

	buf := EncodeEmoji(knownID)
	frame, err := ValidateEmojiFrame(buf[:], validator)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	got := binary.BigEndian.Uint16(frame[2:4])
	if got != knownID {
		t.Errorf("frame emoji ID = %d, want %d", got, knownID)
	}
}

func TestValidateEmojiFrame_UnknownID(t *testing.T) {
	validator := func(id uint16) bool { return false }

	buf := EncodeEmoji(testEmojiB)
	_, err := ValidateEmojiFrame(buf[:], validator)
	if err == nil {
		t.Fatal("expected error for unknown ID")
	}
	if !errors.Is(err, ErrUnknownEmoji) {
		t.Errorf("error = %v, want ErrUnknownEmoji", err)
	}
}

func TestValidateEmojiFrame_WrongLength_Short(t *testing.T) {
	validator := func(id uint16) bool { return true }
	_, err := ValidateEmojiFrame([]byte{Version, TypeEmoji}, validator)
	if !errors.Is(err, ErrBadLength) {
		t.Errorf("error = %v, want ErrBadLength", err)
	}
}

func TestValidateEmojiFrame_WrongLength_Long(t *testing.T) {
	validator := func(id uint16) bool { return true }
	raw := EncodeEmoji(testEmojiA)
	buf := append(raw[:], 0x00)
	_, err := ValidateEmojiFrame(buf, validator)
	if !errors.Is(err, ErrBadLength) {
		t.Errorf("error = %v, want ErrBadLength", err)
	}
}

func TestDecodeAuthFrame_WrongLength_Long(t *testing.T) {
	raw := EncodeAuth("1234567890123456")
	buf := append(raw[:], 0x00)
	_, err := DecodeAuthFrame(buf)
	if !errors.Is(err, ErrBadLength) {
		t.Errorf("error = %v, want ErrBadLength", err)
	}
}

func TestDecodeEmojiID(t *testing.T) {
	buf := EncodeEmoji(testEmojiC)
	msg, err := Decode(buf[:])
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if msg.Type != TypeEmoji {
		t.Fatalf("Type = %d, want TypeEmoji", msg.Type)
	}
	if msg.EmojiID != testEmojiC {
		t.Errorf("EmojiID = %d, want %d", msg.EmojiID, testEmojiC)
	}
}

func TestEncodeError_FourBytes(t *testing.T) {
	b := EncodeError(ErrCodeRateLimited)
	if len(b) != ErrorFrameSize {
		t.Fatalf("EncodeError returned %d bytes, want %d", len(b), ErrorFrameSize)
	}
	if b[1] != TypeError {
		t.Errorf("byte[1] = 0x%02x, want TypeError (0x%02x)", b[1], TypeError)
	}
	if b[2] != ErrCodeRateLimited {
		t.Errorf("byte[2] = %d, want ErrCodeRateLimited (%d)", b[2], ErrCodeRateLimited)
	}
}

func TestCoalescedFramesBoundaries(t *testing.T) {
	// Simulate what writePump produces: emoji + error + emoji coalesced
	emoji := EncodeEmoji(testEmojiA)
	errFrame := EncodeError(ErrCodeRateLimited)

	capacity := len(emoji)*2 + len(errFrame)
	blob := make([]byte, 0, capacity)

	blob = append(blob, emoji[:]...)
	blob = append(blob, errFrame[:]...)
	blob = append(blob, emoji[:]...)

	if len(blob)%EmojiFrameSize != 0 {
		t.Fatalf("coalesced blob length %d is not divisible by %d", len(blob), EmojiFrameSize)
	}
	for i := 0; i < len(blob); i += EmojiFrameSize {
		if _, err := Decode(blob[i : i+EmojiFrameSize]); err != nil {
			t.Errorf("frame at offset %d failed to decode: %v", i, err)
		}
	}
}

func TestDecodeAuthFrame_Valid(t *testing.T) {
	token := "1234567890123456"
	raw := EncodeAuth(token)
	got, err := DecodeAuthFrame(raw[:])
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got != token {
		t.Errorf("DecodeAuthFrame = %q, want %q", got, token)
	}
}

func TestDecodeAuthFrame_WrongLength_Short(t *testing.T) {
	_, err := DecodeAuthFrame([]byte{Version, TypeAuth})
	if !errors.Is(err, ErrBadLength) {
		t.Errorf("error = %v, want ErrBadLength", err)
	}
}

func TestDecodeAuthFrame_BadVersion(t *testing.T) {
	raw := EncodeAuth("1234567890123456")
	raw[0] = badVersionByte
	_, err := DecodeAuthFrame(raw[:])
	if !errors.Is(err, ErrBadVersion) {
		t.Errorf("error = %v, want ErrBadVersion", err)
	}
}

func TestDecodeAuthFrame_BadType(t *testing.T) {
	raw := EncodeAuth("1234567890123456")
	raw[1] = TypeEmoji // wrong type
	_, err := DecodeAuthFrame(raw[:])
	if !errors.Is(err, ErrBadType) {
		t.Errorf("error = %v, want ErrBadType", err)
	}
}

func TestDecodeAuthFrame_NonDigitToken(t *testing.T) {
	var raw [AuthFrameSize]byte
	raw[0] = Version
	raw[1] = TypeAuth
	copy(raw[headerLen:], "12345678901234AB")
	_, err := DecodeAuthFrame(raw[:])
	if err == nil {
		t.Fatal("expected error for non-digit token, got nil")
	}
}

// TestDecode_OversizedFrame documents that Decode (a client-side helper) is
// intentionally lenient: extra trailing bytes are silently ignored rather than
// returning ErrBadLength. ValidateEmojiFrame (the server-side path) is strict.
func TestDecode_OversizedFrame(t *testing.T) {
	raw := EncodeEmoji(testEmojiA)
	buf := append(raw[:], 0xFF) // 5 bytes
	msg, err := Decode(buf)
	if err != nil {
		t.Fatalf("Decode with oversized frame returned error: %v", err)
	}
	if msg.Type != TypeEmoji {
		t.Errorf("Type = 0x%02x, want TypeEmoji", msg.Type)
	}
	if msg.EmojiID != testEmojiA {
		t.Errorf("EmojiID = %d, want %d", msg.EmojiID, testEmojiA)
	}
}

func TestValidateEmojiFrame_BadVersion(t *testing.T) {
	validator := func(id uint16) bool { return true }
	raw := EncodeEmoji(testEmojiA)
	raw[0] = badVersionByte
	_, err := ValidateEmojiFrame(raw[:], validator)
	if !errors.Is(err, ErrBadVersion) {
		t.Errorf("error = %v, want ErrBadVersion", err)
	}
}
