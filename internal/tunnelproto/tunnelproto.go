// tunnel_protocol.go — Protocolo de framing binario sobre el DataChannel.
// Frame: [type:1][stream_id:4 BE][len:2 BE][payload:N]
package tunnelproto

import "encoding/binary"

const (
	FrameOpen    byte = 0
	FrameData    byte = 1
	FrameClose   byte = 2
	FrameErr     byte = 3
	FrameOpened  byte = 4
	FramePing    byte = 5
	FramePong    byte = 6
	CtrlStreamID      = 0
	MaxPayload        = 16384
	HeaderLen         = 7

	ErrGeneral         byte = 1
	ErrHostUnreachable byte = 2
	ErrConnRefused     byte = 3
	ErrConnTimeout     byte = 4
)

func EncodeFrame(ftype byte, streamID uint32, payload []byte) []byte {
	n := len(payload)
	if n > 0xFFFF {
		n = 0xFFFF
	}
	out := make([]byte, HeaderLen+n)
	out[0] = ftype
	binary.BigEndian.PutUint32(out[1:5], streamID)
	binary.BigEndian.PutUint16(out[5:7], uint16(n))
	copy(out[HeaderLen:], payload[:n])
	return out
}

type DecodedFrame struct {
	Type     byte
	StreamID uint32
	Payload  []byte
	Consumed int
}

func DecodeFrame(buf []byte) *DecodedFrame {
	if len(buf) < HeaderLen {
		return nil
	}
	plen := int(binary.BigEndian.Uint16(buf[5:7]))
	if len(buf) < HeaderLen+plen {
		return nil
	}
	return &DecodedFrame{
		Type:     buf[0],
		StreamID: binary.BigEndian.Uint32(buf[1:5]),
		Payload:  buf[HeaderLen : HeaderLen+plen],
		Consumed: HeaderLen + plen,
	}
}

func EncodeOpen(sid uint32, hostPort string) []byte {
	return EncodeFrame(FrameOpen, sid, []byte(hostPort))
}
func EncodeData(sid uint32, data []byte) []byte {
	return EncodeFrame(FrameData, sid, data)
}
func EncodeClose(sid uint32) []byte {
	return EncodeFrame(FrameClose, sid, nil)
}
func EncodeOpened(sid uint32) []byte {
	return EncodeFrame(FrameOpened, sid, nil)
}
func EncodeErr(sid uint32, code byte, msg string) []byte {
	p := make([]byte, 1+len(msg))
	p[0] = code
	copy(p[1:], msg)
	return EncodeFrame(FrameErr, sid, p)
}
func EncodePing() []byte { return EncodeFrame(FramePing, CtrlStreamID, nil) }
func EncodePong() []byte { return EncodeFrame(FramePong, CtrlStreamID, nil) }

// Chunked divide un payload grande en frames DATA <= MaxPayload.
func Chunked(sid uint32, data []byte) [][]byte {
	if len(data) == 0 {
		return [][]byte{EncodeData(sid, nil)}
	}
	var frames [][]byte
	for start := 0; start < len(data); start += MaxPayload {
		end := start + MaxPayload
		if end > len(data) {
			end = len(data)
		}
		frames = append(frames, EncodeData(sid, data[start:end]))
	}
	return frames
}
