// audiosynth — Pista de audio sintética (PCMU/G.711 μ-law) para pruebas de
// llamadas grupales sin micrófono físico. Genera un tono senoidal con
// frecuencia distinta por participante y paquetes RTP de 20 ms, y deriva
// SSRC deterministas por número de teléfono para poder identificar el origen
// de cada flujo reenviado por el SFU.
package audiosynth

import (
	"fmt"
	"hash/fnv"
	"math"
	"time"

	"github.com/pion/rtp"
	"github.com/pion/webrtc/v3"
)

const (
	SampleRate      = 8000
	FrameMs         = 20
	SamplesPerFrame = SampleRate * FrameMs / 1000 // 160
	PayloadType     = 0                           // PCMU
)

// SSRCForPhone deriva un SSRC determinista y no nulo del teléfono para el
// header RTP saliente (trazabilidad local del emisor; el receptor identifica
// la fuente por a=msid → track.ID() = "mic-<teléfono>").
func SSRCForPhone(phone string) uint32 {
	h := fnv.New32a()
	h.Write([]byte("todus-groupcall:" + phone))
	v := h.Sum32()&0x7FFFFFFF | 0x10000000
	return v
}

// FreqForPhone asigna una frecuencia de tono distinta por teléfono.
func FreqForPhone(phone string) float64 {
	h := fnv.New32a()
	h.Write([]byte(phone))
	freqs := []float64{350, 440, 550, 660, 770, 880, 990, 1100}
	return freqs[h.Sum32()%uint32(len(freqs))]
}

// mulawEncode codifica una muestra PCM16 en μ-law (G.711).
func mulawEncode(sample int16) byte {
	const (
		cBias = 0x84
		cClip = 32635
	)
	var sign byte
	if sample < 0 {
		sample = -sample
		sign = 0x80
	}
	if sample > cClip {
		sample = cClip
	}
	sample += cBias
	exponent := byte(7)
	for mask := int16(0x4000); (sample&mask) == 0 && exponent > 0; mask >>= 1 {
		exponent--
	}
	mantissa := byte((sample >> (exponent + 3)) & 0x0F)
	return ^(sign | (exponent << 4) | mantissa)
}

// SynthTrack — pista local estática RTP con generador de tono.
type SynthTrack struct {
	Track *webrtc.TrackLocalStaticRTP
	SSRC  uint32
	Freq  float64
}

// NewSynthTrack crea la pista PCMU con SSRC determinista del teléfono.
func NewSynthTrack(phone string) (*SynthTrack, error) {
	ssrc := SSRCForPhone(phone)
	track, err := webrtc.NewTrackLocalStaticRTP(
		webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypePCMU},
		"mic-"+phone,
		"call-"+phone,
	)
	if err != nil {
		return nil, fmt.Errorf("crear pista: %w", err)
	}
	// El SSRC que ven los receptores es el del binding del TrackLocal; en el
	// lado emisor fijamos el nuestro para trazabilidad.
	return &SynthTrack{Track: track, SSRC: ssrc, Freq: FreqForPhone(phone)}, nil
}

// Run genera tono + RTP hasta que se cancele el contexto.
// Escribe ~50 pkt/s de 160 bytes (≈40 kbps con cabeceras RTP).
func (s *SynthTrack) Run(stop <-chan struct{}) error {
	// Precodificar un frame de 20 ms del tono (fase continua entre frames).
	phase := 0.0
	step := 2 * math.Pi * s.Freq / float64(SampleRate)
	frame := make([]byte, SamplesPerFrame)
	samples := make([]float64, SamplesPerFrame)
	for i := 0; i < SamplesPerFrame; i++ {
		samples[i] = math.Sin(phase) * 6000
		phase += step
		if phase > 2*math.Pi {
			phase -= 2 * math.Pi
		}
	}
	for i, v := range samples {
		frame[i] = mulawEncode(int16(v))
	}

	seq := uint16(0)
	ts := uint32(0)
	ticker := time.NewTicker(time.Duration(FrameMs) * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			return nil
		case <-ticker.C:
			pkt := &rtp.Packet{
				Header: rtp.Header{
					Version:        2,
					PayloadType:    PayloadType,
					SequenceNumber: seq,
					Timestamp:      ts,
					SSRC:           s.SSRC,
				},
				Payload: frame,
			}
			if err := s.Track.WriteRTP(pkt); err != nil {
				return fmt.Errorf("write rtp: %w", err)
			}
			seq++
			ts += SamplesPerFrame
		}
	}
}
