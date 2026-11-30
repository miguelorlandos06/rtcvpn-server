// meshtest — PoC de llamada grupal en MALLA COMPLETA (sin servidor) entre 4
// números toDus, con señalización XMPP 1:1 y WebRTC TURN-relay.
//
//	meshtest --phones 5350321300,5350155246,5351430352,5350256349 \
//	         [--duration 75s] [--audio-secs 20]
//
// Topología (N=4): cada participante abre N-1 PeerConnections, una por par;
// el teléfono menor (orden lexicográfico) es el offerer del par. Total:
// 6 PeerConnections, 12 asignaciones TURN, 4 sesiones XMPP.
//
//	A ──────────── B
//	│ ╲          ╱ │        cada arista = 1 PC con:
//	│   ╲      ╱   │          · DataChannel "mesh"
//	│     ╲  ╱     │          · audio bidireccional (tono PCMU por par)
//	│      ╳       │
//	│     ╱  ╲     │        Mensajes XMPP 1:1:
//	│   ╱      ╲   │          MOFFER:<from>:<to>:<sdp>
//	│ ╱          ╲ │          MANSWER:<from>:<to>:<sdp>
//	C ──────────── D
//
// Verificación: cada participante debe recibir chat y audio de los otros 3.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/pion/webrtc/v3"

	"rtcvpn-server-go/internal/audiosynth"
	"rtcvpn-server-go/internal/todus"
)

var (
	log = slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	_   = webrtc.DataChannelStateOpen
)

type pair struct {
	a, b      string // a < b (a = offerer)
	offerPC   *webrtc.PeerConnection
	answerPC  *webrtc.PeerConnection
	dcA       *webrtc.DataChannel // handle del lado offerer
	dcB       *webrtc.DataChannel // handle del lado answerer
	dcOpen    time.Time
	chatRecv  map[string]string // teléfono → último texto recibido por este par
	audioStat map[string]*aStat // teléfono → stats RTP recibidos en este par
	mu        sync.Mutex
}

type aStat struct {
	packets int
	bytes   int
}

type mesh struct {
	phones []string
	pairs  map[string]*pair // "a|b"
	sess   map[string]*todus.XmppClient
	turns  map[string]*todus.TurnCreds
	mics   map[string]*audiosynth.SynthTrack
	mu     sync.Mutex
}

func main() {
	phonesFlag := flag.String("phones", "", "4 teléfonos separados por coma")
	duration := flag.Duration("duration", 75*time.Second, "duración total de la prueba")
	flag.Parse()
	if *phonesFlag == "" {
		fmt.Println("uso: meshtest --phones 535...,535...,535...,535...")
		os.Exit(2)
	}
	phones := strings.Split(*phonesFlag, ",")
	for i := range phones {
		phones[i] = todus.NormalizePhone(phones[i])
	}
	if len(phones) < 2 {
		fmt.Println("se necesitan al menos 2 teléfonos")
		os.Exit(2)
	}
	sort.Strings(phones)

	m := &mesh{
		phones: phones,
		pairs:  map[string]*pair{},
		sess:   map[string]*todus.XmppClient{},
		turns:  map[string]*todus.TurnCreds{},
		mics:   map[string]*audiosynth.SynthTrack{},
	}

	// 1. Sesiones toDus (login + XMPP + TURN) para todos los números.
	var wg sync.WaitGroup
	var setupErr sync.Map
	for _, p := range phones {
		wg.Add(1)
		go func(p string) {
			defer wg.Done()
			jwt, err := todus.LoginWithPhoneOnly(p)
			if err != nil {
				setupErr.Store(p, err)
				return
			}
			xmpp, err := todus.ConnectXmpp(p, jwt)
			if err != nil {
				setupErr.Store(p, err)
				return
			}
			turn, err := xmpp.FetchTurnCreds()
			if err != nil {
				setupErr.Store(p, err)
				return
			}
			m.mu.Lock()
			m.sess[p] = xmpp
			m.turns[p] = turn
			m.mu.Unlock()
			log.Info("sesión lista", "phone", p, "turn_user", turn.Username)
		}(p)
	}
	wg.Wait()
	failed := false
	setupErr.Range(func(k, v interface{}) bool {
		log.Error("setup falló", "phone", k, "err", v)
		failed = true
		return true
	})
	if failed {
		os.Exit(1)
	}

	// 2. Mics sintéticos (uno por participante).
	stop := make(chan struct{})
	defer close(stop)
	for _, p := range phones {
		mic, err := audiosynth.NewSynthTrack(p)
		if err != nil {
			log.Error("mic", "err", err)
			os.Exit(1)
		}
		m.mics[p] = mic
		go func(mic *audiosynth.SynthTrack) {
			if err := mic.Run(stop); err != nil {
				log.Warn("mic fin", "err", err)
			}
		}(mic)
	}

	// 3. Listener XMPP por teléfono: enruta MOFFER/MANSWER al par.
	for _, p := range phones {
		go m.listen(p)
	}

	// 4. Crear pares (a=offerer crea PC y envía MOFFER).
	for i := 0; i < len(phones); i++ {
		for j := i + 1; j < len(phones); j++ {
			a, b := phones[i], phones[j]
			key := a + "|" + b
			m.pairs[key] = &pair{
				a: a, b: b,
				chatRecv:  map[string]string{},
				audioStat: map[string]*aStat{},
			}
		}
	}
	for _, pr := range m.pairs {
		go m.offerPair(pr)
	}

	// 5. Esperar a que todos los DCs abran.
	deadline := time.Now().Add(70 * time.Second)
	for {
		open, total := m.openCount()
		if open == total {
			log.Info("todos los DataChannels de la malla abiertos", "pares", total)
			break
		}
		if time.Now().After(deadline) {
			log.Warn("malla parcial: continuando con los pares abiertos", "abiertos", open, "total", total)
			break
		}
		time.Sleep(500 * time.Millisecond)
	}

	// 6. Dejar fluir el audio ~15 s, luego ronda de chat.
	time.Sleep(15 * time.Second)
	started := time.Now()
	enviados := 0
	for _, pr := range m.pairs {
		pr.mu.Lock()
		dcA, dcB := pr.dcA, pr.dcB
		pr.mu.Unlock()
		// Cada mensaje se envía 2 veces (handler idempotente): blinda la
		// verificación contra pérdidas transitorias puntuales del SCTP.
		if dcA != nil && dcA.ReadyState() == webrtc.DataChannelStateOpen {
			m1 := fmt.Sprintf("msg de %s para %s", pr.a, pr.b)
			if err := dcA.SendText(m1); err != nil {
				log.Warn("chat send A", "par", pr.a+"|"+pr.b, "err", err)
			} else {
				enviados++
			}
			dcA.SendText(m1)
		}
		if dcB != nil && dcB.ReadyState() == webrtc.DataChannelStateOpen {
			m2 := fmt.Sprintf("msg de %s para %s", pr.b, pr.a)
			if err := dcB.SendText(m2); err != nil {
				log.Warn("chat send B", "par", pr.a+"|"+pr.b, "err", err)
			} else {
				enviados++
			}
			dcB.SendText(m2)
		}
	}
	log.Info("ronda de chat enviada", "mensajes", enviados)

	// 7. Resumen y verificación: dejar fluir audio+chat hasta agotar duración.
	for time.Since(started) < *duration {
		time.Sleep(time.Second)
	}
	ok := m.summary()
	if !ok {
		os.Exit(1)
	}
}

// ---------- señalización por par ----------

func (m *mesh) listen(phone string) {
	xmpp := m.sess[phone]
	for {
		msg, ok := xmpp.RecvMessage(60 * time.Second)
		if !ok {
			return
		}
		if msg == "" {
			continue
		}
		switch {
		case strings.HasPrefix(msg, "MOFFER:"):
			parts := strings.SplitN(msg[7:], ":", 3)
			if len(parts) != 3 {
				continue
			}
			from, to, sdp := parts[0], parts[1], parts[2]
			if to != phone {
				continue
			}
			m.answerPair(from, phone, sdp)
		case strings.HasPrefix(msg, "MANSWER:"):
			parts := strings.SplitN(msg[8:], ":", 3)
			if len(parts) != 3 {
				continue
			}
			from, to, sdp := parts[0], parts[1], parts[2]
			if to != phone {
				continue
			}
			m.applyAnswer(from, phone, sdp)
		case strings.HasPrefix(msg, "MCHAT:"):
			// (reservado) chat por XMPP si el DC fallara
		}
	}
}

func (m *mesh) pairOf(x, y string) *pair {
	a, b := x, y
	if a > b {
		a, b = b, a
	}
	return m.pairs[a+"|"+b]
}

// offerPair crea la PC del offerer del par y envía el MOFFER. Si la PC
// falla (fallo ICE transitorio observado en pruebas), reintenta con PC nueva.
func (m *mesh) offerPair(pr *pair) {
	m.offerPairOnce(pr, 1)
}

func (m *mesh) offerPairOnce(pr *pair, intento int) {
	const maxIntentos = 3
	pc, err := newRelayPC(m.turns[pr.a])
	if err != nil {
		log.Error("PC offerer", "err", err)
		return
	}
	pr.mu.Lock()
	if pr.offerPC != nil {
		pr.offerPC.Close() // PC anterior (fallida al reintentar): reemplazo
	}
	pr.offerPC = pc
	pr.mu.Unlock()

	// Si la PC muere sin conectar, reintentar el par con una PC nueva.
	pc.OnConnectionStateChange(func(st webrtc.PeerConnectionState) {
		if st == webrtc.PeerConnectionStateFailed && intento < maxIntentos {
			log.Warn("PC offerer falló; reintentando par", "par", pr.a+"|"+pr.b, "intento", intento)
			go func() {
				time.Sleep(3 * time.Second)
				m.offerPairOnce(pr, intento+1)
			}()
		}
	})

	if _, err := pc.AddTrack(m.mics[pr.a].Track); err != nil {
		log.Error("AddTrack offerer", "err", err)
		return
	}

	dc, err := pc.CreateDataChannel("mesh", nil)
	if err != nil {
		log.Error("DC offerer", "err", err)
		return
	}
	bindDC(pr, dc, pr.a)

	pc.OnTrack(func(t *webrtc.TrackRemote, _ *webrtc.RTPReceiver) {
		src := strings.TrimPrefix(t.ID(), "mic-")
		countAudio(pr, src, t)
	})

	offer, err := pc.CreateOffer(nil)
	if err != nil {
		log.Error("CreateOffer", "err", err)
		return
	}
	if err := pc.SetLocalDescription(offer); err != nil {
		log.Error("SLD", "err", err)
		return
	}
	gathered := webrtc.GatheringCompletePromise(pc)
	select {
	case <-gathered:
	case <-time.After(10 * time.Second):
	}
	local := pc.LocalDescription()

	if err := m.sess[pr.a].SendMessage(todus.BuildJID(pr.b), "MOFFER:"+pr.a+":"+pr.b+":"+local.SDP); err != nil {
		log.Error("enviar MOFFER", "err", err)
		return
	}
	log.Info("MOFFER enviado", "de", pr.a, "para", pr.b, "sdp_len", len(local.SDP), "intento", intento)

	// Guarda de vida: si en 35 s el DC del par no abrió (PC sin conectar O
	// SCTP muerto con la PC "connected"), reintentar con PC nueva.
	go func() {
		time.Sleep(35 * time.Second)
		pr.mu.Lock()
		dcAbierto := !pr.dcOpen.IsZero()
		pr.mu.Unlock()
		if dcAbierto {
			return
		}
		if intento < maxIntentos {
			st := pc.ConnectionState()
			log.Warn("par sin DC abierto en 35s; reintentando", "par", pr.a+"|"+pr.b, "estado", st.String(), "intento", intento)
			m.offerPairOnce(pr, intento+1)
		}
	}()
}

func (m *mesh) answerPair(from, me, sdp string) {
	pr := m.pairOf(from, me)
	if pr == nil {
		return
	}
	// Un solo answerer por par; ignora duplicados (rellamadas).
	pr.mu.Lock()
	if pr.answerPC != nil {
		st := pr.answerPC.ConnectionState()
		if st == webrtc.PeerConnectionStateFailed || st == webrtc.PeerConnectionStateClosed ||
			st == webrtc.PeerConnectionStateDisconnected {
			log.Warn("answerer anterior muerto; reemplazando", "par", pr.a+"|"+pr.b, "estado", st.String())
			pr.answerPC.Close()
			pr.answerPC = nil
		} else {
			pr.mu.Unlock()
			return // vivo y ya respondió: ignorar MOFFER duplicado
		}
	}
	pr.mu.Unlock()

	pc, err := newRelayPC(m.turns[me])
	if err != nil {
		log.Error("PC answerer", "err", err)
		return
	}
	pr.mu.Lock()
	pr.answerPC = pc
	pr.mu.Unlock()

	// DataChannel creado por el offerer: el answerer lo recibe aquí.
	pc.OnDataChannel(func(dc *webrtc.DataChannel) {
		bindDC(pr, dc, me)
	})

	pc.OnTrack(func(t *webrtc.TrackRemote, _ *webrtc.RTPReceiver) {
		src := strings.TrimPrefix(t.ID(), "mic-")
		countAudio(pr, src, t)
	})

	if err := pc.SetRemoteDescription(webrtc.SessionDescription{Type: webrtc.SDPTypeOffer, SDP: sdp}); err != nil {
		log.Error("SRD answerer", "err", err)
		return
	}
	// Mic del answerer sobre el m-line del offerer (bidireccional).
	if _, err := pc.AddTrack(m.mics[me].Track); err != nil {
		log.Error("AddTrack answerer", "err", err)
		return
	}
	answer, err := pc.CreateAnswer(nil)
	if err != nil {
		log.Error("CreateAnswer", "err", err)
		return
	}
	if err := pc.SetLocalDescription(answer); err != nil {
		log.Error("SLD answerer", "err", err)
		return
	}
	done := webrtc.GatheringCompletePromise(pc)
	select {
	case <-done:
	case <-time.After(10 * time.Second):
	}
	local := pc.LocalDescription()
	if err := m.sess[me].SendMessage(todus.BuildJID(from), "MANSWER:"+me+":"+from+":"+local.SDP); err != nil {
		log.Error("enviar MANSWER", "err", err)
		return
	}
	log.Info("MANSWER enviado", "de", me, "para", from)
}

func (m *mesh) applyAnswer(from, me, sdp string) {
	pr := m.pairOf(from, me)
	if pr == nil {
		return
	}
	// El offerer del par (a) aplica la respuesta.
	pr.mu.Lock()
	pc := pr.offerPC
	pr.mu.Unlock()
	if pc == nil {
		return
	}
	if err := pc.SetRemoteDescription(webrtc.SessionDescription{Type: webrtc.SDPTypeAnswer, SDP: sdp}); err != nil {
		log.Error("SRD offerer", "err", err)
		return
	}
	log.Info("MANSWER aplicado", "par", pr.a+"|"+pr.b)
}

// ---------- datos ----------

func bindDC(pr *pair, dc *webrtc.DataChannel, owner string) {
	pr.mu.Lock()
	// Handle por lado; en reintentos el nuevo DC reemplaza al viejo del lado
	// correspondiente (el viejo pertenece a una PC muerta).
	if owner == pr.a {
		pr.dcA = dc
	} else {
		pr.dcB = dc
	}
	pr.mu.Unlock()
	dc.OnOpen(func() {
		pr.mu.Lock()
		if pr.dcOpen.IsZero() {
			pr.dcOpen = time.Now()
		}
		pr.mu.Unlock()
		log.Info("DC abierto", "par", pr.a+"|"+pr.b, "por", owner)
	})
	dc.OnMessage(func(msg webrtc.DataChannelMessage) {
		var env struct {
			Type string `json:"type"`
			From string `json:"from"`
			Body string `json:"body"`
		}
		if json.Unmarshal(msg.Data, &env) == nil && env.Type == "chat" {
			pr.mu.Lock()
			pr.chatRecv[env.From] = env.Body
			pr.mu.Unlock()
			return
		}
		// Formato plano del meshtest: "msg de X para Y"
		text := string(msg.Data)
		if !strings.HasPrefix(text, "msg de ") {
			return
		}
		parts := strings.Fields(text)
		if len(parts) >= 4 {
			src := parts[2]
			pr.mu.Lock()
			pr.chatRecv[src] = text
			pr.mu.Unlock()
			log.Info("CHAT", "par", pr.a+"|"+pr.b, "de", src)
		}
	})
}

func countAudio(pr *pair, src string, t *webrtc.TrackRemote) {
	pr.mu.Lock()
	if pr.audioStat[src] == nil {
		pr.audioStat[src] = &aStat{}
	}
	st := pr.audioStat[src]
	pr.mu.Unlock()
	log.Info("pista remota", "par", pr.a+"|"+pr.b, "de", src, "track", t.ID())
	go func() {
		buf := make([]byte, 1600)
		for {
			n, _, err := t.Read(buf)
			if err != nil {
				return
			}
			pr.mu.Lock()
			st.packets++
			st.bytes += n
			pr.mu.Unlock()
		}
	}()
}

func newRelayPC(turn *todus.TurnCreds) (*webrtc.PeerConnection, error) {
	ice := make([]webrtc.ICEServer, 0, len(turn.URIs))
	for _, u := range turn.URIs {
		ice = append(ice, webrtc.ICEServer{URLs: []string{u}, Username: turn.Username, Credential: turn.Password})
	}
	return webrtc.NewPeerConnection(webrtc.Configuration{
		ICEServers:         ice,
		ICETransportPolicy: webrtc.ICETransportPolicyRelay,
		SDPSemantics:       webrtc.SDPSemanticsUnifiedPlan,
	})
}

// ---------- resumen ----------

func (m *mesh) openCount() (open, total int) {
	for _, pr := range m.pairs {
		pr.mu.Lock()
		if !pr.dcOpen.IsZero() {
			open++
		}
		pr.mu.Unlock()
		total++
	}
	return
}

// summary imprime la matriz par × (chat|audio) y devuelve true si todo OK.
func (m *mesh) summary() bool {
	fmt.Println("\n=== MATRIZ DE LA MALLA (par → chat / audio recibido) ===")
	allOK := true
	for _, pr := range m.pairs {
		pr.mu.Lock()
		chatA, chatAok := pr.chatRecv[pr.a]
		chatB, chatBok := pr.chatRecv[pr.b]
		stA, stB := pr.audioStat[pr.a], pr.audioStat[pr.b]
		openAt := pr.dcOpen
		pr.mu.Unlock()

		pkA, byA, pkB, byB := 0, 0, 0, 0
		if stA != nil {
			pkA, byA = stA.packets, stA.bytes
		}
		if stB != nil {
			pkB, byB = stB.packets, stB.bytes
		}
		ok := chatAok && chatBok && pkA > 10 && pkB > 10 && !openAt.IsZero()
		if !ok {
			allOK = false
		}
		mark := "OK  "
		if !ok {
			mark = "FAIL"
		}
		fmt.Printf("  [%s] %s ↔ %s  DC=%v  chat: %s←%v %s←%v  audio: %s=%dpkt/%dB %s=%dpkt/%dB\n",
			mark, pr.a, pr.b, !openAt.IsZero(),
			pr.a, chatAok, pr.b, chatBok,
			pr.a, pkA, byA, pr.b, pkB, byB)
		if chatAok {
			fmt.Printf("        %q\n", chatA)
		}
		if chatBok {
			fmt.Printf("        %q\n", chatB)
		}
	}
	n := len(m.phones)
	fmt.Printf("Participantes: %d | Pares PC: %d | Asignaciones TURN: %d\n", n, n*(n-1)/2, n*(n-1))
	if allOK {
		fmt.Println("MALLA COMPLETA VERIFICADA: chat y audio fluieron en ambos sentidos en todos los pares")
	} else {
		fmt.Println("MALLA INCOMPLETA: algún par falló")
	}
	return allOK
}
