// groupcall.go — Llamadas grupales (SFU) sobre la señalización XMPP de toDus.
//
// Arquitectura:
//
//	                            ┌──────────────────────┐
//	  APK A ◄──TURN──► [PC-A] ─┤                      ├ [PC-B] ◄──TURN──► APK B
//	                         │  │   GroupRoom (SFU)    │
//	  APK C ◄──TURN──► [PC-C] ─┤   puente DC + audio   │
//	                            └──────────────────────┘
//
//	- Cada participante APK abre UNA sola PeerConnection (TURN forzado) contra
//	  el servidor; el servidor reenvía audio (RTP pass-through, sin transcodificar)
//	  y repite los mensajes del DataChannel a todos los demás.
//	- La señalización de TODA la sala puede atravesar UN solo teléfono del pool
//	  (el "bridge" por el que entró el GCALL): XMPP es full-duplex, así que el
//	  tamaño de la sala NO está limitado por la cantidad de números del pool.
//	  El pool sigue siendo exclusivo para los túneles VPN 1:1.
//	- Cuando llega el audio de un participante nuevo, el servidor redistribuye
//	  las pistas existentes mediante renegociación (ROFFER/RANSWER iniciada por
//	  el servidor, el patrón clásico de Jitsi/LiveKit). Cada operación de
//	  señalización de un participante se serializa en su worker.
//
// Protocolo XMPP (cuerpo del mensaje) — sin ambigüedades:
//
//	APK → srv:  GCALL:<apk>:<room>              unirse / recuperar estado
//	srv → APK:  GACCEPT:{json} | GBUSY:{json}
//	APK → srv:  GOFFER:<room>:<apk>:<sdp>       offer inicial del participante
//	srv → APK:  GANSWER:<room>:<sdp>            answer inicial
//	srv → APK:  ROFFER:<room>:<sdp>             renegociación (nueva pista)
//	APK → srv:  RANSWER:<room>:<apk>:<sdp>      answer de renegociación
//	srv → APK:  GJOINED:{json} | GLEFT:{json}
//	APK → srv:  GLEFT:<room>:<apk>              salir
//
// DataChannel de grupo (texto JSON):
//
//	{"from":"53...","type":"chat","body":"hola"}              repetido a los demás
//	{"type":"track","from":"53..."}                           pista reenviada añadida
package main

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/pion/interceptor"
	"github.com/pion/rtp"
	"github.com/pion/webrtc/v3"

	"rtcvpn-server-go/internal/pionlog"
	"rtcvpn-server-go/internal/todus"
)

// ---------- tipos de señalización ----------

type groupAccept struct {
	ServerPhone  string           `json:"server_phone"`
	ServerJID    string           `json:"server_jid"`
	BridgeJID    string           `json:"bridge_jid"`
	Turn         *todus.TurnCreds `json:"turn"`
	Room         string           `json:"room"`
	You          string           `json:"you"`
	Participants []string         `json:"participants"`
}

type groupBusy struct {
	Room    string `json:"room"`
	Message string `json:"message"`
}

type groupEvt struct { // GJOINED / GLEFT
	Room  string `json:"room"`
	Phone string `json:"phone"`
}

// ---------- gestor de salas ----------

type GroupManager struct {
	mu      sync.Mutex
	rooms   map[string]*GroupRoom
	maxN    int // límite por sala de AUDIO
	vpnMaxN int // límite por sala VPN (DataChannel = túnel)
}

func NewGroupManager(maxN int) *GroupManager {
	return &GroupManager{rooms: map[string]*GroupRoom{}, maxN: maxN, vpnMaxN: 32}
}

// NewGroupManagerWithLimits — límites separados: las salas VPN no comparten
// techo con las de audio porque no consumen slots del pool ni reenvían pistas.
func NewGroupManagerWithLimits(maxN, vpnMaxN int) *GroupManager {
	return &GroupManager{rooms: map[string]*GroupRoom{}, maxN: maxN, vpnMaxN: vpnMaxN}
}

// limitFor — techo de participantes según el tipo de sala.
func (g *GroupManager) limitFor(kind string) int {
	if kind == "vpn" {
		return g.vpnMaxN
	}
	return g.maxN
}

type GroupRoom struct {
	ID           string
	Kind         string // "audio" (SFU) | "vpn" (DataChannel = túnel)
	mu           sync.Mutex
	participants map[string]*GroupParticipant // apkPhone → participante
}

type GroupParticipant struct {
	ApkPhone    string
	BridgePhone string // teléfono del pool que señaliza con este APK

	mu        sync.Mutex
	pc        *webrtc.PeerConnection
	dc        *webrtc.DataChannel
	forwarder *webrtc.TrackLocalStaticRTP // micrófono del participante (reenviado)
	hasFwd    bool
	senders   map[string]*webrtc.RTPSender // srcPhone → sender hacia ESTE participante

	sigCh    chan func() // worker: serializa renegociaciones
	answerCh chan string // RANSWER pendiente
	done     chan struct{}
	closed   bool
	joinedAt time.Time

	// Salas VPN: el DataChannel del participante ES un túnel a Internet.
	tunnel *WebRtcTunnel
}

var groups *GroupManager

// ---------- señalización ----------

// handleGroupCall procesa GCALL:<apk>:<room> recibido en bridgePhone.
func handleGroupCall(apkPhone, roomID, bridgePhone string) error {
	if apkPhone == "" || roomID == "" {
		return fmt.Errorf("GCALL sin teléfono o sala")
	}
	apkJID := todus.BuildJID(apkPhone)

	groups.mu.Lock()
	if groups.maxN <= 0 {
		groups.mu.Unlock()
		return nil // salas deshabilitadas: ya se envió GBUSY abajo… (no llega aquí)
	}
	room, ok := groups.rooms[roomID]
	if !ok {
		kind := "audio"
		if IsVpnRoom(roomID) {
			kind = "vpn" // DataChannel = túnel (sin audio, sin renegociación)
		}
		room = &GroupRoom{ID: roomID, Kind: kind, participants: map[string]*GroupParticipant{}}
		groups.rooms[roomID] = room
	}
	groups.mu.Unlock()

	// Re-join de un participante vivo: conserva su bridge original.
	if p := room.find(apkPhone); p != nil && p.alive() {
		bridgePhone = p.BridgePhone
	}

	xmpp := pool.GetXmpp(bridgePhone)
	if xmpp == nil {
		return fmt.Errorf("sin sesión XMPP para %s", bridgePhone)
	}
	turn := pool.TurnOf(bridgePhone)
	if turn == nil {
		return fmt.Errorf("sin TURN creds para %s", bridgePhone)
	}

	room.mu.Lock()
	if _, exists := room.participants[apkPhone]; !exists && len(room.participants) >= groups.limitFor(room.Kind) {
		room.mu.Unlock()
		return sendGroupJSON(xmpp, apkJID, "GBUSY", groupBusy{Room: roomID, Message: "La sala está llena"})
	}
	others := make([]string, 0, len(room.participants))
	for ph := range room.participants {
		if ph != apkPhone {
			others = append(others, ph)
		}
	}
	room.mu.Unlock()

	room.ensureParticipant(apkPhone, bridgePhone)

	resp, _ := json.Marshal(groupAccept{
		ServerPhone:  bridgePhone,
		ServerJID:    todus.BuildJID(bridgePhone),
		BridgeJID:    todus.BuildJID(bridgePhone),
		Turn:         turn,
		Room:         roomID,
		You:          apkPhone,
		Participants: others,
	})
	if err := xmpp.SendMessage(apkJID, "GACCEPT:"+string(resp)); err != nil {
		leaveGroup(roomID, apkPhone, "gaccept_send_fail")
		return err
	}

	// Notificar GJOINED a los demás participantes por XMPP.
	eachPeer(room, apkPhone, func(peer *GroupParticipant) {
		sendGroupJSON(pool.GetXmpp(peer.BridgePhone), todus.BuildJID(peer.ApkPhone),
			"GJOINED", groupEvt{Room: roomID, Phone: apkPhone})
	})

	slog.Info("GCALL", "apk", apkJID, "room", roomID, "kind", room.Kind, "bridge", bridgePhone,
		"participants", len(others)+1, "max", groups.limitFor(room.Kind))
	return nil
}

// handleGroupOffer procesa GOFFER:<room>:<apk>:<sdp> — offer inicial del APK.
// Las salas VPN (prefijo "vpn") toman el camino del túnel (groupvpn.go); las
// de audio siguen el flujo SFU con micrófono y renegociación.
func handleGroupOffer(roomID, apkPhone, sdp, bridgePhone string) error {
	room := groups.findRoom(roomID)
	if room == nil {
		return fmt.Errorf("sala %s no existe (¿GCALL primero?)", roomID)
	}
	if room.Kind == "vpn" || IsVpnRoom(roomID) {
		return handleGroupVpnOffer(roomID, apkPhone, sdp, bridgePhone)
	}
	p := room.find(apkPhone)
	if p == nil {
		return fmt.Errorf("participante %s no está en la sala %s", apkPhone, roomID)
	}
	if p.BridgePhone != bridgePhone {
		return fmt.Errorf("GOFFER llegó por bridge %s pero el participante usa %s", bridgePhone, p.BridgePhone)
	}
	turn := pool.TurnOf(bridgePhone)
	if turn == nil {
		return fmt.Errorf("sin TURN creds para %s", bridgePhone)
	}

	p.mu.Lock()
	// Re-OFFER (rellamada de la APK): cerrar PC anterior y resetear estado.
	if p.pc != nil {
		slog.Info("cerrando PC anterior para re-GOFFER", "apk", apkPhone)
		p.pc.Close()
		p.senders = map[string]*webrtc.RTPSender{}
		p.hasFwd = false
		p.forwarder = nil
	}
	pc, err := newGroupPC(turn)
	if err != nil {
		p.mu.Unlock()
		return err
	}
	p.pc = pc
	p.mu.Unlock()

	pc.OnDataChannel(func(dc *webrtc.DataChannel) {
		slog.Info("GC DataChannel entrante", "apk", apkPhone, "label", dc.Label())
		p.mu.Lock()
		p.dc = dc
		p.mu.Unlock()
		dc.OnOpen(func() { slog.Info("GC DataChannel ABIERTO", "apk", apkPhone) })
		dc.OnMessage(func(msg webrtc.DataChannelMessage) {
			broadcastGroupChat(room, apkPhone, string(msg.Data))
		})
		dc.OnClose(func() {
			slog.Info("GC DataChannel cerrado", "apk", apkPhone)
			leaveGroup(roomID, apkPhone, "dc_closed")
		})
	})

	pc.OnTrack(func(remote *webrtc.TrackRemote, _ *webrtc.RTPReceiver) {
		slog.Info("GC pista remota", "apk", apkPhone, "track", remote.ID(),
			"stream", remote.StreamID(), "codec", remote.Codec().MimeType)
		p.attachForwarder(room, remote)
	})

	pc.OnConnectionStateChange(func(st webrtc.PeerConnectionState) {
		slog.Info("GC PC state", "apk", apkPhone, "state", st.String())
		if st == webrtc.PeerConnectionStateFailed {
			leaveGroup(roomID, apkPhone, "pc_failed")
		}
	})

	// El intercambio inicial se serializa en el worker junto con las
	// renegociaciones: nunca se envía un ROFFER mientras el GANSWER inicial
	// está en vuelo (la carrera que provocó InvalidModificationError).
	p.enqueue(func() { p.answerInitial(roomID, sdp, bridgePhone) })
	return nil
}

// answerInitial procesa el offer inicial del APK dentro del worker.
func (p *GroupParticipant) answerInitial(roomID, sdp, bridgePhone string) {
	p.mu.Lock()
	pc := p.pc
	p.mu.Unlock()
	if pc == nil || p.closed {
		return
	}
	if err := pc.SetRemoteDescription(webrtc.SessionDescription{Type: webrtc.SDPTypeOffer, SDP: sdp}); err != nil {
		slog.Error("SRD inicial", "apk", p.ApkPhone, "err", err)
		return
	}
	gather := webrtc.GatheringCompletePromise(pc)
	answer, err := pc.CreateAnswer(nil)
	if err != nil {
		slog.Error("CreateAnswer inicial", "apk", p.ApkPhone, "err", err)
		return
	}
	if err := pc.SetLocalDescription(answer); err != nil {
		slog.Error("SLD inicial", "apk", p.ApkPhone, "err", err)
		return
	}
	select {
	case <-gather:
	case <-time.After(10 * time.Second):
		slog.Warn("GC gathering incompleto tras 10s", "apk", p.ApkPhone)
	}
	local := pc.LocalDescription()
	if local == nil {
		return
	}
	nCand := strings.Count(local.SDP, "a=candidate")
	if nCand == 0 {
		slog.Error("GANSWER SIN CANDIDATOS ICE", "apk", p.ApkPhone, "turn_user", pool.TurnOf(bridgePhone).Username)
	} else {
		slog.Info("GANSWER candidatos", "apk", p.ApkPhone, "candidates", nCand)
	}
	xmpp := pool.GetXmpp(bridgePhone)
	if xmpp == nil {
		slog.Error("XMPP no disponible para GANSWER", "apk", p.ApkPhone)
		return
	}
	if err := xmpp.SendMessage(todus.BuildJID(p.ApkPhone), "GANSWER:"+roomID+":"+local.SDP); err != nil {
		slog.Error("enviar GANSWER", "apk", p.ApkPhone, "err", err)
		return
	}
	slog.Info("GANSWER inicial enviado", "apk", p.ApkPhone, "room", roomID)
}

// handleRenegoAnswer procesa RANSWER:<room>:<apk>:<sdp> — answer del APK a un
// ROFFER del servidor. Lo consume el worker del participante.
func handleRenegoAnswer(roomID, apkPhone, sdp string) error {
	room := groups.findRoom(roomID)
	if room == nil {
		return fmt.Errorf("sala %s no existe", roomID)
	}
	p := room.find(apkPhone)
	if p == nil {
		return fmt.Errorf("participante %s no está en la sala", apkPhone)
	}
	select {
	case p.answerCh <- sdp:
		return nil
	default:
		slog.Warn("RANSWER sin ROFFER pendiente; ignorado", "apk", apkPhone, "room", roomID)
		return nil
	}
}

// leaveGroup saca a un participante de la sala y avisa al resto. Idempotente.
func leaveGroup(roomID, apkPhone, reason string) {
	room := groups.findRoom(roomID)
	if room == nil {
		return
	}
	room.mu.Lock()
	p, ok := room.participants[apkPhone]
	if !ok {
		room.mu.Unlock()
		return
	}
	delete(room.participants, apkPhone)
	empty := len(room.participants) == 0
	room.mu.Unlock()

	p.shutdown()
	slog.Info("participante salió", "apk", apkPhone, "room", roomID, "reason", reason)

	if empty {
		groups.mu.Lock()
		if r, ok := groups.rooms[roomID]; ok && len(r.participants) == 0 {
			delete(groups.rooms, roomID)
		}
		groups.mu.Unlock()
		slog.Info("sala vacía, eliminada", "room", roomID)
		return
	}
	eachPeer(room, apkPhone, func(peer *GroupParticipant) {
		sendGroupJSON(pool.GetXmpp(peer.BridgePhone), todus.BuildJID(peer.ApkPhone),
			"GLEFT", groupEvt{Room: roomID, Phone: apkPhone})
	})
}

// handleGroupLeft procesa GLEFT:<room>:<apk>.
func handleGroupLeft(roomID, apkPhone string) error {
	leaveGroup(roomID, apkPhone, "explicit")
	return nil
}

// ---------- distribución de audio (SFU) ----------

// attachForwarder crea/reemplaza el forwarder del micrófono de ESTE
// participante y redistribuye pistas en ambas direcciones.
func (p *GroupParticipant) attachForwarder(room *GroupRoom, remote *webrtc.TrackRemote) {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	reuse := p.hasFwd
	fwd, err := webrtc.NewTrackLocalStaticRTP(
		remote.Codec().RTPCodecCapability,
		"mic-"+p.ApkPhone, // el receptor identifica la fuente por a=msid
		"call-"+room.ID,
	)
	if err != nil {
		p.mu.Unlock()
		slog.Error("crear forwarder", "err", err)
		return
	}
	old := p.forwarder
	p.forwarder = fwd
	p.hasFwd = true
	p.mu.Unlock()

	// Bomba RTP: remoto → forwarder (pass-through, sin transcodificar).
	go func() {
		pkt := make([]byte, 1600)
		var rp rtp.Packet
		n := 0
		for {
			m, _, err := remote.Read(pkt)
			if err != nil {
				slog.Info("fin de pista remota", "apk", p.ApkPhone, "pkts", n, "err", err)
				return
			}
			n++
			if n == 1 || n%250 == 0 {
				var probe rtp.Packet
				if err := probe.Unmarshal(pkt[:m]); err == nil {
					slog.Info("RTP pump", "src", p.ApkPhone, "pkt", n, "ssrc", probe.SSRC, "seq", probe.SequenceNumber, "len", m)
				}
			}
			if err := rp.Unmarshal(pkt[:m]); err != nil {
				continue
			}
			rp.Header.Padding = false
			if err := fwd.WriteRTP(&rp); err != nil {
				slog.Warn("fwd WriteRTP", "src", p.ApkPhone, "pkt", n, "err", err)
				return
			}
		}
	}()
	_ = old // el forwarder anterior queda huérfano: sus senders harán ReplaceTrack

	slog.Info("forwarder listo", "src", p.ApkPhone, "room", room.ID, "reuso_reemplazo", reuse)

	room.mu.Lock()
	peers := make([]*GroupParticipant, 0, len(room.participants))
	for _, peer := range room.participants {
		if peer.ApkPhone != p.ApkPhone {
			peers = append(peers, peer)
		}
	}
	room.mu.Unlock()

	// 1) peers ← pista nueva (AddTrack+ROFFER, o ReplaceTrack si ya la tenían).
	for _, peer := range peers {
		src, fwdLocal := p.ApkPhone, fwd
		peer.enqueue(func() { peer.addSource(room, src, fwdLocal, reuse) })
	}
	// 2) nuevo ← pistas existentes (un solo ROFFER con todas).
	if len(peers) > 0 && !reuse {
		p.enqueue(func() {
			var srcs []string
			var fwds []*webrtc.TrackLocalStaticRTP
			for _, peer := range peers {
				peer.mu.Lock()
				if peer.hasFwd {
					srcs = append(srcs, peer.ApkPhone)
					fwds = append(fwds, peer.forwarder)
				}
				peer.mu.Unlock()
			}
			p.addSources(room, srcs, fwds)
		})
	}
}

// addSource añade (o reemplaza) UNA pista de srcPhone al PC de ESTE
// participante y lanza un ROFFER. Corre en el worker del participante.
func (p *GroupParticipant) addSource(room *GroupRoom, srcPhone string, fwd *webrtc.TrackLocalStaticRTP, replaceExisting bool) {
	p.mu.Lock()
	sender, had := p.senders[srcPhone]
	pc := p.pc
	p.mu.Unlock()
	if pc == nil || p.closed {
		return
	}
	if had {
		if !replaceExisting {
			return
		}
		// Re-conexión de la fuente: swap atómico sin renegociar.
		if err := sender.ReplaceTrack(fwd); err != nil {
			slog.Error("ReplaceTrack", "dest", p.ApkPhone, "src", srcPhone, "err", err)
		} else {
			slog.Info("pista reemplazada (sin renegociar)", "dest", p.ApkPhone, "src", srcPhone)
		}
		return
	}
	p.addSources(room, []string{srcPhone}, []*webrtc.TrackLocalStaticRTP{fwd})
}

// addSources añade N pistas nuevas de golpe y lanza UN ROFFER con todas.
// Corre en el worker del participante.
func (p *GroupParticipant) addSources(room *GroupRoom, srcs []string, fwds []*webrtc.TrackLocalStaticRTP) {
	p.mu.Lock()
	pc := p.pc
	p.mu.Unlock()
	if pc == nil || p.closed {
		return
	}
	added := 0
	for i, src := range srcs {
		if _, had := p.senders[src]; had {
			continue
		}
		// AddTransceiverFromTrack crea SIEMPRE un m-line nuevo: AddTrack
		// reutilizaría el transceptor recvonly del mic del participante
		// (mid=0) y el cliente nunca vería la pista reenviada como entrante.
		t, err := pc.AddTransceiverFromTrack(fwds[i], webrtc.RTPTransceiverInit{
			Direction: webrtc.RTPTransceiverDirectionSendonly,
		})
		if err != nil {
			slog.Error("AddTransceiverFromTrack", "dest", p.ApkPhone, "src", src, "err", err)
			continue
		}
		p.mu.Lock()
		p.senders[src] = t.Sender()
		p.mu.Unlock()
		added++
	}
	if added == 0 {
		return
	}

	offer, err := pc.CreateOffer(nil)
	if err != nil {
		slog.Error("CreateOffer", "dest", p.ApkPhone, "err", err)
		return
	}
	gather := webrtc.GatheringCompletePromise(pc)
	if err := pc.SetLocalDescription(offer); err != nil {
		slog.Error("SetLocalDescription", "dest", p.ApkPhone, "err", err)
		return
	}
	select {
	case <-gather:
	case <-time.After(10 * time.Second):
		slog.Warn("gathering renegociación 10s", "dest", p.ApkPhone)
	}
	local := pc.LocalDescription()
	if local == nil || strings.Count(local.SDP, "a=candidate") == 0 {
		slog.Error("ROFFER SIN CANDIDATOS ICE", "dest", p.ApkPhone)
		return
	}

	xmpp := pool.GetXmpp(p.BridgePhone)
	if xmpp == nil {
		slog.Error("sin XMPP para ROFFER", "bridge", p.BridgePhone)
		return
	}
	if err := xmpp.SendMessage(todus.BuildJID(p.ApkPhone), "ROFFER:"+room.ID+":"+local.SDP); err != nil {
		slog.Error("enviar ROFFER", "dest", p.ApkPhone, "err", err)
		return
	}
	slog.Info("ROFFER enviado", "dest", p.ApkPhone, "room", room.ID, "pistas", added)

	// Esperar el RANSWER del APK (worker serializa: nunca hay dos offers vivos).
	select {
	case ans := <-p.answerCh:
		if err := pc.SetRemoteDescription(webrtc.SessionDescription{Type: webrtc.SDPTypeAnswer, SDP: ans}); err != nil {
			slog.Error("SRD renegociación", "dest", p.ApkPhone, "err", err)
		} else {
			slog.Info("RANSWER aplicado", "dest", p.ApkPhone, "pistas", added)
			for _, t := range pc.GetTransceivers() {
				slog.Info("post-renego transceiver", "dest", p.ApkPhone,
					"mid", t.Mid(), "kind", t.Kind().String(), "dir", t.Direction().String(),
					"sender", t.Sender() != nil)
			}
			for _, src := range srcs {
				p.sendDCControl(map[string]interface{}{"type": "track", "from": src})
			}
		}
	case <-time.After(25 * time.Second):
		slog.Warn("RANSWER timeout", "dest", p.ApkPhone)
		// Rollback a stable para no envenenar las siguientes renegociaciones.
		if pc.SignalingState() == webrtc.SignalingStateHaveLocalOffer {
			if err := pc.SetRemoteDescription(webrtc.SessionDescription{Type: webrtc.SDPTypeRollback}); err != nil {
				slog.Error("rollback", "dest", p.ApkPhone, "err", err)
			}
		}
	}
}

// ---------- puente de DataChannel ----------

func broadcastGroupChat(room *GroupRoom, fromApk, body string) {
	env, _ := json.Marshal(map[string]string{"type": "chat", "from": fromApk, "body": body})
	n := 0
	eachPeer(room, fromApk, func(peer *GroupParticipant) {
		if peer.sendDC(string(env)) {
			n++
		}
	})
	slog.Info("GC chat", "room", room.ID, "from", fromApk, "entregado_a", n, "len", len(body))
}

func (p *GroupParticipant) sendDCControl(m map[string]interface{}) {
	env, _ := json.Marshal(m)
	p.sendDC(string(env))
}

func (p *GroupParticipant) sendDC(s string) bool {
	p.mu.Lock()
	dc := p.dc
	p.mu.Unlock()
	if dc == nil || dc.ReadyState() != webrtc.DataChannelStateOpen {
		return false
	}
	if err := dc.SendText(s); err != nil {
		slog.Warn("DC send", "apk", p.ApkPhone, "err", err)
		return false
	}
	return true
}

// ---------- ciclo de vida del participante ----------

func (p *GroupParticipant) alive() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return !p.closed
}

func (p *GroupParticipant) enqueue(f func()) {
	select {
	case p.sigCh <- f:
	case <-p.done:
	default:
		slog.Warn("sigCh lleno o cerrado", "apk", p.ApkPhone)
	}
}

func (p *GroupParticipant) worker() {
	for {
		select {
		case <-p.done:
			return
		case f := <-p.sigCh:
			func() {
				defer func() {
					if r := recover(); r != nil {
						slog.Error("worker panic", "apk", p.ApkPhone, "err", r)
					}
				}()
				f()
			}()
		}
	}
}

func (p *GroupParticipant) shutdown() {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	p.closed = true
	pc := p.pc
	p.pc = nil
	p.dc = nil
	tun := p.tunnel
	p.tunnel = nil
	p.mu.Unlock()
	close(p.done) // worker y enqueue terminan
	if tun != nil {
		tun.Close() // salas VPN: cerrar túnel (PC + streams + DC)
	}
	if pc != nil {
		pc.Close() // dispara OnConnectionStateChange(Closed) → leaveGroup idempotente
	}
}

// ---------- helpers de sala / gestor ----------

func (g *GroupManager) findRoom(id string) *GroupRoom {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.rooms[id]
}

func (r *GroupRoom) find(apk string) *GroupParticipant {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.participants[apk]
}

// ensureParticipant registra un participante nuevo (idempotente).
func (r *GroupRoom) ensureParticipant(apkPhone, bridgePhone string) *GroupParticipant {
	r.mu.Lock()
	if p, ok := r.participants[apkPhone]; ok {
		r.mu.Unlock()
		return p
	}
	p := &GroupParticipant{
		ApkPhone:    apkPhone,
		BridgePhone: bridgePhone,
		senders:     map[string]*webrtc.RTPSender{},
		sigCh:       make(chan func(), 32),
		answerCh:    make(chan string, 4),
		done:        make(chan struct{}),
		joinedAt:    time.Now(),
	}
	r.participants[apkPhone] = p
	r.mu.Unlock()
	go p.worker()
	return p
}

// eachPeer ejecuta fn(peer) para cada participante ≠ except (copia estable).
func eachPeer(room *GroupRoom, except string, fn func(peer *GroupParticipant)) {
	room.mu.Lock()
	peers := make([]*GroupParticipant, 0, len(room.participants))
	for _, peer := range room.participants {
		if peer.ApkPhone != except {
			peers = append(peers, peer)
		}
	}
	room.mu.Unlock()
	for _, peer := range peers {
		fn(peer)
	}
}

func sendGroupJSON(xmpp *todus.XmppClient, toJID, prefix string, v interface{}) error {
	if xmpp == nil {
		return fmt.Errorf("sin XMPP")
	}
	body, _ := json.Marshal(v)
	if err := xmpp.SendMessage(toJID, prefix+":"+string(body)); err != nil {
		return err
	}
	slog.Info(prefix+" enviado", "to", toJID)
	return nil
}

// newGroupPC crea la PeerConnection del participante con TURN forzado.
// NOTA: hay que registrar los códecs por defecto (NewAPI solo no lo hace:
// sin MediaEngine no hay receivers y OnTrack nunca dispara — bug encontrado
// en pruebas) y los interceptores por defecto (NACK/RTCP).
func newGroupPC(turn *todus.TurnCreds) (*webrtc.PeerConnection, error) {
	ice := make([]webrtc.ICEServer, 0, len(turn.URIs))
	for _, u := range turn.URIs {
		ice = append(ice, webrtc.ICEServer{URLs: []string{u}, Username: turn.Username, Credential: turn.Password})
	}
	m := &webrtc.MediaEngine{}
	if err := m.RegisterDefaultCodecs(); err != nil {
		return nil, err
	}
	ir := &interceptor.Registry{}
	if err := webrtc.RegisterDefaultInterceptors(m, ir); err != nil {
		return nil, err
	}
	se := webrtc.SettingEngine{LoggerFactory: &pionlog.Factory{}}
	api := webrtc.NewAPI(
		webrtc.WithMediaEngine(m),
		webrtc.WithInterceptorRegistry(ir),
		webrtc.WithSettingEngine(se),
	)
	return api.NewPeerConnection(webrtc.Configuration{
		ICEServers:         ice,
		ICETransportPolicy: webrtc.ICETransportPolicyRelay,
		SDPSemantics:       webrtc.SDPSemanticsUnifiedPlan,
	})
}

// roomStatus — estado para /rooms.
type roomStatus struct {
	Room         string   `json:"room"`
	Kind         string   `json:"kind"` // "audio" | "vpn"
	Participants []string `json:"participants"`
	TracksFwd    int      `json:"tracks_forwarded"`
	Dcs          int      `json:"datachannels_open"`
	VpnStreams   int      `json:"vpn_streams_open"`
}

func (g *GroupManager) Status() []roomStatus {
	g.mu.Lock()
	rooms := make([]*GroupRoom, 0, len(g.rooms))
	for _, r := range g.rooms {
		rooms = append(rooms, r)
	}
	g.mu.Unlock()

	out := make([]roomStatus, 0, len(rooms))
	for _, r := range rooms {
		st := roomStatus{Room: r.ID, Kind: r.Kind}
		r.mu.Lock()
		for apk, p := range r.participants {
			st.Participants = append(st.Participants, apk)
			p.mu.Lock()
			if p.hasFwd {
				st.TracksFwd++
			}
			if p.dc != nil && p.dc.ReadyState() == webrtc.DataChannelStateOpen {
				st.Dcs++
			}
			if t := p.tunnel; t != nil {
				st.VpnStreams += t.OpenStreams()
				st.Dcs++ // el túnel también vive sobre un DataChannel abierto
			}
			p.mu.Unlock()
		}
		r.mu.Unlock()
		out = append(out, st)
	}
	return out
}

// parseGroupMsg3 extrae 3 campos de "PREFIX:<a>:<b>:<resto>".
func parseGroupMsg3(msg, prefix string) (a, b, rest string, ok bool) {
	body := strings.TrimPrefix(msg, prefix+":")
	parts := strings.SplitN(body, ":", 3)
	if len(parts) < 3 || parts[0] == "" || parts[1] == "" || parts[2] == "" {
		return "", "", "", false
	}
	return parts[0], parts[1], parts[2], true
}

// parseGroupMsg2 extrae 2 campos de "PREFIX:<a>:<b>".
func parseGroupMsg2(msg, prefix string) (a, b string, ok bool) {
	body := strings.TrimPrefix(msg, prefix+":")
	parts := strings.SplitN(body, ":", 2)
	if len(parts) < 2 || parts[0] == "" || parts[1] == "" {
		return "", "", false
	}
	return parts[0], parts[1], true
}
