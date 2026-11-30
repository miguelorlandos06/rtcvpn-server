// groupvpn.go — VPN sobre llamadas grupales: el DataChannel de cada
// participante es un túnel completo hacia Internet.
//
//	                       ┌───────────────────────────────┐
//	APK 1 ◄──TURN──► [PC] ─┤                               │ ─► Internet (TCP/UDP)
//	APK 2 ◄──TURN──► [PC] ─┤   sala "vpn" (número central) │ ─► Internet (TCP/UDP)
//	APK N ◄──TURN──► [PC] ─┤   N túneles, 0 slots del pool │ ─► Internet (TCP/UDP)
//	                       └───────────────────────────────┘
//
// El flujo ES el de llamada grupal (GCALL/GOFFER/GANSWER/GLEFT) pero la sala
// es de tipo VPN: sin audio, sin renegociación y con el DataChannel hablando
// el protocolo de framing binario del túnel (tunnelproto: OPEN/OPENED/DATA/
// CLOSE/ERR/PING/PONG) en vez del JSON de chat.
//
// Ventajas frente al túnel 1:1 del pool:
//
//   - La señalización de TODOS los clientes atraviesa el NÚMERO CENTRAL
//     (5351430352): un solo teléfono soporta N VPN simultáneas porque XMPP es
//     full-duplex y las salas no consumen slots del pool.
//   - El pool queda libre para los túneles 1:1 legacy (CALL/OFFER) y para los
//     puentes de audio de las salas normales.
//   - El número de VPN concurrentes lo limita el ancho de banda del TURN, no
//     la cantidad de números del pool.
//
// Convención de salas: todo room cuyo ID empiece por "vpn" es una sala VPN
// (la APK usa "vpn" por defecto). El resto de salas conservan el SFU de audio.
package main

import (
	"log/slog"
	"time"

	"rtcvpn-server-go/internal/todus"
)

// VpnRoomPrefix — prefijo de sala que activa el modo VPN.
const VpnRoomPrefix = "vpn"

// IsVpnRoom informa si una sala es de tipo VPN (DataChannel = túnel).
func IsVpnRoom(roomID string) bool {
	return len(roomID) >= len(VpnRoomPrefix) && roomID[:len(VpnRoomPrefix)] == VpnRoomPrefix
}

// handleGroupVpnOffer procesa el GOFFER de un participante de una sala VPN:
// crea el túnel (answerer con TURN forzado, DataChannel = túnel), aplica el
// offer, envía el GANSWER con los candidatos reunidos y deja el túnel vivo
// hasta GLEFT / cierre del DC / fallo de la PC.
func handleGroupVpnOffer(roomID, apkPhone, sdp, bridgePhone string) error {
	room := groups.findRoom(roomID)
	if room == nil {
		return errMissingRoom(roomID)
	}
	p := room.find(apkPhone)
	if p == nil {
		return errMissingParticipant(apkPhone, roomID)
	}
	if p.BridgePhone != bridgePhone {
		return errWrongBridge(bridgePhone, p.BridgePhone)
	}
	turn := pool.TurnOf(bridgePhone)
	if turn == nil {
		return errNoTurn(bridgePhone)
	}

	// Re-OFFER (rellamada de la APK): cerrar el túnel anterior del participante.
	p.mu.Lock()
	if p.tunnel != nil {
		slog.Info("cerrando túnel VPN anterior para re-GOFFER", "apk", apkPhone)
		p.tunnel.Close()
		p.tunnel = nil
	}
	p.mu.Unlock()

	// Túnel answerer: PeerConnection TURN-relay-only + DataChannel entrante.
	tunnel, err := NewAnswerer(turn)
	if err != nil {
		return err
	}

	// OFFER → ANSWER (con candidatos: vanilla ICE, sin trickle).
	answer, err := tunnel.ProcessOffer(sdp)
	if err != nil {
		tunnel.Close()
		return err
	}
	xmpp := pool.GetXmpp(bridgePhone)
	if xmpp == nil {
		tunnel.Close()
		return errNoXmpp()
	}
	if err := xmpp.SendMessage(todus.BuildJID(apkPhone), "GANSWER:"+roomID+":"+answer); err != nil {
		tunnel.Close()
		return err
	}
	slog.Info("GANSWER (VPN) enviado", "apk", apkPhone, "room", roomID, "sdp_len", len(answer))

	p.mu.Lock()
	p.tunnel = tunnel
	p.mu.Unlock()

	// Vigilar la apertura del DataChannel: si no abre en 30 s, liberar.
	go func() {
		if !tunnel.WaitDataChannelOpen(30 * time.Second) {
			slog.Warn("VPN DataChannel no abrió", "apk", apkPhone, "room", roomID)
			leaveGroup(roomID, apkPhone, "vpn_dc_timeout")
			return
		}
		slog.Info("VPN DataChannel ABIERTO", "apk", apkPhone, "room", roomID,
			"bridge", bridgePhone, "turn_user", turn.Username)
	}()

	// Cierre del DataChannel → salida de la sala (idempotente).
	tunnel.OnClosed(func() {
		slog.Info("VPN DataChannel cerrado", "apk", apkPhone, "room", roomID)
		leaveGroup(roomID, apkPhone, "vpn_dc_closed")
	})
	return nil
}

// ---------- errores con texto (evita import cycle con fmt en hot paths) ----

func errMissingRoom(roomID string) error {
	return &vpnErr{"sala " + roomID + " no existe (¿GCALL primero?)"}
}
func errMissingParticipant(apk, room string) error {
	return &vpnErr{"participante " + apk + " no está en la sala " + room}
}
func errWrongBridge(got, want string) error {
	return &vpnErr{"GOFFER llegó por bridge " + got + " pero el participante usa " + want}
}
func errNoTurn(phone string) error { return &vpnErr{"sin TURN creds para " + phone} }
func errNoXmpp() error             { return &vpnErr{"XMPP no disponible"} }

type vpnErr struct{ msg string }

func (e *vpnErr) Error() string { return e.msg }
