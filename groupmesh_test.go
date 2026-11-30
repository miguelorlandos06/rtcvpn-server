// groupmesh_test.go — tests unitarios de la lógica de salas MESH v3 con
// transporte de señalización mockeado (sin red).
package main

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

// newTestMesh crea un MeshManager con transporte mock que graba todo lo enviado.
func newTestMesh(central string, max int) (*MeshManager, *[]string) {
	sent := &[]string{}
	m := NewMeshManager(central, max)
	m.sendTo = func(toPhone, body string) error {
		*sent = append(*sent, toPhone+"|"+body)
		return nil
	}
	return m, sent
}

func lastTo(sent *[]string, to string) string {
	for i := len(*sent) - 1; i >= 0; i-- {
		if strings.HasPrefix((*sent)[i], to+"|") {
			return strings.TrimPrefix((*sent)[i], to+"|")
		}
	}
	return ""
}

func TestMeshJoinWelcomeYPeer(t *testing.T) {
	m, sent := newTestMesh("5351430352", 8)

	// Primer par: GWELCOME sin pares.
	if err := m.HandleJoin("vpn", "5311111111", "5351430352"); err != nil {
		t.Fatalf("join A: %v", err)
	}
	w := lastTo(sent, "5311111111")
	if !strings.HasPrefix(w, "GWELCOME:") {
		t.Fatalf("esperaba GWELCOME, llegó %q", w)
	}
	var wel MeshWelcome
	if err := json.Unmarshal([]byte(strings.TrimPrefix(w, "GWELCOME:")), &wel); err != nil {
		t.Fatalf("GWELCOME json: %v", err)
	}
	if wel.Room != "vpn" || wel.Central != "5351430352" || wel.Phone != "5311111111" || len(wel.Peers) != 0 || wel.Proto != 3 {
		t.Fatalf("GWELCOME mal: %+v", wel)
	}

	// Segundo par: GWELCOME con el primero y MPEER hacia el primero.
	if err := m.HandleJoin("vpn", "5322222222", "5351430352"); err != nil {
		t.Fatalf("join B: %v", err)
	}
	w2 := lastTo(sent, "5322222222")
	if !strings.HasPrefix(w2, "GWELCOME:") {
		t.Fatalf("esperaba GWELCOME B, llegó %q", w2)
	}
	var wel2 MeshWelcome
	json.Unmarshal([]byte(strings.TrimPrefix(w2, "GWELCOME:")), &wel2)
	if len(wel2.Peers) != 1 || wel2.Peers[0] != "5311111111" {
		t.Fatalf("GWELCOME B debería listar a A: %+v", wel2)
	}
	if p := lastTo(sent, "5311111111"); !strings.HasPrefix(p, "MPEER:") || !strings.Contains(p, "5322222222") {
		t.Fatalf("A debería recibir MPEER de B, llegó %q", p)
	}

	// Re-GJOIN (latido): GWELCOME fresco pero SIN re-notificar MPEER.
	nAntes := len(*sent)
	if err := m.HandleJoin("vpn", "5322222222", "5351430352"); err != nil {
		t.Fatalf("re-join B: %v", err)
	}
	for _, s := range (*sent)[nAntes:] {
		if strings.Contains(s, "MPEER:") {
			t.Fatalf("el latido re-notificó MPEER: %q", s)
		}
	}

	// Estado: 2 pares en la sala.
	st := m.Status()
	if len(st) != 1 || len(st[0].Peers) != 2 {
		t.Fatalf("status mal: %+v", st)
	}
}

func TestMeshJoinFueraDelCentral(t *testing.T) {
	m, _ := newTestMesh("5351430352", 8)
	if err := m.HandleJoin("vpn", "5311111111", "5399999999"); err == nil {
		t.Fatal("GJOIN por un número que no es el central debería fallar")
	}
}

func TestMeshRelayOfferAnswer(t *testing.T) {
	m, sent := newTestMesh("5351430352", 8)
	m.HandleJoin("vpn", "5311111111", "5351430352")
	m.HandleJoin("vpn", "5322222222", "5351430352")

	// MOFFER A→B (relay): B debe recibir "MOFFER:vpn:A:sdp".
	if err := m.HandleOffer("vpn", "5311111111", "5322222222", "SDP-OFERTA", "5351430352"); err != nil {
		t.Fatalf("relay offer: %v", err)
	}
	if o := lastTo(sent, "5322222222"); o != "MOFFER:vpn:5311111111:SDP-OFERTA" {
		t.Fatalf("relay offer mal: %q", o)
	}

	// MANSWER B→A (relay): A debe recibir "MANSWER:vpn:B:sdp".
	if err := m.HandleAnswer("vpn", "5322222222", "5311111111", "SDP-RESPUESTA", "5351430352"); err != nil {
		t.Fatalf("relay answer: %v", err)
	}
	if a := lastTo(sent, "5311111111"); a != "MANSWER:vpn:5322222222:SDP-RESPUESTA" {
		t.Fatalf("relay answer mal: %q", a)
	}

	// MOFFER de alguien que NO está en la sala: error.
	if err := m.HandleOffer("vpn", "5399999999", "5322222222", "sdp", "5351430352"); err == nil {
		t.Fatal("MOFFER de un intruso debería fallar")
	}
	// MOFFER hacia alguien que NO está en la sala: error.
	if err := m.HandleOffer("vpn", "5311111111", "5399999999", "sdp", "5351430352"); err == nil {
		t.Fatal("MOFFER hacia un intruso debería fallar")
	}
	// Relay por un número que no es el central: error.
	if err := m.HandleOffer("vpn", "5311111111", "5322222222", "sdp", "5399999999"); err == nil {
		t.Fatal("relay fuera del central debería fallar")
	}
}

func TestMeshLeftYSalaVacia(t *testing.T) {
	m, sent := newTestMesh("5351430352", 8)
	m.HandleJoin("vpn", "5311111111", "5351430352")
	m.HandleJoin("vpn", "5322222222", "5351430352")

	if err := m.HandleLeft("vpn", "5322222222"); err != nil {
		t.Fatalf("left: %v", err)
	}
	if g := lastTo(sent, "5311111111"); !strings.HasPrefix(g, "MPEERGONE:5322222222") {
		t.Fatalf("A debería recibir MPEERGONE de B: %q", g)
	}
	if st := m.Status(); len(st) != 1 || len(st[0].Peers) != 1 {
		t.Fatalf("la sala debería tener 1 par: %+v", st)
	}

	// Sale el último: la sala desaparece.
	if err := m.HandleLeft("vpn", "5311111111"); err != nil {
		t.Fatalf("left último: %v", err)
	}
	if st := m.Status(); len(st) != 0 {
		t.Fatalf("la sala vacía debería eliminarse: %+v", st)
	}
	// MLEFT de sala inexistente: no es error.
	if err := m.HandleLeft("vpn", "5311111111"); err != nil {
		t.Fatalf("left de sala inexistente: %v", err)
	}
}

func TestMeshMaxPares(t *testing.T) {
	m, _ := newTestMesh("5351430352", 2)
	if err := m.HandleJoin("vpn", "5311111111", "5351430352"); err != nil {
		t.Fatal(err)
	}
	if err := m.HandleJoin("vpn", "5322222222", "5351430352"); err != nil {
		t.Fatal(err)
	}
	if err := m.HandleJoin("vpn", "5333333333", "5351430352"); err == nil {
		t.Fatal("el tercer par debería rechazarse con max=2")
	}
	// El rechazado NO queda en la sala.
	for _, s := range m.Status() {
		for _, p := range s.Peers {
			if p.Phone == "5333333333" {
				t.Fatal("el par rechazado no debería estar en la sala")
			}
		}
	}
}

func TestMeshSweepExpulsaInactivos(t *testing.T) {
	m, sent := newTestMesh("5351430352", 8)
	m.HandleJoin("vpn", "5311111111", "5351430352")
	m.HandleJoin("vpn", "5322222222", "5351430352")

	// Envejecer artificialmente al par A.
	room := m.findRoom("vpn")
	room.mu.Lock()
	room.peers["5311111111"].LastSeen = time.Now().Add(-10 * time.Minute)
	room.mu.Unlock()

	exp, salas := m.Sweep()
	if exp != 1 || salas != 1 {
		t.Fatalf("sweep: exp=%d salas=%d", exp, salas)
	}
	if g := lastTo(sent, "5322222222"); !strings.HasPrefix(g, "MPEERGONE:5311111111") {
		t.Fatalf("B debería recibir MPEERGONE de A: %q", g)
	}
	if st := m.Status(); len(st) != 1 || len(st[0].Peers) != 1 || st[0].Peers[0].Phone != "5322222222" {
		t.Fatalf("tras sweep debería quedar solo B: %+v", st)
	}
}

func TestParseMeshMsg(t *testing.T) {
	// GJOIN/MLEFT con SplitN 2 (el teléfono no contiene ':').
	if a, b, ok := ParseMeshMsg2("GJOIN:vpn:5311111111", "GJOIN"); !ok || a != "vpn" || b != "5311111111" {
		t.Fatalf("parse2: %q %q %v", a, b, ok)
	}
	// MOFFER con SDP que contiene ':' y saltos de línea.
	sdp := "v=0\r\no=- 1 1 IN IP4 1.2.3.4\r\na=candidate:1 udp 1 1.2.3.4 3478 typ relay\r\n"
	if r, s, d, x, ok := ParseMeshMsg4("MOFFER:vpn:5311111111:5322222222:"+sdp, "MOFFER"); !ok ||
		r != "vpn" || s != "5311111111" || d != "5322222222" || x != sdp {
		t.Fatalf("parse4: %q %q %q %v", r, s, d, ok)
	}
	// Prefijo que no es: falla limpio.
	if _, _, _, _, ok := ParseMeshMsg4("MANSWER:x", "MOFFER"); ok {
		t.Fatal("parse4 no debería matchear MANSWER con prefijo MOFFER")
	}
}
