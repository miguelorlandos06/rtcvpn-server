// turnalloc — Prueba de capacidad de asignaciones TURN de toDus con las
// credenciales de un número: crea N allocations secuenciales y reporta
// cuáles prosperan. Responde a la pregunta: ¿cuántas PeerConnections puede
// sostener un solo username TURN?
//
//	turnalloc --phone 5350155246 --count 8
package main

import (
	"flag"
	"fmt"
	"log"
	"net"
	"time"

	"github.com/pion/turn/v2"

	"rtcvpn-server-go/internal/todus"
)

func main() {
	phone := flag.String("phone", "", "teléfono cuyas TURN creds probar")
	count := flag.Int("count", 8, "número de allocations a intentar")
	flag.Parse()
	if *phone == "" {
		log.Fatal("--phone requerido")
	}

	jwt, err := todus.LoginWithPhoneOnly(*phone)
	if err != nil {
		log.Fatalf("login: %v", err)
	}
	xmpp, err := todus.ConnectXmpp(*phone, jwt)
	if err != nil {
		log.Fatalf("xmpp: %v", err)
	}
	creds, err := xmpp.FetchTurnCreds()
	if err != nil {
		log.Fatalf("turn creds: %v", err)
	}
	fmt.Printf("TURN user=%s ttl=%d uris=%v\n", creds.Username, creds.TTL, creds.URIs)

	ok, fail := 0, 0
	for i := 0; i < *count; i++ {
		// Cada allocation en su propio puerto local, como harían PCs distintas.
		conn, err := net.ListenPacket("udp4", "0.0.0.0:0")
		if err != nil {
			fmt.Printf("alloc %d: LISTEN FAIL %v\n", i+1, err)
			fail++
			continue
		}
		client, err := turn.NewClient(&turn.ClientConfig{
			STUNServerAddr: "152.207.206.92:3478",
			TURNServerAddr: "152.207.206.92:3478",
			Conn:           conn,
			Username:       creds.Username,
			Password:       creds.Password,
		})
		var relay net.PacketConn
		if err == nil {
			err = client.Listen()
		}
		if err == nil {
			relay, err = client.Allocate()
		}
		if err != nil {
			fmt.Printf("alloc %2d: FAIL  %v\n", i+1, err)
			fail++
			if client != nil {
				client.Close()
			}
			conn.Close()
			continue
		}
		fmt.Printf("alloc %2d: OK (relay %s)\n", i+1, relay.LocalAddr())
		ok++
		defer relay.Close()
		// NO cerramos: mantenemos las allocations vivas para probar el límite real.
		defer client.Close()
		defer conn.Close()
		time.Sleep(200 * time.Millisecond)
	}
	fmt.Printf("\nResultado: %d OK, %d FAIL de %d intentos (username=%s)\n", ok, fail, *count, creds.Username)
	if fail > 0 {
		fmt.Println(">>> Hay límite de allocations por usuario o degradación del TURN.")
	} else {
		fmt.Println(">>> Sin límite aparente con este número de allocations.")
	}
}
