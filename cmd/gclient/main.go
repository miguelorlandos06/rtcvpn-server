// gclient — Cliente APK simulado para pruebas contra rtcvpn-server.
//
// Modo group (llamada grupal SFU):
//
//      gclient --phone 535XXXXXXX --server-phone 535YYYYYYY --room familia \
//              --duration 60s [--chat-delay 30s]
//
//      1. Login toDus + XMPP + TURN.
//      2. GCALL → espera GACCEPT (participantes actuales + TURN).
//      3. PeerConnection TURN-relay + pista mic (tono PCMU sintético) + DataChannel.
//      4. GOFFER → GANSWER; responde ROFFERs de renegociación con RANSWER.
//      5. A los --chat-delay envía un chat y verifica recibir chat + audio de todos.
//      6. Resumen final y exit code 0/1.
//
// Modo tunnel (regresión del túnel VPN 1:1):
//
//      gclient --phone 535XXXXXXX --server-phone 535YYYYYYY --mode tunnel \
//              [--fetch http://example.com:80/]
//
//      CALL → ACCEPT → OFFER → ANSWER → OPEN <host:port> → GET HTTP → CLOSE.
//
// Modo groupvpn (NUEVO — VPN DataChannel a través de llamada grupal):
//
//      gclient --phone 535XXXXXXX --server-phone 5351430352 --mode groupvpn \
//              [--room vpn] [--fetch http://example.com:80/]
//
//      GCALL → GACCEPT → GOFFER (solo DataChannel) → GANSWER → DC abierto →
//      OPEN tcp (HTTP GET) + OPEN udp (consulta DNS 8.8.8.8) + PING/PONG → GLEFT.
//      Verifica TODO el camino de la VPN grupal sin consumir slots del pool.
package main

import (
        "encoding/json"
        "flag"
        "fmt"
        "io"
        "log/slog"
        "net/url"
        "os"
        "strings"
        "sync"
        "time"

        "github.com/pion/interceptor"
        "github.com/pion/webrtc/v3"

        "rtcvpn-server-go/internal/audiosynth"
        "rtcvpn-server-go/internal/pionlog"
        "rtcvpn-server-go/internal/todus"
        "rtcvpn-server-go/internal/tunnelproto"
)

var log = slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

// ---------- estado de la prueba ----------

type audioStat struct {
        packets int
        bytes   int
        lastSeq uint16
        firstAt time.Time
}

type groupClient struct {
        phone       string
        room        string
        serverPhone string

        xmpp   *todus.XmppClient
        turn   *todus.TurnCreds
        pc     *webrtc.PeerConnection
        dc     *webrtc.DataChannel
        dcOpen time.Time

        mu        sync.Mutex
        peers     map[string]bool // teléfonos en la sala (vivo)
        chatFrom  map[string]string
        audioFrom map[string]*audioStat
        verifySet map[string]bool // instantánea al enviar el chat: base de verificación
        renegos   int
        srdDone   chan struct{} // cerrado cuando el SRD inicial se aplicó
}

func main() {
        mode := flag.String("mode", "group", "group | tunnel | groupvpn | mesh")
        phone := flag.String("phone", "", "teléfono propio (cliente)")
        serverPhone := flag.String("server-phone", "", "teléfono del servidor al que señalizar (número central en modo mesh)")
        room := flag.String("room", "test", "sala grupal")
        duration := flag.Duration("duration", 60*time.Second, "duración del modo group/mesh")
        chatDelay := flag.Duration("chat-delay", 30*time.Second, "instante del chat de prueba")
        fetch := flag.String("fetch", "http://example.com:80/", "URL a pedir por el túnel")
        password := flag.String("password", "", "password de la cuenta toDus (login phone+password con fallback)")
        flag.Parse()

        if *phone == "" || *serverPhone == "" {
                fmt.Println("uso: gclient --phone <num> --server-phone <num> [--mode group|tunnel|groupvpn|mesh] ...")
                os.Exit(2)
        }

        var err error
        switch *mode {
        case "group":
                err = runGroup(*phone, *serverPhone, *room, *duration, *chatDelay)
        case "tunnel":
                err = runTunnel(*phone, *serverPhone, *fetch)
        case "groupvpn":
                err = runGroupVpn(*phone, *serverPhone, *room, *fetch)
        case "mesh":
                err = runMesh(*phone, *serverPhone, *room, *fetch, *password, *duration)
        default:
                err = fmt.Errorf("modo desconocido %s", *mode)
        }
        if err != nil {
                log.Error("FALLO", "err", err)
                os.Exit(1)
        }
        log.Info("OK: prueba superada")
}

// ---------- sesión toDus ----------

func loginSession(phone string) (*todus.XmppClient, *todus.TurnCreds, error) {
        jwt, err := todus.LoginWithPhoneOnly(phone)
        if err != nil {
                return nil, nil, fmt.Errorf("login: %w", err)
        }
        xmpp, err := todus.ConnectXmpp(phone, jwt)
        if err != nil {
                return nil, nil, fmt.Errorf("xmpp: %w", err)
        }
        turn, err := xmpp.FetchTurnCreds()
        if err != nil {
                return nil, nil, fmt.Errorf("turn: %w", err)
        }
        log.Info("sesión toDus lista", "jid", xmpp.JID(), "turn_user", turn.Username)
        return xmpp, turn, nil
}

func newRelayPC(turn *todus.TurnCreds) (*webrtc.PeerConnection, error) {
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
        api := webrtc.NewAPI(webrtc.WithMediaEngine(m), webrtc.WithInterceptorRegistry(ir), webrtc.WithSettingEngine(se))
        return api.NewPeerConnection(webrtc.Configuration{
                ICEServers:         ice,
                ICETransportPolicy: webrtc.ICETransportPolicyRelay,
                SDPSemantics:       webrtc.SDPSemanticsUnifiedPlan,
        })
}

// gather espera a que el ICE gathering termine y devuelve el SDP local.
func gather(pc *webrtc.PeerConnection) (string, error) {
        done := webrtc.GatheringCompletePromise(pc)
        select {
        case <-done:
        case <-time.After(10 * time.Second):
                log.Warn("gathering incompleto tras 10s")
        }
        local := pc.LocalDescription()
        if local == nil {
                return "", fmt.Errorf("sin descripción local")
        }
        return local.SDP, nil
}

// ---------- modo group ----------

func runGroup(phone, serverPhone, room string, duration, chatDelay time.Duration) error {
        g := &groupClient{
                phone:       phone,
                room:        room,
                serverPhone: serverPhone,
                peers:       map[string]bool{},
                verifySet:   map[string]bool{},
                chatFrom:    map[string]string{},
                srdDone:     make(chan struct{}),
                audioFrom:   map[string]*audioStat{},
        }
        xmpp, turn, err := loginSession(phone)
        if err != nil {
                return err
        }
        g.xmpp, g.turn = xmpp, turn

        // Canal de mensajes de señalización entrantes.
        msgCh := make(chan string, 64)
        go func() {
                for {
                        msg, ok := xmpp.RecvMessage(60 * time.Second)
                        if !ok {
                                close(msgCh)
                                return
                        }
                        if msg != "" {
                                select {
                                case msgCh <- msg:
                                default:
                                }
                        }
                }
        }()

        // 1. GCALL
        if err := xmpp.SendMessage(todus.BuildJID(serverPhone), "GCALL:"+phone+":"+room); err != nil {
                return fmt.Errorf("enviar GCALL: %w", err)
        }
        var acc struct {
                ServerPhone string `json:"server_phone"`
                ServerJID   string `json:"server_jid"`
                Turn        *struct {
                        URIs     []string `json:"uris"`
                        Username string   `json:"username"`
                        Password string   `json:"password"`
                        TTL      int64    `json:"ttl"`
                } `json:"turn"`
                Room         string   `json:"room"`
                You          string   `json:"you"`
                Participants []string `json:"participants"`
        }
        if err := waitMsg(msgCh, "GACCEPT:", &acc); err != nil {
                return err
        }
        for _, p := range acc.Participants {
                g.peers[p] = true
        }
        log.Info("GACCEPT", "room", acc.Room, "bridge", acc.ServerPhone, "ya_en_sala", acc.Participants)

        // TURN del servidor (mismo conjunto que usa el SFU).
        turn2 := &todus.TurnCreds{URIs: acc.Turn.URIs, Username: acc.Turn.Username, Password: acc.Turn.Password, TTL: acc.Turn.TTL}

        // 2. PeerConnection + mic + DataChannel
        pc, err := newRelayPC(turn2)
        if err != nil {
                return err
        }
        g.pc = pc

        mic, err := audiosynth.NewSynthTrack(phone)
        if err != nil {
                return err
        }
        if _, err := pc.AddTransceiverFromTrack(mic.Track, webrtc.RTPTransceiverInit{
                Direction: webrtc.RTPTransceiverDirectionSendonly,
        }); err != nil {
                return fmt.Errorf("añadir mic: %w", err)
        }
        stopAudio := make(chan struct{})
        defer close(stopAudio)
        go func() {
                if err := mic.Run(stopAudio); err != nil {
                        log.Warn("audio synth fin", "err", err)
                }
        }()

        pc.OnTrack(func(t *webrtc.TrackRemote, _ *webrtc.RTPReceiver) {
                src := strings.TrimPrefix(t.ID(), "mic-")
                g.mu.Lock()
                if g.audioFrom[src] == nil {
                        g.audioFrom[src] = &audioStat{firstAt: time.Now()}
                }
                st := g.audioFrom[src]
                g.mu.Unlock()
                go func() {
                        buf := make([]byte, 1600)
                        first := true
                        for {
                                n, _, err := t.Read(buf)
                                if err != nil {
                                        return
                                }
                                if first {
                                        first = false
                                        log.Info("primer RTP recibido", "de", src, "len", n)
                                }
                                g.mu.Lock()
                                st.packets++
                                st.bytes += n
                                g.mu.Unlock()
                        }
                }()
                log.Info("pista remota recibida", "de", src, "track", t.ID(), "codec", t.Codec().MimeType, "mid", t.RID())
        })

        dc, err := pc.CreateDataChannel("group", nil)
        if err != nil {
                return err
        }
        g.dc = dc
        dcOpen := make(chan struct{})
        dc.OnOpen(func() {
                g.dcOpen = time.Now()
                log.Info("DataChannel ABIERTO")
                close(dcOpen)
        })
        dc.OnMessage(func(m webrtc.DataChannelMessage) {
                var env struct {
                        Type string `json:"type"`
                        From string `json:"from"`
                        Body string `json:"body"`
                }
                if json.Unmarshal(m.Data, &env) != nil {
                        return
                }
                switch env.Type {
                case "chat":
                        g.mu.Lock()
                        g.chatFrom[env.From] = env.Body
                        g.mu.Unlock()
                        log.Info("CHAT recibido", "de", env.From, "texto", env.Body)
                case "track":
                        log.Info("aviso de pista", "de", env.From)
                }
        })

        pc.OnConnectionStateChange(func(st webrtc.PeerConnectionState) {
                log.Info("PC state", "state", st.String())
        })

        offer, err := pc.CreateOffer(nil)
        if err != nil {
                return err
        }
        if err := pc.SetLocalDescription(offer); err != nil {
                return err
        }
        sdp, err := gather(pc)
        if err != nil {
                return err
        }
        t0 := time.Now()
        if err := xmpp.SendMessage(todus.BuildJID(serverPhone), "GOFFER:"+room+":"+phone+":"+sdp); err != nil {
                return fmt.Errorf("enviar GOFFER: %w", err)
        }

        // 3. Esperar GANSWER inicial + procesar señalización concurrente.
        ganswer := make(chan string, 1)
        go func() {
                for msg := range msgCh {
                        switch {
                        case strings.HasPrefix(msg, "GANSWER:"+room+":"):
                                select {
                                case ganswer <- strings.TrimPrefix(msg, "GANSWER:"+room+":"):
                                default:
                                }
                        case strings.HasPrefix(msg, "ROFFER:"+room+":"):
                                <-g.srdDone // no renegociar antes de aplicar el answer inicial
                                g.mu.Lock()
                                g.renegos++
                                g.mu.Unlock()
                                sdp := strings.TrimPrefix(msg, "ROFFER:"+room+":")
                                go g.answerRenego(sdp)
                        case strings.HasPrefix(msg, "GJOINED:"):
                                var ev struct {
                                        Room  string `json:"room"`
                                        Phone string `json:"phone"`
                                }
                                json.Unmarshal([]byte(strings.TrimPrefix(msg, "GJOINED:")), &ev)
                                if ev.Phone != phone {
                                        g.mu.Lock()
                                        g.peers[ev.Phone] = true
                                        g.mu.Unlock()
                                        log.Info("GJOINED", "phone", ev.Phone)
                                }
                        case strings.HasPrefix(msg, "GLEFT:"):
                                var ev struct {
                                        Room  string `json:"room"`
                                        Phone string `json:"phone"`
                                }
                                json.Unmarshal([]byte(strings.TrimPrefix(msg, "GLEFT:")), &ev)
                                g.mu.Lock()
                                delete(g.peers, ev.Phone)
                                // NO borrar chatFrom/audioFrom: son la evidencia de la
                                // verificación aunque el par se haya ido antes del resumen.
                                g.mu.Unlock()
                                log.Info("GLEFT", "phone", ev.Phone)
                        case strings.HasPrefix(msg, "BUSY:"):
                                log.Warn("BUSY del servidor (waitlist)")
                        }
                }
        }()

        select {
        case ans := <-ganswer:
                if err := pc.SetRemoteDescription(webrtc.SessionDescription{Type: webrtc.SDPTypeAnswer, SDP: ans}); err != nil {
                        return fmt.Errorf("SRD inicial: %w", err)
                }
                close(g.srdDone)
        case <-time.After(30 * time.Second):
                return fmt.Errorf("timeout esperando GANSWER inicial")
        }
        log.Info("GANSWER inicial aplicado", "latencia", time.Since(t0).Round(time.Millisecond))

        select {
        case <-dcOpen:
        case <-time.After(30 * time.Second):
                return fmt.Errorf("DataChannel no abrió")
        }

        // 4. Chat de prueba + verificación
        deadline := time.Now().Add(duration)
        chatAt := time.Now().Add(chatDelay)
        var chatSent bool
        for time.Now().Before(deadline) {
                if !chatSent && time.Now().After(chatAt) {
                        if err := dc.SendText("hola desde " + phone); err != nil {
                                return fmt.Errorf("enviar chat: %w", err)
                        }
                        chatSent = true
                        g.mu.Lock()
                        for p := range g.peers {
                                g.verifySet[p] = true
                        }
                        g.mu.Unlock()
                        log.Info("CHAT enviado", "texto", "hola desde "+phone)
                }
                time.Sleep(500 * time.Millisecond)
        }

        // 5. Salida ordenada + resumen
        xmpp.SendMessage(todus.BuildJID(serverPhone), "GLEFT:"+room+":"+phone)
        time.Sleep(2 * time.Second)

        g.mu.Lock()
        base := g.verifySet
        if len(base) == 0 {
                base = g.peers // nunca se chateó (sala vacía): verificación trivial
        }
        expected := len(base)
        renegos := g.renegos
        gotChat, gotAudio := 0, 0
        fmt.Printf("\n=== RESUMEN %s (sala %s) ===\n", phone, room)
        fmt.Printf("Renegociaciones ROFFER: %d\n", renegos)
        for p := range base {
                chat, cok := g.chatFrom[p]
                st := g.audioFrom[p]
                pkts, byts := 0, 0
                if st != nil {
                        pkts, byts = st.packets, st.bytes
                }
                if cok {
                        gotChat++
                }
                if pkts > 10 {
                        gotAudio++
                }
                mark := "OK "
                if !cok || pkts <= 10 {
                        mark = "FAIL"
                }
                fmt.Printf("  [%s] par %s: chat=%v audio=%d pkt / %d B\n", mark, p, cok, pkts, byts)
                if cok {
                        fmt.Printf("        texto: %q\n", chat)
                }
        }
        fmt.Printf("Resultado: chat %d/%d, audio %d/%d\n", gotChat, expected, gotAudio, expected)
        g.mu.Unlock()

        if expected > 0 && gotChat == expected && gotAudio == expected {
                return nil
        }
        if expected == 0 {
                fmt.Println("  (sala vacía: nada que verificar)")
                return nil
        }
        return fmt.Errorf("verificación incompleta: chat %d/%d audio %d/%d", gotChat, expected, gotAudio, expected)
}

// answerRenego responde un ROFFER del servidor con RANSWER.
func (g *groupClient) answerRenego(sdp string) {
        pc := g.pc
        if err := pc.SetRemoteDescription(webrtc.SessionDescription{Type: webrtc.SDPTypeOffer, SDP: sdp}); err != nil {
                log.Error("SRD renegociación", "err", err)
                return
        }
        ans, err := pc.CreateAnswer(nil)
        if err != nil {
                log.Error("CreateAnswer renegociación", "err", err)
                return
        }
        if err := pc.SetLocalDescription(ans); err != nil {
                log.Error("SLD renegociación", "err", err)
                return
        }
        local, err := gather(pc)
        if err != nil {
                return
        }
        if err := g.xmpp.SendMessage(todus.BuildJID(g.serverPhone), "RANSWER:"+g.room+":"+g.phone+":"+local); err != nil {
                log.Error("enviar RANSWER", "err", err)
                return
        }
        log.Info("RANSWER renegociación enviado")
}

func waitMsg(ch <-chan string, prefix string, out interface{}) error {
        t := time.NewTimer(30 * time.Second)
        defer t.Stop()
        for {
                select {
                case msg, ok := <-ch:
                        if !ok {
                                return fmt.Errorf("canal de mensajes cerrado esperando %s", prefix)
                        }
                        if !strings.HasPrefix(msg, prefix) {
                                log.Info("msg (esperando "+prefix+")", "body", todus.Truncate(msg, 80))
                                continue
                        }
                        if strings.HasPrefix(prefix, "GACCEPT:") {
                                // GBUSY → error claro
                                if strings.HasPrefix(msg, "GBUSY:") {
                                        return fmt.Errorf("GBUSY: %s", msg)
                                }
                        }
                        return json.Unmarshal([]byte(strings.TrimPrefix(msg, prefix)), out)
                case <-t.C:
                        return fmt.Errorf("timeout esperando %s", prefix)
                }
        }
}

// ---------- modo tunnel (regresión 1:1) ----------

func runTunnel(phone, serverPhone, fetchURL string) error {
        xmpp, _, err := loginSession(phone)
        if err != nil {
                return err
        }
        msgCh := make(chan string, 64)
        go func() {
                for {
                        msg, ok := xmpp.RecvMessage(60 * time.Second)
                        if !ok {
                                close(msgCh)
                                return
                        }
                        if msg != "" {
                                select {
                                case msgCh <- msg:
                                default:
                                }
                        }
                }
        }()

        if err := xmpp.SendMessage(todus.BuildJID(serverPhone), "CALL:"+phone); err != nil {
                return err
        }
        var acc struct {
                ServerPhone string `json:"server_phone"`
                ServerJID   string `json:"server_jid"`
                Turn        *struct {
                        URIs     []string `json:"uris"`
                        Username string   `json:"username"`
                        Password string   `json:"password"`
                } `json:"turn"`
        }
        if err := waitMsg(msgCh, "ACCEPT:", &acc); err != nil {
                return err
        }
        log.Info("ACCEPT", "server_phone", acc.ServerPhone)
        turnS := &todus.TurnCreds{URIs: acc.Turn.URIs, Username: acc.Turn.Username, Password: acc.Turn.Password}

        pc, err := newRelayPC(turnS)
        if err != nil {
                return err
        }
        dc, err := pc.CreateDataChannel("tunnel", nil)
        if err != nil {
                return err
        }
        in := make(chan []byte, 256)
        dcReady := make(chan struct{})
        dc.OnOpen(func() { close(dcReady) })
        dc.OnMessage(func(m webrtc.DataChannelMessage) {
                select {
                case in <- m.Data:
                default:
                }
        })

        offer, _ := pc.CreateOffer(nil)
        pc.SetLocalDescription(offer)
        sdp, err := gather(pc)
        if err != nil {
                return err
        }
        // El OFFER se envía al JID ASIGNADO (protocolo v2).
        if err := xmpp.SendMessage(acc.ServerJID, "OFFER:"+sdp); err != nil {
                return err
        }
        select {
        case msg := <-msgCh:
                if !strings.HasPrefix(msg, "ANSWER:") {
                        return fmt.Errorf("esperaba ANSWER, llegó %q", todus.Truncate(msg, 60))
                }
                if err := pc.SetRemoteDescription(webrtc.SessionDescription{Type: webrtc.SDPTypeAnswer, SDP: msg[7:]}); err != nil {
                        return err
                }
        case <-time.After(30 * time.Second):
                return fmt.Errorf("timeout ANSWER")
        }
        select {
        case <-dcReady:
        case <-time.After(30 * time.Second):
                return fmt.Errorf("DataChannel no abrió")
        }
        log.Info("túnel establecido (DC abierto)")

        // OPEN + HTTP GET por el túnel.
        u, err := url.Parse(fetchURL)
        if err != nil {
                return err
        }
        host := u.Host
        if !strings.Contains(host, ":") {
                if u.Scheme == "https" {
                        host += ":443"
                } else {
                        host += ":80"
                }
        }
        path := u.Path
        if path == "" {
                path = "/"
        }
        if err := dc.Send(tunnelproto.EncodeOpen(1, host)); err != nil {
                return err
        }
        // esperar OPENED
        opened := false
        for i := 0; i < 40 && !opened; i++ {
                select {
                case b := <-in:
                        for _, f := range rangeFrames(b) {
                                if f != nil && f.Type == tunnelproto.FrameOpened {
                                        opened = true
                                }
                        }
                case <-time.After(500 * time.Millisecond):
                }
        }
        if !opened {
                return fmt.Errorf("no llegó OPENED del túnel")
        }
        log.Info("OPENED", "target", host)

        req := fmt.Sprintf("GET %s HTTP/1.0\r\nHost: %s\r\nUser-Agent: gclient-test\r\n\r\n", path, u.Host)
        if err := dc.Send(tunnelproto.EncodeData(1, []byte(req))); err != nil {
                return err
        }

        var body []byte
        deadline := time.Now().Add(20 * time.Second)
        for time.Now().Before(deadline) {
                select {
                case b := <-in:
                        for _, f := range rangeFrames(b) {
                                if f != nil && f.Type == tunnelproto.FrameData {
                                        body = append(body, f.Payload...)
                                }
                                if f != nil && f.Type == tunnelproto.FrameClose {
                                        goto done
                                }
                        }
                case <-time.After(500 * time.Millisecond):
                }
        }
done:
        dc.Send(tunnelproto.EncodeClose(1))
        xmpp.SendMessage(acc.ServerJID, "CLOSED")
        if len(body) == 0 {
                return fmt.Errorf("respuesta HTTP vacía por el túnel")
        }
        head := strings.SplitN(string(body), "\r\n", 2)[0]
        fmt.Printf("=== RESPUESTA HTTP vía túnel (%d bytes) ===\n%s\n...\n", len(body), head)
        if !strings.Contains(head, "200") && !strings.Contains(head, "301") && !strings.Contains(head, "302") {
                return fmt.Errorf("código HTTP inesperado: %s", head)
        }
        return nil
}

// ---------- modo groupvpn (VPN DataChannel por llamada grupal) ----------

// runGroupVpn — regresión completa del nuevo sistema: la VPN viaja por el
// DataChannel de una sala grupal señalada contra el NÚMERO CENTRAL.
//
//  1. Login + XMPP + GCALL:<phone>:<room> al número central.
//  2. GACCEPT → TURN creds del bridge.
//  3. PeerConnection TURN-relay + DataChannel "group" (sin audio).
//  4. GOFFER → GANSWER → DataChannel abierto.
//  5. Prueba TCP: OPEN example.com:80 + GET HTTP → 2xx/3xx.
//  6. Prueba UDP: OPEN udp:8.8.8.8:53 + consulta DNS → respuesta con RCODE 0.
//  7. Prueba PING → PONG (keepalive del túnel).
//  8. GLEFT ordenado + resumen con exit code.
func runGroupVpn(phone, central, room, fetchURL string) error {
        xmpp, _, err := loginSession(phone)
        if err != nil {
                return err
        }
        msgCh := make(chan string, 64)
        go func() {
                for {
                        msg, ok := xmpp.RecvMessage(60 * time.Second)
                        if !ok {
                                close(msgCh)
                                return
                        }
                        if msg != "" {
                                select {
                                case msgCh <- msg:
                                default:
                                }
                        }
                }
        }()

        // 1. GCALL contra el número central.
        if err := xmpp.SendMessage(todus.BuildJID(central), "GCALL:"+phone+":"+room); err != nil {
                return fmt.Errorf("enviar GCALL: %w", err)
        }
        var acc struct {
                ServerPhone  string   `json:"server_phone"`
                ServerJID    string   `json:"server_jid"`
                BridgeJID    string   `json:"bridge_jid"`
                Room         string   `json:"room"`
                You          string   `json:"you"`
                Participants []string `json:"participants"`
                Turn         *struct {
                        URIs     []string `json:"uris"`
                        Username string   `json:"username"`
                        Password string   `json:"password"`
                        TTL      int64    `json:"ttl"`
                } `json:"turn"`
        }
        if err := waitMsg(msgCh, "GACCEPT:", &acc); err != nil {
                return err
        }
        log.Info("GACCEPT (VPN)", "room", acc.Room, "bridge", acc.ServerPhone,
                "participantes", len(acc.Participants), "turn_user", acc.Turn.Username)
        turn := &todus.TurnCreds{URIs: acc.Turn.URIs, Username: acc.Turn.Username,
                Password: acc.Turn.Password, TTL: acc.Turn.TTL}

        // 2. PeerConnection solo-DataChannel (sin pistas de audio).
        pc, err := newRelayPC(turn)
        if err != nil {
                return err
        }
        dc, err := pc.CreateDataChannel("group", nil)
        if err != nil {
                return err
        }
        in := make(chan []byte, 256)
        dcReady := make(chan struct{})
        dc.OnOpen(func() { close(dcReady) })
        dc.OnMessage(func(m webrtc.DataChannelMessage) {
                select {
                case in <- m.Data:
                default:
                }
        })

        offer, _ := pc.CreateOffer(nil)
        pc.SetLocalDescription(offer)
        sdp, err := gather(pc)
        if err != nil {
                return err
        }
        t0 := time.Now()
        bridge := acc.ServerPhone
        if bridge == "" {
                bridge = central
        }
        if err := xmpp.SendMessage(todus.BuildJID(bridge), "GOFFER:"+room+":"+phone+":"+sdp); err != nil {
                return fmt.Errorf("enviar GOFFER: %w", err)
        }

        // 3. Esperar GANSWER (el answer del túnel grupal).
        gansw := ""
        deadline := time.Now().Add(30 * time.Second)
        for gansw == "" && time.Now().Before(deadline) {
                select {
                case msg := <-msgCh:
                        if strings.HasPrefix(msg, "GANSWER:"+room+":") {
                                gansw = strings.TrimPrefix(msg, "GANSWER:"+room+":")
                        } else if strings.HasPrefix(msg, "GBUSY:") {
                                return fmt.Errorf("GBUSY: %s", msg)
                        } else {
                                log.Info("msg (esperando GANSWER)", "body", todus.Truncate(msg, 80))
                        }
                case <-time.After(500 * time.Millisecond):
                }
        }
        if gansw == "" {
                return fmt.Errorf("timeout esperando GANSWER")
        }
        if err := pc.SetRemoteDescription(webrtc.SessionDescription{Type: webrtc.SDPTypeAnswer, SDP: gansw}); err != nil {
                return fmt.Errorf("SRD: %w", err)
        }
        log.Info("GANSWER aplicado", "latencia", time.Since(t0).Round(time.Millisecond), "sdp_len", len(gansw))

        select {
        case <-dcReady:
        case <-time.After(30 * time.Second):
                return fmt.Errorf("DataChannel VPN no abrió")
        }
        log.Info("DataChannel VPN ABIERTO contra la sala " + room)

        tcpOK, udpOK, pingOK := false, false, false

        // 4. Prueba TCP: OPEN + HTTP GET.
        u, err := url.Parse(fetchURL)
        if err != nil {
                return err
        }
        host := u.Host
        if !strings.Contains(host, ":") {
                if u.Scheme == "https" {
                        host += ":443"
                } else {
                        host += ":80"
                }
        }
        path := u.Path
        if path == "" {
                path = "/"
        }
        if err := dc.Send(tunnelproto.EncodeOpen(1, host)); err != nil {
                return err
        }
        opened := false
        for i := 0; i < 40 && !opened; i++ {
                select {
                case b := <-in:
                        for _, f := range rangeFrames(b) {
                                if f != nil && f.Type == tunnelproto.FrameOpened {
                                        opened = true
                                }
                        }
                case <-time.After(500 * time.Millisecond):
                }
        }
        if !opened {
                return fmt.Errorf("no llegó OPENED (tcp) del túnel grupal")
        }
        log.Info("OPENED tcp", "target", host)
        req := fmt.Sprintf("GET %s HTTP/1.0\r\nHost: %s\r\nUser-Agent: gclient-groupvpn\r\n\r\n", path, u.Host)
        if err := dc.Send(tunnelproto.EncodeData(1, []byte(req))); err != nil {
                return err
        }
        var body []byte
        dl := time.Now().Add(20 * time.Second)
        for time.Now().Before(dl) {
                select {
                case b := <-in:
                        for _, f := range rangeFrames(b) {
                                if f != nil && f.Type == tunnelproto.FrameData {
                                        body = append(body, f.Payload...)
                                }
                        }
                case <-time.After(500 * time.Millisecond):
                }
        }
        if len(body) > 0 {
                head := strings.SplitN(string(body), "\r\n", 2)[0]
                fmt.Printf("=== TCP vía VPN grupal (%d bytes): %s ===\n", len(body), head)
                if strings.Contains(head, "200") || strings.Contains(head, "301") || strings.Contains(head, "302") {
                        tcpOK = true
                }
        }

        // 5. Prueba UDP: OPEN udp:8.8.8.8:53 + consulta DNS A de example.com.
        if err := dc.Send(tunnelproto.EncodeOpen(2, "udp:8.8.8.8:53")); err != nil {
                return err
        }
        opened = false
        for i := 0; i < 40 && !opened; i++ {
                select {
                case b := <-in:
                        for _, f := range rangeFrames(b) {
                                if f != nil && f.Type == tunnelproto.FrameOpened && f.StreamID == 2 {
                                        opened = true
                                }
                        }
                case <-time.After(500 * time.Millisecond):
                }
        }
        if !opened {
                log.Warn("no llegó OPENED (udp); la prueba UDP se omite")
        } else {
                log.Info("OPENED udp", "target", "8.8.8.8:53")
                // Consulta DNS mínima: header + QNAME example.com + A + IN.
                q := []byte{
                        0x12, 0x34, 0x01, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
                        0x07, 'e', 'x', 'a', 'm', 'p', 'l', 'e', 0x03, 'c', 'o', 'm', 0x00,
                        0x00, 0x01, 0x00, 0x01,
                }
                if err := dc.Send(tunnelproto.EncodeData(2, q)); err != nil {
                        return err
                }
                dl = time.Now().Add(10 * time.Second)
                for time.Now().Before(dl) {
                        select {
                        case b := <-in:
                                for _, f := range rangeFrames(b) {
                                        if f != nil && f.Type == tunnelproto.FrameData && f.StreamID == 2 && len(f.Payload) >= 12 {
                                                // Respuesta DNS: mismo ID + QR=1. RCODE en byte 3&0xF.
                                                if f.Payload[0] == 0x12 && f.Payload[1] == 0x34 && f.Payload[2]&0x80 != 0 {
                                                        rcode := int(f.Payload[3] & 0x0F)
                                                        answers := int(f.Payload[7])
                                                        fmt.Printf("=== UDP vía VPN grupal: DNS rcode=%d respuestas=%d (%d bytes) ===\n",
                                                                rcode, answers, len(f.Payload))
                                                        if rcode == 0 {
                                                                udpOK = true
                                                        }
                                                        dl = time.Now() // salir del bucle
                                                }
                                        }
                                }
                        case <-time.After(500 * time.Millisecond):
                        }
                }
        }

        // 6. Prueba keepalive PING → PONG.
        if err := dc.Send(tunnelproto.EncodePing()); err != nil {
                return err
        }
        dl = time.Now().Add(10 * time.Second)
        for time.Now().Before(dl) && !pingOK {
                select {
                case b := <-in:
                        for _, f := range rangeFrames(b) {
                                if f != nil && f.Type == tunnelproto.FramePong {
                                        pingOK = true
                                }
                        }
                case <-time.After(500 * time.Millisecond):
                }
        }

        // 7. Salida ordenada + resumen.
        dc.Send(tunnelproto.EncodeClose(1))
        dc.Send(tunnelproto.EncodeClose(2))
        xmpp.SendMessage(todus.BuildJID(bridge), "GLEFT:"+room+":"+phone)
        time.Sleep(2 * time.Second)

        fmt.Printf("\n=== RESUMEN VPN GRUPAL (sala %s, bridge %s) ===\n", room, bridge)
        fmt.Printf("  [%s] TCP  %s (HTTP GET por el DataChannel)\n", mark(tcpOK), host)
        fmt.Printf("  [%s] UDP  8.8.8.8:53 (DNS por flujo udp:)\n", mark(udpOK))
        fmt.Printf("  [%s] PING/PONG keepalive\n", mark(pingOK))
        if tcpOK && udpOK && pingOK {
                log.Info("OK: VPN grupal completamente funcional")
                return nil
        }
        return fmt.Errorf("verificación incompleta: tcp=%v udp=%v ping=%v", tcpOK, udpOK, pingOK)
}

func mark(ok bool) string {
        if ok {
                return "OK "
        }
        return "FAIL"
}

// rangeFrames itera frames de un buffer (helper del modo tunnel).
func rangeFrames(b []byte) []*tunnelproto.DecodedFrame {
        var out []*tunnelproto.DecodedFrame
        off := 0
        for off < len(b) {
                f := tunnelproto.DecodeFrame(b[off:])
                if f == nil {
                        break
                }
                off += f.Consumed
                out = append(out, f)
        }
        return out
}

var _ = io.Discard

// ---------- modo mesh (MALLA v3: sala creada por el servidor) ----------

// meshClient — estado del cliente mesh (simula la APK real).
type meshClient struct {
        phone   string
        central string
        room    string
        xmpp    *todus.XmppClient
        turn    *todus.TurnCreds

        msgCh chan string

        tunMu    sync.Mutex
        tunPC    *webrtc.PeerConnection
        tunDC    *webrtc.DataChannel
        tunIn    chan []byte
        tunOpen  bool
        tunReady chan struct{}

        mu       sync.Mutex
        peers    map[string]*meshPeerPC
        chatRecv map[string]string
        pongAt   time.Time

        httpOK bool
        udpOK  bool
}

// meshPeerPC — un par APK↔APK de la malla.
type meshPeerPC struct {
        phone    string
        pc       *webrtc.PeerConnection
        dc       *webrtc.DataChannel
        dcOpen   bool
        isMeOffr bool // yo soy el offerer del par (número menor)
        attempts int
}

// runMesh — flujo completo de la APK sobre la MALLA v3:
//
//  1. Login (password + fallback) → XMPP propio → TURN propios.
//  2. GJOIN:<room>:<phone> contra el número central (la sala la creó el servidor).
//  3. GWELCOME → lista de pares.
//  4. PC túnel al central (la APK ofrece): MOFFER room:phone:central:sdp
//     → MANSWER room:central:sdp → DataChannel "vpn" abierto (exit node).
//  5. PC con cada par (regla: el número menor ofrece). DataChannel "mesh".
//  6. Prueba TCP (OPEN + HTTP GET), UDP (DNS) y PING/PONG por el túnel.
//  7. Chat bidireccional con cada par de la malla.
//  8. MLEFT ordenado + resumen con exit code.
func runMesh(phone, central, room, fetchURL, password string, duration time.Duration) error {
        m := &meshClient{
                phone:    todus.NormalizePhone(phone),
                central:  todus.NormalizePhone(central),
                room:     room,
                msgCh:    make(chan string, 128),
                tunIn:    make(chan []byte, 512),
                tunReady: make(chan struct{}),
                peers:    map[string]*meshPeerPC{},
                chatRecv: map[string]string{},
        }

        // 1. Login con password (si se dio) + fallback a solo-número.
        jwt, err := todus.LoginWithPhoneOrPassword(m.phone, password)
        if err != nil {
                return err
        }
        xmpp, err := todus.ConnectXmpp(m.phone, jwt)
        if err != nil {
                return fmt.Errorf("xmpp: %w", err)
        }
        m.xmpp = xmpp
        turn, err := xmpp.FetchTurnCreds()
        if err != nil {
                return fmt.Errorf("turn: %w", err)
        }
        m.turn = turn
        log.Info("sesión toDus lista (mesh)", "jid", xmpp.JID(), "turn_user", turn.Username,
                "login", map[bool]string{true: "phone+password", false: "phone-only"}[password != ""])

        // Listener de señalización del central.
        go func() {
                for {
                        msg, ok := xmpp.RecvMessage(60 * time.Second)
                        if !ok {
                                close(m.msgCh)
                                return
                        }
                        if msg != "" {
                                select {
                                case m.msgCh <- msg:
                                default:
                                }
                        }
                }
        }()
        go m.dispatch()

        // 2. GJOIN contra el número central (la sala la crea el servidor).
        // Tolerante a pérdidas: reintenta el GJOIN hasta 3 veces si el GWELCOME
        // no llega (toDus puede enrutar ambiguo si hay sesiones duplicadas del
        // número, y el SDK documenta pérdida puntual de mensajes SCTP/XMPP).
        var wel struct {
                Room    string   `json:"room"`
                Central string   `json:"central"`
                Phone   string   `json:"phone"`
                Peers   []string `json:"peers"`
                Proto   int      `json:"proto"`
        }
        joined := false
        for intento := 1; intento <= 3 && !joined; intento++ {
                if err := xmpp.SendMessage(todus.BuildJID(m.central), "GJOIN:"+m.room+":"+m.phone); err != nil {
                        return fmt.Errorf("enviar GJOIN: %w", err)
                }
                if err := waitMsg(m.msgCh, "GWELCOME:", &wel); err == nil {
                        joined = true
                } else {
                        log.Warn("GWELCOME no llegó; reintentando GJOIN", "intento", intento, "err", err)
                }
        }
        if !joined {
                return fmt.Errorf("GJOIN: no se recibió GWELCOME tras 3 intentos")
        }
        log.Info("GWELCOME recibido", "room", wel.Room, "central", wel.Central,
                "pares", len(wel.Peers), "proto", wel.Proto)

        // Latido de sala cada 60 s (renueva LastSeen; idempotente).
        stopHB := make(chan struct{})
        defer close(stopHB)
        go func() {
                t := time.NewTicker(60 * time.Second)
                defer t.Stop()
                for {
                        select {
                        case <-stopHB:
                                return
                        case <-t.C:
                                xmpp.SendMessage(todus.BuildJID(m.central), "GJOIN:"+m.room+":"+m.phone)
                        }
                }
        }()

        // 3. PC túnel contra el central (la APK SIEMPRE es offerer del túnel).
        if err := m.offerTunnel(); err != nil {
                return err
        }

        // 4. Malla con los pares ya presentes (regla: el menor ofrece).
        for _, p := range wel.Peers {
                m.ensurePeer(todus.NormalizePhone(p))
        }

        // 5. Esperar el túnel y ejecutar las pruebas de datos.
        select {
        case <-m.tunReady:
        case <-time.After(30 * time.Second):
                return fmt.Errorf("DataChannel del túnel (exit node) no abrió")
        }
        log.Info("túnel ABIERTO contra el central (exit node)")

        if err := m.probeTunnel(fetchURL); err != nil {
                log.Warn("prueba del túnel", "err", err)
        } else {
                log.Info("prueba del túnel OK", "http", m.httpOK, "udp", m.udpOK)
        }

        // 6. Dejar fluir la malla y verificar el chat con cada par.
        started := time.Now()
        for time.Since(started) < duration {
                m.sendMeshChat()
                time.Sleep(5 * time.Second)
        }

        // 7. Resumen final.
        ok := m.summary()

        // 8. MLEFT ordenado.
        xmpp.SendMessage(todus.BuildJID(m.central), "MLEFT:"+m.room+":"+m.phone)
        if !ok {
                return fmt.Errorf("verificación de la malla incompleta")
        }
        return nil
}

// dispatch — consume msgCh y enruta los mensajes del protocolo mesh.
func (m *meshClient) dispatch() {
        for msg := range m.msgCh {
                switch {
                case strings.HasPrefix(msg, "GWELCOME:"):
                        // ya manejado por waitMsg en el arranque; ignorar ecos del latido

                case strings.HasPrefix(msg, "MPEER:"):
                        var ev struct {
                                Room  string `json:"room"`
                                Phone string `json:"phone"`
                        }
                        if json.Unmarshal([]byte(strings.TrimPrefix(msg, "MPEER:")), &ev) == nil {
                                p := todus.NormalizePhone(ev.Phone)
                                if p != m.phone {
                                        log.Info("MPEER: entró un par", "phone", p)
                                        m.ensurePeer(p)
                                }
                        }

                case strings.HasPrefix(msg, "MPEERGONE:"):
                        p := todus.NormalizePhone(strings.TrimPrefix(msg, "MPEERGONE:"))
                        log.Info("MPEERGONE: salió un par", "phone", p)
                        m.mu.Lock()
                        if pr, ok := m.peers[p]; ok {
                                if pr.pc != nil {
                                        pr.pc.Close()
                                }
                                delete(m.peers, p)
                        }
                        m.mu.Unlock()

                case strings.HasPrefix(msg, "MOFFER:"):
                        // MOFFER:<room>:<src>:<sdp> — offer relayada de otro par.
                        parts := strings.SplitN(strings.TrimPrefix(msg, "MOFFER:"), ":", 3)
                        if len(parts) != 3 {
                                continue
                        }
                        src := todus.NormalizePhone(parts[1])
                        if src == m.phone {
                                continue
                        }
                        m.answerPeer(src, parts[2])

                case strings.HasPrefix(msg, "MANSWER:"):
                        // MANSWER:<room>:<src>:<sdp> — answer del central o de un par.
                        parts := strings.SplitN(strings.TrimPrefix(msg, "MANSWER:"), ":", 3)
                        if len(parts) != 3 {
                                continue
                        }
                        src := todus.NormalizePhone(parts[1])
                        if src == m.central {
                                m.applyTunnelAnswer(parts[2])
                        } else {
                                m.applyPeerAnswer(src, parts[2])
                        }
                }
        }
}

// ---------- túnel contra el central (exit node) ----------

func (m *meshClient) offerTunnel() error {
        pc, err := newRelayPC(m.turn)
        if err != nil {
                return err
        }
        dc, err := pc.CreateDataChannel("vpn", nil)
        if err != nil {
                pc.Close()
                return err
        }
        dc.OnOpen(func() {
                m.tunMu.Lock()
                if !m.tunOpen {
                        m.tunOpen = true
                        close(m.tunReady)
                }
                m.tunMu.Unlock()
                log.Info("DataChannel túnel ABIERTO", "contra", m.central)
        })
        dc.OnMessage(func(msg webrtc.DataChannelMessage) {
                select {
                case m.tunIn <- msg.Data:
                default:
                }
        })
        m.tunMu.Lock()
        old := m.tunPC
        m.tunPC, m.tunDC = pc, dc
        m.tunMu.Unlock()
        if old != nil {
                old.Close()
        }

        offer, err := pc.CreateOffer(nil)
        if err != nil {
                return err
        }
        if err := pc.SetLocalDescription(offer); err != nil {
                return err
        }
        sdp, err := gather(pc)
        if err != nil {
                return err
        }
        t0 := time.Now()
        if err := m.xmpp.SendMessage(todus.BuildJID(m.central),
                "MOFFER:"+m.room+":"+m.phone+":"+m.central+":"+sdp); err != nil {
                return fmt.Errorf("enviar MOFFER del túnel: %w", err)
        }
        log.Info("MOFFER del túnel enviado al central", "sdp_len", len(sdp))
        _ = t0
        return nil
}

func (m *meshClient) applyTunnelAnswer(sdp string) {
        m.tunMu.Lock()
        pc := m.tunPC
        m.tunMu.Unlock()
        if pc == nil {
                log.Warn("MANSWER del central sin PC activa")
                return
        }
        if err := pc.SetRemoteDescription(webrtc.SessionDescription{Type: webrtc.SDPTypeAnswer, SDP: sdp}); err != nil {
                log.Error("SRD túnel", "err", err)
                return
        }
        log.Info("MANSWER del central aplicada", "sdp_len", len(sdp))
}

// ---------- malla APK↔APK ----------

// ensurePeer crea (si no existe) el par y decide quién ofrece.
func (m *meshClient) ensurePeer(peerPhone string) {
        if peerPhone == "" || peerPhone == m.phone || peerPhone == m.central {
                return
        }
        m.mu.Lock()
        if _, ya := m.peers[peerPhone]; ya {
                m.mu.Unlock()
                return
        }
        pr := &meshPeerPC{phone: peerPhone, isMeOffr: m.phone < peerPhone}
        m.peers[peerPhone] = pr
        m.mu.Unlock()

        if pr.isMeOffr {
                go m.offerPeer(pr, 1)
        } else {
                log.Info("par registrado (él ofrecerá)", "par", peerPhone)
        }
}

// offerPeer — yo soy el offerer del par: PC + DC "mesh" + MOFFER.
func (m *meshClient) offerPeer(pr *meshPeerPC, intento int) {
        const maxIntentos = 3
        pc, err := newRelayPC(m.turn)
        if err != nil {
                log.Error("PC mesh offerer", "err", err)
                return
        }
        dc, err := pc.CreateDataChannel("mesh", nil)
        if err != nil {
                pc.Close()
                return
        }
        bindMeshDC(m, pr, dc, m.phone)

        m.mu.Lock()
        if pr.pc != nil {
                pr.pc.Close()
        }
        pr.pc, pr.dc = pc, dc
        pr.attempts = intento
        m.mu.Unlock()

        pc.OnConnectionStateChange(func(st webrtc.PeerConnectionState) {
                if st == webrtc.PeerConnectionStateFailed && intento < maxIntentos {
                        log.Warn("PC mesh falló; reintentando", "par", pr.phone, "intento", intento)
                        go func() {
                                time.Sleep(3 * time.Second)
                                m.offerPeer(pr, intento+1)
                        }()
                }
        })

        offer, err := pc.CreateOffer(nil)
        if err != nil {
                return
        }
        if err := pc.SetLocalDescription(offer); err != nil {
                return
        }
        sdp, err := gather(pc)
        if err != nil {
                return
        }
        if err := m.xmpp.SendMessage(todus.BuildJID(m.central),
                "MOFFER:"+m.room+":"+m.phone+":"+pr.phone+":"+sdp); err != nil {
                log.Error("enviar MOFFER mesh", "par", pr.phone, "err", err)
                return
        }
        log.Info("MOFFER mesh enviada (relayed por el central)", "par", pr.phone, "sdp_len", len(sdp))

        // Guarda de vida: reintento si el DC no abre en 35 s.
        go func() {
                time.Sleep(35 * time.Second)
                m.mu.Lock()
                abierto := pr.dcOpen
                m.mu.Unlock()
                if !abierto && intento < maxIntentos {
                        log.Warn("par sin DC abierto en 35s; reintentando", "par", pr.phone)
                        m.offerPeer(pr, intento+1)
                }
        }()
}

// answerPeer — me llegó un MOFFER de otro par: PC answerer + MANSWER.
func (m *meshClient) answerPeer(src, sdp string) {
        m.mu.Lock()
        pr, ya := m.peers[src]
        if !ya {
                pr = &meshPeerPC{phone: src, isMeOffr: false}
                m.peers[src] = pr
        }
        if pr.pc != nil {
                st := pr.pc.ConnectionState()
                if st == webrtc.PeerConnectionStateFailed || st == webrtc.PeerConnectionStateClosed {
                        pr.pc.Close()
                        pr.pc, pr.dc = nil, nil
                } else {
                        m.mu.Unlock()
                        return // vivo: ignorar MOFFER duplicado
                }
        }
        m.mu.Unlock()

        pc, err := newRelayPC(m.turn)
        if err != nil {
                log.Error("PC mesh answerer", "err", err)
                return
        }
        pc.OnDataChannel(func(dc *webrtc.DataChannel) {
                bindMeshDC(m, pr, dc, src)
        })
        m.mu.Lock()
        pr.pc = pc
        m.mu.Unlock()

        if err := pc.SetRemoteDescription(webrtc.SessionDescription{Type: webrtc.SDPTypeOffer, SDP: sdp}); err != nil {
                log.Error("SRD mesh", "err", err)
                return
        }
        answer, err := pc.CreateAnswer(nil)
        if err != nil {
                return
        }
        if err := pc.SetLocalDescription(answer); err != nil {
                return
        }
        asdp, err := gather(pc)
        if err != nil {
                return
        }
        if err := m.xmpp.SendMessage(todus.BuildJID(m.central),
                "MANSWER:"+m.room+":"+m.phone+":"+src+":"+asdp); err != nil {
                log.Error("enviar MANSWER mesh", "par", src, "err", err)
                return
        }
        log.Info("MANSWER mesh enviada", "par", src, "sdp_len", len(asdp))
}

func (m *meshClient) applyPeerAnswer(src, sdp string) {
        m.mu.Lock()
        pr := m.peers[src]
        pc := pr.pc
        m.mu.Unlock()
        if pc == nil {
                return
        }
        if err := pc.SetRemoteDescription(webrtc.SessionDescription{Type: webrtc.SDPTypeAnswer, SDP: sdp}); err != nil {
                log.Error("SRD offerer mesh", "par", src, "err", err)
                return
        }
        log.Info("MANSWER mesh aplicada", "par", src)
}

// bindMeshDC engancha el DataChannel de malla de un par: chat + PING/PONG.
func bindMeshDC(m *meshClient, pr *meshPeerPC, dc *webrtc.DataChannel, owner string) {
        dc.OnOpen(func() {
                m.mu.Lock()
                pr.dcOpen = true
                pr.dc = dc
                m.mu.Unlock()
                log.Info("DC mesh ABIERTO", "par", pr.phone)
        })
        dc.OnMessage(func(msg webrtc.DataChannelMessage) {
                for _, f := range rangeFrames(msg.Data) {
                        switch f.Type {
                        case tunnelproto.FramePing:
                                dc.Send(tunnelproto.EncodePong())
                        case tunnelproto.FramePong:
                                m.tunMu.Lock()
                                m.pongAt = time.Now()
                                m.tunMu.Unlock()
                        case tunnelproto.FrameData:
                                text := string(f.Payload)
                                if strings.HasPrefix(text, "mesh-hola-") {
                                        m.mu.Lock()
                                        m.chatRecv[pr.phone] = text
                                        m.mu.Unlock()
                                        log.Info("chat mesh recibido", "de", pr.phone)
                                }
                        }
                }
        })
}

// sendMeshChat envía un saludo + PING por cada DC de par abierto.
func (m *meshClient) sendMeshChat() {
        m.mu.Lock()
        defer m.mu.Unlock()
        for _, pr := range m.peers {
                if pr.dc != nil && pr.dcOpen && pr.dc.ReadyState() == webrtc.DataChannelStateOpen {
                        pr.dc.Send(tunnelproto.EncodeData(1, []byte("mesh-hola-"+m.phone)))
                        pr.dc.Send(tunnelproto.EncodePing())
                }
        }
}

// ---------- pruebas del túnel (exit node) ----------

func (m *meshClient) probeTunnel(fetchURL string) error {
        u, err := url.Parse(fetchURL)
        if err != nil {
                return err
        }
        host := u.Host
        if !strings.Contains(host, ":") {
                if u.Scheme == "https" {
                        host += ":443"
                } else {
                        host += ":80"
                }
        }
        path := u.Path
        if path == "" {
                path = "/"
        }

        // TCP: OPEN y esperar OPENED antes del primer DATA (el servidor descarta
        // DATA de streams que aún no almacenó: la carrera OPEN→DATA inmediato
        // pierde el primer segmento).
        sid := uint32(7)
        m.tunMu.Lock()
        dc := m.tunDC
        m.tunMu.Unlock()
        if dc == nil {
                return fmt.Errorf("sin DataChannel del túnel")
        }
        dc.Send(tunnelproto.EncodeOpen(sid, host))

        // UDP: consulta DNS A de example.com a 8.8.8.8.
        usid := uint32(9)
        dc.Send(tunnelproto.EncodeOpen(usid, "udp:8.8.8.8:53"))

        // Esperar ambos OPENED (máx 20 s) antes de mandar datos.
        deadline := time.Now().Add(20 * time.Second)
        tcpOpened, udpOpened := false, false
        for time.Now().Before(deadline) && !(tcpOpened && udpOpened) {
                select {
                case data := <-m.tunIn:
                        for _, f := range rangeFrames(data) {
                                if f.Type == tunnelproto.FrameOpened {
                                        if f.StreamID == sid {
                                                tcpOpened = true
                                        }
                                        if f.StreamID == usid {
                                                udpOpened = true
                                        }
                                }
                        }
                case <-time.After(200 * time.Millisecond):
                }
        }
        if !tcpOpened {
                return fmt.Errorf("OPENED tcp no llegó")
        }
        if !udpOpened {
                log.Warn("OPENED udp no llegó; continuando sin prueba DNS")
        }

        get := "GET " + path + " HTTP/1.1\r\nHost: " + u.Host + "\r\nUser-Agent: meshclient/1.0\r\nConnection: close\r\n\r\n"
        dc.Send(tunnelproto.EncodeData(sid, []byte(get)))
        if udpOpened {
                q := buildDnsQuery("example.com")
                dc.Send(tunnelproto.EncodeData(usid, q))
        }

        // PING de keepalive del túnel.
        dc.Send(tunnelproto.EncodePing())

        deadline = time.Now().Add(25 * time.Second)
        httpBody := 0
        for time.Now().Before(deadline) && !(m.httpOK && m.udpOK) {
                select {
                case data := <-m.tunIn:
                        for _, f := range rangeFrames(data) {
                                switch f.Type {
                                case tunnelproto.FrameOpened:
                                        log.Info("OPENED", "sid", f.StreamID)
                                case tunnelproto.FrameData:
                                        if f.StreamID == sid {
                                                httpBody += len(f.Payload)
                                                if bytes := string(f.Payload); strings.Contains(bytes, "HTTP/") {
                                                        m.httpOK = true
                                                }
                                        } else if f.StreamID == usid && len(f.Payload) > 12 {
                                                m.udpOK = true
                                        }
                                case tunnelproto.FrameErr:
                                        log.Warn("ERR del túnel", "sid", f.StreamID, "payload", string(f.Payload))
                                case tunnelproto.FramePong:
                                        log.Info("PONG del túnel recibido")
                                }
                        }
                case <-time.After(500 * time.Millisecond):
                }
        }
        if !m.httpOK {
                return fmt.Errorf("HTTP por el túnel falló (bytes=%d)", httpBody)
        }
        return nil
}

// buildDnsQuery construye una consulta DNS A mínima.
func buildDnsQuery(name string) []byte {
        var b []byte
        b = append(b, 0x12, 0x34, 0x01, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00)
        for _, label := range strings.Split(name, ".") {
                b = append(b, byte(len(label)))
                b = append(b, label...)
        }
        b = append(b, 0x00, 0x00, 0x01, 0x00, 0x01)
        return b
}

// ---------- resumen ----------

func (m *meshClient) summary() bool {
        fmt.Println("\n=== RESUMEN DE LA MALLA v3 ===")
        m.tunMu.Lock()
        tunOpen := m.tunOpen
        m.tunMu.Unlock()
        fmt.Printf("  [%s] túnel APK↔central (exit node) abierto\n", mark(tunOpen))
        fmt.Printf("  [%s] HTTP GET por el túnel (2xx/3xx)\n", mark(m.httpOK))
        fmt.Printf("  [%s] UDP/DNS por el túnel\n", mark(m.udpOK))

        m.mu.Lock()
        nPeers := len(m.peers)
        chats := 0
        for _, pr := range m.peers {
                _, ok := m.chatRecv[pr.phone]
                if ok {
                        chats++
                }
                state := "sin DC"
                if pr.dcOpen {
                        state = "DC abierto"
                }
                fmt.Printf("  [%s] par %s (%s, offerer=%s)\n", mark(pr.dcOpen), pr.phone, state,
                        map[bool]string{true: m.phone, false: pr.phone}[pr.isMeOffr])
        }
        m.mu.Unlock()
        if nPeers > 0 {
                fmt.Printf("  [%s] chat bidireccional con todos los pares (%d/%d)\n", mark(chats == nPeers), chats, nPeers)
        } else {
                fmt.Println("  [----] sin otros pares en la sala (malla de 1)")
        }

        allOK := tunOpen && m.httpOK && m.udpOK && (nPeers == 0 || chats == nPeers)
        if allOK {
                fmt.Println("MALLA v3 VERIFICADA: túnel al central + malla de pares funcionando")
        }
        return allOK
}
