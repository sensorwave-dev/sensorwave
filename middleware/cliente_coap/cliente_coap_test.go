package cliente_coap

import (
	"bytes"
	"context"
	"io"
	"log"
	"net"
	"strconv"
	"sync"
	"testing"
	"time"

	coap "github.com/plgd-dev/go-coap/v3"
	"github.com/plgd-dev/go-coap/v3/message"
	"github.com/plgd-dev/go-coap/v3/message/codes"
	"github.com/plgd-dev/go-coap/v3/mux"
	"github.com/sensorwave-dev/sensorwave/middleware"
	"github.com/sensorwave-dev/sensorwave/middleware/servidor"
)

func puertoUDPLibre(t *testing.T) string {
	t.Helper()
	l, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return strconv.Itoa(l.LocalAddr().(*net.UDPAddr).Port)
}

// middlewareCoAP levanta un middleware con solo CoAP en un puerto libre para
// el test, con Max-Age corto (los clientes se vuelven a registrar cada
// 6-16 s); se cierra al terminar el test.
func middlewareCoAP(t *testing.T) string {
	t.Helper()
	s, err := servidor.Nuevo(servidor.Config{
		CoAP:       []servidor.Escucha{{Direccion: "127.0.0.1:0"}},
		MaxAgeCoAP: time.Second,
		Log:        log.New(io.Discard, "", 0),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Iniciar(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = s.Cerrar(ctx)
	})
	_, puerto, err := net.SplitHostPort(s.Direcciones(servidor.ProtocoloCoAP)[0].String())
	if err != nil {
		t.Fatal(err)
	}
	return puerto
}

func TestCoAP_IdaYVuelta(t *testing.T) {
	puerto := middlewareCoAP(t)
	sub, err := Conectar("127.0.0.1", puerto)
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Desconectar()
	pub, err := Conectar("127.0.0.1", puerto)
	if err != nil {
		t.Fatal(err)
	}
	defer pub.Desconectar()

	var mu sync.Mutex
	recibidos := map[string]string{}
	if err := sub.Suscribir("idavuelta/#", func(topico string, p []byte) {
		mu.Lock()
		recibidos[topico] = string(p)
		mu.Unlock()
	}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(200 * time.Millisecond)
	for _, q := range []int{0, 1} {
		topico := "idavuelta/q" + strconv.Itoa(q)
		if err := pub.Publicar(topico, "hola", middleware.ConQoS(q)); err != nil {
			t.Fatalf("Publicar QoS %d: %v", q, err)
		}
		fin := time.Now().Add(3 * time.Second)
		for time.Now().Before(fin) {
			mu.Lock()
			p := recibidos[topico]
			mu.Unlock()
			if p == "hola" {
				break
			}
			time.Sleep(20 * time.Millisecond)
		}
		mu.Lock()
		if recibidos[topico] != "hola" {
			t.Fatalf("QoS %d: no llegó", q)
		}
		mu.Unlock()
	}
	// La baja tiene que llegar al servidor (antes respondía 400 porque
	// go-coap no repetía el tópico) y después no llega nada más.
	if err := sub.Desuscribir("idavuelta/#"); err != nil {
		t.Fatalf("Desuscribir: %v", err)
	}
	if err := pub.Publicar("idavuelta/despues", "x"); err != nil {
		t.Fatal(err)
	}
	time.Sleep(500 * time.Millisecond)
	mu.Lock()
	defer mu.Unlock()
	if _, llego := recibidos["idavuelta/despues"]; llego {
		t.Fatal("siguió recibiendo después de Desuscribir")
	}
}

// TestCoAP_ReRegistroSinDuplicados: tras varios re-registros (Max-Age 1 s), una
// publicación llega una sola vez: la observación anterior se cancela en el
// servidor.
func TestCoAP_ReRegistroSinDuplicados(t *testing.T) {
	if testing.Short() {
		t.Skip("espera varios re-registros")
	}
	puerto := middlewareCoAP(t)
	sub, err := Conectar("127.0.0.1", puerto)
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Desconectar()
	var mu sync.Mutex
	llegadas := 0
	if err := sub.Suscribir("rereg/#", func(string, []byte) {
		mu.Lock()
		llegadas++
		mu.Unlock()
	}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(35 * time.Second) // al menos 2 re-registros (Max-Age 1 s + 5-15 s)
	pub, err := Conectar("127.0.0.1", puerto)
	if err != nil {
		t.Fatal(err)
	}
	defer pub.Desconectar()
	if err := pub.Publicar("rereg/x", "y", middleware.ConQoS(1)); err != nil {
		t.Fatal(err)
	}
	time.Sleep(time.Second)
	mu.Lock()
	defer mu.Unlock()
	if llegadas != 1 {
		t.Fatalf("la publicación llegó %d veces, se esperaba 1", llegadas)
	}
}

// TestCoAP_ConectarSinServidor (falencia 73): sin servidor, Conectar falla
// (antes udp.Dial "conectaba" igual).
func TestCoAP_ConectarSinServidor(t *testing.T) {
	anterior := maxIntentosReconexion
	maxIntentosReconexion = 1
	defer func() { maxIntentosReconexion = anterior }()
	inicio := time.Now()
	if _, err := Conectar("127.0.0.1", puertoUDPLibre(t)); err == nil {
		t.Fatal("Conectar sin servidor no devolvió error")
	}
	if d := time.Since(inicio); d > 2*timeoutPing {
		t.Fatalf("Conectar tardó %v", d)
	}
}

// servidorMudo responde los ping CoAP (mensaje vacío CON -> RST) e ignora todo
// lo demás: simula un servidor que no contesta las publicaciones.
func servidorMudo(t *testing.T) string {
	t.Helper()
	pc, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { pc.Close() })
	go func() {
		buf := make([]byte, 2048)
		for {
			n, addr, err := pc.ReadFrom(buf)
			if err != nil {
				return
			}
			if n >= 4 && buf[0]>>4&3 == 0 && buf[1] == 0 { // CON vacío = ping
				_, _ = pc.WriteTo([]byte{0x70, 0x00, buf[2], buf[3]}, addr)
			}
		}
	}()
	return strconv.Itoa(pc.LocalAddr().(*net.UDPAddr).Port)
}

// TestCoAP_PublicarConTimeout (falencia 73): un servidor que no responde no
// deja colgado a Publicar.
func TestCoAP_PublicarConTimeout(t *testing.T) {
	anterior := TimeoutPublicar
	TimeoutPublicar = time.Second
	defer func() { TimeoutPublicar = anterior }()
	c, err := Conectar("127.0.0.1", servidorMudo(t))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Desconectar()
	inicio := time.Now()
	if err := c.Publicar("x/y", "z", middleware.ConQoS(1)); err == nil {
		t.Fatal("Publicar sin respuesta no devolvió error")
	}
	if d := time.Since(inicio); d > 3*time.Second {
		t.Fatalf("Publicar tardó %v", d)
	}
}

// TestCoAP_NotificacionVaciaNoSeEntrega (falencia 73): una notificación sin
// cuerpo no llama al callback (antes lo llamaba con tópico vacío).
func TestCoAP_NotificacionVaciaNoSeEntrega(t *testing.T) {
	puerto := puertoUDPLibre(t)
	r := mux.NewRouter()
	_ = r.Handle("/sensorwave", mux.HandlerFunc(func(w mux.ResponseWriter, req *mux.Message) {
		_ = w.SetResponse(codes.Content, message.TextPlain, bytes.NewReader(nil))
		w.Message().SetObserve(2)
	}))
	go func() { _ = coap.ListenAndServe("udp", "127.0.0.1:"+puerto, r) }()
	time.Sleep(200 * time.Millisecond)

	c, err := Conectar("127.0.0.1", puerto)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Desconectar()
	llamadas := make(chan string, 4)
	if err := c.Suscribir("v/#", func(topico string, _ []byte) { llamadas <- topico }); err != nil {
		t.Fatal(err)
	}
	select {
	case topico := <-llamadas:
		t.Fatalf("se llamó al callback con una notificación vacía (tópico %q)", topico)
	case <-time.After(500 * time.Millisecond):
	}
}
