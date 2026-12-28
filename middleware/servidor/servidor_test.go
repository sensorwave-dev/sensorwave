package servidor

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/plgd-dev/go-coap/v3/message"
	"github.com/plgd-dev/go-coap/v3/message/pool"
	"github.com/plgd-dev/go-coap/v3/udp"
	"github.com/sensorwave-dev/sensorwave/middleware/cliente_mqtt"
)

// Pruebas del ciclo de vida de Servidor (falencia 68) y ayudas comunes a los
// tests del paquete: cada test crea su propio servidor en puertos libres y lo
// cierra en t.Cleanup, sin estado compartido entre tests.

var logMudo = log.New(io.Discard, "", 0)

func init() {
	log.SetOutput(io.Discard)
}

// local es una escucha en un puerto libre de localhost.
func local() []Escucha { return []Escucha{{Direccion: "127.0.0.1:0"}} }

// iniciarServidorTest crea e inicia un servidor; se cierra en t.Cleanup y el
// test falla si el cierre no termina a tiempo.
func iniciarServidorTest(t *testing.T, cfg Config) *Servidor {
	t.Helper()
	if cfg.Log == nil {
		cfg.Log = logMudo
	}
	s, err := Nuevo(cfg)
	if err != nil {
		t.Fatalf("Nuevo: %v", err)
	}
	if err := s.Iniciar(); err != nil {
		t.Fatalf("Iniciar: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := s.Cerrar(ctx); err != nil {
			t.Errorf("Cerrar: %v", err)
		}
	})
	return s
}

// puertoDe devuelve el puerto real de la primera escucha de un protocolo.
func puertoDe(t *testing.T, s *Servidor, p Protocolo) string {
	t.Helper()
	dirs := s.Direcciones(p)
	if len(dirs) == 0 {
		t.Fatalf("sin direcciones %v", p)
	}
	_, puerto, err := net.SplitHostPort(dirs[0].String())
	if err != nil {
		t.Fatal(err)
	}
	return puerto
}

func baseHTTP(t *testing.T, s *Servidor) string {
	t.Helper()
	return "http://" + s.Direcciones(ProtocoloHTTP)[0].String()
}

// publicarHTTP publica un mensaje original por POST /sensorwave.
func publicarHTTP(t *testing.T, base, topico, payload string) {
	t.Helper()
	cuerpo, _ := json.Marshal(Mensaje{Original: true, Topico: topico, Payload: []byte(payload)})
	resp, err := http.Post(base+"/sensorwave?topico="+url.QueryEscape(topico), "application/json", bytes.NewReader(cuerpo))
	if err != nil {
		t.Fatal(err)
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("POST %s: código %d", topico, resp.StatusCode)
	}
}

// suscribirSSE abre una suscripción SSE y entrega los mensajes recibidos.
// El canal se cierra cuando termina el flujo.
func suscribirSSE(t *testing.T, base, filtro string) (<-chan Mensaje, func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, base+"/sensorwave?topico="+url.QueryEscape(filtro), nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusOK {
		cancel()
		t.Fatalf("suscripción SSE: código %d", resp.StatusCode)
	}
	lector := bufio.NewReader(resp.Body)
	if _, err := lector.ReadString('\n'); err != nil { // handshake
		cancel()
		t.Fatalf("handshake: %v", err)
	}
	salida := make(chan Mensaje, 16)
	go func() {
		defer close(salida)
		for {
			linea, err := lector.ReadString('\n')
			if err != nil {
				return
			}
			datos, ok := strings.CutPrefix(strings.TrimSpace(linea), "data: ")
			if !ok {
				continue
			}
			var m Mensaje
			if json.Unmarshal([]byte(datos), &m) == nil && m.Topico != "" {
				salida <- m
			}
		}
	}()
	return salida, func() { cancel(); resp.Body.Close() }
}

// observarCoAPMensajes registra una observación y entrega los mensajes.
func observarCoAPMensajes(t *testing.T, puerto, filtro string) (<-chan Mensaje, func()) {
	t.Helper()
	salida := make(chan Mensaje, 16)
	c, err := udp.Dial("127.0.0.1:" + puerto)
	if err != nil {
		t.Fatal(err)
	}
	q := message.Option{ID: message.URIQuery, Value: []byte("topico=" + url.QueryEscape(filtro))}
	if _, err := c.Observe(context.Background(), "/sensorwave", func(m *pool.Message) {
		cuerpo, err := m.ReadBody()
		if err != nil {
			return
		}
		var msj Mensaje
		if json.Unmarshal(cuerpo, &msj) == nil && !msj.Interno && msj.Topico != "" {
			select {
			case salida <- msj:
			default:
			}
		}
	}, q); err != nil {
		t.Fatal(err)
	}
	return salida, func() { _ = c.Close() }
}

func esperarMensaje(t *testing.T, c <-chan Mensaje, topico string, d time.Duration) {
	t.Helper()
	limite := time.After(d)
	for {
		select {
		case m, ok := <-c:
			if !ok {
				t.Fatalf("el flujo terminó sin recibir %s", topico)
			}
			if m.Topico == topico {
				return
			}
		case <-limite:
			t.Fatalf("no llegó %s en %v", topico, d)
		}
	}
}

func sinMensaje(t *testing.T, c <-chan Mensaje, d time.Duration) {
	t.Helper()
	select {
	case m, ok := <-c:
		if ok {
			t.Fatalf("llegó un mensaje inesperado: %s", m.Topico)
		}
	case <-time.After(d):
	}
}

func TestNuevo_ConfigInvalida(t *testing.T) {
	casos := map[string]Config{
		"sin puertos":            {},
		"dirección vacía":        {HTTP: []Escucha{{}}},
		"inactividad negativa":   {HTTP: local(), InactividadCoAP: -time.Second},
		"max-age menor que 1 s":  {CoAP: local(), MaxAgeCoAP: 500 * time.Millisecond},
		"suscriptores negativos": {HTTP: local(), MaxSuscriptoresHTTP: -1},
		"buffer negativo":        {HTTP: local(), TamBufferSuscriptorHTTP: -1},
	}
	for nombre, cfg := range casos {
		t.Run(nombre, func(t *testing.T) {
			if s, err := Nuevo(cfg); err == nil {
				s.Cerrar(context.Background())
				t.Fatal("se esperaba un error")
			}
		})
	}
}

func TestNuevo_ValoresPorDefecto(t *testing.T) {
	s, err := Nuevo(Config{HTTP: local(), MaxAgeCoAP: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Cerrar(context.Background())
	c := s.cfg
	if c.InactividadCoAP != InactividadCoAPDefecto || c.EsperaACKCoAP != EsperaACKCoAPDefecto ||
		c.MaxSuscriptoresHTTP != MaxSuscriptoresHTTPDefecto || c.TamBufferSuscriptorHTTP != TamBufferSuscriptorHTTPDefecto ||
		c.TimeoutCabeceraHTTP != TimeoutCabeceraHTTPDefecto || c.Log == nil {
		t.Fatalf("valores por defecto no aplicados: %+v", c)
	}
	if c.MaxAgeCoAP != 5*time.Second {
		t.Fatalf("MaxAgeCoAP = %v, se esperaba el valor dado", c.MaxAgeCoAP)
	}
}

func TestServidor_IniciarDosVecesYDespuesDeCerrar(t *testing.T) {
	s := iniciarServidorTest(t, Config{HTTP: local()})
	if err := s.Iniciar(); !errors.Is(err, ErrYaIniciado) {
		t.Fatalf("segundo Iniciar: %v, se esperaba ErrYaIniciado", err)
	}
	if err := s.Cerrar(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := s.Cerrar(context.Background()); err != nil {
		t.Fatalf("segundo Cerrar: %v", err)
	}
	s2, _ := Nuevo(Config{HTTP: local(), Log: logMudo})
	s2.Cerrar(context.Background())
	if err := s2.Iniciar(); !errors.Is(err, ErrCerrado) {
		t.Fatalf("Iniciar después de Cerrar: %v, se esperaba ErrCerrado", err)
	}
}

// TestServidor_PuertoOcupado: un puerto ocupado devuelve un error (antes,
// log.Fatalf terminaba el proceso) y los puertos ya abiertos se liberan.
func TestServidor_PuertoOcupado(t *testing.T) {
	ocupado, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ocupado.Close()
	s, err := Nuevo(Config{
		HTTP: local(),
		MQTT: []Escucha{{Direccion: ocupado.Addr().String()}},
		Log:  logMudo,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Iniciar(); err == nil {
		t.Fatal("Iniciar con el puerto MQTT ocupado no devolvió error")
	}
	dirHTTP := s.Direcciones(ProtocoloHTTP)[0].String()
	l, err := net.Listen("tcp", dirHTTP)
	if err != nil {
		t.Fatalf("el puerto HTTP %s quedó tomado: %v", dirHTTP, err)
	}
	l.Close()
}

// TestServidor_DosPuertosMQTT: dos puertos MQTT son el mismo broker; antes,
// cada IniciarMQTT creaba otro broker y pisaba el anterior.
func TestServidor_DosPuertosMQTT(t *testing.T) {
	s := iniciarServidorTest(t, Config{
		MQTT: []Escucha{{Direccion: "127.0.0.1:0"}, {Direccion: "127.0.0.1:0"}},
		HTTP: local(),
	})
	dirs := s.Direcciones(ProtocoloMQTT)
	if len(dirs) != 2 {
		t.Fatalf("%d direcciones MQTT, se esperaban 2", len(dirs))
	}
	_, p1, _ := net.SplitHostPort(dirs[0].String())
	_, p2, _ := net.SplitHostPort(dirs[1].String())

	sub1 := conectarClienteMQTT(t, p1, "sub1")
	defer sub1.Desconectar()
	sub2 := conectarClienteMQTT(t, p2, "sub2")
	defer sub2.Desconectar()
	llegadas1 := make(chan string, 4)
	llegadas2 := make(chan string, 4)
	for _, x := range []struct {
		c *cliente_mqtt.ClienteMQTT
		l chan string
	}{{sub1, llegadas1}, {sub2, llegadas2}} {
		l := x.l
		if err := x.c.Suscribir("puertos/#", func(topico string, _ []byte) { l <- topico }); err != nil {
			t.Fatal(err)
		}
	}
	pub := conectarClienteMQTT(t, p2, "pub")
	defer pub.Desconectar()

	// MQTT por el puerto 2 → suscriptores de los dos puertos
	if err := pub.Publicar("puertos/mqtt", "x"); err != nil {
		t.Fatal(err)
	}
	// HTTP → suscriptores MQTT de los dos puertos
	publicarHTTP(t, baseHTTP(t, s), "puertos/http", "x")
	for i, l := range []chan string{llegadas1, llegadas2} {
		vistos := map[string]bool{}
		limite := time.After(3 * time.Second)
		for len(vistos) < 2 {
			select {
			case topico := <-l:
				vistos[topico] = true
			case <-limite:
				t.Fatalf("suscriptor del puerto %d recibió %v; se esperaban puertos/mqtt y puertos/http", i+1, vistos)
			}
		}
	}
}

// TestServidor_InstanciasAisladas: dos servidores en el mismo proceso no
// comparten suscriptores; antes, los mapas globales los mezclaban.
func TestServidor_InstanciasAisladas(t *testing.T) {
	a := iniciarServidorTest(t, Config{MQTT: local(), HTTP: local()})
	b := iniciarServidorTest(t, Config{MQTT: local(), HTTP: local()})
	sseA, cerrar := suscribirSSE(t, baseHTTP(t, a), "aislado/#")
	defer cerrar()

	pubB := conectarClienteMQTT(t, puertoDe(t, b, ProtocoloMQTT), "pubB")
	defer pubB.Desconectar()
	if err := pubB.Publicar("aislado/b", "x"); err != nil {
		t.Fatal(err)
	}
	sinMensaje(t, sseA, 500*time.Millisecond)

	pubA := conectarClienteMQTT(t, puertoDe(t, a, ProtocoloMQTT), "pubA")
	defer pubA.Desconectar()
	if err := pubA.Publicar("aislado/a", "x"); err != nil {
		t.Fatal(err)
	}
	esperarMensaje(t, sseA, "aislado/a", 3*time.Second)
}

// TestServidor_ReenvioEntreProtocolos: lo que entra por un protocolo llega a
// los suscriptores de los otros dos, una sola vez (sin ciclos).
func TestServidor_ReenvioEntreProtocolos(t *testing.T) {
	s := iniciarServidorTest(t, Config{MQTT: local(), HTTP: local(), CoAP: local()})
	base := baseHTTP(t, s)
	sse, cerrarSSE := suscribirSSE(t, base, "reenvio/#")
	defer cerrarSSE()
	obs, cerrarObs := observarCoAPMensajes(t, puertoDe(t, s, ProtocoloCoAP), "reenvio/#")
	defer cerrarObs()
	sub := conectarClienteMQTT(t, puertoDe(t, s, ProtocoloMQTT), "sub")
	defer sub.Desconectar()
	mqttRec := make(chan Mensaje, 16)
	if err := sub.Suscribir("reenvio/#", func(topico string, _ []byte) { mqttRec <- Mensaje{Topico: topico} }); err != nil {
		t.Fatal(err)
	}
	time.Sleep(200 * time.Millisecond)

	publicarHTTP(t, base, "reenvio/desde-http", "x")
	pub := conectarClienteMQTT(t, puertoDe(t, s, ProtocoloMQTT), "pub")
	defer pub.Desconectar()
	if err := pub.Publicar("reenvio/desde-mqtt", "x"); err != nil {
		t.Fatal(err)
	}
	for nombre, c := range map[string]<-chan Mensaje{"SSE": sse, "CoAP": obs, "MQTT": mqttRec} {
		vistos := map[string]int{}
		limite := time.After(3 * time.Second)
	espera:
		for len(vistos) < 2 {
			select {
			case m := <-c:
				vistos[m.Topico]++
			case <-limite:
				break espera
			}
		}
		// Un momento más por si llegara un duplicado
		time.Sleep(200 * time.Millisecond)
		for len(c) > 0 {
			vistos[(<-c).Topico]++
		}
		if vistos["reenvio/desde-http"] != 1 || vistos["reenvio/desde-mqtt"] != 1 {
			t.Errorf("%s recibió %v; se esperaba cada mensaje una vez", nombre, vistos)
		}
	}
}

// TestServidor_CerrarLibera: Cerrar corta las SSE, borra las observaciones,
// no espera los reenvíos QoS 1 pendientes y libera los puertos.
func TestServidor_CerrarLibera(t *testing.T) {
	s, err := Nuevo(Config{MQTT: local(), HTTP: local(), CoAP: local(), Log: logMudo})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Iniciar(); err != nil {
		t.Fatal(err)
	}
	base := baseHTTP(t, s)
	sse, cerrarSSE := suscribirSSE(t, base, "cierre/#")
	defer cerrarSSE()
	_, cerrarObs := observarCoAPMensajes(t, puertoDe(t, s, ProtocoloCoAP), "cierre/#")
	defer cerrarObs()
	cli := conectarClienteMQTT(t, puertoDe(t, s, ProtocoloMQTT), "cli")
	defer cli.Desconectar()
	time.Sleep(200 * time.Millisecond)
	if n, _ := cantidadObservadores(s, "cierre/#"); n != 1 {
		t.Fatalf("%d observadores antes de cerrar, se esperaba 1", n)
	}
	// QoS 1 sin ACK: queda un reenvío pendiente (hasta ~45 s)
	s.enviarHTTP(LOG_HTTP, Mensaje{Topico: "cierre/qos1", Payload: []byte("x"), QoS: 1, MensajeID: "m1"})
	esperarMensaje(t, sse, "cierre/qos1", 2*time.Second)

	dirs := map[Protocolo]string{}
	for _, p := range []Protocolo{ProtocoloMQTT, ProtocoloHTTP, ProtocoloCoAP} {
		dirs[p] = s.Direcciones(p)[0].String()
	}
	inicio := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := s.Cerrar(ctx); err != nil {
		t.Fatalf("Cerrar: %v", err)
	}
	if d := time.Since(inicio); d > 3*time.Second {
		t.Fatalf("Cerrar tardó %v", d)
	}
	// La SSE terminó
	for range sse {
	}
	if n, _ := cantidadObservadores(s, "cierre/#"); n != 0 {
		t.Fatalf("%d observadores después de cerrar", n)
	}
	// Los puertos quedaron libres
	for _, p := range []Protocolo{ProtocoloMQTT, ProtocoloHTTP} {
		l, err := net.Listen("tcp", dirs[p])
		if err != nil {
			t.Fatalf("puerto %v %s tomado después de cerrar: %v", p, dirs[p], err)
		}
		l.Close()
	}
	l, err := net.ListenPacket("udp", dirs[ProtocoloCoAP])
	if err != nil {
		t.Fatalf("puerto CoAP %s tomado después de cerrar: %v", dirs[ProtocoloCoAP], err)
	}
	l.Close()
}
