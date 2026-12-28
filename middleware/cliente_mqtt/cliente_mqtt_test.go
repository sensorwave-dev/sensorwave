package cliente_mqtt

import (
	"context"
	"net"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/sensorwave-dev/sensorwave/middleware"
	"github.com/sensorwave-dev/sensorwave/middleware/servidor"
)

// broker de prueba: un middleware propio en un puerto fijo, que se puede apagar
// y volver a levantar en el mismo puerto.
type brokerPrueba struct {
	puerto string
	srv    *servidor.Servidor
}

func puertoLibre(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return strconv.Itoa(l.Addr().(*net.TCPAddr).Port)
}

func (b *brokerPrueba) levantar(t *testing.T) {
	t.Helper()
	srv, err := servidor.Nuevo(servidor.Config{
		MQTT: []servidor.Escucha{{Direccion: "127.0.0.1:" + b.puerto}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.Iniciar(); err != nil {
		t.Fatal(err)
	}
	b.srv = srv
}

func (b *brokerPrueba) apagar() {
	if b.srv != nil {
		_ = b.srv.Cerrar(context.Background())
		b.srv = nil
	}
}

func nuevoBroker(t *testing.T) *brokerPrueba {
	b := &brokerPrueba{puerto: puertoLibre(t)}
	b.levantar(t)
	t.Cleanup(b.apagar)
	return b
}

type recolector struct {
	mu        sync.Mutex
	recibidos map[string][]byte
}

func (r *recolector) cb(topico string, p []byte) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.recibidos[topico] = p
}

func (r *recolector) esperar(t *testing.T, topico string, d time.Duration) []byte {
	t.Helper()
	fin := time.Now().Add(d)
	for time.Now().Before(fin) {
		r.mu.Lock()
		p, ok := r.recibidos[topico]
		r.mu.Unlock()
		if ok {
			return p
		}
		time.Sleep(20 * time.Millisecond)
	}
	return nil
}

func TestMQTT_PublicarYSuscribir(t *testing.T) {
	b := nuevoBroker(t)
	c, err := Conectar("127.0.0.1", b.puerto)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Desconectar()
	r := &recolector{recibidos: map[string][]byte{}}
	if err := c.Suscribir("a/#", r.cb); err != nil {
		t.Fatal(err)
	}
	for _, q := range []int{0, 1} {
		topico := "a/q" + strconv.Itoa(q)
		if err := c.Publicar(topico, "hola", middleware.ConQoS(q)); err != nil {
			t.Fatal(err)
		}
		if p := r.esperar(t, topico, 3*time.Second); string(p) != "hola" {
			t.Fatalf("QoS %d: recibido %q", q, p)
		}
	}
	if err := c.Suscribir("swctl/#", r.cb); err == nil {
		t.Fatal("se permitió suscribirse a swctl/#")
	}
}

// TestMQTT_ResuscribeTrasReinicioDelBroker: después de reiniciar el broker,
// el cliente reconecta y vuelve a recibir lo publicado en sus suscripciones.
func TestMQTT_ResuscribeTrasReinicioDelBroker(t *testing.T) {
	b := nuevoBroker(t)
	c, err := Conectar("127.0.0.1", b.puerto)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Desconectar()
	r := &recolector{recibidos: map[string][]byte{}}
	if err := c.Suscribir("r/#", r.cb); err != nil {
		t.Fatal(err)
	}

	b.apagar()
	time.Sleep(500 * time.Millisecond)
	b.levantar(t)

	// Un publicador aparte, para no depender de la reconexión del suscriptor
	pub, err := Conectar("127.0.0.1", b.puerto)
	if err != nil {
		t.Fatal(err)
	}
	defer pub.Desconectar()
	fin := time.Now().Add(15 * time.Second)
	for time.Now().Before(fin) {
		_ = pub.Publicar("r/x", "despues", middleware.ConQoS(1))
		if p := r.esperar(t, "r/x", 500*time.Millisecond); string(p) == "despues" {
			return
		}
	}
	t.Fatal("después de reiniciar el broker, el suscriptor no recibe")
}

// TestMQTT_PublicarConBrokerCaido: con el broker caído, Publicar QoS 1 no se
// queda esperando para siempre (falencia 72).
func TestMQTT_PublicarConBrokerCaido(t *testing.T) {
	b := nuevoBroker(t)
	c, err := Conectar("127.0.0.1", b.puerto)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Desconectar()
	b.apagar()
	time.Sleep(300 * time.Millisecond)
	listo := make(chan error, 1)
	inicio := time.Now()
	go func() { listo <- c.Publicar("x/y", "z", middleware.ConQoS(1)) }()
	select {
	case err := <-listo:
		if err == nil {
			t.Fatal("Publicar con el broker caído no devolvió error")
		}
		t.Logf("Publicar devolvió %v en %v", err, time.Since(inicio))
	case <-time.After(TimeoutPublicar + 5*time.Second):
		t.Fatal("Publicar quedó esperando con el broker caído")
	}
}
