package cliente_coap

import (
	"context"
	"io"
	"log"
	"net"
	"testing"
	"time"

	"github.com/sensorwave-dev/sensorwave/middleware"
	"github.com/sensorwave-dev/sensorwave/middleware/servidor"
)

// Un callback puede publicar con QoS 1 mientras siguen llegando mensajes. En
// MQTT se bloqueaba (falencia N25); este cliente no tenía el problema.
func TestCoAP_CallbackQuePublica(t *testing.T) {
	const n = 50
	s, err := servidor.Nuevo(servidor.Config{
		CoAP: []servidor.Escucha{{Direccion: "127.0.0.1:0"}},
		Log:  log.New(io.Discard, "", 0),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Iniciar(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Cerrar(context.Background()) }()
	_, puerto, err := net.SplitHostPort(s.Direcciones(servidor.ProtocoloCoAP)[0].String())
	if err != nil {
		t.Fatal(err)
	}
	c, err := Conectar("127.0.0.1", puerto)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Desconectar()
	pub, err := Conectar("127.0.0.1", puerto)
	if err != nil {
		t.Fatal(err)
	}
	defer pub.Desconectar()

	hechos := make(chan error, 2*n)
	if err := c.Suscribir("orden/+", func(string, []byte) {
		time.Sleep(5 * time.Millisecond) // da tiempo a que se junten mensajes
		hechos <- c.Publicar("estado", "ok", middleware.ConQoS(1))
	}); err != nil {
		t.Fatal(err)
	}
	for range n {
		if err := pub.Publicar("orden/1", "x", middleware.ConQoS(1)); err != nil {
			t.Fatal(err)
		}
	}
	plazo := time.After(8 * time.Second)
	for i := range n {
		select {
		case err := <-hechos:
			if err != nil {
				t.Fatalf("mensaje %d: %v", i, err)
			}
		case <-plazo:
			t.Fatalf("a los 8 s se habían procesado %d de %d", i, n)
		}
	}
}

// Un callback puede desconectar, y no recibe nada después.
func TestCoAP_DesconectarDesdeElCallback(t *testing.T) {
	s, err := servidor.Nuevo(servidor.Config{
		CoAP: []servidor.Escucha{{Direccion: "127.0.0.1:0"}},
		Log:  log.New(io.Discard, "", 0),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Iniciar(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Cerrar(context.Background()) }()
	_, puerto, err := net.SplitHostPort(s.Direcciones(servidor.ProtocoloCoAP)[0].String())
	if err != nil {
		t.Fatal(err)
	}
	c, err := Conectar("127.0.0.1", puerto)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Desconectar()
	pub, err := Conectar("127.0.0.1", puerto)
	if err != nil {
		t.Fatal(err)
	}
	defer pub.Desconectar()

	listo := make(chan struct{}, 10)
	if err := c.Suscribir("d", func(string, []byte) {
		c.Desconectar()
		listo <- struct{}{}
	}); err != nil {
		t.Fatal(err)
	}
	if err := pub.Publicar("d", "x"); err != nil {
		t.Fatal(err)
	}
	select {
	case <-listo:
	case <-time.After(3 * time.Second):
		t.Fatal("Desconectar no volvió")
	}
	if err := pub.Publicar("d", "x"); err != nil {
		t.Fatal(err)
	}
	select {
	case <-listo:
		t.Fatal("recibió después de desconectar")
	case <-time.After(300 * time.Millisecond):
	}
}
