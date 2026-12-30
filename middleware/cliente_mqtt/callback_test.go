package cliente_mqtt

import (
	"fmt"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sensorwave-dev/sensorwave/middleware"
)

func conectar(t *testing.T, b *brokerPrueba) *ClienteMQTT {
	t.Helper()
	c, err := Conectar("127.0.0.1", b.puerto)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Desconectar)
	return c
}

func publicar(t *testing.T, c *ClienteMQTT, topico string, n int) {
	t.Helper()
	for i := range n {
		if err := c.Publicar(topico, strconv.Itoa(i), middleware.ConQoS(1)); err != nil {
			t.Fatal(err)
		}
	}
}

// N25. Un callback puede publicar con QoS 1, suscribir y desuscribir mientras
// siguen llegando mensajes, y los recibe todos en orden.
func TestMQTT_CallbackQueUsaElCliente(t *testing.T) {
	const n = 200
	b := nuevoBroker(t)
	c, pub := conectar(t, b), conectar(t, b)
	errores := make(chan error, n)
	esperado := 0
	if err := c.Suscribir("orden/+", func(_ string, p []byte) {
		if string(p) != strconv.Itoa(esperado) {
			errores <- fmt.Errorf("llegó %s, se esperaba %d", p, esperado)
			return
		}
		esperado++
		time.Sleep(time.Millisecond) // da tiempo a que se junten mensajes
		err := c.Publicar("estado", "ok", middleware.ConQoS(1))
		if err == nil {
			err = c.Suscribir("otro", func(string, []byte) {})
		}
		if err == nil {
			err = c.Desuscribir("otro")
		}
		errores <- err
	}); err != nil {
		t.Fatal(err)
	}
	publicar(t, pub, "orden/1", n)
	plazo := time.After(8 * time.Second) // menos que TimeoutPublicar
	for i := range n {
		select {
		case err := <-errores:
			if err != nil {
				t.Fatalf("mensaje %d: %v", i, err)
			}
		case <-plazo:
			t.Fatalf("a los 8 s se habían procesado %d de %d", i, n)
		}
	}
}

// Con más mensajes que lugares en la cola no se pierde ninguno.
func TestMQTT_ColaLlenaNoPierdeMensajes(t *testing.T) {
	const n = maxRecibidos + 500
	b := nuevoBroker(t)
	c, pub := conectar(t, b), conectar(t, b)
	seguir := make(chan struct{})
	var cantidad, desorden atomic.Int64
	if err := c.Suscribir("d", func(_ string, p []byte) {
		<-seguir
		if string(p) != strconv.FormatInt(cantidad.Load(), 10) {
			desorden.Add(1)
		}
		cantidad.Add(1)
	}); err != nil {
		t.Fatal(err)
	}
	publicar(t, pub, "d", n)
	for fin := time.Now().Add(5 * time.Second); len(c.recibidos) < maxRecibidos; time.Sleep(5 * time.Millisecond) {
		if time.Now().After(fin) {
			t.Fatalf("la cola no se llenó: %d", len(c.recibidos))
		}
	}
	close(seguir)
	for fin := time.Now().Add(10 * time.Second); cantidad.Load() < n && time.Now().Before(fin); {
		time.Sleep(5 * time.Millisecond)
	}
	if cantidad.Load() != n || desorden.Load() != 0 {
		t.Fatalf("llegaron %d de %d, %d fuera de orden", cantidad.Load(), n, desorden.Load())
	}
}

// Lo que esperaba en la cola no se entrega después de desuscribir o desconectar.
func TestMQTT_NoEntregaDespuesDeCortar(t *testing.T) {
	for nombre, cortar := range map[string]func(*ClienteMQTT) error{
		"desuscribir": func(c *ClienteMQTT) error { return c.Desuscribir("d") },
		"desconectar": func(c *ClienteMQTT) error { c.Desconectar(); c.Desconectar(); return nil },
	} {
		t.Run(nombre, func(t *testing.T) {
			b := nuevoBroker(t)
			c, pub := conectar(t, b), conectar(t, b)
			empezo, seguir := make(chan struct{}, 10), make(chan struct{})
			var cantidad atomic.Int64
			if err := c.Suscribir("d", func(string, []byte) {
				cantidad.Add(1)
				empezo <- struct{}{}
				<-seguir
			}); err != nil {
				t.Fatal(err)
			}
			publicar(t, pub, "d", 10)
			<-empezo
			for fin := time.Now().Add(5 * time.Second); len(c.recibidos) < 9 && time.Now().Before(fin); {
				time.Sleep(5 * time.Millisecond)
			}
			if err := cortar(c); err != nil {
				t.Fatal(err)
			}
			close(seguir)
			time.Sleep(200 * time.Millisecond)
			if n := cantidad.Load(); n != 1 {
				t.Fatalf("se ejecutó %d veces", n)
			}
		})
	}
}

// Un callback puede desconectar, y no recibe nada después.
func TestMQTT_DesconectarDesdeElCallback(t *testing.T) {
	b := nuevoBroker(t)
	c, pub := conectar(t, b), conectar(t, b)
	listo := make(chan struct{}, 10)
	if err := c.Suscribir("d", func(string, []byte) {
		c.Desconectar()
		listo <- struct{}{}
	}); err != nil {
		t.Fatal(err)
	}
	publicar(t, pub, "d", 5)
	select {
	case <-listo:
	case <-time.After(3 * time.Second):
		t.Fatal("Desconectar no volvió")
	}
	select {
	case <-listo:
		t.Fatal("recibió después de desconectar")
	case <-time.After(300 * time.Millisecond):
	}
}
