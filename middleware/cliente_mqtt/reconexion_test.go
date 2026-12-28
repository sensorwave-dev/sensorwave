package cliente_mqtt

import (
	"errors"
	"io"
	"net"
	"os"
	"testing"
	"time"

	"github.com/sensorwave-dev/sensorwave/middleware/internal/errores"
)

func achicarEsperas(t *testing.T, conexion, backoff time.Duration) {
	c, b := esperaConexion, backoffInicial
	esperaConexion, backoffInicial = conexion, backoff
	t.Cleanup(func() { esperaConexion, backoffInicial = c, b })
}

// N24. La espera entre reconexiones tiene un máximo: después de un corte largo,
// el cliente vuelve a publicar poco después de que vuelve el broker.
func TestMQTT_ReconectaPocoDespuesDeUnCorteLargo(t *testing.T) {
	b := nuevoBroker(t)
	c, err := Conectar("127.0.0.1", b.puerto)
	if err != nil {
		t.Fatal(err)
	}
	lector := c.cliente.OptionsReader()
	if m := lector.MaxReconnectInterval(); m != 60*time.Second {
		t.Fatalf("espera máxima %v, se esperaban 60 s", m)
	}
	c.Desconectar()

	original := maxEsperaReconexion
	maxEsperaReconexion = 500 * time.Millisecond
	defer func() { maxEsperaReconexion = original }()
	if c, err = Conectar("127.0.0.1", b.puerto); err != nil {
		t.Fatal(err)
	}
	defer c.Desconectar()

	// Sin el máximo, paho intentaría a los 0, 1, 3 y 7 s del corte.
	b.apagar()
	time.Sleep(3500 * time.Millisecond)
	b.levantar(t)
	inicio := time.Now()
	for c.Publicar("huerta/valvula", "encender") != nil {
		if time.Since(inicio) > 2*time.Second {
			t.Fatal("no reconectó dentro de los 2 s")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// N29. El broker acepta la reconexión y no contesta: el cliente la abandona en
// esperaConexion y prueba otra vez, en lugar de esperar los 30 s de paho.
func TestMQTT_ReconectaSiElBrokerNoContesta(t *testing.T) {
	if esperaConexion != 10*time.Second {
		t.Fatalf("espera por defecto %v, se esperaban 10 s", esperaConexion)
	}
	achicarEsperas(t, 500*time.Millisecond, 50*time.Millisecond)
	b := nuevoBroker(t)
	c, err := Conectar("127.0.0.1", b.puerto)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Desconectar()

	b.apagar()
	mudo, err := net.Listen("tcp", "127.0.0.1:"+b.puerto)
	if err != nil {
		t.Fatal(err)
	}
	conn, err := mudo.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close() // sigue abierta y sin contestar
	mudo.Close()

	b.levantar(t)
	inicio := time.Now()
	for c.Publicar("huerta/valvula", "encender") != nil {
		if time.Since(inicio) > 8*time.Second {
			t.Fatal("no reconectó en 8 s")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// N30. Con un broker que acepta y no contesta, Conectar hace todos sus
// intentos, cada uno en una conexión, y al fallar no deja ninguna abierta.
func TestMQTT_ConectarAUnBrokerQueNoContesta(t *testing.T) {
	achicarEsperas(t, 300*time.Millisecond, 10*time.Millisecond)
	mudo, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	aceptadas := make(chan net.Conn, 100)
	go func() {
		defer close(aceptadas)
		for {
			conn, err := mudo.Accept()
			if err != nil {
				return
			}
			aceptadas <- conn
		}
	}()
	_, puerto, _ := net.SplitHostPort(mudo.Addr().String())
	c, err := Conectar("127.0.0.1", puerto)
	if c != nil || !errors.Is(err, errores.ErrConexion) {
		t.Fatalf("cliente %v, error %v", c, err)
	}

	time.Sleep(time.Second) // por si quedó un intento en segundo plano
	mudo.Close()
	n := 0
	for conn := range aceptadas {
		n++
		_ = conn.SetReadDeadline(time.Now().Add(time.Second))
		if _, err := io.Copy(io.Discard, conn); errors.Is(err, os.ErrDeadlineExceeded) {
			t.Errorf("la conexión %d sigue abierta", n)
		}
		conn.Close()
	}
	if n != maxIntentosReconexion {
		t.Errorf("%d conexiones, se esperaban %d", n, maxIntentosReconexion)
	}
}
