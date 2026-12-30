package servidor_test

import (
	"context"
	"io"
	"log"
	"net"
	"testing"
	"time"

	"github.com/sensorwave-dev/sensorwave/middleware"
	"github.com/sensorwave-dev/sensorwave/middleware/cliente_coap"
	clientehttp "github.com/sensorwave-dev/sensorwave/middleware/cliente_http"
	"github.com/sensorwave-dev/sensorwave/middleware/cliente_mqtt"
	"github.com/sensorwave-dev/sensorwave/middleware/servidor"
)

// Un visitante en la red del invernadero publica «encender» en el tópico de la
// válvula (falencia 64).

const topicoComando = "inv1/valvula1/comando"

var protocolos = []servidor.Protocolo{servidor.ProtocoloMQTT, servidor.ProtocoloHTTP, servidor.ProtocoloCoAP}

func iniciar(t *testing.T, cfg servidor.Config) *servidor.Servidor {
	t.Helper()
	local := []servidor.Escucha{{Direccion: "127.0.0.1:0"}}
	cfg.MQTT, cfg.HTTP, cfg.CoAP = local, local, local
	if cfg.Log == nil {
		cfg.Log = log.New(io.Discard, "", 0)
	}
	s, err := servidor.Nuevo(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Iniciar(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cerrar(t, s) })
	return s
}

func cerrar(t *testing.T, s *servidor.Servidor) {
	t.Helper()
	ctx, cancelar := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelar()
	if err := s.Cerrar(ctx); err != nil {
		t.Errorf("Cerrar: %v", err)
	}
}

func conectar(s *servidor.Servidor, p servidor.Protocolo, o ...middleware.ConectarOpcion) (middleware.Cliente, error) {
	return conectarA(s.Direcciones(p)[0].String(), p, o...)
}

func conectarA(direccion string, p servidor.Protocolo, o ...middleware.ConectarOpcion) (middleware.Cliente, error) {
	host, puerto, _ := net.SplitHostPort(direccion)
	switch p {
	case servidor.ProtocoloMQTT:
		c, err := cliente_mqtt.Conectar(host, puerto, o...)
		if err != nil {
			return nil, err
		}
		return c, nil
	case servidor.ProtocoloHTTP:
		return clientehttp.Conectar(host, puerto, o...)
	default:
		c, err := cliente_coap.Conectar(host, puerto, o...)
		if err != nil {
			return nil, err
		}
		return c, nil
	}
}

// Sin Dispositivos, el servidor acepta a cualquiera: es el comportamiento de
// siempre, y sigue siendo el que hay si no se configura la seguridad.
func TestSinDispositivosCualquieraMandaEncender(t *testing.T) {
	for _, p := range protocolos {
		t.Run(p.String(), func(t *testing.T) {
			s := iniciar(t, servidor.Config{})
			valvula, err := conectar(s, p)
			if err != nil {
				t.Fatal(err)
			}
			defer valvula.Desconectar()
			llego := make(chan string, 1)
			if err := valvula.Suscribir(topicoComando, func(_ string, m []byte) { llego <- string(m) }); err != nil {
				t.Fatal(err)
			}
			visitante, err := conectar(s, p)
			if err != nil {
				t.Fatal(err)
			}
			defer visitante.Desconectar()
			if err := visitante.Publicar(topicoComando, "encender", middleware.ConQoS(1)); err != nil {
				t.Fatal(err)
			}
			select {
			case m := <-llego:
				if m != "encender" {
					t.Fatalf("llegó %q", m)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("no llegó")
			}
		})
	}
}
