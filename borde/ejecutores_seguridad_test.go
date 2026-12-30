package borde

import (
	"bytes"
	"context"
	"net"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/sensorwave-dev/sensorwave/middleware"
	"github.com/sensorwave-dev/sensorwave/middleware/cliente_mqtt"
	"github.com/sensorwave-dev/sensorwave/middleware/servidor"
)

// Una regla puede mandar órdenes a un servidor con seguridad, por los tres
// protocolos.
func TestEjecutoresConSeguridad(t *testing.T) {
	const topico = "inv1/valvula1/comando"
	dir := t.TempDir()
	clave := func(b byte) []byte { return bytes.Repeat([]byte{b}, 32) }
	l := []servidor.Escucha{{Direccion: "127.0.0.1:0"}}
	s, err := servidor.Nuevo(servidor.Config{MQTT: l, HTTP: l, CoAP: l,
		ArchivoContadores: filepath.Join(dir, "servidor"),
		Dispositivos: []servidor.Dispositivo{
			{ID: "borde", Clave: clave(1), Publica: []string{topico}},
			{ID: "valvula1", Clave: clave(2), Suscribe: []string{topico}},
		}})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Iniciar(); err != nil {
		t.Fatal(err)
	}
	defer s.Cerrar(context.Background())
	lugar := func(p servidor.Protocolo) (string, string) {
		host, puerto, _ := net.SplitHostPort(s.Direcciones(p)[0].String())
		return host, puerto
	}
	host, puerto := lugar(servidor.ProtocoloMQTT)
	valvula, err := cliente_mqtt.Conectar(host, puerto, middleware.ConSeguridad("valvula1", clave(2), filepath.Join(dir, "valvula1")))
	if err != nil {
		t.Fatal(err)
	}
	defer valvula.Desconectar()
	llego := make(chan string, 1)
	if err := valvula.Suscribir(topico, func(_ string, m []byte) { llego <- string(m) }); err != nil {
		t.Fatal(err)
	}
	motor := &MotorReglas{ejecutores: map[string]EjecutorAccion{}}
	for p, registrar := range map[servidor.Protocolo]func(*MotorReglas, string, string, string, ...middleware.ConectarOpcion) (middleware.Cliente, error){
		servidor.ProtocoloMQTT: RegistrarEjecutorMQTT, servidor.ProtocoloHTTP: RegistrarEjecutorHTTP, servidor.ProtocoloCoAP: RegistrarEjecutorCoAP,
	} {
		host, puerto := lugar(p)
		c, err := registrar(motor, p.String(), host, puerto, middleware.ConSeguridad("borde", clave(1), filepath.Join(dir, "borde")))
		if err != nil {
			t.Fatalf("%v: %v", p, err)
		}
		defer c.Desconectar()
		if err := motor.ejecutores[p.String()](Accion{Destino: topico, Parametros: map[string]string{"comando": "encender"}}, &Regla{ID: "riego"}, nil); err != nil {
			t.Fatalf("%v: %v", p, err)
		}
		select {
		case m := <-llego:
			if !strings.Contains(m, "encender") {
				t.Errorf("%v: llegó %s", p, m)
			}
		case <-time.After(3 * time.Second):
			t.Errorf("%v: no llegó", p)
		}
	}
}
