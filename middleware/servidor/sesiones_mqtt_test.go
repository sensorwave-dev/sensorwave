package servidor

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/eclipse/paho.mqtt.golang/packets"
	mochi "github.com/mochi-mqtt/server/v2"
	mochiPackets "github.com/mochi-mqtt/server/v2/packets"
)

// Pruebas de N14: un dispositivo que vuelve con el mismo ClientID tiene que
// poder conectarse y recibir, sin importar cómo haya quedado su conexión
// anterior.

// hookLimpieza retiene la limpieza de la primera conexión que termina: mochi ya
// decidió borrarla y quitó sus suscripciones, pero todavía no la borró.
type hookLimpieza struct {
	mochi.HookBase
	usado         atomic.Bool
	entro, soltar chan struct{}
}

func (h *hookLimpieza) ID() string           { return "prueba-limpieza" }
func (h *hookLimpieza) Provides(b byte) bool { return b == mochi.OnUnsubscribed }
func (h *hookLimpieza) OnUnsubscribed(*mochi.Client, mochiPackets.Packet) {
	if h.usado.CompareAndSwap(false, true) {
		close(h.entro)
		<-h.soltar
	}
}

// dejarLimpiando conecta y desconecta un cliente, y vuelve con su limpieza
// retenida hasta que se cierre soltar.
func dejarLimpiando(t *testing.T, s *Servidor, direccion, id string) *hookLimpieza {
	t.Helper()
	h := &hookLimpieza{entro: make(chan struct{}), soltar: make(chan struct{})}
	if err := s.broker.AddHook(h, nil); err != nil {
		t.Fatal(err)
	}
	c := conectarCrudo(t, direccion, id)
	if err := suscribirCrudo(c, "orden", 0); err != nil {
		t.Fatal(err)
	}
	desconectarCrudo(c)
	<-h.entro
	return h
}

func desconectarCrudo(c net.Conn) {
	_ = packets.NewControlPacket(packets.Disconnect).Write(c)
	c.Close()
}

// leerTipo lee el próximo paquete y verifica que sea del tipo pedido.
func leerTipo[T packets.ControlPacket](c net.Conn, plazo time.Duration) (T, error) {
	var nada T
	_ = c.SetReadDeadline(time.Now().Add(plazo))
	defer c.SetReadDeadline(time.Time{})
	p, err := packets.ReadPacket(c)
	if err != nil {
		return nada, err
	}
	v, ok := p.(T)
	if !ok {
		return nada, fmt.Errorf("paquete inesperado: %v", p)
	}
	return v, nil
}

// verificarRecibe publica en un tópico y comprueba que llegue una sola vez.
func verificarRecibe(t *testing.T, s *Servidor, c net.Conn, topico string) {
	t.Helper()
	if err := s.broker.Publish(topico, []byte("abrir"), false, 0); err != nil {
		t.Fatal(err)
	}
	p, err := leerTipo[*packets.PublishPacket](c, 2*time.Second)
	if err != nil {
		t.Fatalf("no recibió lo publicado: %v", err)
	}
	if string(p.Payload) != "abrir" {
		t.Fatalf("recibió %q", p.Payload)
	}
	if p, err := leerTipo[*packets.PublishPacket](c, 100*time.Millisecond); !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("llegó algo más: %v, %v", p, err)
	}
}

// La conexión vieja termina de limpiarse después de que el dispositivo volvió.
func TestSesion_VuelveDuranteLaLimpieza(t *testing.T) {
	s, dir := servidorSinCierre(t)
	h := dejarLimpiando(t, s, dir, "valvula")

	nueva := marcar(t, dir)
	if err := enviarConnect(nueva, "valvula"); err != nil {
		t.Fatal(err)
	}
	if _, err := leerTipo[*packets.ConnackPacket](nueva, 300*time.Millisecond); err == nil {
		// Conectó sin esperar: se suscribe antes de que la vieja termine
		if err := suscribirCrudo(nueva, "orden", 0); err != nil {
			t.Fatal(err)
		}
		close(h.soltar)
	} else {
		close(h.soltar)
		if _, err := leerTipo[*packets.ConnackPacket](nueva, cierreMaximo); err != nil {
			t.Fatalf("CONNACK: %v", err)
		}
		if err := suscribirCrudo(nueva, "orden", 0); err != nil {
			t.Fatal(err)
		}
	}
	time.Sleep(100 * time.Millisecond) // la vieja ya terminó
	verificarRecibe(t, s, nueva, "orden")
	if err := cerrarConLimite(t, s, context.Background()); err != nil {
		t.Fatal(err)
	}
}

// La conexión vieja quedó abierta, sin nadie que lea y con los búferes llenos.
func TestSesion_VuelveConLaViejaTrabada(t *testing.T) {
	s, dir := servidorSinCierre(t)
	suscriptorTrabado(t, s, dir, "valvula")
	nueva := marcar(t, dir)
	if err := enviarConnect(nueva, "valvula"); err != nil {
		t.Fatal(err)
	}
	if _, err := leerTipo[*packets.ConnackPacket](nueva, cierreMaximo); err != nil {
		t.Fatalf("el dispositivo no pudo volver a conectarse: %v", err)
	}
	if err := suscribirCrudo(nueva, "orden", 0); err != nil {
		t.Fatal(err)
	}
	verificarRecibe(t, s, nueva, "orden")
	if err := cerrarConLimite(t, s, context.Background()); err != nil {
		t.Fatal(err)
	}
}

// Una conexión abierta se reemplaza por la nueva, también desde otro puerto.
func TestSesion_ReemplazaLaAbierta(t *testing.T) {
	s := iniciarServidorTest(t, Config{MQTT: append(local(), local()...)})
	dirs := s.Direcciones(ProtocoloMQTT)
	for _, segundo := range []int{0, 1} {
		vieja := conectarCrudo(t, dirs[0].String(), "valvula")
		if err := suscribirCrudo(vieja, "orden", 0); err != nil {
			t.Fatal(err)
		}
		nueva := conectarCrudo(t, dirs[segundo].String(), "valvula")
		if err := suscribirCrudo(nueva, "orden", 0); err != nil {
			t.Fatal(err)
		}
		verificarRecibe(t, s, nueva, "orden")
		// La vieja recibe, a lo sumo, el DISCONNECT de mochi, y se corta
		_ = vieja.SetReadDeadline(time.Now().Add(2 * time.Second))
		for {
			p, err := packets.ReadPacket(vieja)
			if errors.Is(err, os.ErrDeadlineExceeded) {
				t.Fatal("la conexión vieja sigue abierta")
			}
			if err != nil {
				break
			}
			if _, ok := p.(*packets.PublishPacket); ok {
				t.Fatal("la conexión vieja recibió el mensaje")
			}
		}
		desconectarCrudo(nueva)
	}
}

// Varias conexiones a la vez con el mismo ClientID: queda una, y recibe.
func TestSesion_VariasALaVez(t *testing.T) {
	s := iniciarServidorTest(t, Config{MQTT: local()})
	dir := s.Direcciones(ProtocoloMQTT)[0].String()
	conexiones := make([]net.Conn, 10)
	var wg sync.WaitGroup
	for i := range conexiones {
		conexiones[i] = marcar(t, dir)
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = enviarConnect(conexiones[i], "valvula")
			_, _ = leerTipo[*packets.ConnackPacket](conexiones[i], cierreMaximo)
		}()
	}
	wg.Wait()
	var vivas []net.Conn
	for _, c := range conexiones {
		_ = packets.NewControlPacket(packets.Pingreq).Write(c)
		if _, err := leerTipo[*packets.PingrespPacket](c, time.Second); err == nil {
			vivas = append(vivas, c)
		}
	}
	if len(vivas) != 1 {
		t.Fatalf("quedaron %d conexiones, se esperaba 1", len(vivas))
	}
	if err := suscribirCrudo(vivas[0], "orden", 0); err != nil {
		t.Fatal(err)
	}
	verificarRecibe(t, s, vivas[0], "orden")
}

// Una sesión persistente conserva la suscripción y los mensajes pendientes.
func TestSesion_Persistente(t *testing.T) {
	s := iniciarServidorTest(t, Config{MQTT: local()})
	dir := s.Direcciones(ProtocoloMQTT)[0].String()
	conectar := func() (net.Conn, *packets.ConnackPacket) {
		t.Helper()
		c := marcar(t, dir)
		p := packets.NewControlPacket(packets.Connect).(*packets.ConnectPacket)
		p.ProtocolName, p.ProtocolVersion, p.ClientIdentifier = "MQTT", 4, "valvula"
		if err := p.Write(c); err != nil {
			t.Fatal(err)
		}
		ack, err := leerTipo[*packets.ConnackPacket](c, 2*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		return c, ack
	}
	c, _ := conectar()
	if err := suscribirCrudo(c, "orden", 1); err != nil {
		t.Fatal(err)
	}
	desconectarCrudo(c)
	time.Sleep(100 * time.Millisecond)
	if err := s.broker.Publish("orden", []byte("pendiente"), false, 1); err != nil {
		t.Fatal(err)
	}
	c, ack := conectar()
	if !ack.SessionPresent {
		t.Fatal("el broker no conservó la sesión")
	}
	p, err := leerTipo[*packets.PublishPacket](c, 2*time.Second)
	if err != nil || string(p.Payload) != "pendiente" {
		t.Fatalf("mensaje pendiente: %v, %v", p, err)
	}
}

// Desconectarse y volver enseguida, muchas veces y con varios dispositivos.
func TestSesion_VuelveEnseguida(t *testing.T) {
	s := iniciarServidorTest(t, Config{MQTT: local()})
	dir := s.Direcciones(ProtocoloMQTT)[0].String()
	ciclo := func(id string) error {
		c, err := net.Dial("tcp", dir)
		if err != nil {
			return err
		}
		defer desconectarCrudo(c)
		if err := enviarConnect(c, id); err != nil {
			return err
		}
		if _, err := leerTipo[*packets.ConnackPacket](c, 2*time.Second); err != nil {
			return fmt.Errorf("CONNACK: %w", err)
		}
		if err := suscribirCrudo(c, "orden/"+id, 0); err != nil {
			return err
		}
		if err := s.broker.Publish("orden/"+id, []byte("abrir"), false, 0); err != nil {
			return err
		}
		if _, err := leerTipo[*packets.PublishPacket](c, 2*time.Second); err != nil {
			return fmt.Errorf("no recibió lo publicado: %w", err)
		}
		return nil
	}
	var wg sync.WaitGroup
	for d := range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range 200 {
				if err := ciclo(fmt.Sprint("valvula", d)); err != nil {
					t.Errorf("dispositivo %d, vuelta %d: %v", d, i, err)
					return
				}
			}
		}()
	}
	wg.Wait()
}

// Cerrar no depende de las conexiones que esperan a la anterior.
func TestSesion_CerrarConUnaEsperando(t *testing.T) {
	s, dir := servidorSinCierre(t)
	h := dejarLimpiando(t, s, dir, "valvula")
	if err := enviarConnect(marcar(t, dir), "valvula"); err != nil {
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond)
	time.AfterFunc(200*time.Millisecond, func() { close(h.soltar) })
	if err := cerrarConLimite(t, s, context.Background()); err != nil {
		t.Fatal(err)
	}
}

// Si la conexión anterior no termina, la nueva y sus reintentos se cortan; el
// dispositivo vuelve a recibir cuando termina.
func TestSesion_LaAnteriorNoTermina(t *testing.T) {
	s, dir := servidorSinCierre(t)
	s.sesionesMQTT.espera = 200 * time.Millisecond
	h := dejarLimpiando(t, s, dir, "valvula")
	for range 2 {
		nueva := marcar(t, dir)
		if err := enviarConnect(nueva, "valvula"); err != nil {
			t.Fatal(err)
		}
		if p, err := leerTipo[*packets.ConnackPacket](nueva, cierreMaximo); err == nil || errors.Is(err, os.ErrDeadlineExceeded) {
			t.Fatalf("se esperaba que se cortara la conexión: %v, %v", p, err)
		}
	}
	close(h.soltar)
	nueva := conectarCrudo(t, dir, "valvula")
	if err := suscribirCrudo(nueva, "orden", 0); err != nil {
		t.Fatal(err)
	}
	verificarRecibe(t, s, nueva, "orden")
	if err := cerrarConLimite(t, s, context.Background()); err != nil {
		t.Fatal(err)
	}
}

// El registro no crece: cada conexión que termina quita su entrada.
func TestSesion_ElRegistroSeVacia(t *testing.T) {
	s := iniciarServidorTest(t, Config{MQTT: local()})
	dir := s.Direcciones(ProtocoloMQTT)[0].String()
	cantidad := func() int {
		s.sesionesMQTT.mu.Lock()
		defer s.sesionesMQTT.mu.Unlock()
		return len(s.sesionesMQTT.porID)
	}
	var conexiones []net.Conn
	for i := range 20 {
		conexiones = append(conexiones, conectarCrudo(t, dir, fmt.Sprint("d", i%10)))
	}
	if n := cantidad(); n != 10 {
		t.Fatalf("%d sesiones registradas, se esperaban 10", n)
	}
	for _, c := range conexiones {
		desconectarCrudo(c)
	}
	for fin := time.Now().Add(2 * time.Second); cantidad() > 0; time.Sleep(5 * time.Millisecond) {
		if time.Now().After(fin) {
			t.Fatalf("quedaron %d sesiones registradas", cantidad())
		}
	}
}
