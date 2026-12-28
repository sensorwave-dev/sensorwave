package servidor

import (
	"context"
	"errors"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/eclipse/paho.mqtt.golang/packets"
	mochi "github.com/mochi-mqtt/server/v2"
	mochiPackets "github.com/mochi-mqtt/server/v2/packets"
)

// Pruebas de N4: Cerrar tiene que terminar siempre, sin importar en qué estado
// estén las conexiones MQTT. Usan conexiones TCP directas para controlar qué se
// envía y cuándo.

// cierreMaximo es lo que puede tardar Cerrar en estas pruebas.
const cierreMaximo = 5 * time.Second

// servidorSinCierre inicia un servidor MQTT que cierra la propia prueba: un
// t.Cleanup quedaría esperando detrás de un Cerrar colgado.
func servidorSinCierre(t testing.TB) (*Servidor, string) {
	t.Helper()
	s, err := Nuevo(Config{MQTT: local(), Log: logMudo})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Iniciar(); err != nil {
		t.Fatal(err)
	}
	return s, s.Direcciones(ProtocoloMQTT)[0].String()
}

// cerrarConLimite falla si Cerrar no vuelve a tiempo, y devuelve su error.
func cerrarConLimite(t *testing.T, s *Servidor, ctx context.Context) error {
	t.Helper()
	fin := make(chan error, 1)
	go func() { fin <- s.Cerrar(ctx) }()
	select {
	case err := <-fin:
		return err
	case <-time.After(cierreMaximo):
		t.Fatalf("Cerrar sigue esperando después de %v", cierreMaximo)
		return nil
	}
}

func marcar(t testing.TB, direccion string) *net.TCPConn {
	t.Helper()
	c, err := net.Dial("tcp", direccion)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return c.(*net.TCPConn)
}

// enviarConnect envía un CONNECT 3.1.1 con keepalive 0 (sin plazo).
func enviarConnect(c net.Conn, id string) error {
	p := packets.NewControlPacket(packets.Connect).(*packets.ConnectPacket)
	p.ProtocolName, p.ProtocolVersion = "MQTT", 4
	p.CleanSession, p.ClientIdentifier = true, id
	return p.Write(c)
}

// conectarCrudo completa la conexión MQTT: vuelve con el CONNACK recibido.
func conectarCrudo(t testing.TB, direccion, id string) *net.TCPConn {
	t.Helper()
	c := marcar(t, direccion)
	if err := enviarConnect(c, id); err != nil {
		t.Fatal(err)
	}
	if _, err := packets.ReadPacket(c); err != nil {
		t.Fatalf("CONNACK de %s: %v", id, err)
	}
	return c
}

// hookConnect retiene cada CONNECT hasta que se cierra soltar.
type hookConnect struct {
	mochi.HookBase
	entro, soltar chan struct{}
}

func (h *hookConnect) ID() string           { return "prueba-connect" }
func (h *hookConnect) Provides(b byte) bool { return b == mochi.OnConnect }
func (h *hookConnect) OnConnect(*mochi.Client, mochiPackets.Packet) error {
	h.entro <- struct{}{}
	<-h.soltar
	return nil
}

func retenerConnect(t *testing.T, s *Servidor) *hookConnect {
	t.Helper()
	h := &hookConnect{entro: make(chan struct{}, 1), soltar: make(chan struct{})}
	if err := s.broker.AddHook(h, nil); err != nil {
		t.Fatal(err)
	}
	return h
}

// Una conexión que nunca envía el CONNECT no demora el cierre.
func TestCierre_ConexionMuda(t *testing.T) {
	s, dir := servidorSinCierre(t)
	marcar(t, dir)
	conectarCrudo(t, dir, "otro") // la muda ya fue aceptada: se atienden en orden
	if err := cerrarConLimite(t, s, context.Background()); err != nil {
		t.Fatal(err)
	}
}

// Un CONNECT que termina de procesarse con el cierre empezado no queda conectado.
func TestCierre_ConnectTardio(t *testing.T) {
	s, dir := servidorSinCierre(t)
	h := retenerConnect(t, s)
	if err := enviarConnect(marcar(t, dir), "tardio"); err != nil {
		t.Fatal(err)
	}
	<-h.entro
	time.AfterFunc(300*time.Millisecond, func() { close(h.soltar) })
	if err := cerrarConLimite(t, s, context.Background()); err != nil {
		t.Fatal(err)
	}
}

// suscriptorTrabado conecta un suscriptor que deja de leer y le publica hasta
// llenar los búferes: la escritura del broker queda bloqueada.
func suscriptorTrabado(t *testing.T, s *Servidor, direccion, id string) {
	t.Helper()
	c := conectarCrudo(t, direccion, id)
	_ = c.SetReadBuffer(4096)
	if err := suscribirCrudo(c, "lento", 0); err != nil {
		t.Fatal(err)
	}
	carga := make([]byte, 64<<10)
	for range 500 { // 32 MB: más de lo que entra en los búferes de TCP
		if err := s.broker.Publish("lento", carga, false, 0); err != nil {
			t.Fatal(err)
		}
	}
	time.Sleep(300 * time.Millisecond)
}

// suscribirCrudo envía un SUBSCRIBE y espera el SUBACK.
func suscribirCrudo(c net.Conn, filtro string, qos byte) error {
	sub := packets.NewControlPacket(packets.Subscribe).(*packets.SubscribePacket)
	sub.MessageID, sub.Topics, sub.Qoss = 1, []string{filtro}, []byte{qos}
	if err := sub.Write(c); err != nil {
		return err
	}
	p, err := packets.ReadPacket(c)
	if err != nil {
		return fmt.Errorf("SUBACK: %w", err)
	}
	if _, ok := p.(*packets.SubackPacket); !ok {
		return fmt.Errorf("se esperaba SUBACK, llegó %v", p)
	}
	return nil
}

// Un suscriptor que dejó de leer, con los búferes llenos, no demora el cierre.
func TestCierre_SuscriptorQueNoLee(t *testing.T) {
	s, dir := servidorSinCierre(t)
	suscriptorTrabado(t, s, dir, "lento")
	if err := cerrarConLimite(t, s, context.Background()); err != nil {
		t.Fatal(err)
	}
}

// Clientes que se van mientras el servidor se cierra (mochi #488).
func TestCierre_DesconexionesSimultaneas(t *testing.T) {
	repeticion := 0
	defer func() { t.Logf("repeticiones completas: %d", repeticion) }()
	for ; repeticion < 200; repeticion++ {
		s, dir := servidorSinCierre(t)
		var conexiones []net.Conn
		for i := range 8 {
			conexiones = append(conexiones, conectarCrudo(t, dir, fmt.Sprint("c", i)))
		}
		for _, c := range conexiones {
			go func() {
				_ = packets.NewControlPacket(packets.Disconnect).Write(c)
				c.Close()
			}()
		}
		// El instante del cierre varía, para cruzarse con las desconexiones
		time.Sleep(time.Duration(repeticion%20) * 10 * time.Microsecond)
		if err := cerrarConLimite(t, s, context.Background()); err != nil {
			t.Fatal(err)
		}
	}
}

// Si algo del broker no termina, Cerrar respeta igual el plazo del contexto.
func TestCierre_RespetaElContexto(t *testing.T) {
	s, dir := servidorSinCierre(t)
	h := retenerConnect(t, s)
	defer close(h.soltar)
	if err := enviarConnect(marcar(t, dir), "trabado"); err != nil {
		t.Fatal(err)
	}
	<-h.entro
	ctx, cancelar := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancelar()
	if err := cerrarConLimite(t, s, ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Cerrar = %v, se esperaba el vencimiento del contexto", err)
	}
}
