package cliente_mqtt

import (
	"errors"
	"net"
	"testing"
	"time"

	"github.com/eclipse/paho.mqtt.golang/packets"
	"github.com/sensorwave-dev/sensorwave/middleware/internal/errores"
)

// N37: el broker puede rechazar una suscripción en su respuesta (SUBACK con
// 0x80). Suscribir no la miraba y devolvía éxito: el dispositivo quedaba
// esperando mensajes que nunca iban a llegar.
func TestSuscribirDevuelveElRechazoDelBroker(t *testing.T) {
	b := nuevoBroker(t)
	c, err := Conectar("127.0.0.1", b.puerto)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Desconectar()
	// Suscripción compartida sin filtro: pasa el control del cliente y el
	// broker la rechaza.
	const filtro = "$share/grupo"
	err = c.Suscribir(filtro, func(string, []byte) {})
	if !errors.Is(err, errores.ErrSuscripcion) {
		t.Fatalf("Suscribir devolvió %v; se esperaba ErrSuscripcion", err)
	}
	if _, quedo := c.suscripciones[filtro]; quedo {
		t.Error("la suscripción rechazada quedó registrada")
	}
}

// N38: el broker rechazaba la suscripción, o ignoraba la baja, si el número de
// paquete coincidía con el de un mensaje suyo sin confirmar.
func TestSuscribirConMensajesSinConfirmar(t *testing.T) {
	b := nuevoBroker(t)
	con, err := net.Dial("tcp", "127.0.0.1:"+b.puerto)
	if err != nil {
		t.Fatal(err)
	}
	defer con.Close()
	_ = con.SetDeadline(time.Now().Add(5 * time.Second))
	enviar := func(p packets.ControlPacket) {
		t.Helper()
		if err := p.Write(con); err != nil {
			t.Fatal(err)
		}
	}
	// siguiente saltea los mensajes, sin confirmarlos.
	siguiente := func() packets.ControlPacket {
		t.Helper()
		for {
			p, err := packets.ReadPacket(con)
			if err != nil {
				t.Fatal(err)
			}
			if _, mensaje := p.(*packets.PublishPacket); !mensaje {
				return p
			}
		}
	}
	conectar := packets.NewControlPacket(packets.Connect).(*packets.ConnectPacket)
	conectar.ProtocolName, conectar.ProtocolVersion = "MQTT", 4
	conectar.CleanSession, conectar.ClientIdentifier = true, "esp32"
	enviar(conectar)
	siguiente()
	suscribir := func(id uint16, filtro string) byte {
		s := packets.NewControlPacket(packets.Subscribe).(*packets.SubscribePacket)
		s.MessageID, s.Topics, s.Qoss = id, []string{filtro}, []byte{1}
		enviar(s)
		r := siguiente().(*packets.SubackPacket)
		if r.MessageID != id {
			t.Fatalf("SUBACK para %d; se esperaba %d", r.MessageID, id)
		}
		return r.ReturnCodes[0]
	}
	if c := suscribir(100, "a"); c != 1 {
		t.Fatalf("primera suscripción: código %#x", c)
	}
	pub, err := Conectar("127.0.0.1", b.puerto)
	if err != nil {
		t.Fatal(err)
	}
	defer pub.Desconectar()
	publicar(t, pub, "a", 3) // el broker los numera 1, 2 y 3
	time.Sleep(200 * time.Millisecond)

	if c := suscribir(2, "b"); c != 1 {
		t.Errorf("suscripción con el número 2: código %#x", c)
	}
	baja := packets.NewControlPacket(packets.Unsubscribe).(*packets.UnsubscribePacket)
	baja.MessageID, baja.Topics = 3, []string{"a"}
	enviar(baja)
	if r := siguiente().(*packets.UnsubackPacket); r.MessageID != 3 {
		t.Errorf("UNSUBACK para %d; se esperaba 3", r.MessageID)
	}
	publicar(t, pub, "a", 1)
	_ = con.SetDeadline(time.Now().Add(500 * time.Millisecond))
	for {
		p, err := packets.ReadPacket(con)
		if err != nil {
			break // nada más: la baja se hizo
		}
		if m, ok := p.(*packets.PublishPacket); ok && !m.Dup && m.MessageID > 3 {
			t.Fatal("siguió recibiendo después de la baja")
		}
	}
}
