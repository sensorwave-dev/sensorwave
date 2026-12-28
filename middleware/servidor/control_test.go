package servidor

import (
	"encoding/json"
	"testing"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	"github.com/sensorwave-dev/sensorwave/middleware"
)

// TestMQTT_PublicacionControlRechazada verifica que el nivel de control swctl/
// esté reservado: el cliente del middleware no puede publicar ahí y el broker
// rechaza la publicación de un cliente MQTT externo.
func TestMQTT_PublicacionControlRechazada(t *testing.T) {
	puerto := iniciarBrokerTest(t)

	pub := conectarClienteMQTT(t, puerto, "pub")
	defer pub.Desconectar()
	if err := pub.Publicar("swctl/nodos/x/consulta/solicitud/1", "x"); err == nil {
		t.Fatalf("Publicar('swctl/...') debió rechazarse en el cliente")
	}

	conectar := func(id string) mqtt.Client {
		c := mqtt.NewClient(mqtt.NewClientOptions().AddBroker("tcp://127.0.0.1:" + puerto).SetClientID(id))
		if tok := c.Connect(); tok.WaitTimeout(3*time.Second) && tok.Error() != nil {
			t.Fatalf("conectar %s: %v", id, tok.Error())
		}
		return c
	}
	sub := conectar("sub-externo")
	defer sub.Disconnect(100)
	recibidos := make(chan string, 4)
	if tok := sub.Subscribe("#", 0, func(_ mqtt.Client, m mqtt.Message) { recibidos <- m.Topic() }); tok.WaitTimeout(3*time.Second) && tok.Error() != nil {
		t.Fatalf("suscribir: %v", tok.Error())
	}

	externo := conectar("pub-externo")
	defer externo.Disconnect(100)
	publicar := func(topico string) {
		datos, _ := json.Marshal(middleware.Mensaje{Original: true, Topico: topico, Payload: []byte(`{"valor":1}`)})
		externo.Publish(topico, 0, false, datos).WaitTimeout(time.Second)
	}

	publicar("swctl/nodos/x/consulta/solicitud/1")
	publicar("sensores/a/temp")

	select {
	case topico := <-recibidos:
		if topico != "sensores/a/temp" {
			t.Fatalf("se recibió %q: la publicación en swctl/ debió rechazarse", topico)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("no llegó la publicación de control (sensores/a/temp)")
	}
	select {
	case topico := <-recibidos:
		t.Fatalf("llegó un mensaje inesperado: %q", topico)
	case <-time.After(300 * time.Millisecond):
	}
}
