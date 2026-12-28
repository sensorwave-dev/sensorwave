package servidor

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"

	"github.com/eclipse/paho.mqtt.golang/packets"
)

func prepararClientesHTTP(b *testing.B, cantidad int, patron string) *Servidor {
	s, err := Nuevo(Config{HTTP: local(), Log: logMudo})
	if err != nil {
		b.Fatal(err)
	}
	s.muHTTP.Lock()
	defer s.muHTTP.Unlock()

	s.clientesPorTopico[patron] = make(map[string]*Cliente, cantidad)
	for i := 0; i < cantidad; i++ {
		id := fmt.Sprintf("bench-%d", i)
		c := &Cliente{
			ID:    id,
			Canal: make(chan Mensaje, 1),
		}
		s.clientesPorTopico[patron][id] = c
		s.clientesPorID[id] = c
	}
	return s
}

func BenchmarkEnviarHTTPQoS0_1Cliente(b *testing.B) {
	s := prepararClientesHTTP(b, 1, "sensores/+/temperatura")
	payload := Mensaje{Topico: "sensores/sala1/temperatura", Payload: []byte("25.1"), QoS: 0}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		s.enviarHTTP("BENCH", payload)
	}
}

func BenchmarkEnviarHTTPQoS0_100Clientes(b *testing.B) {
	s := prepararClientesHTTP(b, 100, "sensores/+/temperatura")
	payload := Mensaje{Topico: "sensores/sala1/temperatura", Payload: []byte("25.1"), QoS: 0}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		s.enviarHTTP("BENCH", payload)
	}
}

// BenchmarkMQTT_PublicarRecibir mide, con conexiones TCP reales, el recorrido
// de un mensaje MQTT desde que se publica hasta que llega al suscriptor.
func BenchmarkMQTT_PublicarRecibir(b *testing.B) {
	s, dir := servidorSinCierre(b)
	defer s.Cerrar(context.Background())
	sub := conectarCrudo(b, dir, "sub")
	if err := suscribirCrudo(sub, "bench", 0); err != nil {
		b.Fatal(err)
	}
	carga, err := json.Marshal(Mensaje{Original: true, Topico: "bench", Payload: []byte("21.5"), MensajeID: "m"})
	if err != nil {
		b.Fatal(err)
	}
	p := packets.NewControlPacket(packets.Publish).(*packets.PublishPacket)
	p.TopicName, p.Payload = "bench", carga
	pub := conectarCrudo(b, dir, "pub")
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := p.Write(pub); err != nil {
			b.Fatal(err)
		}
		if _, err := packets.ReadPacket(sub); err != nil {
			b.Fatal(err)
		}
	}
}
