package despachador

import (
	"testing"

	"github.com/sensorwave-dev/sensorwave/tipos"
	"github.com/stretchr/testify/assert"
)

type mqttMessageFake struct {
	topic   string
	payload []byte
}

func (m mqttMessageFake) Duplicate() bool   { return false }
func (m mqttMessageFake) Qos() byte         { return 1 }
func (m mqttMessageFake) Retained() bool    { return false }
func (m mqttMessageFake) Topic() string     { return m.topic }
func (m mqttMessageFake) MessageID() uint16 { return 0 }
func (m mqttMessageFake) Payload() []byte   { return m.payload }
func (m mqttMessageFake) Ack()              {}

func TestConstruirTopicoConsultaCancelar(t *testing.T) {
	assert.Equal(t,
		"swctl/nodos/n1/consulta/cancelar/c1",
		tipos.ConstruirTopicoConsultaCancelar("n1", "c1"),
	)
}

func TestManejarRespuesta_SoloLasDeEstaReplica(t *testing.T) {
	consulta := nuevaConsultaPendiente()
	cb := &clienteBordeMQTT{idDespachador: "desp-1", consultas: map[string]*consultaPendiente{"c1": consulta}}

	cb.manejarRespuesta(nil, mqttMessageFake{topic: tipos.ConstruirTopicoConsultaParte("desp-otro", "c1", 0), payload: []byte("a")})
	cb.manejarRespuesta(nil, mqttMessageFake{topic: tipos.ConstruirTopicoConsultaParte("desp-1", "c2", 0), payload: []byte("b")})
	assert.Empty(t, consulta.sacar())

	cb.manejarRespuesta(nil, mqttMessageFake{topic: tipos.ConstruirTopicoConsultaParte("desp-1", "c1", 0), payload: []byte("c")})
	cb.manejarRespuesta(nil, mqttMessageFake{topic: tipos.ConstruirTopicoConsultaError("desp-1", "c1"), payload: []byte("d")})
	assert.Equal(t, []mensajeConsulta{{payload: []byte("c")}, {payload: []byte("d"), esError: true}}, consulta.sacar())
}
