package borde

import (
	"bytes"
	"encoding/json"
	"testing"
	"time"

	"github.com/sensorwave-dev/sensorwave/tipos"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Una regla que viaja como tipos.Regla (catálogo de S3, comandos remotos) y se
// convierte de vuelta conserva todos sus campos, incluido el tipo del valor.
func TestReglaATiposYDeVuelta(t *testing.T) {
	original := &Regla{
		ID: "riego", Nombre: "Riego zona", Activa: false, Logica: LogicaOR,
		Condiciones: []Condicion{
			{Path: "+/{zona}/humedad", VentanaT: 10 * time.Minute, Agregacion: tipos.AgregacionPromedio, Operador: OperadorMenor, Valor: int64(40), AgregarSeries: true},
			{Path: "a/temp", VentanaT: 90 * time.Second, Agregacion: tipos.AgregacionMaximo, Operador: OperadorMayorIgual, Valor: 35.5},
			{Path: "a/estado", VentanaT: time.Hour, Agregacion: "", Operador: OperadorIgual, Valor: "abierto"},
			{Path: "a/motor", VentanaT: time.Hour, Agregacion: "", Operador: OperadorDistinto, Valor: true},
		},
		Acciones: []Accion{
			{Tipo: "publicar_mqtt", Destino: "huerta/{zona}/riego", Parametros: map[string]string{"comando": "encender"}},
			{Tipo: "log", Destino: "x", Parametros: map[string]string{}},
		},
	}

	// Por JSON, como en MQTT y S3: los números llegan como json.Number.
	datos, err := json.Marshal(ReglaATipos(original))
	require.NoError(t, err)
	var viajada tipos.Regla
	dec := json.NewDecoder(bytes.NewReader(datos))
	dec.UseNumber()
	require.NoError(t, dec.Decode(&viajada))

	vuelta, err := ReglaDesdeTipos(viajada)
	require.NoError(t, err)
	assert.Equal(t, original, vuelta)

	_, err = ReglaDesdeTipos(tipos.Regla{Condiciones: []tipos.Condicion{{VentanaT: "cinco"}}})
	assert.Error(t, err)
}
