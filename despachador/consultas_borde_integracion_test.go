package despachador_test

// 39 y 55 con nodos reales y un broker en proceso.

import (
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	"github.com/google/uuid"
	"github.com/sensorwave-dev/sensorwave/borde"
	"github.com/sensorwave-dev/sensorwave/tipos"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// trafico cuenta los mensajes que pasan por el plano de control.
type trafico struct{ pedidos, partes, bytes, mayor atomic.Int64 }

func (c *trafico) reiniciar() {
	for _, n := range []*atomic.Int64{&c.pedidos, &c.partes, &c.bytes, &c.mayor} {
		n.Store(0)
	}
}

func medirTrafico(t *testing.T, broker string) *trafico {
	t.Helper()
	c := &trafico{}
	cliente := mqtt.NewClient(mqtt.NewClientOptions().AddBroker(broker).SetClientID("espia-" + uuid.NewString()))
	require.True(t, cliente.Connect().WaitTimeout(5*time.Second))
	require.True(t, cliente.Subscribe("swctl/#", 1, func(_ mqtt.Client, m mqtt.Message) {
		switch {
		case strings.Contains(m.Topic(), "/consulta/solicitud/"):
			c.pedidos.Add(1)
		case strings.Contains(m.Topic(), "/parte/"):
			c.partes.Add(1)
			n := int64(len(m.Payload()))
			c.bytes.Add(n)
			c.mayor.Store(max(c.mayor.Load(), n))
		}
	}).WaitTimeout(5*time.Second))
	t.Cleanup(func() { cliente.Disconnect(50) })
	return c
}

func TestConsultasBorde_UnPedidoYElPromedioSinPuntos(t *testing.T) {
	e := nuevoEntorno(t)
	nodo := nuevoNodo(t, e, false, true)
	const series, puntos = 20, 150
	ahora := time.Now()
	for s := range series {
		path := fmt.Sprintf("sensor%02d/humedad", s)
		require.NoError(t, nodo.CrearSerie(borde.CompletarSerie(tipos.Serie{Path: path, TipoDatos: tipos.Real})))
		for i := range puntos {
			require.NoError(t, nodo.Insertar(path, ahora.Add(-time.Duration(i+1)*time.Second).UnixNano(), float64(s)+float64(i%2)))
		}
	}
	e.s3.publicarCatalogo(t, nodo)
	d := e.iniciarDespachador(t)
	c := medirTrafico(t, e.broker)

	desde := ahora.Add(-time.Hour)
	r, err := d.ConsultarAgregacion(t.Context(), "+/humedad", desde, ahora, []tipos.TipoAgregacion{tipos.AgregacionPromedio, tipos.AgregacionConteo})
	require.NoError(t, err)
	require.Len(t, r.Series, series)
	for s := range series {
		assert.Equal(t, float64(s)+0.5, r.Valores[0][s])
		assert.Equal(t, float64(puntos), r.Valores[1][s])
	}
	require.Eventually(t, func() bool { return c.partes.Load() >= 1 }, 5*time.Second, 5*time.Millisecond)
	time.Sleep(50 * time.Millisecond)
	assert.EqualValues(t, 1, c.pedidos.Load())
	assert.Less(t, c.bytes.Load(), int64(3000), "viajan los promedios, no los puntos")

	c.reiniciar()
	rango, err := d.ConsultarRango(t.Context(), "+/humedad", desde, ahora)
	require.NoError(t, err)
	assert.Len(t, rango.Series, series)
	assert.Len(t, rango.Tiempos, puntos)
	time.Sleep(50 * time.Millisecond)
	assert.EqualValues(t, 1, c.pedidos.Load())
	assert.Greater(t, c.partes.Load(), int64(1))
	assert.LessOrEqual(t, c.mayor.Load(), int64(64*1024))
}

// Una respuesta de varios MB llega completa aunque el broker acepte como mucho
// 100 KB por mensaje.
func TestConsultasBorde_RespuestaMayorQueElMensajeMaximo(t *testing.T) {
	e := &entorno{broker: iniciarBrokerCon(t, 100*1024), s3: nuevoS3()}
	nodo := nuevoNodo(t, e, false, true)
	require.NoError(t, nodo.CrearSerie(borde.CompletarSerie(tipos.Serie{Path: "a/registro", TipoDatos: tipos.Text})))
	ahora := time.Now()
	texto := strings.Repeat("ñ\"x", 500)
	const puntos = 1500
	for i := range puntos {
		require.NoError(t, nodo.Insertar("a/registro", ahora.Add(-time.Duration(i+1)*time.Second).UnixNano(), texto))
	}
	e.s3.publicarCatalogo(t, nodo)
	d := e.iniciarDespachador(t)

	r, err := d.ConsultarRango(t.Context(), "a/registro", ahora.Add(-time.Hour), ahora)
	require.NoError(t, err)
	require.Empty(t, r.NodosNoDisponibles)
	require.Len(t, r.Tiempos, puntos)
	for _, fila := range r.Valores {
		require.Equal(t, texto, fila[0])
	}
}

// Con el nodo apagado, SensorWaveQL dice de qué series pueden faltar datos.
func TestConsultasBorde_AvisoDelNodoApagado(t *testing.T) {
	e := nuevoEntorno(t)
	vivo, apagado := nuevoNodo(t, e, false, true), nuevoNodo(t, e, false, false)
	require.NoError(t, vivo.CrearSerie(borde.CompletarSerie(tipos.Serie{Path: "a/temp", TipoDatos: tipos.Real})))
	require.NoError(t, vivo.Insertar("a/temp", time.Now().Add(-time.Minute).UnixNano(), 21.5))
	for i := range 7 {
		require.NoError(t, apagado.CrearSerie(borde.CompletarSerie(tipos.Serie{Path: fmt.Sprintf("b%d/temp", i), TipoDatos: tipos.Real})))
	}
	e.s3.publicarCatalogo(t, vivo)
	e.s3.publicarCatalogo(t, apagado)
	d := e.iniciarDespachador(t)
	for _, texto := range []string{"SELECT * FROM +/temp WHERE time > now-1h", "SELECT LAST FROM +/temp", "SELECT AVG FROM +/temp WHERE time > now-1h"} {
		r, err := ql(t, d, "", texto)
		require.NoError(t, err, texto)
		assert.Equal(t, []string{"resultado parcial: pueden faltar datos de b0/temp, b1/temp, b2/temp, b3/temp, b4/temp y 2 más (" +
			apagado.ObtenerNodoID() + " no respondió o se cortó)"}, r[0].Advertencias, texto)
	}
}
