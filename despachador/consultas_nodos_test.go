package despachador

// Falencias 39 (un pedido por nodo, agregación en el nodo) y 55 (respuesta en
// partes), con un nodo simulado.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"math/rand"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	mochi "github.com/mochi-mqtt/server/v2"
	"github.com/mochi-mqtt/server/v2/hooks/auth"
	"github.com/mochi-mqtt/server/v2/listeners"
	"github.com/sensorwave-dev/sensorwave/tipos"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// ------------------------------------------------- partes, con un broker real

func brokerPrueba(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	direccion := l.Addr().String()
	require.NoError(t, l.Close())
	srv := mochi.New(&mochi.Options{Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	require.NoError(t, srv.AddHook(new(auth.AllowHook), nil))
	require.NoError(t, srv.AddListener(listeners.NewTCP(listeners.Config{ID: "tcp", Address: direccion})))
	require.NoError(t, srv.Serve())
	t.Cleanup(func() {
		// Se espera a que se vayan los clientes: mochi se bloquea si coinciden (N4).
		require.Eventually(t, func() bool { return srv.Clients.Len() <= 1 }, 5*time.Second, 5*time.Millisecond)
		time.Sleep(50 * time.Millisecond)
		_ = srv.Close()
	})
	return "tcp://" + direccion
}

// nodoFalso responde cada consulta con el guion dado.
type nodoFalso struct {
	canceladas chan string
}

func nuevoNodoFalso(t *testing.T, broker, nodoID string, guion func(s tipos.SolicitudControlConsulta, parte func(indice int, ultima bool, series ...tipos.TrozoSerie))) *nodoFalso {
	t.Helper()
	n := &nodoFalso{canceladas: make(chan string, 10)}
	c := mqtt.NewClient(mqtt.NewClientOptions().AddBroker(broker).SetClientID("nodo-" + nodoID).SetOrderMatters(false))
	require.NoError(t, esperarToken(c.Connect()))
	require.NoError(t, esperarToken(c.Subscribe("swctl/nodos/"+nodoID+"/consulta/#", 1, func(c mqtt.Client, m mqtt.Message) {
		if strings.Contains(m.Topic(), "/cancelar/") {
			n.canceladas <- m.Topic()
			return
		}
		var s tipos.SolicitudControlConsulta
		if json.Unmarshal(m.Payload(), &s) != nil {
			return
		}
		guion(s, func(indice int, ultima bool, series ...tipos.TrozoSerie) {
			datos, _ := json.Marshal(tipos.RespuestaControlConsultaParte{
				IDConsulta: s.IDConsulta, IDNodo: nodoID, IndiceParte: indice, EsUltimaParte: ultima, Series: series,
			})
			c.Publish(tipos.ConstruirTopicoConsultaParte(s.IDDespachador, s.IDConsulta, indice), 1, false, datos).Wait()
		})
	})))
	t.Cleanup(func() { c.Disconnect(50) })
	return n
}

func esperarToken(token mqtt.Token) error {
	token.Wait()
	return token.Error()
}

func trozo(serie string, completa bool, tiempos ...int64) tipos.TrozoSerie {
	t := tipos.TrozoSerie{Serie: serie, Tiempos: tiempos, Completa: completa, Valores: [][]any{nil}}
	for _, tiempo := range tiempos {
		t.Valores[0] = append(t.Valores[0], float64(tiempo))
	}
	return t
}

// conNodoFalso crea un despachador con el cliente MQTT real y tres sensores.
func conNodoFalso(t *testing.T, espera time.Duration, guion func(s tipos.SolicitudControlConsulta, parte func(int, bool, ...tipos.TrozoSerie))) (*GestorDespachador, *nodoFalso) {
	t.Helper()
	broker := brokerPrueba(t)
	nodo := nuevoNodoFalso(t, broker, "norte", guion)
	cb, err := nuevoClienteBordeMQTT(broker)
	require.NoError(t, err)
	t.Cleanup(cb.cerrar)
	series := map[string]tipos.Serie{}
	for i := 1; i <= 3; i++ {
		s := serieHumedad(i, fmt.Sprintf("sensor%d/humedad", i))
		series[s.Path] = s
	}
	return &GestorDespachador{
		nodos: map[string]*tipos.Nodo{"norte": {NodoID: "norte", Series: series}},
		s3:    &s3Memoria{objetos: map[string][]byte{}}, clienteBorde: cb, timeoutBorde: espera,
		config: tipos.ConfiguracionS3{Bucket: "prueba"}, lugares: nuevosLugares(maxDescargasPorDefecto),
	}, nodo
}

func TestPartes_RepetidasYDesordenadas(t *testing.T) {
	const s1, s2, s3 = "sensor1/humedad", "sensor2/humedad", "sensor3/humedad"
	m, _ := conNodoFalso(t, 2*time.Second, func(s tipos.SolicitudControlConsulta, parte func(int, bool, ...tipos.TrozoSerie)) {
		parte(1, false, trozo(s1, true, 3, 4), trozo(s2, false, 1))
		parte(0, false, trozo(s1, false, 1, 2))
		parte(3, true, trozo(s3, true, 9))
		parte(0, false, trozo(s1, false, 1, 2))
		parte(1, false, trozo(s1, true, 3, 4), trozo(s2, false, 1))
		parte(2, false, trozo(s2, true, 2))
	})
	r, err := rango(m, t.Context(), "#")
	require.NoError(t, err)
	assert.Empty(t, r.NodosNoDisponibles)
	assert.Empty(t, r.SeriesIncompletas)
	assert.Equal(t, []string{s1, s2, s3}, r.Series)
	assert.Equal(t, []int64{1, 2, 3, 4, 9}, r.Tiempos)
	assert.Equal(t, [][]any{{1.0, 1.0, nil}, {2.0, 2.0, nil}, {3.0, nil, nil}, {4.0, nil, nil}, {nil, nil, 9.0}}, r.Valores)
}

// El nodo se corta mientras manda sensor2: sensor1 se usa y las otras dos se
// avisan, en Go y en REST.
func TestPartes_CorteALaMitad(t *testing.T) {
	const s1, s2, s3 = "sensor1/humedad", "sensor2/humedad", "sensor3/humedad"
	guiones := map[string]func(s tipos.SolicitudControlConsulta, parte func(int, bool, ...tipos.TrozoSerie)){
		"se corta": func(_ tipos.SolicitudControlConsulta, parte func(int, bool, ...tipos.TrozoSerie)) {
			parte(0, false, trozo(s1, false, 1))
			parte(1, false, trozo(s1, true, 2), trozo(s2, false, 1))
			parte(2, false, trozo(s2, false, 2))
		},
		"falta la parte 2": func(_ tipos.SolicitudControlConsulta, parte func(int, bool, ...tipos.TrozoSerie)) {
			parte(0, false, trozo(s1, true, 1, 2), trozo(s2, false, 1))
			parte(1, false, trozo(s2, false, 2))
			parte(3, true, trozo(s2, true, 4), trozo(s3, true, 5))
		},
	}
	for nombre, guion := range guiones {
		t.Run(nombre, func(t *testing.T) {
			m, nodo := conNodoFalso(t, 300*time.Millisecond, guion)
			r, err := rango(m, t.Context(), "#")
			require.NoError(t, err)
			assert.Equal(t, []string{s1}, r.Series)
			assert.Equal(t, []int64{1, 2}, r.Tiempos)
			assert.Equal(t, []string{"norte"}, r.NodosNoDisponibles)
			assert.Equal(t, []string{s2, s3}, r.SeriesIncompletas)
			select {
			case <-nodo.canceladas:
			case <-time.After(5 * time.Second):
				t.Fatal("no se avisó al nodo que abandone")
			}

			w := httptest.NewRecorder()
			HandlerConsultarRango(m)(w, httptest.NewRequest(http.MethodPost, "/", strings.NewReader(`{"serie":"#","tiempo_inicio":0,"tiempo_fin":1000}`)))
			assert.Contains(t, w.Body.String(), `"series_incompletas":["sensor2/humedad","sensor3/humedad"]`)
		})
	}
}

// El plazo es sin novedades, no total: un nodo lento que responde no está caído.
func TestPartes_NodoLento(t *testing.T) {
	const espera = 400 * time.Millisecond
	m, _ := conNodoFalso(t, espera, func(s tipos.SolicitudControlConsulta, parte func(int, bool, ...tipos.TrozoSerie)) {
		assert.Equal(t, int(espera/time.Millisecond), s.TiempoEsperaMs)
		for i := range 5 {
			parte(i, false) // señal de vida
			time.Sleep(200 * time.Millisecond)
		}
		parte(5, true, trozo("sensor1/humedad", true, 1), trozo("sensor2/humedad", true), trozo("sensor3/humedad", true))
	})
	r, err := rango(m, t.Context(), "#")
	require.NoError(t, err)
	assert.Empty(t, r.NodosNoDisponibles)
	assert.Equal(t, []string{"sensor1/humedad"}, r.Series)
}

// Al superar el máximo de puntos, el nodo recibe el aviso mientras manda.
func TestPartes_ElExcesoDePuntosDetieneElEnvio(t *testing.T) {
	var mu sync.Mutex
	seguir := make(chan struct{})
	enviadas := 0
	m, nodo := conNodoFalso(t, 5*time.Second, func(s tipos.SolicitudControlConsulta, parte func(int, bool, ...tipos.TrozoSerie)) {
		for i := range 3 {
			parte(i, false, trozo("sensor1/humedad", false, int64(2*i+1), int64(2*i+2)))
			mu.Lock()
			enviadas++
			mu.Unlock()
		}
		<-seguir
	})
	defer close(seguir)
	m.maxPuntos = 5
	_, err := rango(m, t.Context(), "#")
	require.ErrorIs(t, err, ErrConsultaDemasiadoGrande)
	select {
	case <-nodo.canceladas:
	case <-time.After(5 * time.Second):
		t.Fatal("no se avisó al nodo que abandone")
	}
	mu.Lock()
	defer mu.Unlock()
	assert.LessOrEqual(t, enviadas, 3, "se corta sin esperar la última parte")
}

func TestPartes_CancelarAvisaAlNodo(t *testing.T) {
	recibida := make(chan struct{}, 1)
	m, nodo := conNodoFalso(t, 5*time.Second, func(tipos.SolicitudControlConsulta, func(int, bool, ...tipos.TrozoSerie)) { recibida <- struct{}{} })
	ctx, cancelar := context.WithCancel(t.Context())
	go func() {
		<-recibida
		cancelar()
	}()
	_, err := rango(m, ctx, "#")
	require.ErrorIs(t, err, context.Canceled)
	select {
	case <-nodo.canceladas:
	case <-time.After(5 * time.Second):
		t.Fatal("no se avisó al nodo que abandone")
	}
}

// El nodo respondió, pero no pudo leer una serie: no está caído.
func TestPartes_ErrorDeUnaSerie(t *testing.T) {
	m, _ := conNodoFalso(t, 2*time.Second, func(_ tipos.SolicitudControlConsulta, parte func(int, bool, ...tipos.TrozoSerie)) {
		parte(0, true, trozo("sensor1/humedad", true, 1), tipos.TrozoSerie{Serie: "sensor2/humedad", Error: "disco"}, trozo("sensor3/humedad", true))
	})
	r, err := rango(m, t.Context(), "#")
	require.NoError(t, err)
	assert.Empty(t, r.NodosNoDisponibles)
	assert.Equal(t, []string{"sensor2/humedad"}, r.SeriesIncompletas)
	assert.Equal(t, []string{"sensor1/humedad"}, r.Series)
	_, err = rango(m, ConNodo(t.Context(), "norte"), "sensor2/humedad")
	require.NoError(t, err)
	_, err = m.ConsultarUltimoPunto(t.Context(), "sensor2/humedad", nil, nil)
	assert.ErrorContains(t, err, "no se pudieron leer los datos de sensor2/humedad")
}

// ------------------------------------------------------- pedidos y agregación

// nodoSimulado responde desde memoria, cuenta los pedidos y puede hacer algo
// antes de responder.
type nodoSimulado struct {
	mu      sync.Mutex
	puntos  map[string][]tipos.Medicion
	pedidos []string // tipo y cantidad de series
	antes   func(tipo tipos.TipoConsulta)
	err     error
}

func (n *nodoSimulado) ConsultarSeries(_ context.Context, _ string, _ time.Duration, tipo tipos.TipoConsulta, args tipos.ConsultaArgs, recibir func([]tipos.TrozoSerie) error) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.pedidos = append(n.pedidos, fmt.Sprintf("%s:%d", tipo, len(args.Series)))
	if n.antes != nil {
		n.antes(tipo)
	}
	if n.err != nil {
		return n.err
	}
	return recibir(responderComoNodo(tipo, args, func(path string) (enRango []tipos.Medicion) {
		for _, p := range n.puntos[path] {
			if p.Tiempo >= args.TiempoInicio && p.Tiempo <= args.TiempoFin || tipo == tipos.ConsultaUltimo {
				enRango = append(enRango, p)
			}
		}
		return enRango
	}))
}

func puntosDesde(desde int64, valores ...any) []tipos.Medicion {
	var puntos []tipos.Medicion
	for i, v := range valores {
		puntos = append(puntos, tipos.Medicion{Tiempo: desde + int64(i)*10, Valor: v})
	}
	return puntos
}

var (
	soloPromedio = []tipos.TipoAgregacion{tipos.AgregacionPromedio}
	todasAgr     = []tipos.TipoAgregacion{tipos.AgregacionPromedio, tipos.AgregacionMinimo, tipos.AgregacionMaximo, tipos.AgregacionSuma, tipos.AgregacionConteo}
)

func subirBloque(t *testing.T, almacen *s3Memoria, serie, seq int, puntos []tipos.Medicion) {
	t.Helper()
	s := serieLimites(serie)
	clave := tipos.GenerarClaveS3Datos("nodo1", serie, puntos[0].Tiempo, puntos[len(puntos)-1].Tiempo, int64(seq))
	almacen.objetos[clave] = crearBloqueComprimidoTest(t, puntos, s.TipoDatos, s.CompresionBytes, s.CompresionBloque)
}

func promedio(m *GestorDespachador, patron string) (tipos.ResultadoAgregacion, error) {
	return m.ConsultarAgregacion(context.Background(), patron, time.Unix(0, 0), time.Unix(0, 1000), soloPromedio)
}

// El ejemplo del plan: el instante 20 está en los dos lados, corregido en el
// nodo. Promediar promedios o sumar parciales daría 47.
func TestAgregacion_RepartidaEntreElNodoYS3(t *testing.T) {
	almacen := &s3Memoria{objetos: map[string][]byte{}}
	m := gestorLimites(3, almacen)
	nodo := &nodoSimulado{puntos: map[string][]tipos.Medicion{
		"inv/s1/temp": puntosDesde(120, int64(50), int64(52), int64(54)),
		"inv/s2/temp": puntosDesde(120, int64(1), int64(3)),
	}}
	m.clienteBorde = nodo
	subirBloque(t, almacen, 1, 1, puntosDesde(100, int64(40), int64(42), int64(44)))

	r, err := promedio(m, "#")
	require.NoError(t, err)
	assert.Equal(t, []string{"inv/s1/temp", "inv/s2/temp"}, r.Series)
	assert.Equal(t, [][]float64{{47.6, 2}}, r.Valores)
	slices.Sort(nodo.pedidos)
	assert.Equal(t, []string{"agregacion:2", "rango:1"}, nodo.pedidos, "solo viajan los puntos de s1")
}

func TestAgregacion_UnPedidoPorNodo(t *testing.T) {
	m := gestorLimites(20, &s3Memoria{objetos: map[string][]byte{}})
	nodo := &nodoSimulado{puntos: map[string][]tipos.Medicion{}}
	for i := 1; i <= 20; i++ {
		nodo.puntos[serieLimites(i).Path] = puntosDesde(100, int64(i), int64(i))
	}
	m.clienteBorde = nodo
	r, err := promedio(m, "#")
	require.NoError(t, err)
	assert.Len(t, r.Series, 20)
	_, err = rango(m, t.Context(), "#")
	require.NoError(t, err)
	_, err = m.ConsultarUltimoPunto(t.Context(), "#", nil, nil)
	require.NoError(t, err)
	_, err = m.ConsultarAgregacionTemporal(t.Context(), "#", time.Unix(0, 0), time.Unix(0, 1000), soloPromedio, 100)
	require.NoError(t, err)
	assert.Equal(t, []string{"agregacion:20", "rango:20", "ultimo:20", "agregacion_temporal:20"}, nodo.pedidos)

	// Más de 500 series se reparten en varios pedidos.
	m = gestorLimites(1201, &s3Memoria{objetos: map[string][]byte{}})
	nodo = &nodoSimulado{}
	m.clienteBorde = nodo
	_, err = rango(m, t.Context(), "#")
	require.NoError(t, err)
	slices.Sort(nodo.pedidos)
	assert.Equal(t, []string{"rango:201", "rango:500", "rango:500"}, nodo.pedidos)
}

// El nodo sube y borra un bloque justo antes de responder: no se pierde nada.
func TestMigracionEnMedioDeLaConsulta(t *testing.T) {
	viejos, nuevos := puntosDesde(100, int64(40), int64(40)), puntosDesde(120, int64(60), int64(60))
	preparar := func(t *testing.T) (*GestorDespachador, *nodoSimulado) {
		almacen := &s3Memoria{objetos: map[string][]byte{}}
		m := gestorLimites(1, almacen)
		nodo := &nodoSimulado{puntos: map[string][]tipos.Medicion{"inv/s1/temp": append(slices.Clone(viejos), nuevos...)}}
		nodo.antes = func(tipos.TipoConsulta) {
			nodo.antes = nil
			subirBloque(t, almacen, 1, 1, viejos)
			nodo.puntos["inv/s1/temp"] = nuevos
		}
		m.clienteBorde = nodo
		return m, nodo
	}
	t.Run("rango", func(t *testing.T) {
		m, _ := preparar(t)
		r, err := rango(m, t.Context(), "#")
		require.NoError(t, err)
		assert.Equal(t, []int64{100, 110, 120, 130}, r.Tiempos)
	})
	t.Run("agregación", func(t *testing.T) {
		m, nodo := preparar(t)
		r, err := promedio(m, "#")
		require.NoError(t, err)
		assert.Equal(t, [][]float64{{50}}, r.Valores)
		assert.Equal(t, []string{"agregacion:1", "rango:1"}, nodo.pedidos)
	})
	t.Run("agregación temporal", func(t *testing.T) {
		m, _ := preparar(t)
		r, err := m.ConsultarAgregacionTemporal(t.Context(), "#", time.Unix(0, 100), time.Unix(0, 140), soloPromedio, 20)
		require.NoError(t, err)
		assert.Equal(t, [][][]float64{{{40}, {60}}}, r.Valores)
	})
	t.Run("último", func(t *testing.T) {
		m, nodo := preparar(t)
		nuevos = nil
		nodo.puntos["inv/s1/temp"] = viejos
		r, err := m.ConsultarUltimoPunto(t.Context(), "#", nil, nil)
		require.NoError(t, err)
		assert.Equal(t, []int64{110}, r.Tiempos)
	})
}

func TestAgregacion_NodoCaidoYS3Caido(t *testing.T) {
	almacen := &s3Memoria{objetos: map[string][]byte{}}
	m := gestorLimites(2, almacen)
	subirBloque(t, almacen, 1, 1, puntosDesde(100, int64(40), int64(42)))
	nodo := &nodoSimulado{err: errors.New("apagado")}
	m.clienteBorde = nodo
	r, err := promedio(m, "#")
	require.NoError(t, err)
	assert.Equal(t, []string{"inv/s1/temp"}, r.Series)
	assert.Equal(t, [][]float64{{41}}, r.Valores)
	assert.Equal(t, []string{"nodo1"}, r.NodosNoDisponibles)
	assert.Equal(t, []string{"inv/s1/temp", "inv/s2/temp"}, r.SeriesIncompletas)
	_, err = promedio(m, "inv/s2/temp")
	assert.ErrorContains(t, err, "no se encontraron datos")
	assert.ErrorContains(t, err, "sin respuesta de nodo1")

	almacen.falla = errors.New("connection refused")
	_, err = promedio(m, "#")
	assert.ErrorIs(t, err, almacen.falla)
}

// Un NaN del nodo no rompe la respuesta de las demás series.
func TestNaN_EnLasCuatroConsultas(t *testing.T) {
	m := gestorLimites(2, &s3Memoria{objetos: map[string][]byte{}})
	m.clienteBorde = &nodoSimulado{puntos: map[string][]tipos.Medicion{
		"inv/s1/temp": puntosDesde(100, math.NaN()), "inv/s2/temp": puntosDesde(100, 7.0),
	}}
	for cuerpo, h := range map[string]http.HandlerFunc{
		`{"serie":"#","tiempo_inicio":0,"tiempo_fin":1000}`: HandlerConsultarRango(m),
		`{"serie":"#"}`: HandlerConsultarUltimo(m),
	} {
		w := httptest.NewRecorder()
		h(w, httptest.NewRequest(http.MethodPost, "/", strings.NewReader(cuerpo)))
		assert.Contains(t, w.Body.String(), "null,7]")
	}
	r, err := m.ConsultarAgregacion(t.Context(), "#", time.Unix(0, 0), time.Unix(0, 1000), []tipos.TipoAgregacion{tipos.AgregacionPromedio, tipos.AgregacionConteo})
	require.NoError(t, err)
	assert.True(t, math.IsNaN(r.Valores[0][0]))
	assert.Equal(t, 7.0, r.Valores[0][1])
	assert.Equal(t, []float64{1, 1}, r.Valores[1])
}

// Repartos al azar entre el nodo y S3, con tiempos repetidos y correcciones: el
// resultado es el de calcular todo sobre los puntos que valen.
func TestAgregacion_AlAzar(t *testing.T) {
	azar := rand.New(rand.NewSource(39))
	for caso := range 400 {
		almacen := &s3Memoria{objetos: map[string][]byte{}}
		const cantidad = 4
		m := gestorLimites(cantidad, almacen)
		nodo := &nodoSimulado{puntos: map[string][]tipos.Medicion{}}
		m.clienteBorde = nodo
		valen := make([][]tipos.Medicion, cantidad)
		var migrar []func()
		for s := range cantidad {
			vigentes := map[int64]any{}
			tanda := func() []tipos.Medicion {
				var puntos []tipos.Medicion
				for tiempo := int64(azar.Intn(300)); tiempo < 1000 && len(puntos) < 12; tiempo += 1 + int64(azar.Intn(90)) {
					puntos = append(puntos, tipos.Medicion{Tiempo: tiempo, Valor: int64(azar.Intn(100))})
					vigentes[tiempo] = puntos[len(puntos)-1].Valor
				}
				return puntos
			}
			path := serieLimites(s + 1).Path
			enElNodo := false // Los bloques se suben en orden
			for seq := range azar.Intn(3) {
				if puntos := tanda(); len(puntos) > 0 {
					enElNodo = enElNodo || azar.Intn(4) == 0
					if !enElNodo {
						subirBloque(t, almacen, s+1, seq+1, puntos)
					} else { // Sale del nodo mientras se responde
						nodo.puntos[path] = combinarMediciones(nodo.puntos[path], puntos)
						migrar = append(migrar, func() { subirBloque(t, almacen, s+1, seq+1, puntos) })
					}
				}
			}
			propios := []tipos.Medicion(nil)
			if azar.Intn(5) > 0 {
				propios = tanda()
			}
			nodo.puntos[path] = combinarMediciones(nodo.puntos[path], propios)
			despues := propios
			migrar = append(migrar, func() { nodo.puntos[path] = despues })
			for tiempo, valor := range vigentes {
				valen[s] = append(valen[s], tipos.Medicion{Tiempo: tiempo, Valor: valor})
			}
			valen[s] = combinarMediciones(nil, valen[s])
		}
		nodo.antes = func(tipos.TipoConsulta) {
			for _, f := range migrar {
				f()
			}
			migrar = nil
		}

		inicio, ancho := int64(azar.Intn(500)), int64(50+azar.Intn(300))
		args := tipos.ConsultaArgs{TiempoInicio: inicio, TiempoFin: inicio + 1 + int64(azar.Intn(500)), Agregaciones: todasAgr, Intervalo: ancho}
		tipo := tipos.ConsultaAgregacion
		if caso%2 == 1 {
			tipo = tipos.ConsultaAgregacionTemporal
		}
		obtenidas, _, err := m.agregar(t.Context(), "#", tipo, args)
		require.NoError(t, err)
		var esperadas []serieAgregada
		for s := range cantidad {
			var enRango []tipos.Medicion
			for _, p := range valen[s] {
				if p.Tiempo >= args.TiempoInicio && p.Tiempo <= args.TiempoFin {
					enRango = append(enRango, p)
				}
			}
			if len(enRango) > 0 {
				e := agregarMediciones(enRango, tipo, args)
				e.path = serieLimites(s + 1).Path
				esperadas = append(esperadas, e)
			}
		}
		require.Len(t, obtenidas, len(esperadas), "caso %d", caso)
		for i, e := range esperadas {
			assert.Equal(t, e.path, obtenidas[i].path, "caso %d", caso)
			assert.Equal(t, e.tiempos, obtenidas[i].tiempos, "caso %d", caso)
			require.Equal(t, e.columnas, obtenidas[i].columnas, "caso %d", caso)
		}
	}
}
