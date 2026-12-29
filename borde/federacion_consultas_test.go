package borde

// 55: respuesta en partes.

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sensorwave-dev/sensorwave/tipos"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// salida guarda lo publicado. Con retener, el broker no confirma nada.
type salida struct {
	mu      sync.Mutex
	partes  []tipos.RespuestaControlConsultaParte
	mayor   int
	retener bool
}

func (s *salida) emisor(ctx context.Context) *emisorPartes {
	return &emisorPartes{ctx: ctx, lugares: make(chan struct{}, maxPartesSinAcuse), publicar: func(indice int, datos []byte) <-chan struct{} {
		s.mu.Lock()
		defer s.mu.Unlock()
		var parte tipos.RespuestaControlConsultaParte
		if err := json.Unmarshal(datos, &parte); err != nil || parte.IndiceParte != indice {
			panic("parte mal numerada o ilegible")
		}
		s.partes = append(s.partes, parte)
		s.mayor = max(s.mayor, len(datos))
		acuse := make(chan struct{})
		if !s.retener {
			close(acuse)
		}
		return acuse
	}}
}

func (s *salida) cantidad() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.partes)
}

func filasDe(n int, valor func(i int) any) filasSerie {
	mediciones := make([]tipos.Medicion, n)
	for i := range mediciones {
		mediciones[i] = tipos.Medicion{Tiempo: 1_790_000_000_000_000_000 + int64(i), Valor: valor(i)}
	}
	return filasDeMediciones(mediciones)
}

func TestEmisor_ReparteEnPartesDeHasta64KB(t *testing.T) {
	var s salida
	e := s.emisor(t.Context())
	require.NoError(t, e.agregarSerie("a/real", filasDe(10_000, func(i int) any { return math.Pi * float64(i) })))
	require.NoError(t, e.agregarSerie("a/vacia", filasSerie{}))
	require.NoError(t, e.agregarSerie("a/redondos", filasDe(5_000, func(i int) any { return 1e20 })))
	require.NoError(t, e.agregarSerie("a/texto", filasDe(200, func(i int) any { return strings.Repeat("<ñ", 200) })))
	for i := range 3000 {
		require.NoError(t, e.agregarSerie("muchas/series/cortas", filasDe(i%2, func(int) any { return true })))
	}
	require.NoError(t, e.enviar(true))

	assert.LessOrEqual(t, s.mayor, 64*1024)
	assert.Greater(t, s.mayor, 50*1024, "las partes van llenas")
	filas, completas := map[string]int{}, map[string]int{}
	for i, parte := range s.partes {
		assert.Equal(t, i == len(s.partes)-1, parte.EsUltimaParte)
		for _, trozo := range parte.Series {
			filas[trozo.Serie] += len(trozo.Tiempos)
			if trozo.Completa {
				completas[trozo.Serie]++
			}
		}
	}
	assert.Equal(t, map[string]int{"a/real": 10_000, "a/vacia": 0, "a/redondos": 5_000, "a/texto": 200, "muchas/series/cortas": 1500}, filas)
	assert.Equal(t, map[string]int{"a/real": 1, "a/vacia": 1, "a/redondos": 1, "a/texto": 1, "muchas/series/cortas": 3000}, completas)
}

// Un valor de texto más grande que una parte viaja solo.
func TestEmisor_ValorMayorQueUnaParte(t *testing.T) {
	var s salida
	e := s.emisor(t.Context())
	require.NoError(t, e.agregarSerie("a/texto", filasDe(3, func(int) any { return strings.Repeat("x", 100_000) })))
	require.NoError(t, e.enviar(true))
	filas := 0
	for _, parte := range s.partes {
		for _, trozo := range parte.Series {
			assert.LessOrEqual(t, len(trozo.Tiempos), 1)
			filas += len(trozo.Tiempos)
		}
	}
	assert.Equal(t, 3, filas)
}

func TestEmisor_EsperaLosAcusesYSeCorta(t *testing.T) {
	s := salida{retener: true}
	ctx, cancelar := context.WithCancel(t.Context())
	e := s.emisor(ctx)
	fin := make(chan error, 1)
	go func() { fin <- e.agregarSerie("a/real", filasDe(100_000, func(i int) any { return float64(i) })) }()
	require.Eventually(t, func() bool { return s.cantidad() == maxPartesSinAcuse }, 5*time.Second, time.Millisecond)
	time.Sleep(50 * time.Millisecond)
	assert.Equal(t, maxPartesSinAcuse, s.cantidad())
	cancelar()
	select {
	case err := <-fin:
		assert.ErrorIs(t, err, context.Canceled)
	case <-time.After(5 * time.Second):
		t.Fatal("la consulta cancelada siguió")
	}
}

func TestEmisor_SeñalesDeVida(t *testing.T) {
	var s salida
	ctx, cancelar := context.WithCancel(t.Context())
	defer cancelar()
	e := s.emisor(ctx)
	go e.darSeñales(20 * time.Millisecond)
	require.Eventually(t, func() bool { return s.cantidad() >= 3 }, 5*time.Second, time.Millisecond, "una serie que tarda en leerse")
	require.NoError(t, e.agregarSerie("a/real", filasDe(1, func(int) any { return 1.0 })))
	require.NoError(t, e.enviar(true))
	time.Sleep(60 * time.Millisecond)
	s.mu.Lock()
	defer s.mu.Unlock()
	ultima := s.partes[len(s.partes)-1]
	assert.True(t, ultima.EsUltimaParte, "después de la última no hay señales")
	assert.Empty(t, s.partes[0].Series)
}

func TestLectorFederado(t *testing.T) {
	const t0 = int64(1_780_000_000_000_000_000)
	g := nodoLocal(t, Opciones{})
	require.NoError(t, g.CrearSerie(serieReal("inv/temp")))
	require.NoError(t, g.CrearSerie(serieReal("inv/vacia")))
	for i, v := range []float64{10, 20, math.Inf(1)} {
		require.NoError(t, g.Insertar("inv/temp", t0+int64(i+1), v))
	}
	pedir := func(tipo tipos.TipoConsulta, args tipos.ConsultaArgs) (lectorSerie, error) {
		if args.Series == nil {
			args.Series = []string{"inv/temp"}
		}
		return g.lectorFederado(tipos.SolicitudControlConsulta{TipoConsulta: tipo, Argumentos: args})
	}
	promedio := []tipos.TipoAgregacion{tipos.AgregacionPromedio}
	for nombre, args := range map[tipos.TipoConsulta]tipos.ConsultaArgs{
		tipos.ConsultaRango:              {Series: []string{}},
		tipos.ConsultaAgregacion:         {TiempoInicio: t0, TiempoFin: t0 + 10},
		tipos.ConsultaAgregacionTemporal: {TiempoInicio: t0, TiempoFin: t0 + 10, Agregaciones: promedio},
		"otra":                           {},
	} {
		_, err := pedir(nombre, args)
		assert.Error(t, err, nombre)
	}

	for tipo, args := range map[tipos.TipoConsulta]tipos.ConsultaArgs{
		tipos.ConsultaRango:              {TiempoInicio: t0, TiempoFin: t0 + 2},
		tipos.ConsultaUltimo:             {},
		tipos.ConsultaAgregacion:         {TiempoInicio: t0, TiempoFin: t0 + 2, Agregaciones: promedio},
		tipos.ConsultaAgregacionTemporal: {TiempoInicio: t0, TiempoFin: t0 + 2, Agregaciones: promedio, Intervalo: 2},
	} {
		leer, err := pedir(tipo, args)
		require.NoError(t, err)
		filas, err := leer("inv/temp")
		require.NoError(t, err)
		switch tipo {
		case tipos.ConsultaRango:
			assert.Equal(t, filasSerie{tiempos: []int64{t0 + 1, t0 + 2}, columnas: [][]any{{10.0, 20.0}}}, filas)
		case tipos.ConsultaUltimo:
			assert.Equal(t, []int64{t0 + 3}, filas.tiempos)
		case tipos.ConsultaAgregacion:
			assert.Equal(t, filasSerie{columnas: [][]any{{15.0}}}, filas)
		default:
			assert.Equal(t, filasSerie{tiempos: []int64{t0}, columnas: [][]any{{15.0}}}, filas)
		}
		for _, path := range []string{"inv/vacia", "no/existe"} {
			filas, err = leer(path)
			require.NoError(t, err)
			assert.Zero(t, filas.cantidad(), "%s %s", tipo, path)
		}
	}

	_, err := leerProtegido(func(string) (filasSerie, error) { panic("bloque corrupto") }, "inv/temp")
	assert.ErrorContains(t, err, "bloque corrupto")
	valor, _ := valorParaJSON(math.Inf(1))
	assert.Nil(t, valor)
	g.Cerrar()
	leer, err := pedir(tipos.ConsultaRango, tipos.ConsultaArgs{})
	require.NoError(t, err)
	_, err = leer("inv/temp")
	assert.True(t, errors.Is(err, errNodoCerrado))
}

func TestLeerEnOrden(t *testing.T) {
	var mu sync.Mutex
	leidas, sinEntregar, maximo := 0, 0, 0
	leer := func(path string) (filasSerie, error) {
		mu.Lock()
		leidas++
		sinEntregar++
		maximo = max(maximo, sinEntregar)
		mu.Unlock()
		time.Sleep(time.Duration(len(path)%3) * time.Millisecond) // Terminan desordenadas
		return filasSerie{}, nil
	}
	var paths []string
	for i := range 50 {
		paths = append(paths, strings.Repeat("x", i+1))
	}
	var obtenidos []string
	for l := range leerEnOrden(t.Context(), leer, paths) {
		mu.Lock()
		sinEntregar--
		mu.Unlock()
		obtenidos = append(obtenidos, l.path)
	}
	assert.Equal(t, paths, obtenidos)
	assert.LessOrEqual(t, maximo, seriesALaVez)
	assert.Greater(t, maximo, 1)

	ctx, cancelar := context.WithCancel(t.Context())
	defer cancelar()
	leidas, sinEntregar = 0, 0
	for range leerEnOrden(ctx, leer, paths) {
		cancelar()
	}
	mu.Lock()
	defer mu.Unlock()
	assert.LessOrEqual(t, leidas, 2*seriesALaVez, "al cancelar no se leen más")
}

func TestCancelacion_AntesYDurante(t *testing.T) {
	f := &federacionMQTT{finalizado: make(chan struct{}), canceladas: map[string]time.Time{}, enCurso: map[string]context.CancelFunc{}}
	f.manejarCancelacion("antes")
	_, _, ok := f.empezarConsulta("antes", time.Minute)
	assert.False(t, ok)

	ctx, terminar, ok := f.empezarConsulta("q", time.Minute)
	require.True(t, ok)
	_, _, ok = f.empezarConsulta("q", time.Minute)
	assert.False(t, ok, "duplicado de una en curso")
	f.manejarCancelacion("q")
	assert.Error(t, ctx.Err())
	terminar()
	assert.Empty(t, f.enCurso)

	ctx, terminar, _ = f.empezarConsulta("r", time.Minute)
	defer terminar()
	close(f.finalizado)
	select {
	case <-ctx.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("cerrar el nodo no corta la consulta")
	}
}
