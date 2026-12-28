package despachador

import (
	"bytes"
	"cmp"
	"context"
	"crypto/md5"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/sensorwave-dev/sensorwave/tipos"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// s3Memoria es un S3 simulado con objetos por clave. Cuenta las operaciones
// simultáneas y puede demorar, fallar o bloquearse.
type s3Memoria struct {
	mockClienteS3
	objetos  map[string][]byte
	demora   time.Duration
	fallaGet map[string]error // Error de GetObject por clave
	falla    error            // Error de todas las operaciones
	sinETag  bool             // El listado no informa ETag
	pagina   int              // Claves por página del listado (0 = 1000, como S3)
	sinDesde bool             // El listado ignora StartAfter
	bloquear chan struct{}    // GetObject espera a que se cierre, o al contexto

	enCurso, maximo, lecturas, listados atomic.Int64
	empezo                              chan struct{} // Recibe cada GetObject que empieza
}

func (m *s3Memoria) operar(ctx context.Context) (func(), error) {
	n := m.enCurso.Add(1)
	for {
		viejo := m.maximo.Load()
		if n <= viejo || m.maximo.CompareAndSwap(viejo, n) {
			break
		}
	}
	fin := func() { m.enCurso.Add(-1) }
	if m.demora > 0 {
		select {
		case <-time.After(m.demora):
		case <-ctx.Done():
			return fin, ctx.Err()
		}
	}
	return fin, m.falla
}

func (m *s3Memoria) ListObjectsV2(ctx context.Context, p *s3.ListObjectsV2Input, _ ...func(*s3.Options)) (*s3.ListObjectsV2Output, error) {
	fin, err := m.operar(ctx)
	defer fin()
	if err != nil {
		return nil, err
	}
	m.listados.Add(1)
	desde := aws.ToString(p.ContinuationToken)
	if desde == "" && !m.sinDesde {
		desde = aws.ToString(p.StartAfter)
	}
	var claves []string
	for clave := range m.objetos {
		if strings.HasPrefix(clave, aws.ToString(p.Prefix)) && clave > desde {
			claves = append(claves, clave)
		}
	}
	slices.Sort(claves)
	out := &s3.ListObjectsV2Output{}
	if pagina := cmp.Or(m.pagina, 1000); len(claves) > pagina {
		claves = claves[:pagina]
		out.IsTruncated, out.NextContinuationToken = aws.Bool(true), aws.String(claves[pagina-1])
	}
	for _, clave := range claves {
		obj := s3types.Object{Key: aws.String(clave)}
		if !m.sinETag {
			obj.ETag = aws.String(fmt.Sprintf("%x", md5.Sum(m.objetos[clave])))
		}
		out.Contents = append(out.Contents, obj)
	}
	return out, nil
}

func (m *s3Memoria) GetObject(ctx context.Context, p *s3.GetObjectInput, _ ...func(*s3.Options)) (*s3.GetObjectOutput, error) {
	m.lecturas.Add(1)
	fin, err := m.operar(ctx)
	defer fin()
	if err != nil {
		return nil, err
	}
	if m.empezo != nil {
		m.empezo <- struct{}{}
	}
	if m.bloquear != nil {
		select {
		case <-m.bloquear:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	clave := aws.ToString(p.Key)
	if err := m.fallaGet[clave]; err != nil {
		return nil, err
	}
	datos, ok := m.objetos[clave]
	if !ok {
		return nil, &s3types.NoSuchKey{}
	}
	return &s3.GetObjectOutput{Body: io.NopCloser(bytes.NewReader(datos))}, nil
}

func serieLimites(i int) tipos.Serie {
	return tipos.Serie{
		SerieId: i, Path: fmt.Sprintf("inv/s%d/temp", i), TipoDatos: tipos.Integer,
		CompresionBytes: tipos.DeltaDelta, CompresionBloque: tipos.SinCompresionBloque,
	}
}

// gestorLimites crea un despachador con un nodo de n series. El borde responde
// «sin datos»: todo sale de S3.
func gestorLimites(n int, almacen *s3Memoria) *GestorDespachador {
	if almacen.objetos == nil {
		almacen.objetos = map[string][]byte{}
	}
	nodo := &tipos.Nodo{NodoID: "nodo1", Series: map[string]tipos.Serie{}}
	for i := 1; i <= n; i++ {
		s := serieLimites(i)
		nodo.Series[s.Path] = s
	}
	return &GestorDespachador{
		nodos:        map[string]*tipos.Nodo{"nodo1": nodo},
		s3:           almacen,
		clienteBorde: &mockClienteBorde{err: errSinDatosPrueba},
		config:       tipos.ConfiguracionS3{Bucket: "prueba"},
		lugares:      nuevosLugares(maxDescargasPorDefecto),
	}
}

var errSinDatosPrueba = errorDeConsultaBorde(tipos.RespuestaControlConsultaError{
	Codigo: tipos.CodigoConsultaSinDatos, Mensaje: "sin datos",
})

// agregarBloque guarda un bloque con los tiempos desde, desde+1, … y valor fijo.
func agregarBloque(t *testing.T, m *s3Memoria, serie, seq int, desde int64, cantidad int, valor int64) string {
	t.Helper()
	meds := make([]tipos.Medicion, cantidad)
	for i := range meds {
		meds[i] = tipos.Medicion{Tiempo: desde + int64(i), Valor: valor}
	}
	s := serieLimites(serie)
	clave := tipos.GenerarClaveS3Datos("nodo1", serie, desde, desde+int64(cantidad)-1, int64(seq))
	m.objetos[clave] = crearBloqueComprimidoTest(t, meds, s.TipoDatos, s.CompresionBytes, s.CompresionBloque)
	return clave
}

func rango(m *GestorDespachador, ctx context.Context, patron string) (tipos.ResultadoConsultaRango, error) {
	return m.ConsultarRango(ctx, patron, time.Unix(0, 0), time.Unix(0, 1_000_000))
}

// ---------------------------------------------------------------------------
// 58: operaciones contra S3 a la vez
// ---------------------------------------------------------------------------

func TestLimites_OperacionesPorConsultaYPorReplica(t *testing.T) {
	almacen := &s3Memoria{objetos: map[string][]byte{}, demora: time.Millisecond}
	for serie := 1; serie <= 200; serie++ {
		for b := range 3 {
			agregarBloque(t, almacen, serie, b+1, int64(100*b+1), 2, 7)
		}
	}
	m := gestorLimites(200, almacen)

	res, err := rango(m, t.Context(), "#")
	require.NoError(t, err)
	assert.Len(t, res.Series, 200)
	assert.LessOrEqual(t, almacen.maximo.Load(), int64(maxDescargasPorConsulta), "una consulta")
	assert.Greater(t, almacen.maximo.Load(), int64(1), "las descargas siguen siendo paralelas")

	m.lugares = nuevosLugares(20)
	almacen.maximo.Store(0)
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := rango(m, context.Background(), "#")
			assert.NoError(t, err)
		}()
	}
	wg.Wait()
	assert.LessOrEqual(t, almacen.maximo.Load(), int64(20), "varias consultas")
	assert.Greater(t, almacen.maximo.Load(), int64(maxDescargasPorConsulta), "varias consultas usan más lugares que una")
	assert.Empty(t, m.lugares, "todos los lugares se liberan")
}

func TestLimites_UnaConsultaEnormeNoDejaEsperandoAOtra(t *testing.T) {
	almacen := &s3Memoria{objetos: map[string][]byte{}, bloquear: make(chan struct{}), empezo: make(chan struct{}, 1000)}
	for b := range 100 {
		agregarBloque(t, almacen, 1, b+1, int64(100*b+1), 2, 7)
	}
	m := gestorLimites(2, almacen)
	m.lugares = nuevosLugares(maxDescargasPorConsulta + 2)

	enorme := make(chan error, 1)
	go func() {
		_, err := rango(m, context.Background(), "inv/s1/temp")
		enorme <- err
	}()
	for range maxDescargasPorConsulta {
		<-almacen.empezo
	}
	// La enorme tiene sus 16 lugares ocupados y bloqueados. La serie 2 no tiene
	// bloques: solo necesita un lugar para listar.
	ctx, cancelar := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancelar()
	_, err := rango(m, ctx, "inv/s2/temp")
	assert.NoError(t, err)

	close(almacen.bloquear)
	assert.NoError(t, <-enorme)
}

// ---------------------------------------------------------------------------
// 59: resultado parcial
// ---------------------------------------------------------------------------

func TestParcial_UnBloqueDañadoNoHaceFallarLaConsulta(t *testing.T) {
	almacen := &s3Memoria{objetos: map[string][]byte{}}
	for serie := 1; serie <= 3; serie++ {
		agregarBloque(t, almacen, serie, 1, 10, 2, 10)
		agregarBloque(t, almacen, serie, 2, 20, 2, 20)
	}
	dañado := agregarBloque(t, almacen, 2, 3, 30, 2, 90)
	almacen.objetos[dañado] = []byte{1, 2, 3}
	m := gestorLimites(3, almacen)
	incompleta := []string{"inv/s2/temp"}
	inicio, fin := time.Unix(0, 0), time.Unix(0, 1000)

	res, err := rango(m, t.Context(), "#")
	require.NoError(t, err)
	assert.Equal(t, incompleta, res.SeriesIncompletas)
	assert.Len(t, res.Series, 3)
	assert.Equal(t, []int64{10, 11, 20, 21}, res.Tiempos)
	assert.Empty(t, res.NodosNoDisponibles)

	agr, err := m.ConsultarAgregacion(t.Context(), "#", inicio, fin, []tipos.TipoAgregacion{tipos.AgregacionPromedio})
	require.NoError(t, err)
	assert.Equal(t, incompleta, agr.SeriesIncompletas)
	assert.Equal(t, [][]float64{{15, 15, 15}}, agr.Valores)

	temporal, err := m.ConsultarAgregacionTemporal(t.Context(), "#", inicio, fin, []tipos.TipoAgregacion{tipos.AgregacionPromedio}, 1000)
	require.NoError(t, err)
	assert.Equal(t, incompleta, temporal.SeriesIncompletas)

	// LAST: el más reciente está dañado; vale el anterior, con aviso.
	ultimo, err := m.ConsultarUltimoPunto(t.Context(), "inv/s2/temp", nil, nil)
	require.NoError(t, err)
	assert.Equal(t, []int64{21}, ultimo.Tiempos)
	assert.Equal(t, incompleta, ultimo.SeriesIncompletas)
}

func TestParcial_SerieSinNingunDatoLegible(t *testing.T) {
	almacen := &s3Memoria{objetos: map[string][]byte{}}
	agregarBloque(t, almacen, 1, 1, 10, 2, 10)
	almacen.objetos[agregarBloque(t, almacen, 2, 1, 10, 2, 10)] = []byte{1}
	m := gestorLimites(2, almacen)

	// Con otra serie legible, por REST: la dañada no aparece (32), pero se avisa.
	cuerpo := `{"serie":"#","tiempo_inicio":0,"tiempo_fin":1000,"agregaciones":["promedio"]}`
	w := httptest.NewRecorder()
	HandlerConsultarAgregacion(m)(w, httptest.NewRequest(http.MethodPost, "/", strings.NewReader(cuerpo)))
	require.Equal(t, http.StatusOK, w.Code)
	assert.JSONEq(t, `{"series":["inv/s1/temp"],"nodos":["nodo1"],"agregaciones":["promedio"],"valores":[[10]],"series_incompletas":["inv/s2/temp"]}`, w.Body.String())

	// Sola: el error dice que no se pudo leer, no que no hay datos.
	_, err := m.ConsultarAgregacion(t.Context(), "inv/s2/temp", time.Unix(0, 0), time.Unix(0, 1000), []tipos.TipoAgregacion{tipos.AgregacionPromedio})
	assert.ErrorContains(t, err, "no se pudieron leer")
	_, err = m.ConsultarUltimoPunto(t.Context(), "inv/s2/temp", nil, nil)
	assert.ErrorContains(t, err, "no se pudieron leer")
}

func TestParcial_S3SinRespuesta(t *testing.T) {
	caido := errors.New("connection refused")
	almacen := &s3Memoria{objetos: map[string][]byte{}, falla: caido}
	m := gestorLimites(2, almacen)
	_, err := rango(m, t.Context(), "#")
	require.ErrorIs(t, err, caido)
	assert.ErrorContains(t, err, "S3")

	// Lista, pero no puede bajar nada de ninguna serie: también es S3 caído.
	almacen.falla = nil
	a, b := agregarBloque(t, almacen, 1, 1, 10, 1, 5), agregarBloque(t, almacen, 2, 1, 10, 1, 5)
	almacen.fallaGet = map[string]error{a: caido, b: caido}
	_, err = rango(m, t.Context(), "#")
	require.ErrorIs(t, err, caido)

	// Falla para una sola: parcial.
	almacen.fallaGet = map[string]error{a: caido}
	res, err := rango(m, t.Context(), "#")
	require.NoError(t, err)
	assert.Equal(t, []string{"inv/s1/temp"}, res.SeriesIncompletas)

	// LAST con S3 caído y el nodo en línea: vale el del nodo, con aviso.
	almacen.falla = caido
	m.clienteBorde = &mockClienteBorde{respuestaPunto: &tipos.RespuestaConsultaPunto{Resultado: tipos.ResultadoConsultaPunto{
		Series: []string{"inv/s1/temp"}, Tiempos: []int64{50}, Valores: []any{int64(3)},
	}}}
	ultimo, err := m.ConsultarUltimoPunto(t.Context(), "inv/s1/temp", nil, nil)
	require.NoError(t, err)
	assert.Equal(t, []int64{50}, ultimo.Tiempos)
	assert.Equal(t, []string{"inv/s1/temp"}, ultimo.SeriesIncompletas)
}

// ---------------------------------------------------------------------------
// 60: cancelación
// ---------------------------------------------------------------------------

func TestCancelar_CortaLasDescargas(t *testing.T) {
	almacen := &s3Memoria{objetos: map[string][]byte{}, bloquear: make(chan struct{}), empezo: make(chan struct{}, 1000)}
	for b := range 100 {
		agregarBloque(t, almacen, 1, b+1, int64(100*b+1), 2, 7)
	}
	m := gestorLimites(1, almacen)
	consultas := map[string]func(context.Context) error{
		"rango": func(ctx context.Context) error { _, err := rango(m, ctx, "#"); return err },
		"ultimo": func(ctx context.Context) error {
			_, err := m.ConsultarUltimoPunto(ctx, "#", nil, nil)
			return err
		},
	}
	for nombre, consultar := range consultas {
		t.Run(nombre, func(t *testing.T) {
			ctx, cancelar := context.WithCancel(t.Context())
			defer cancelar()
			fin := make(chan error, 1)
			go func() { fin <- consultar(ctx) }()
			<-almacen.empezo
			cancelar()
			select {
			case err := <-fin:
				assert.ErrorIs(t, err, context.Canceled)
			case <-time.After(5 * time.Second):
				t.Fatal("la consulta cancelada no volvió")
			}
			assert.Eventually(t, func() bool { return len(m.lugares) == 0 && almacen.enCurso.Load() == 0 },
				5*time.Second, 5*time.Millisecond, "las descargas en curso se cortan")
			lecturas := almacen.lecturas.Load()
			time.Sleep(30 * time.Millisecond)
			assert.Equal(t, lecturas, almacen.lecturas.Load(), "no empiezan descargas nuevas")
			assert.LessOrEqual(t, lecturas, int64(2*maxDescargasPorConsulta))
			for len(almacen.empezo) > 0 {
				<-almacen.empezo
			}
		})
	}
}

// ---------------------------------------------------------------------------
// 61: tamaño
// ---------------------------------------------------------------------------

func TestTamaño_MaximoDePuntos(t *testing.T) {
	almacen := &s3Memoria{objetos: map[string][]byte{}}
	agregarBloque(t, almacen, 1, 1, 10, 5, 1)
	agregarBloque(t, almacen, 2, 1, 10, 5, 1)
	m := gestorLimites(2, almacen)

	m.maxPuntos = 10
	res, err := rango(m, t.Context(), "#")
	require.NoError(t, err, "justo en el máximo")
	assert.Len(t, res.Tiempos, 5)

	m.maxPuntos = 9
	_, err = rango(m, t.Context(), "#")
	require.ErrorIs(t, err, ErrConsultaDemasiadoGrande)
	assert.ErrorContains(t, err, "máximo de 9 puntos")
	_, err = m.ConsultarAgregacion(t.Context(), "#", time.Unix(0, 0), time.Unix(0, 1000), []tipos.TipoAgregacion{tipos.AgregacionPromedio})
	assert.ErrorIs(t, err, ErrConsultaDemasiadoGrande)

	// Solo cuentan los puntos dentro del rango pedido.
	_, err = m.ConsultarRango(t.Context(), "#", time.Unix(0, 10), time.Unix(0, 13))
	assert.NoError(t, err)

	// Los que manda el nodo también cuentan. Con otro gestor: las goroutines de
	// una consulta cortada pueden seguir terminando.
	m = gestorLimites(2, almacen)
	m.clienteBorde = &mockClienteBorde{respuestaRango: crearRespuestaRangoTabular("inv/s1/temp",
		[]tipos.Medicion{{Tiempo: 100, Valor: int64(1)}, {Tiempo: 101, Valor: int64(1)}})}
	m.maxPuntos = 7
	_, err = rango(m, t.Context(), "inv/s1/temp")
	assert.NoError(t, err)
	m.maxPuntos = 6
	_, err = rango(m, t.Context(), "inv/s1/temp")
	assert.ErrorIs(t, err, ErrConsultaDemasiadoGrande)

	m = gestorLimites(2, almacen)
	m.maxPuntos = 6
	w := httptest.NewRecorder()
	HandlerConsultarRango(m)(w, httptest.NewRequest(http.MethodPost, "/", strings.NewReader(`{"serie":"#","tiempo_inicio":0,"tiempo_fin":1000}`)))
	assert.Equal(t, http.StatusBadRequest, w.Code)
	assert.Contains(t, w.Body.String(), "acote el rango")
}

func TestTamaño_AlSuperarloSeCortanLasDescargas(t *testing.T) {
	almacen := &s3Memoria{objetos: map[string][]byte{}, demora: time.Millisecond}
	for b := range 500 {
		agregarBloque(t, almacen, 1, b+1, int64(100*b+1), 10, 1)
	}
	m := gestorLimites(1, almacen)
	m.maxPuntos = 100
	_, err := rango(m, t.Context(), "#")
	require.ErrorIs(t, err, ErrConsultaDemasiadoGrande)
	assert.Less(t, almacen.lecturas.Load(), int64(100), "10 bloques alcanzan para superarlo; hay 500")
}

func TestTamaño_CeldasDeLaTabla(t *testing.T) {
	almacen := &s3Memoria{objetos: map[string][]byte{}}
	const series = 30
	for s := 1; s <= series; s++ {
		agregarBloque(t, almacen, s, 1, int64(100*s), 4, 1) // Instantes distintos
	}
	m := gestorLimites(series, almacen)
	m.maxPuntos = series * 4 // 120 puntos; la tabla tendría 120 × 30 = 3600 celdas
	_, err := rango(m, t.Context(), "#")
	require.ErrorIs(t, err, ErrConsultaDemasiadoGrande)
	assert.ErrorContains(t, err, "3600 celdas")
}

func TestTamaño_Intervalos(t *testing.T) {
	almacen := &s3Memoria{objetos: map[string][]byte{}}
	agregarBloque(t, almacen, 1, 1, 10, 5, 1)
	m := gestorLimites(1, almacen)
	w := httptest.NewRecorder()
	cuerpo := fmt.Sprintf(`{"serie":"#","tiempo_inicio":0,"tiempo_fin":%d,"agregaciones":["promedio"],"intervalo":1}`, int64(365*24*time.Hour))
	HandlerConsultarAgregacionTemporal(m)(w, httptest.NewRequest(http.MethodPost, "/", strings.NewReader(cuerpo)))
	assert.Equal(t, http.StatusBadRequest, w.Code)
	assert.Zero(t, almacen.lecturas.Load(), "se rechaza antes de leer")
}

func TestOpciones_ConvencionDeLimites(t *testing.T) {
	crear := func(puntos, descargas int) *GestorDespachador {
		m, err := crearConOpciones(opcionesInternas{
			Opciones:  Opciones{ConfigS3: tipos.ConfiguracionS3{Bucket: "prueba"}, MaxPuntosConsulta: puntos, MaxDescargas: descargas},
			clienteS3: &s3Memoria{}, clienteBorde: &mockClienteBorde{},
		})
		require.NoError(t, err)
		t.Cleanup(func() { m.Cerrar() })
		return m
	}
	m := crear(0, 0)
	assert.Equal(t, maxPuntosConsultaPorDefecto, m.maxPuntos)
	assert.Equal(t, maxDescargasPorDefecto, cap(m.lugares))
	m = crear(1234, 5)
	assert.Equal(t, 1234, m.maxPuntos)
	assert.Equal(t, 5, cap(m.lugares))
	m = crear(-1, -1)
	assert.Zero(t, m.maxPuntos, "sin límite")
	assert.Nil(t, m.lugares, "sin límite")
	_ = m.Cerrar()
	assert.Error(t, m.contextoGestor().Err(), "Cerrar corta la carga del catálogo")
}

func TestSerializacion_SeriesIncompletasSeOmiteSiNoHay(t *testing.T) {
	datos, err := json.Marshal(ConsultaRangoResponse{})
	require.NoError(t, err)
	assert.NotContains(t, string(datos), "series_incompletas")
}
