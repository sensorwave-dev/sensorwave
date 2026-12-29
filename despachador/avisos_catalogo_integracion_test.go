package despachador_test

import (
	"context"
	"encoding/xml"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/sensorwave-dev/sensorwave/borde"
	"github.com/sensorwave-dev/sensorwave/despachador"
	"github.com/sensorwave-dev/sensorwave/tipos"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Avisos de cambio de catálogo (31) y suscripciones después de un corte (N31),
// con nodos que suben su catálogo a S3 como en producción.

// servirS3 ofrece el S3 en memoria por HTTP, para el cliente real del nodo.
func servirS3(t *testing.T, m *s3Memoria) string {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		clave := strings.TrimPrefix(strings.TrimPrefix(r.URL.Path, "/prueba"), "/")
		switch {
		case r.Method == http.MethodPut && clave != "":
			sal, err := m.PutObject(r.Context(), &s3.PutObjectInput{Key: &clave, Body: r.Body})
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			w.Header().Set("ETag", aws.ToString(sal.ETag))
		case r.Method == http.MethodDelete:
			_, _ = m.DeleteObject(r.Context(), &s3.DeleteObjectInput{Key: &clave})
			w.WriteHeader(http.StatusNoContent)
		case r.Method == http.MethodGet && clave == "":
			prefijo := r.URL.Query().Get("prefix")
			sal, _ := m.ListObjectsV2(r.Context(), &s3.ListObjectsV2Input{Prefix: &prefijo})
			type objeto struct{ Key string }
			res := struct {
				XMLName     xml.Name `xml:"ListBucketResult"`
				IsTruncated bool
				Contents    []objeto
			}{}
			for _, o := range sal.Contents {
				res.Contents = append(res.Contents, objeto{Key: *o.Key})
			}
			w.Header().Set("Content-Type", "application/xml")
			_ = xml.NewEncoder(w).Encode(res)
		default:
			_, _ = io.Copy(io.Discard, r.Body)
		}
	}))
	t.Cleanup(srv.Close)
	return srv.URL
}

// nodoConNube crea un nodo con S3 y federación, y espera su primer catálogo.
func nodoConNube(t *testing.T, e *entorno, urlS3 string) *borde.GestorBorde {
	t.Helper()
	g, err := borde.Crear(borde.Opciones{
		NombreDB: filepath.Join(t.TempDir(), "db"), Direccion: "localhost",
		BrokerMQTT: e.broker, AceptarComandosRemotos: true,
		IntervaloSincronizacion: time.Minute, // que un disco ocupado no demore a Insertar
		ConfigS3: &tipos.ConfiguracionS3{Endpoint: urlS3, AccessKeyID: "prueba",
			SecretAccessKey: "prueba", Bucket: "prueba", Region: "auto"},
	})
	require.NoError(t, err)
	t.Cleanup(g.Cerrar)
	require.Eventually(t, func() bool {
		e.s3.mu.Lock()
		defer e.s3.mu.Unlock()
		return e.s3.datos["nodos/"+g.ObtenerNodoID()+".json"] != nil
	}, 5*time.Second, 10*time.Millisecond)
	return g
}

func crearSerie(t *testing.T, g *borde.GestorBorde, path string) {
	t.Helper()
	require.NoError(t, g.CrearSerie(tipos.Serie{Path: path, TipoDatos: tipos.Real,
		CompresionBloque: tipos.LZ4, CompresionBytes: tipos.SinCompresionBytes, TamañoBloque: 100}))
}

func veSerie(d *despachador.GestorDespachador, path string) func() bool {
	return func() bool { return len(d.ListarSeries(path)) == 1 }
}

// Una serie nueva se ve en segundos en todas las réplicas, y una borrada deja
// de verse, sin esperar la relectura de 30 s.
func TestAvisoCatalogo_SerieNuevaYBorrada(t *testing.T) {
	e := nuevoEntorno(t)
	g := nodoConNube(t, e, servirS3(t, e.s3))
	d1, d2 := e.iniciarDespachador(t), e.iniciarDespachador(t)

	crearSerie(t, g, "sensor9/humedad")
	require.NoError(t, g.Insertar("sensor9/humedad", time.Now().UnixNano(), 41.5))
	for _, d := range []*despachador.GestorDespachador{d1, d2} {
		require.Eventually(t, veSerie(d, "+/humedad"), 5*time.Second, 20*time.Millisecond)
	}
	r, err := d1.ConsultarUltimoPunto(context.Background(), "+/humedad", nil, nil)
	require.NoError(t, err)
	assert.Equal(t, []string{"sensor9/humedad"}, r.Series)

	require.NoError(t, g.EliminarSerie("sensor9/humedad"))
	for _, d := range []*despachador.GestorDespachador{d1, d2} {
		require.Eventually(t, func() bool { return len(d.ListarSeries("+/humedad")) == 0 }, 5*time.Second, 20*time.Millisecond)
	}
}

// Después de reiniciar el broker, el mismo despachador vuelve a recibir
// respuestas y avisos, y se entera de lo que cambió durante el corte.
func TestAvisoCatalogo_BrokerReiniciado(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	direccion := l.Addr().String()
	l.Close()
	srv := iniciarBrokerEn(t, direccion, 0)
	e := &entorno{broker: "tcp://" + direccion, s3: nuevoS3()}
	g := nodoConNube(t, e, servirS3(t, e.s3))
	crearSerie(t, g, "antes/humedad")
	require.NoError(t, g.Insertar("antes/humedad", time.Now().UnixNano(), 40.0))
	esperarEnS3(t, e, g, "antes/humedad")
	d := e.iniciarDespachador(t)
	responde := func() bool {
		r, err := d.ConsultarUltimoPunto(context.Background(), "antes/humedad", nil, nil)
		return err == nil && len(r.NodosNoDisponibles) == 0 && len(r.Series) == 1
	}
	require.Eventually(t, responde, 10*time.Second, 50*time.Millisecond)

	_ = srv.Close()
	crearSerie(t, g, "durante/humedad") // El nodo sigue subiendo a S3 sin broker
	inicio := time.Now()
	for i := range 20 {
		require.NoError(t, g.Insertar("durante/humedad", inicio.Add(time.Duration(i)).UnixNano(), 1.0))
	}
	assert.Less(t, time.Since(inicio), 2*time.Second, "sin broker, el nodo no espera")
	time.Sleep(1500 * time.Millisecond)

	srv = iniciarBrokerEn(t, direccion, 0)
	defer srv.Close()
	require.Eventually(t, responde, 15*time.Second, 50*time.Millisecond, "el despachador no recibe respuestas")
	require.Eventually(t, veSerie(d, "durante/humedad"), 5*time.Second, 20*time.Millisecond)
	_, err = d.CrearSerieEnNodo(context.Background(), g.ObtenerNodoID(), tipos.Serie{Path: "comando/humedad", TipoDatos: tipos.Real})
	require.NoError(t, err)
	crearSerie(t, g, "despues/humedad")
	require.Eventually(t, veSerie(d, "despues/humedad"), 5*time.Second, 20*time.Millisecond)
}

// Los avisos ilegibles o de otro nodo no provocan descargas, y no traban los
// que siguen. Además, 20 cambios seguidos del nodo son pocas descargas.
func TestAvisoCatalogo_InvalidosYSeguidos(t *testing.T) {
	e := nuevoEntorno(t)
	g := nodoConNube(t, e, servirS3(t, e.s3))
	d := e.iniciarDespachador(t)
	id := g.ObtenerNodoID()
	c := nuevoClientePrueba(t, e.broker)
	descargas := func() int {
		e.s3.mu.Lock()
		defer e.s3.mu.Unlock()
		return len(e.s3.gets)
	}
	time.Sleep(1500 * time.Millisecond) // que pase el aviso del arranque
	antes := descargas()
	for _, p := range []string{"", "{", "null", `{"id_nodo":"otro"}`} {
		tok := c.cliente.Publish(tipos.ConstruirTopicoCatalogoNodo(id), 1, false, p)
		require.True(t, tok.WaitTimeout(5*time.Second))
	}
	time.Sleep(200 * time.Millisecond)
	assert.Equal(t, antes, descargas())

	inicio := time.Now()
	for i := range 20 {
		crearSerie(t, g, "s"+string(rune('a'+i))+"/humedad")
	}
	require.Eventually(t, func() bool { return len(d.ListarSeries("+/humedad")) == 20 }, 8*time.Second, 5*time.Millisecond)
	t.Logf("20 series visibles en %v, con %d descargas", time.Since(inicio).Round(time.Millisecond), descargas()-antes)
	assert.LessOrEqual(t, descargas()-antes, 3)
}

// esperarEnS3 espera a que el nodo haya subido un catálogo con esa serie.
func esperarEnS3(t *testing.T, e *entorno, g *borde.GestorBorde, path string) {
	t.Helper()
	require.Eventually(t, func() bool {
		e.s3.mu.Lock()
		defer e.s3.mu.Unlock()
		return strings.Contains(string(e.s3.datos["nodos/"+g.ObtenerNodoID()+".json"]), path)
	}, 10*time.Second, 10*time.Millisecond)
}

// Si el que se desconecta es el nodo, al volver avisa lo que subió mientras.
func TestAvisoCatalogo_ElNodoVuelveAConectarse(t *testing.T) {
	e := nuevoEntorno(t)
	g := nodoConNube(t, e, servirS3(t, e.s3))
	d := e.iniciarDespachador(t)
	g.DesconectarFederacion()
	crearSerie(t, g, "sola/humedad")
	esperarEnS3(t, e, g, "sola/humedad")
	time.Sleep(200 * time.Millisecond)
	assert.Empty(t, d.ListarSeries("+/humedad"), "nadie avisó todavía")
	require.NoError(t, g.ActivarFederacionMQTT(e.broker))
	require.Eventually(t, veSerie(d, "sola/humedad"), 5*time.Second, 20*time.Millisecond)
}

// Al reconectarse, el despachador relee todo: el nodo que cambió durante el
// corte puede no estar para repetir su aviso.
func TestAvisoCatalogo_ElDespachadorReleeAlReconectar(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	direccion := l.Addr().String()
	l.Close()
	srv := iniciarBrokerEn(t, direccion, 0)
	e := &entorno{broker: "tcp://" + direccion, s3: nuevoS3()}
	g := nodoConNube(t, e, servirS3(t, e.s3))
	d := e.iniciarDespachador(t)
	_ = srv.Close()
	crearSerie(t, g, "ultima/humedad")
	esperarEnS3(t, e, g, "ultima/humedad")
	g.Cerrar()
	srv = iniciarBrokerEn(t, direccion, 0)
	defer srv.Close()
	require.Eventually(t, veSerie(d, "ultima/humedad"), 15*time.Second, 20*time.Millisecond)
}
