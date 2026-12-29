package borde

// El nodo tiene que seguir guardando datos y evaluando reglas aunque S3 o el
// broker de la federación no respondan (falencias 48, 49, 50, N5 y N12).

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
	mqtt "github.com/eclipse/paho.mqtt.golang"
	mochi "github.com/mochi-mqtt/server/v2"
	"github.com/mochi-mqtt/server/v2/hooks/auth"
	"github.com/mochi-mqtt/server/v2/listeners"
	"github.com/sensorwave-dev/sensorwave/tipos"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// enseguida es el plazo de lo que no debe depender de la red. Es holgado por
// -race, y mucho menor que limiteOperacionS3.
const enseguida = 10 * time.Second

func terminaEnseguida(t *testing.T, que string, f func() error) {
	t.Helper()
	fin := make(chan error, 1)
	go func() { fin <- f() }()
	select {
	case err := <-fin:
		require.NoError(t, err, que)
	case <-time.After(enseguida):
		t.Fatalf("%s quedó esperando a la nube", que)
	}
}

// s3Falso guarda lo que se sube. Si alSubir no es nil, decide cada subida.
type s3Falso struct {
	mockClienteS3
	mu      sync.Mutex
	claves  []string
	buckets map[string]bool
	objetos map[string][]byte
	alSubir func(ctx context.Context, clave string) error
}

// bucketsUsados devuelve una copia: el nodo puede seguir subiendo en segundo plano.
func (f *s3Falso) bucketsUsados() map[string]bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return maps.Clone(f.buckets)
}

func (f *s3Falso) HeadBucket(context.Context, *s3.HeadBucketInput, ...func(*s3.Options)) (*s3.HeadBucketOutput, error) {
	return &s3.HeadBucketOutput{}, nil
}

func (f *s3Falso) PutObject(ctx context.Context, e *s3.PutObjectInput, _ ...func(*s3.Options)) (*s3.PutObjectOutput, error) {
	datos, err := io.ReadAll(e.Body)
	if err != nil {
		return nil, err
	}
	f.mu.Lock()
	f.claves = append(f.claves, *e.Key)
	f.mu.Unlock()
	if f.alSubir != nil {
		if err := f.alSubir(ctx, *e.Key); err != nil {
			return nil, err
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.objetos == nil {
		f.objetos, f.buckets = map[string][]byte{}, map[string]bool{}
	}
	f.objetos[*e.Key] = datos
	f.buckets[*e.Bucket] = true
	return &s3.PutObjectOutput{}, nil
}

// subidas cuenta los intentos de subir claves con ese prefijo.
func (f *s3Falso) subidas(prefijo string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, clave := range f.claves {
		if strings.HasPrefix(clave, prefijo) {
			n++
		}
	}
	return n
}

func (f *s3Falso) seriesEnCatalogo(nodoID string) map[string]tipos.Serie {
	f.mu.Lock()
	defer f.mu.Unlock()
	var nodo struct {
		Series map[string]tipos.Serie `json:"series"`
	}
	_ = json.Unmarshal(f.objetos["nodos/"+nodoID+".json"], &nodo)
	return nodo.Series
}

// noResponde espera hasta que se cancela la operación, como una red caída.
func noResponde(ctx context.Context, _ string) error {
	<-ctx.Done()
	return ctx.Err()
}

// crearNodoConS3 crea un nodo local y le conecta un S3 simulado.
func crearNodoConS3(t *testing.T, cliente tipos.ClienteS3, bucket string) (*GestorBorde, *registroAcciones) {
	t.Helper()
	g, err := Crear(Opciones{NombreDB: t.TempDir() + "/nodo", Direccion: "localhost"})
	require.NoError(t, err)
	g.clienteS3 = cliente
	g.configS3 = tipos.ConfiguracionS3{Bucket: bucket}
	g.esperaAviso = 50 * time.Millisecond
	g.local.intervaloS3 = time.Hour
	g.iniciarCicloS3()
	t.Cleanup(g.Cerrar)
	reg := &registroAcciones{}
	require.NoError(t, g.RegistrarEjecutor("registrar", reg.ejecutor))
	return g, reg
}

func serieReal(path string) tipos.Serie {
	return tipos.Serie{
		Path: path, TipoDatos: tipos.Real, TamañoBloque: 100,
		CompresionBloque: tipos.LZ4, CompresionBytes: tipos.Xor,
	}
}

func direccionLibre(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer l.Close()
	return l.Addr().String()
}

func iniciarBroker(t *testing.T, direccion string) *mochi.Server {
	t.Helper()
	srv := mochi.New(&mochi.Options{Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	require.NoError(t, srv.AddHook(new(auth.AllowHook), nil))
	tcp := listeners.NewTCP(listeners.Config{ID: "tcp", Address: direccion})
	require.NoError(t, srv.AddListener(&listenerPrueba{TCP: tcp, srv: srv}))
	require.NoError(t, srv.Serve())
	return srv
}

// listenerPrueba evita que Close se bloquee para siempre si un cliente se
// desconecta a la vez (mochi v2.7.9, N4): corta las conexiones sin pasar por
// GetByListener. Es igual al de despachador/comandos_remotos_test.go.
type listenerPrueba struct {
	*listeners.TCP
	srv *mochi.Server
}

func (l *listenerPrueba) Close(listeners.CloseFn) {
	l.TCP.Close(func(string) {
		for _, cl := range l.srv.Clients.GetAll() {
			if cl.Net.Conn != nil {
				_ = cl.Net.Conn.Close()
			}
		}
	})
}

// cerrarBroker espera a que se vaya el cliente de consultarPorFederacion antes
// de cerrar: en mochi v2.7.9, Close se bloquea para siempre si un cliente se
// desconecta a la vez (GetByListener toma dos veces el mismo RLock; ver N4).
func cerrarBroker(t *testing.T, srv *mochi.Server) {
	t.Helper()
	require.Eventually(t, func() bool { _, sigue := srv.Clients.Get("prueba"); return !sigue },
		enseguida, 5*time.Millisecond)
	require.NoError(t, srv.Close())
}

// N12 y 49. Reiniciar el nodo sin Internet no impide guardar datos ni regar.
func TestNube_ArrancaSinInternet(t *testing.T) {
	soltar := make(chan struct{})
	s3Mudo := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		select { // acepta la conexión y nunca contesta
		case <-soltar:
		case <-r.Context().Done():
		}
	}))
	defer s3Mudo.Close()
	defer close(soltar)

	var g *GestorBorde
	terminaEnseguida(t, "Crear", func() (err error) {
		g, err = Crear(Opciones{
			NombreDB: t.TempDir() + "/nodo", Direccion: "localhost",
			BrokerMQTT: "tcp://" + direccionLibre(t),
			ConfigS3:   &tipos.ConfiguracionS3{Endpoint: s3Mudo.URL, AccessKeyID: "a", SecretAccessKey: "b", Bucket: "c"},
		})
		return err
	})
	reg := &registroAcciones{}
	require.NoError(t, g.RegistrarEjecutor("registrar", reg.ejecutor))
	terminaEnseguida(t, "regar", func() error {
		if err := g.CrearSerie(serieReal("nodo1/humedad")); err != nil {
			return err
		}
		if err := g.AgregarRegla(reglaHumedad("riego")); err != nil {
			return err
		}
		return g.Insertar("nodo1/humedad", time.Now().UnixNano(), 30.0)
	})
	esperarReglas(t, g)
	assert.Equal(t, 1, reg.cantidad())
	terminaEnseguida(t, "Cerrar", func() error { g.Cerrar(); return nil })
}

func TestNube_ConfiguracionInvalidaDaError(t *testing.T) {
	cfg := tipos.ConfiguracionS3{Endpoint: "http://127.0.0.1:1", AccessKeyID: "a", SecretAccessKey: "b", Bucket: "c"}
	_, err := Crear(Opciones{NombreDB: t.TempDir() + "/a", Direccion: "x", BrokerMQTT: "://mal", ConfigS3: &cfg})
	assert.ErrorContains(t, err, "broker")

	cfg.Bucket = ""
	_, err = Crear(Opciones{NombreDB: t.TempDir() + "/b", Direccion: "x", BrokerMQTT: "tcp://127.0.0.1:1", ConfigS3: &cfg})
	assert.ErrorContains(t, err, "Bucket")
}

// N12. El nodo atiende consultas cuando el broker aparece, y de nuevo después
// de que el broker se reinicia y pierde las sesiones.
func TestNube_FederacionSeRecupera(t *testing.T) {
	original := esperaReintentoBroker
	esperaReintentoBroker = 100 * time.Millisecond
	defer func() { esperaReintentoBroker = original }()

	direccion := direccionLibre(t)
	g, _ := gestorConRegistro(t)
	crearSerieFalencia(t, g, "nodo1/humedad", tipos.Real)
	insertarEn(t, g, "nodo1/humedad", time.Now(), 30.0)
	fed, err := g.iniciarFederacionMQTT("tcp://" + direccion)
	require.NoError(t, err)
	defer fed.cerrar()

	suscripto := func(srv *mochi.Server) func() bool {
		return func() bool {
			return len(srv.Topics.Subscribers("swctl/nodos/"+g.nodoID+"/consulta/solicitud/x").Subscriptions) == 1
		}
	}
	for _, momento := range []string{"primera conexión", "broker reiniciado"} {
		srv := iniciarBroker(t, direccion)
		require.Eventually(t, suscripto(srv), 20*time.Second, 20*time.Millisecond, momento)
		consultarPorFederacion(t, direccion, g.nodoID, "nodo1/humedad")
		cerrarBroker(t, srv)
	}
}

// N29. El broker acepta la reconexión del nodo y no contesta: el nodo la
// abandona en esperaConexionBroker y prueba otra vez, sin esperar los 30 s de
// paho.
func TestNube_FederacionSeRecuperaDeUnBrokerQueNoContesta(t *testing.T) {
	original := esperaConexionBroker
	assert.Equal(t, 10*time.Second, original)
	esperaConexionBroker = 500 * time.Millisecond
	defer func() { esperaConexionBroker = original }()

	direccion := direccionLibre(t)
	srv := iniciarBroker(t, direccion)
	g, _ := gestorConRegistro(t)
	fed, err := g.iniciarFederacionMQTT("tcp://" + direccion)
	require.NoError(t, err)
	defer fed.cerrar()
	select {
	case <-fed.conectada:
	case <-time.After(enseguida):
		t.Fatal("no conectó")
	}
	require.NoError(t, srv.Close())
	mudo, err := net.Listen("tcp", direccion)
	require.NoError(t, err)
	conn, err := mudo.Accept()
	require.NoError(t, err)
	defer conn.Close() // sigue abierta y sin contestar
	require.NoError(t, mudo.Close())

	srv = iniciarBroker(t, direccion)
	defer srv.Close()
	require.Eventually(t, fed.cliente.IsConnectionOpen, enseguida, 10*time.Millisecond)
}

// consultarPorFederacion manda una consulta como lo hace el despachador y
// comprueba que llega el resultado.
func consultarPorFederacion(t *testing.T, direccion, nodoID, serie string) {
	t.Helper()
	cliente := mqtt.NewClient(mqtt.NewClientOptions().AddBroker("tcp://" + direccion).SetClientID("prueba"))
	token := cliente.Connect()
	require.True(t, token.WaitTimeout(enseguida))
	require.NoError(t, token.Error())
	defer cliente.Disconnect(50)

	respuesta := make(chan string, 10)
	token = cliente.Subscribe("swctl/despachadores/#", 1, func(_ mqtt.Client, m mqtt.Message) { respuesta <- string(m.Payload()) })
	require.True(t, token.WaitTimeout(enseguida))
	solicitud, err := json.Marshal(tipos.SolicitudControlConsulta{
		IDConsulta: "q1", IDNodo: nodoID, IDDespachador: "d1",
		TipoConsulta: tipos.ConsultaUltimo, Argumentos: tipos.ConsultaArgs{Series: []string{serie}},
	})
	require.NoError(t, err)
	cliente.Publish("swctl/nodos/"+nodoID+"/consulta/solicitud/q1", 1, false, solicitud)
	select {
	case r := <-respuesta:
		assert.Contains(t, r, serie)
		assert.NotContains(t, r, "error")
	case <-time.After(enseguida):
		t.Fatal("el nodo no respondió la consulta")
	}
}

func TestNube_ActivarFederacionSigueEsperandoLaConexion(t *testing.T) {
	direccion := direccionLibre(t)
	srv := iniciarBroker(t, direccion)
	g, _ := gestorConRegistro(t)
	crearSerieFalencia(t, g, "nodo1/humedad", tipos.Real)
	insertarEn(t, g, "nodo1/humedad", time.Now(), 30.0)
	require.NoError(t, g.ActivarFederacionMQTT("tcp://"+direccion))
	defer g.DesconectarFederacion()
	defer cerrarBroker(t, srv) // antes que el nodo, por lo mismo
	consultarPorFederacion(t, direccion, g.nodoID, "nodo1/humedad")
}

// 49 y 50. Con S3 sin responder, nada de lo local espera, ni siquiera Cerrar.
func TestNube_S3SinResponderNoFrenaAlNodo(t *testing.T) {
	nube := &s3Falso{alSubir: noResponde}
	g, reg := crearNodoConS3(t, nube, "b")
	require.Eventually(t, func() bool { return nube.subidas("nodos/") > 0 }, enseguida, time.Millisecond)

	terminaEnseguida(t, "CrearSerie", func() error { return g.CrearSerie(serieReal("nodo1/humedad")) })
	terminaEnseguida(t, "AgregarRegla", func() error { return g.AgregarRegla(reglaHumedad("riego")) })
	terminaEnseguida(t, "Insertar", func() error { return g.Insertar("nodo1/humedad", time.Now().UnixNano(), 30.0) })
	esperarReglas(t, g)
	assert.Equal(t, 1, reg.cantidad())
	terminaEnseguida(t, "ActualizarTags", func() error { return g.ActualizarTags(map[string]string{"a": "b"}) })
	terminaEnseguida(t, "EliminarSerie", func() error { return g.EliminarSerie("nodo1/humedad") })
	pendientes, err := g.cargarEliminacionesPendientes()
	require.NoError(t, err)
	assert.Len(t, pendientes, 1, "el borrado en S3 queda para cuando responda")
	terminaEnseguida(t, "Cerrar", func() error { g.Cerrar(); return nil })
}

func TestNube_CadaOperacionTieneLimite(t *testing.T) {
	g := crearGestorBordeParaTest(t)
	g.clienteS3 = &s3Falso{alSubir: noResponde}
	g.limiteS3 = 20 * time.Millisecond
	terminaEnseguida(t, "la subida", func() error {
		assert.ErrorIs(t, g.registrarEnS3(), context.DeadlineExceeded)
		return nil
	})
}

// N5. Los cambios que llegan durante una subida se juntan en la siguiente, y no
// se pierde ninguno.
func TestNube_CambiosSeguidosSeJuntan(t *testing.T) {
	creadas := make(chan struct{})
	nube := &s3Falso{alSubir: func(ctx context.Context, _ string) error {
		select {
		case <-creadas:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}}
	g, _ := crearNodoConS3(t, nube, "b")
	require.Eventually(t, func() bool { return nube.subidas("nodos/") == 1 }, enseguida, time.Millisecond)
	const series = 100
	for i := range series {
		require.NoError(t, g.CrearSerie(serieReal(fmt.Sprintf("nodo1/s%d", i))))
	}
	close(creadas)
	require.Eventually(t, func() bool { return len(nube.seriesEnCatalogo(g.nodoID)) == series },
		enseguida, 10*time.Millisecond)
	assert.Equal(t, 2, nube.subidas("nodos/"), "la que estaba en curso y una más con todos los cambios")
}

// 48. Cada nodo usa su propio cliente y su propio bucket.
func TestNube_NodosDelMismoProcesoNoSeMezclan(t *testing.T) {
	nubeA, nubeB := &s3Falso{}, &s3Falso{}
	a, _ := crearNodoConS3(t, nubeA, "bucket-a")
	b, _ := crearNodoConS3(t, nubeB, "bucket-b")
	local, err := Crear(Opciones{NombreDB: t.TempDir() + "/nodo", Direccion: "localhost"})
	require.NoError(t, err)
	defer local.Cerrar()

	for _, g := range []*GestorBorde{a, b, local} {
		require.NoError(t, g.CrearSerie(serieReal("nodo1/humedad")))
		g.EjecutarCicloS3()
	}
	assert.Equal(t, map[string]bool{"bucket-a": true}, nubeA.bucketsUsados())
	assert.Equal(t, map[string]bool{"bucket-b": true}, nubeB.bucketsUsados())
	assert.Nil(t, local.clienteS3)
	assert.Zero(t, nubeA.subidas("nodos/"+local.nodoID)+nubeB.subidas("nodos/"+local.nodoID))
	assert.Zero(t, nubeA.subidas("nodos/"+b.nodoID)+nubeB.subidas("nodos/"+a.nodoID))
}

// plantarBloquesVencidos crea una serie con n bloques listos para migrar.
func plantarBloquesVencidos(t *testing.T, g *GestorBorde, path string, n int) (tipos.Serie, []int64) {
	t.Helper()
	serie := serieReal(path)
	serie.TiempoAlmacenamiento = int64(time.Hour)
	require.NoError(t, g.CrearSerie(serie))
	g.cache.mu.RLock()
	serie = g.cache.datos[path]
	g.cache.mu.RUnlock()
	base := time.Now().Add(-5 * time.Hour).UnixNano()
	var tiempos []int64
	for i := range n {
		tiempo := base + int64(i)*int64(time.Second)
		bloque := crearBloqueComprimidoTest(t, serie, []tipos.Medicion{{Tiempo: tiempo, Valor: 20.0}})
		plantarBloque(t, g.db, serie.SerieId, tiempo, tiempo, bloque)
		tiempos = append(tiempos, tiempo)
	}
	return serie, tiempos
}

// 49. Sin respuesta, la migración se corta; con un error de S3 para un objeto,
// sigue con los demás. El bloque que no se subió nunca se borra.
func TestNube_MigracionSegunElError(t *testing.T) {
	casos := []struct {
		nombre   string
		err      error
		intentos int
		quedan   []bool
	}{
		{"sin respuesta", fmt.Errorf("conexión rechazada"), 1, []bool{true, true, true}},
		{"error de un objeto", &smithy.GenericAPIError{Code: "InternalError"}, 3, []bool{true, false, false}},
	}
	for _, c := range casos {
		t.Run(c.nombre, func(t *testing.T) {
			nube := &s3Falso{}
			g := crearGestorBordeParaTest(t)
			g.clienteS3 = nube
			serie, tiempos := plantarBloquesVencidos(t, g, "nodo1/temp", 3)
			primera := tipos.GenerarClaveS3Datos(g.nodoID, serie.SerieId, tiempos[0], tiempos[0], seqDeBloque(t, g.db, serie.SerieId, tiempos[0], tiempos[0]))
			nube.alSubir = func(_ context.Context, clave string) error {
				if clave == primera {
					return c.err
				}
				return nil
			}
			require.NoError(t, g.migrarPorTiempoAlmacenamiento())
			assert.Equal(t, c.intentos, nube.subidas(g.nodoID+"/"))
			for i, queda := range c.quedan {
				assert.Equal(t, queda, bloquePresente(t, g.db, serie.SerieId, tiempos[i], tiempos[i]), "bloque %d", i)
			}
		})
	}
}

// Una migración larga no demora los cambios de catálogo, y si se elimina la
// serie mientras tanto, sus bloques no se vuelven a subir.
func TestNube_AvisosDuranteLaMigracion(t *testing.T) {
	nube := &s3Falso{}
	g := crearGestorBordeParaTest(t)
	g.clienteS3 = nube
	nube.listObjectsOutput = &s3.ListObjectsV2Output{}
	_, _ = plantarBloquesVencidos(t, g, "nodo1/temp", 10)
	bloques := 0
	nube.alSubir = func(_ context.Context, clave string) error {
		if strings.HasPrefix(clave, "nodos/") {
			return nil
		}
		bloques++
		switch bloques {
		case 2:
			return g.CrearSerie(serieReal("nodo1/nueva"))
		case 4:
			assert.Contains(t, nube.seriesEnCatalogo(g.nodoID), "nodo1/nueva")
			return g.EliminarSerie("nodo1/temp")
		}
		return nil
	}
	g.EjecutarCicloS3()

	assert.Equal(t, 4, bloques, "no se suben bloques de una serie eliminada")
	assert.NotContains(t, nube.seriesEnCatalogo(g.nodoID), "nodo1/temp")
	pendientes, err := g.cargarEliminacionesPendientes()
	require.NoError(t, err)
	assert.Empty(t, pendientes)
}

// Un pendiente de una serie que todavía existe (el nodo se apagó a mitad de
// EliminarSerie) no borra sus datos de S3.
func TestNube_PendienteDeSerieVigenteNoBorra(t *testing.T) {
	nube := &s3Falso{}
	nube.listObjectsOutput = &s3.ListObjectsV2Output{}
	g := crearGestorBordeParaTest(t)
	g.clienteS3 = nube
	require.NoError(t, g.CrearSerie(serieReal("nodo1/temp")))
	require.NoError(t, g.guardarEliminacionPendiente(1, "nodo1/temp"))
	require.NoError(t, g.procesarEliminacionesPendientes())
	assert.True(t, pendientePresente(t, g.db, 1))
}

type s3SinPermisoDeBucket struct{ s3Falso }

func (*s3SinPermisoDeBucket) HeadBucket(context.Context, *s3.HeadBucketInput, ...func(*s3.Options)) (*s3.HeadBucketOutput, error) {
	return nil, &smithy.GenericAPIError{Code: "Forbidden"}
}

// Una credencial limitada a objetos puede no tener permiso para HeadBucket.
func TestNube_SinPermisoDeBucketIgualSube(t *testing.T) {
	nube := &s3SinPermisoDeBucket{}
	g := crearGestorBordeParaTest(t)
	g.clienteS3 = nube
	g.configS3.Bucket = "b"
	g.EjecutarCicloS3()
	assert.Equal(t, 1, nube.subidas("nodos/"))
}
