package despachador_test

// Comandos de administración remotos: despachador -> MQTT (swctl) -> nodo.
// Broker mochi en proceso (el del middleware rechaza a propósito los tópicos
// swctl/ de clientes externos), nodos borde reales y un S3 en memoria.

import (
	"bytes"
	"context"
	"crypto/md5"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	mqtt "github.com/eclipse/paho.mqtt.golang"
	"github.com/google/uuid"
	mochi "github.com/mochi-mqtt/server/v2"
	"github.com/mochi-mqtt/server/v2/hooks/auth"
	"github.com/mochi-mqtt/server/v2/listeners"
	"github.com/sensorwave-dev/sensorwave/borde"
	"github.com/sensorwave-dev/sensorwave/despachador"
	"github.com/sensorwave-dev/sensorwave/sensorwaveql"
	"github.com/sensorwave-dev/sensorwave/tipos"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// ----------------------------------------------------------------- S3 en memoria

type s3Memoria struct {
	mu    sync.Mutex
	datos map[string][]byte
	gets  []string // Claves descargadas
}

// etagDe es el ETag de un objeto, entre comillas como lo devuelve S3.
func etagDe(datos []byte) string { return fmt.Sprintf(`"%x"`, md5.Sum(datos)) }

func nuevoS3() *s3Memoria { return &s3Memoria{datos: map[string][]byte{}} }

func (m *s3Memoria) HeadBucket(context.Context, *s3.HeadBucketInput, ...func(*s3.Options)) (*s3.HeadBucketOutput, error) {
	return &s3.HeadBucketOutput{}, nil
}
func (m *s3Memoria) CreateBucket(context.Context, *s3.CreateBucketInput, ...func(*s3.Options)) (*s3.CreateBucketOutput, error) {
	return &s3.CreateBucketOutput{}, nil
}
func (m *s3Memoria) ListObjectsV2(_ context.Context, in *s3.ListObjectsV2Input, _ ...func(*s3.Options)) (*s3.ListObjectsV2Output, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var claves []string
	for k := range m.datos {
		if strings.HasPrefix(k, aws.ToString(in.Prefix)) && k > aws.ToString(in.StartAfter) {
			claves = append(claves, k)
		}
	}
	sort.Strings(claves)
	out := &s3.ListObjectsV2Output{IsTruncated: aws.Bool(false)}
	for _, k := range claves {
		out.Contents = append(out.Contents, s3types.Object{Key: aws.String(k), ETag: aws.String(etagDe(m.datos[k]))})
	}
	return out, nil
}
func (m *s3Memoria) GetObject(_ context.Context, in *s3.GetObjectInput, _ ...func(*s3.Options)) (*s3.GetObjectOutput, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.gets = append(m.gets, aws.ToString(in.Key))
	d, ok := m.datos[aws.ToString(in.Key)]
	if !ok {
		return nil, &s3types.NoSuchKey{}
	}
	return &s3.GetObjectOutput{Body: io.NopCloser(bytes.NewReader(d)), ETag: aws.String(etagDe(d))}, nil
}
func (m *s3Memoria) PutObject(_ context.Context, in *s3.PutObjectInput, _ ...func(*s3.Options)) (*s3.PutObjectOutput, error) {
	d, err := io.ReadAll(in.Body)
	if err != nil {
		return nil, err
	}
	m.mu.Lock()
	m.datos[aws.ToString(in.Key)] = d
	m.mu.Unlock()
	return &s3.PutObjectOutput{ETag: aws.String(etagDe(d))}, nil
}
func (m *s3Memoria) DeleteObject(_ context.Context, in *s3.DeleteObjectInput, _ ...func(*s3.Options)) (*s3.DeleteObjectOutput, error) {
	m.mu.Lock()
	delete(m.datos, aws.ToString(in.Key))
	m.mu.Unlock()
	return &s3.DeleteObjectOutput{}, nil
}

// publicarCatalogo sube el catálogo de un nodo, como haría su ciclo de S3.
func (m *s3Memoria) publicarCatalogo(t *testing.T, g *borde.GestorBorde) {
	t.Helper()
	datos, err := json.Marshal(g.Catalogo())
	require.NoError(t, err)
	m.mu.Lock()
	m.datos["nodos/"+g.ObtenerNodoID()+".json"] = datos
	m.mu.Unlock()
}

// ------------------------------------------------------------------- entorno

type entorno struct {
	broker string
	s3     *s3Memoria
	desp   *despachador.GestorDespachador
}

func iniciarBroker(t *testing.T) string { return iniciarBrokerCon(t, 0) }

// iniciarBrokerCon limita el tamaño de los mensajes; 0 es sin límite.
func iniciarBrokerCon(t *testing.T, maxBytes uint32) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	direccion := l.Addr().String()
	l.Close()
	srv := iniciarBrokerEn(t, direccion, maxBytes)
	t.Cleanup(func() { _ = srv.Close() })
	return "tcp://" + direccion
}

// iniciarBrokerEn usa una dirección fija, para poder reiniciarlo. No lo cierra.
func iniciarBrokerEn(t *testing.T, direccion string, maxBytes uint32) *mochi.Server {
	t.Helper()
	capacidades := mochi.NewDefaultServerCapabilities()
	capacidades.MaximumPacketSize = maxBytes
	srv := mochi.New(&mochi.Options{Capabilities: capacidades, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	require.NoError(t, srv.AddHook(new(auth.AllowHook), nil))
	tcp := listeners.NewTCP(listeners.Config{ID: "tcp", Address: direccion})
	require.NoError(t, srv.AddListener(&listenerPrueba{TCP: tcp, srv: srv}))
	require.NoError(t, srv.Serve())
	return srv
}

// listenerPrueba evita un bloqueo de mochi v2.7.9 al cerrar: el listener TCP
// de mochi desconecta a los clientes con GetByListener, que toma dos veces el
// mismo RLock, y si un cliente se desconecta a la vez (Delete pide el Lock),
// Close no vuelve nunca (mochi #488). Acá se cortan las conexiones a partir
// de GetAll, que lo toma una vez. El middleware lo resuelve igual con su
// propio listener (middleware/servidor/listener_tcp_nodelay.go).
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

func nuevoNodo(t *testing.T, e *entorno, acepta, conectado bool) *borde.GestorBorde {
	t.Helper()
	g, err := borde.Crear(borde.Opciones{
		NombreDB: filepath.Join(t.TempDir(), "db"), Direccion: "localhost",
		AceptarComandosRemotos: acepta,
	})
	require.NoError(t, err)
	t.Cleanup(g.Cerrar)
	if conectado {
		require.NoError(t, g.ActivarFederacionMQTT(e.broker))
	}
	e.s3.publicarCatalogo(t, g)
	return g
}

func nuevoEntorno(t *testing.T) *entorno {
	t.Helper()
	return &entorno{broker: iniciarBroker(t), s3: nuevoS3()}
}

// iniciarDespachador crea el despachador después de los nodos, para que lea
// sus catálogos al arrancar.
func (e *entorno) iniciarDespachador(t *testing.T) *despachador.GestorDespachador {
	t.Helper()
	d, err := despachador.CrearParaPruebas(e.s3, e.broker, time.Second)
	require.NoError(t, err)
	t.Cleanup(func() { _ = d.Cerrar() })
	e.desp = d
	return d
}

func ql(t *testing.T, d *despachador.GestorDespachador, nodo, texto string) ([]sensorwaveql.Resultado, error) {
	t.Helper()
	return sensorwaveql.NuevoEjecutorDespachador(d).Ejecutar(context.Background(), texto, sensorwaveql.Opciones{Nodo: nodo})
}

func estadoQL(t *testing.T, err error) int {
	t.Helper()
	var e *sensorwaveql.Error
	require.ErrorAs(t, err, &e)
	return e.Estado
}

func rest(t *testing.T, h http.HandlerFunc, metodo, ruta string, valores map[string]string, cuerpo any) (int, string) {
	t.Helper()
	var b []byte
	if cuerpo != nil {
		var err error
		b, err = json.Marshal(cuerpo)
		require.NoError(t, err)
	}
	req := httptest.NewRequest(metodo, ruta, bytes.NewReader(b))
	for k, v := range valores {
		req.SetPathValue(k, v)
	}
	rec := httptest.NewRecorder()
	h(rec, req)
	return rec.Code, rec.Body.String()
}

// catalogoComparable quita lo que distingue a dos nodos con el mismo estado.
func catalogoComparable(c tipos.Nodo) tipos.Nodo {
	series := map[string]tipos.Serie{}
	for k, s := range c.Series {
		s.SerieId = 0
		series[k] = s
	}
	c.Series, c.NodoID, c.Actualizado = series, "", 0
	return c
}

// ------------------------------------------------------------------- tests

// Lo mismo por SensorWaveQL (nodo A) y por REST (nodo B) deja los dos nodos
// iguales, y el despachador ve el cambio sin esperar el ciclo de S3.
func TestComandosRemotos_RESTySensorWaveQLDanElMismoResultado(t *testing.T) {
	e := nuevoEntorno(t)
	a := nuevoNodo(t, e, true, true)
	b := nuevoNodo(t, e, true, true)
	d := e.iniciarDespachador(t)
	idA, idB := a.ObtenerNodoID(), b.ObtenerNodoID()

	// SensorWaveQL con USE NODE (campo nodo).
	r, err := ql(t, d, idA, `
		CREATE SERIE z1/humedad TYPE Real COMPRESSION Xor TAGS zona=norte STORAGE_TIME 7d;
		CREATE RULE riego NAME 'Riego' WHEN AVG(z1/humedad) < 40 WINDOW 10m THEN PUBLICAR_MQTT 'z1/riego' WITH comando=encender;
		ALTER RULE riego WHEN LAST(z1/humedad) < 35 WINDOW 5m THEN LOG 'seco';
		DISABLE RULE riego;
		CREATE RULE alarma WHEN COUNT(z1/humedad) > 100 WINDOW 1h THEN LOG 'x';
		DROP RULE alarma;
		CREATE SERIE z1/borrar TYPE Integer;
		DROP SERIE z1/borrar;
		DISABLE RULES;
		SET TAGS nombre=huerta, zona=norte`)
	require.NoError(t, err)
	require.Len(t, r, 10)
	assert.Equal(t, fmt.Sprintf("[%s] Serie 'z1/humedad' creada", idA), r[0].Mensaje)

	// REST, con los handlers del despachador.
	nodoB := map[string]string{"nodoID": idB}
	pasos := []struct {
		h      http.HandlerFunc
		metodo string
		extra  map[string]string
		cuerpo any
	}{
		{despachador.HandlerCrearSerieEnNodo(d), http.MethodPost, nil, map[string]any{
			"path": "z1/humedad", "tipo": "Real", "compresion_bytes": "Xor", "tags": map[string]string{"zona": "norte"},
			"tiempo_almacenamiento": int64(7 * 24 * time.Hour)}},
		{despachador.HandlerCrearReglaEnNodo(d), http.MethodPost, nil, tipos.Regla{ID: "riego", Nombre: "Riego", Logica: "AND",
			Condiciones: []tipos.Condicion{{Path: "z1/humedad", VentanaT: "10m", Agregacion: "promedio", Operador: "<", Valor: 40}},
			Acciones:    []tipos.Accion{{Tipo: "publicar_mqtt", Destino: "z1/riego", Parametros: map[string]string{"comando": "encender"}}}}},
		{despachador.HandlerActualizarReglaEnNodo(d), http.MethodPut, map[string]string{"id": "riego"}, tipos.Regla{Logica: "AND",
			Condiciones: []tipos.Condicion{{Path: "z1/humedad", VentanaT: "5m", Operador: "<", Valor: 35}},
			Acciones:    []tipos.Accion{{Tipo: "log", Destino: "seco", Parametros: map[string]string{}}}}},
		{despachador.HandlerHabilitarReglaEnNodo(d), http.MethodPut, map[string]string{"id": "riego"}, map[string]bool{"activa": false}},
		{despachador.HandlerCrearReglaEnNodo(d), http.MethodPost, nil, tipos.Regla{ID: "alarma", Nombre: "alarma", Logica: "AND",
			Condiciones: []tipos.Condicion{{Path: "z1/humedad", VentanaT: "1h", Agregacion: "count", Operador: ">", Valor: 100}},
			Acciones:    []tipos.Accion{{Tipo: "log", Destino: "x"}}}},
		{despachador.HandlerEliminarReglaEnNodo(d), http.MethodDelete, map[string]string{"id": "alarma"}, nil},
		{despachador.HandlerCrearSerieEnNodo(d), http.MethodPost, nil, map[string]any{"path": "z1/borrar", "tipo": "Integer"}},
		{despachador.HandlerEliminarSerieEnNodo(d), http.MethodDelete, map[string]string{"path": "z1/borrar"}, nil},
		{despachador.HandlerHabilitarMotorEnNodo(d), http.MethodPut, nil, map[string]bool{"habilitado": false}},
		{despachador.HandlerActualizarTagsNodo(d), http.MethodPut, nil, map[string]string{"nombre": "huerta", "zona": "norte"}},
	}
	for i, p := range pasos {
		valores := map[string]string{"nodoID": idB}
		for k, v := range p.extra {
			valores[k] = v
		}
		codigo, cuerpo := rest(t, p.h, p.metodo, "/", valores, p.cuerpo)
		require.Equal(t, http.StatusOK, codigo, "paso %d: %s", i, cuerpo)
	}
	_ = nodoB

	assert.Equal(t, catalogoComparable(a.Catalogo()), catalogoComparable(b.Catalogo()))
	regla, err := a.ObtenerRegla("riego")
	require.NoError(t, err)
	assert.False(t, regla.Activa, "ALTER RULE conserva si está habilitada")
	assert.Equal(t, int64(35), regla.Condiciones[0].Valor, "el entero sigue siendo entero después de MQTT")
	assert.False(t, a.ObtenerEstadoMotorReglas().Habilitado)

	// El despachador ya ve los cambios, sin esperar a S3...
	r, err = ql(t, d, idA, "LIST RULES; SHOW TAGS; STATUS")
	require.NoError(t, err)
	require.Len(t, r[0].Filas, 1)
	assert.Equal(t, []any{idA, "riego", "Riego", false, "LAST(z1/humedad) < 35 WINDOW 5m", "LOG 'seco'"}, r[0].Filas[0])
	assert.Contains(t, r[0].Advertencias[0], "deshabilitado")
	assert.Equal(t, [][]any{{"nombre", "huerta"}, {"zona", "norte"}}, r[1].Filas)

	// ...y releer S3, que todavía tiene el catálogo viejo, no lo pisa.
	require.NoError(t, d.RecargarNodos())
	nodo, _ := d.ObtenerNodo(idA)
	assert.Len(t, nodo.Reglas, 1)
	assert.Equal(t, "huerta", nodo.Tags["nombre"])
}

func TestComandosRemotos_Errores(t *testing.T) {
	e := nuevoEntorno(t)
	g := nuevoNodo(t, e, true, true)
	d := e.iniciarDespachador(t)
	id := g.ObtenerNodoID()

	_, err := ql(t, d, id, "CREATE RULE r WHEN LAST(a/b) > 1 WINDOW 1m THEN LOG 'x'")
	require.NoError(t, err)

	casos := []struct {
		nodo, texto string
		estado      int
	}{
		{id, "CREATE RULE r WHEN LAST(a/b) > 1 WINDOW 1m THEN LOG 'x'", http.StatusConflict},
		{id, "ALTER RULE nadie WHEN LAST(a/b) > 1 WINDOW 1m THEN LOG 'x'", http.StatusNotFound},
		{id, "DROP SERIE no/existe", http.StatusNotFound},
		{id, "CREATE RULE v WHEN LAST(a/b) > 1 WINDOW 1m THEN LOG '{x}'", http.StatusBadRequest},
		{id, "INSERT INTO a/b VALUES (1)", http.StatusBadRequest},
		{"", "CREATE SERIE a/b TYPE Real", http.StatusBadRequest},
		{"", "INSERT INTO a/b VALUES (1)", http.StatusBadRequest},
		{"no-existe", "STATUS", http.StatusNotFound},
	}
	for _, c := range casos {
		_, err := ql(t, d, c.nodo, c.texto)
		require.Error(t, err, c.texto)
		assert.Equal(t, c.estado, estadoQL(t, err), "%s: %v", c.texto, err)
	}

	// Por REST, los mismos códigos.
	codigo, _ := rest(t, despachador.HandlerCrearReglaEnNodo(d), http.MethodPost, "/", map[string]string{"nodoID": id},
		tipos.Regla{ID: "r", Condiciones: []tipos.Condicion{{Path: "a/b", VentanaT: "1m", Operador: ">", Valor: 1}}, Acciones: []tipos.Accion{{Tipo: "log", Destino: "x"}}})
	assert.Equal(t, http.StatusConflict, codigo)
	codigo, _ = rest(t, despachador.HandlerEliminarReglaEnNodo(d), http.MethodDelete, "/", map[string]string{"nodoID": "no-existe", "id": "r"}, nil)
	assert.Equal(t, http.StatusNotFound, codigo)
	codigo, _ = rest(t, despachador.HandlerCrearSerieEnNodo(d), http.MethodPost, "/", map[string]string{"nodoID": id}, map[string]string{"path": "a/b", "tipo": "Decimal"})
	assert.Equal(t, http.StatusBadRequest, codigo)
}

func TestComandosRemotos_NodoQueNoAceptaLosRechaza(t *testing.T) {
	e := nuevoEntorno(t)
	g := nuevoNodo(t, e, false, true)
	d := e.iniciarDespachador(t)

	_, err := ql(t, d, g.ObtenerNodoID(), "CREATE SERIE a/b TYPE Real")
	require.Error(t, err)
	assert.Equal(t, http.StatusForbidden, estadoQL(t, err))
	assert.Contains(t, err.Error(), "no acepta comandos remotos")
	_, err = g.ObtenerSeries("a/b")
	assert.Error(t, err, "no se creó")

	// Las consultas siguen funcionando.
	_, err = ql(t, d, g.ObtenerNodoID(), "LIST SERIES; STATUS")
	assert.NoError(t, err)
}

func TestComandosRemotos_NodoDesconectadoDaEstadoDesconocido(t *testing.T) {
	defer despachador.FijarTimeoutComandoMinimo(300 * time.Millisecond)()
	e := nuevoEntorno(t)
	g := nuevoNodo(t, e, true, false) // en el catálogo, sin conexión al broker
	e.iniciarDespachador(t)
	d, err := despachador.CrearParaPruebas(e.s3, e.broker, 100*time.Millisecond)
	require.NoError(t, err)
	defer d.Cerrar()

	inicio := time.Now()
	_, err = ql(t, d, g.ObtenerNodoID(), "CREATE SERIE a/b TYPE Real")
	require.Error(t, err)
	assert.Equal(t, http.StatusServiceUnavailable, estadoQL(t, err))
	assert.Contains(t, err.Error(), "estado desconocido")
	assert.Contains(t, err.Error(), "LIST RULES / LIST SERIES")
	assert.Less(t, time.Since(inicio), 3*time.Second)
}

// clientePrueba publica comandos a mano, como un despachador, y junta las
// respuestas de una réplica.
type clientePrueba struct {
	cliente    mqtt.Client
	replica    string
	mu         sync.Mutex
	respuestas map[string][]tipos.RespuestaControlComando
}

func nuevoClientePrueba(t *testing.T, broker string) *clientePrueba {
	t.Helper()
	c := &clientePrueba{replica: "prueba-" + uuid.NewString(), respuestas: map[string][]tipos.RespuestaControlComando{}}
	c.cliente = mqtt.NewClient(mqtt.NewClientOptions().AddBroker(broker).SetClientID(c.replica))
	tok := c.cliente.Connect()
	require.True(t, tok.WaitTimeout(5*time.Second) && tok.Error() == nil)
	tok = c.cliente.Subscribe(tipos.ConstruirTopicoComandosDespachador(c.replica), 1, func(_ mqtt.Client, m mqtt.Message) {
		var r tipos.RespuestaControlComando
		if json.Unmarshal(m.Payload(), &r) == nil {
			c.mu.Lock()
			c.respuestas[r.IDComando] = append(c.respuestas[r.IDComando], r)
			c.mu.Unlock()
		}
	})
	require.True(t, tok.WaitTimeout(5*time.Second) && tok.Error() == nil)
	t.Cleanup(func() { c.cliente.Disconnect(100) })
	return c
}

func (c *clientePrueba) enviar(t *testing.T, nodo string, s tipos.SolicitudControlComando) {
	t.Helper()
	s.IDNodo, s.IDDespachador = nodo, c.replica
	datos, err := json.Marshal(s)
	require.NoError(t, err)
	tok := c.cliente.Publish(tipos.ConstruirTopicoComandoSolicitud(nodo, s.IDComando), 1, false, datos)
	require.True(t, tok.WaitTimeout(5*time.Second) && tok.Error() == nil)
}

func (c *clientePrueba) recibidas(id string) []tipos.RespuestaControlComando {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]tipos.RespuestaControlComando(nil), c.respuestas[id]...)
}

// La sesión MQTT del nodo es persistente: el broker puede entregarle tarde un
// comando que el despachador ya dio por desconocido. Vencido, no se ejecuta.
func TestComandosRemotos_ComandoVencidoNoSeEjecuta(t *testing.T) {
	e := nuevoEntorno(t)
	g := nuevoNodo(t, e, true, true)
	c := nuevoClientePrueba(t, e.broker)

	vencido := tipos.SolicitudControlComando{
		IDComando: uuid.NewString(), Operacion: tipos.ComandoCrearSerie,
		VenceUnixNano: time.Now().Add(-time.Second).UnixNano(),
		Argumentos:    tipos.ArgumentosComando{Serie: &tipos.Serie{Path: "tarde/serie", TipoDatos: tipos.Real}},
	}
	c.enviar(t, g.ObtenerNodoID(), vencido)

	vigente := vencido
	vigente.IDComando = uuid.NewString()
	vigente.VenceUnixNano = time.Now().Add(5 * time.Second).UnixNano()
	vigente.Argumentos.Serie = &tipos.Serie{Path: "a/tiempo", TipoDatos: tipos.Real}
	c.enviar(t, g.ObtenerNodoID(), vigente)

	require.Eventually(t, func() bool { return len(c.recibidas(vigente.IDComando)) == 1 }, 5*time.Second, 10*time.Millisecond)
	_, err := g.ObtenerSeries("tarde/serie")
	assert.Error(t, err, "el comando vencido no se ejecutó")
	assert.Empty(t, c.recibidas(vencido.IDComando), "ni se respondió")
	_, err = g.ObtenerSeries("a/tiempo")
	assert.NoError(t, err)
}

// QoS 1 puede entregar dos veces el mismo comando: se ejecuta una vez y el
// duplicado recibe la misma respuesta (no un 409 por la regla repetida).
func TestComandosRemotos_DuplicadoSeEjecutaUnaVez(t *testing.T) {
	e := nuevoEntorno(t)
	g := nuevoNodo(t, e, true, true)
	c := nuevoClientePrueba(t, e.broker)

	comando := tipos.SolicitudControlComando{
		IDComando: uuid.NewString(), Operacion: tipos.ComandoCrearRegla,
		VenceUnixNano: time.Now().Add(5 * time.Second).UnixNano(),
		Argumentos: tipos.ArgumentosComando{Regla: &tipos.Regla{ID: "dup", Logica: "AND",
			Condiciones: []tipos.Condicion{{Path: "a/b", VentanaT: "1m", Operador: ">", Valor: 1}},
			Acciones:    []tipos.Accion{{Tipo: "log", Destino: "x"}}}},
	}
	c.enviar(t, g.ObtenerNodoID(), comando)
	require.Eventually(t, func() bool { return len(c.recibidas(comando.IDComando)) == 1 }, 5*time.Second, 10*time.Millisecond)
	c.enviar(t, g.ObtenerNodoID(), comando)
	require.Eventually(t, func() bool { return len(c.recibidas(comando.IDComando)) == 2 }, 5*time.Second, 10*time.Millisecond)

	r := c.recibidas(comando.IDComando)
	assert.True(t, r[0].Exito)
	assert.Equal(t, r[0], r[1], "el duplicado recibe la misma respuesta")
	assert.Len(t, g.ListarReglas(), 1)
}

// Dos réplicas del despachador mandan comandos a la vez: cada una recibe solo
// las respuestas a los suyos.
func TestComandosRemotos_DosReplicasNoSeCruzan(t *testing.T) {
	e := nuevoEntorno(t)
	g := nuevoNodo(t, e, true, true)
	d1 := e.iniciarDespachador(t)
	d2, err := despachador.CrearParaPruebas(e.s3, e.broker, time.Second)
	require.NoError(t, err)
	defer d2.Cerrar()
	require.NotEqual(t, d1.IDReplica(), d2.IDReplica())

	var wg sync.WaitGroup
	errores := make(chan error, 20)
	for i := 0; i < 10; i++ {
		for j, d := range []*despachador.GestorDespachador{d1, d2} {
			wg.Add(1)
			go func(i, j int, d *despachador.GestorDespachador) {
				defer wg.Done()
				path := fmt.Sprintf("r%d/s%d", j, i)
				r, err := d.CrearSerieEnNodo(context.Background(), g.ObtenerNodoID(), tipos.Serie{Path: path, TipoDatos: tipos.Real})
				if err == nil && !strings.Contains(r.Mensaje, path) {
					err = fmt.Errorf("respuesta cruzada: pedí %s y recibí %q", path, r.Mensaje)
				}
				errores <- err
			}(i, j, d)
		}
	}
	wg.Wait()
	close(errores)
	for err := range errores {
		assert.NoError(t, err)
	}
	series, _ := g.ListarSeries()
	assert.Len(t, series, 20)
}

func TestHandlerQL_Despachador(t *testing.T) {
	e := nuevoEntorno(t)
	g := nuevoNodo(t, e, true, true)
	d := e.iniciarDespachador(t)
	h := sensorwaveql.Handler(sensorwaveql.NuevoEjecutorDespachador(d))

	llamar := func(cuerpo string) (int, sensorwaveql.RespuestaQL) {
		rec := httptest.NewRecorder()
		h(rec, httptest.NewRequest(http.MethodPost, "/api/ql", strings.NewReader(cuerpo)))
		var r sensorwaveql.RespuestaQL
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &r))
		return rec.Code, r
	}
	codigo, r := llamar(fmt.Sprintf(`{"consulta": "CREATE SERIE a/b TYPE Real; LIST SERIES", "nodo": %q}`, g.ObtenerNodoID()))
	require.Equal(t, http.StatusOK, codigo, r.Error)
	assert.Equal(t, g.ObtenerNodoID(), r.Resultados[1].Filas[0][0])

	codigo, r = llamar(`{"consulta": "LIST NODES"}`)
	require.Equal(t, http.StatusOK, codigo, r.Error)
	assert.Len(t, r.Resultados[0].Filas, 1)

	codigo, r = llamar(`{"consulta": "DROP SERIE a/b"}`)
	assert.Equal(t, http.StatusBadRequest, codigo)
	assert.Contains(t, r.Error, "USE NODE")
}
