package despachador

import (
	"crypto/md5"
	"fmt"
	"testing"
	"time"

	"github.com/sensorwave-dev/sensorwave/tipos"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Avisos de cambio de catálogo (31), sin broker.

func (m *s3Memoria) etag(id string) string {
	return fmt.Sprintf(`"%x"`, md5.Sum(m.objetos["nodos/"+id+".json"]))
}

func atender(t *testing.T, m *GestorDespachador) *avisosCatalogo {
	t.Helper()
	m.finalizado = make(chan struct{})
	avisos := nuevosAvisosCatalogo()
	fin := make(chan struct{})
	go func() { defer close(fin); m.atenderAvisos(avisos) }()
	t.Cleanup(func() { close(m.finalizado); <-fin })
	return avisos
}

func TestAvisos_DescargaSoloElAvisadoYUnaVez(t *testing.T) {
	m, almacen := gestorCatalogo(t)
	almacen.listados.Store(0)
	require.NoError(t, m.cargarCatalogoAvisado("norte", almacen.etag("norte")))
	assert.Zero(t, almacen.lecturas.Load(), "ya se tenía ese catálogo")

	subirCatalogo(t, almacen, "norte", "n/v2", 200)
	require.NoError(t, m.cargarCatalogoAvisado("norte", almacen.etag("norte")))
	assert.True(t, tieneSerie(m, "norte", "n/v2"))
	assert.True(t, tieneSerie(m, "sur", "s/v1"))
	assert.EqualValues(t, 1, almacen.lecturas.Load())
	assert.Zero(t, almacen.listados.Load())

	require.NoError(t, m.cargarNodosDesdeS3())
	assert.EqualValues(t, 1, almacen.lecturas.Load(), "la relectura no lo descarga otra vez")
	assert.True(t, tieneSerie(m, "norte", "n/v2"))

	require.NoError(t, m.cargarCatalogoAvisado("norte", ""))
	assert.EqualValues(t, 2, almacen.lecturas.Load(), "sin ETag se descarga siempre")
}

func TestAvisos_NodoNuevo(t *testing.T) {
	m, almacen := gestorCatalogo(t)
	subirCatalogo(t, almacen, "este", "e/v1", 1)
	require.NoError(t, m.cargarCatalogoAvisado("este", almacen.etag("este")))
	assert.True(t, tieneSerie(m, "este", "e/v1"))
}

// Un aviso que no corresponde a un catálogo válido no cambia nada.
func TestAvisos_Falsos(t *testing.T) {
	m, almacen := gestorCatalogo(t)
	assert.Error(t, m.cargarCatalogoAvisado("inventado", "x"))
	almacen.objetos["nodos/copia.json"] = almacen.objetos["nodos/norte.json"]
	assert.Error(t, m.cargarCatalogoAvisado("copia", "x"))
	almacen.objetos["nodos/norte.json"] = []byte("{")
	assert.Error(t, m.cargarCatalogoAvisado("norte", "x"))
	assert.Len(t, m.nodos, 2)
	assert.True(t, tieneSerie(m, "norte", "n/v1"))
}

func TestAvisos_NoPisaElDeUnComando(t *testing.T) {
	m, almacen := gestorCatalogo(t)
	m.actualizarCatalogoNodo(tipos.Nodo{NodoID: "norte", Actualizado: 300,
		Series: map[string]tipos.Serie{"n/v3": {Path: "n/v3"}}})
	subirCatalogo(t, almacen, "norte", "n/v2", 200)
	require.NoError(t, m.cargarCatalogoAvisado("norte", almacen.etag("norte")))
	assert.True(t, tieneSerie(m, "norte", "n/v3"))
	subirCatalogo(t, almacen, "norte", "n/v4", 400)
	require.NoError(t, m.cargarCatalogoAvisado("norte", almacen.etag("norte")))
	assert.True(t, tieneSerie(m, "norte", "n/v4"))
	subirCatalogo(t, almacen, "norte", "n/v5", 5) // después, vale S3 aunque la hora atrase
	require.NoError(t, m.cargarCatalogoAvisado("norte", almacen.etag("norte")))
	assert.True(t, tieneSerie(m, "norte", "n/v5"))
}

// Con S3 lento, los avisos se juntan y las consultas no esperan.
func TestAvisos_S3LentoNoFrenaYSeJuntan(t *testing.T) {
	m, almacen := gestorCatalogo(t)
	almacen.bloquear, almacen.empezo = make(chan struct{}), make(chan struct{}, 50)
	avisos := atender(t, m)
	avisos.agregar("norte", "a")
	<-almacen.empezo
	for i := range 20 {
		avisos.agregar("norte", fmt.Sprint(i))
	}
	fin := make(chan struct{})
	go func() { defer close(fin); m.ListarNodos(); m.ListarSeries("#") }()
	select {
	case <-fin:
	case <-time.After(5 * time.Second):
		t.Fatal("las consultas esperan a S3")
	}
	close(almacen.bloquear)
	require.Eventually(t, func() bool { return almacen.lecturas.Load() == 2 }, 5*time.Second, 5*time.Millisecond)
	time.Sleep(50 * time.Millisecond)
	assert.EqualValues(t, 2, almacen.lecturas.Load(), "la que estaba en curso y una más")
}

// Demasiados nodos avisados se resuelven con el listado, sin acumularlos.
func TestAvisos_DemasiadosPendientes(t *testing.T) {
	m, almacen := gestorCatalogo(t)
	avisos := nuevosAvisosCatalogo()
	for i := range maxAvisosPendientes + 5 {
		avisos.agregar(fmt.Sprint("falso", i), "x")
	}
	nodos, todos := avisos.sacar()
	assert.True(t, todos)
	assert.Empty(t, nodos)

	subirCatalogo(t, almacen, "norte", "n/v2", 200)
	atender(t, m).releerTodo()
	require.Eventually(t, func() bool { return tieneSerie(m, "norte", "n/v2") }, 5*time.Second, 5*time.Millisecond)
	assert.EqualValues(t, 1, almacen.lecturas.Load())
}

// Si S3 no responde, no se espera el límite con cada nodo avisado.
func TestAvisos_S3SinResponder(t *testing.T) {
	m, almacen := gestorCatalogo(t)
	m.limiteCatalogo = 50 * time.Millisecond
	almacen.bloquear = make(chan struct{})
	avisos := nuevosAvisosCatalogo()
	for i := range 20 {
		avisos.agregar(fmt.Sprint("nodo", i), "x")
	}
	m.finalizado = make(chan struct{})
	fin := make(chan struct{})
	go func() { defer close(fin); m.atenderAvisos(avisos) }()
	time.Sleep(400 * time.Millisecond)
	assert.EqualValues(t, 1, almacen.lecturas.Load())
	close(m.finalizado)
	<-fin
}
