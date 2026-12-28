package despachador

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sensorwave-dev/sensorwave/tipos"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Relectura del catálogo de los nodos (62, N21).

// subirCatalogo guarda nodos/<id>.json con una serie y la hora del nodo.
func subirCatalogo(t *testing.T, almacen *s3Memoria, id, serie string, hora int64) {
	t.Helper()
	datos, err := json.Marshal(tipos.Nodo{NodoID: id, Actualizado: hora,
		Series: map[string]tipos.Serie{serie: {Path: serie, SerieId: 1}}})
	require.NoError(t, err)
	almacen.objetos["nodos/"+id+".json"] = datos
}

func gestorCatalogo(t *testing.T) (*GestorDespachador, *s3Memoria) {
	t.Helper()
	almacen := &s3Memoria{fallaGet: map[string]error{}}
	m := gestorLimites(0, almacen)
	m.nodos = map[string]*tipos.Nodo{}
	subirCatalogo(t, almacen, "norte", "n/v1", 100)
	subirCatalogo(t, almacen, "sur", "s/v1", 100)
	require.NoError(t, m.cargarNodosDesdeS3())
	require.EqualValues(t, 2, almacen.lecturas.Swap(0))
	return m, almacen
}

func tieneSerie(m *GestorDespachador, nodo, serie string) bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	n, ok := m.nodos[nodo]
	if !ok {
		return false
	}
	_, ok = n.Series[serie]
	return ok
}

func TestCatalogo_DescargaSoloLoQueCambio(t *testing.T) {
	m, almacen := gestorCatalogo(t)

	require.NoError(t, m.cargarNodosDesdeS3())
	assert.Zero(t, almacen.lecturas.Swap(0), "nada cambió")
	assert.True(t, tieneSerie(m, "norte", "n/v1") && tieneSerie(m, "sur", "s/v1"))

	subirCatalogo(t, almacen, "norte", "n/v2", 200)
	require.NoError(t, m.cargarNodosDesdeS3())
	assert.EqualValues(t, 1, almacen.lecturas.Swap(0))
	assert.True(t, tieneSerie(m, "norte", "n/v2") && tieneSerie(m, "sur", "s/v1"))

	// Si S3 no informa el ETag, no se sabe si cambió: se descarga siempre.
	almacen.sinETag = true
	for range 2 {
		require.NoError(t, m.cargarNodosDesdeS3())
		assert.EqualValues(t, 2, almacen.lecturas.Swap(0))
	}

	delete(almacen.objetos, "nodos/sur.json")
	require.NoError(t, m.cargarNodosDesdeS3())
	assert.Len(t, m.nodos, 1, "sin su archivo, el nodo deja de estar")
}

func TestCatalogo_SiFallaConservaElAnterior(t *testing.T) {
	const clave = "nodos/norte.json"
	for caso, romper := range map[string]func(*s3Memoria){
		"descarga":   func(a *s3Memoria) { a.fallaGet[clave] = assert.AnError },
		"JSON":       func(a *s3Memoria) { a.objetos[clave] = []byte("{") },
		"sin nodo":   func(a *s3Memoria) { a.objetos[clave] = []byte("{}") },
		"S3 colgado": func(a *s3Memoria) { a.bloquear = make(chan struct{}) },
	} {
		t.Run(caso, func(t *testing.T) {
			m, almacen := gestorCatalogo(t)
			m.limiteCatalogo = 50 * time.Millisecond
			subirCatalogo(t, almacen, "norte", "n/v2", 200)
			subirCatalogo(t, almacen, "sur", "s/v2", 200)
			romper(almacen)

			fin := make(chan struct{})
			go func() { defer close(fin); _ = m.cargarNodosDesdeS3() }()
			select {
			case <-fin:
			case <-time.After(5 * time.Second):
				t.Fatal("la relectura no termina")
			}
			assert.True(t, tieneSerie(m, "norte", "n/v1"), "sigue con lo último que se leyó")
			assert.Len(t, m.nodos, 2)
			if caso == "S3 colgado" {
				assert.EqualValues(t, 1, almacen.lecturas.Load(), "no espera el límite por cada nodo")
			} else {
				assert.True(t, tieneSerie(m, "sur", "s/v2"), "los demás se actualizan")
			}

			// En la vuelta siguiente se reintenta.
			delete(almacen.fallaGet, clave)
			almacen.bloquear = nil
			subirCatalogo(t, almacen, "norte", "n/v2", 200)
			require.NoError(t, m.cargarNodosDesdeS3())
			assert.True(t, tieneSerie(m, "norte", "n/v2") && tieneSerie(m, "sur", "s/v2"))
		})
	}
}

// Mientras se lee de S3 las consultas siguen, y un comando que responde en ese
// momento no se pierde.
func TestCatalogo_NoFrenaLasConsultas(t *testing.T) {
	m, almacen := gestorCatalogo(t)
	subirCatalogo(t, almacen, "norte", "n/v2", 200)
	almacen.bloquear, almacen.empezo = make(chan struct{}), make(chan struct{}, 10)
	recarga := make(chan error, 1)
	go func() { recarga <- m.cargarNodosDesdeS3() }()
	<-almacen.empezo // la descarga está en curso

	fin := make(chan struct{})
	go func() {
		defer close(fin)
		assert.Len(t, m.ListarNodos(), 2)
		_, err := m.ConsultarRango(context.Background(), "n/v1", time.Unix(0, 0), time.Unix(0, 10))
		assert.NoError(t, err)
		m.actualizarCatalogoNodo(tipos.Nodo{NodoID: "norte", Actualizado: 300,
			Series: map[string]tipos.Serie{"n/v3": {Path: "n/v3"}}})
	}()
	select {
	case <-fin:
	case <-time.After(5 * time.Second):
		t.Error("las consultas esperan a S3")
	}
	close(almacen.bloquear)
	require.NoError(t, <-recarga)
	<-fin
	assert.True(t, tieneSerie(m, "norte", "n/v3"), "el del comando (300) es más nuevo que el de S3 (200)")

	require.NoError(t, m.cargarNodosDesdeS3())
	assert.True(t, tieneSerie(m, "norte", "n/v3"), "y se conserva en la vuelta siguiente")
	subirCatalogo(t, almacen, "norte", "n/viejo", 250) // una subida anterior al comando, que llega tarde
	require.NoError(t, m.cargarNodosDesdeS3())
	assert.True(t, tieneSerie(m, "norte", "n/v3"))
	subirCatalogo(t, almacen, "norte", "n/v4", 400)
	require.NoError(t, m.cargarNodosDesdeS3())
	assert.True(t, tieneSerie(m, "norte", "n/v4"))
}

// Un nodo sin reloj propio arranca con la hora atrasada: lo último que subió a
// S3 vale igual, aunque su hora sea menor.
func TestCatalogo_NodoConLaHoraAtrasada(t *testing.T) {
	m, almacen := gestorCatalogo(t)
	subirCatalogo(t, almacen, "norte", "n/v2", 5)
	require.NoError(t, m.cargarNodosDesdeS3())
	assert.True(t, tieneSerie(m, "norte", "n/v2"))
}

// Con el cliente real de S3 y un servidor local: el ETag llega en el listado, y
// un servidor que no contesta corta la vuelta en la primera descarga.
func TestCatalogo_ClienteS3Real(t *testing.T) {
	var version, descargas atomic.Int64
	var colgado atomic.Bool
	version.Store(1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Has("list-type") {
			w.Header().Set("Content-Type", "application/xml")
			fmt.Fprint(w, `<?xml version="1.0"?><ListBucketResult><IsTruncated>false</IsTruncated>`)
			for _, id := range []string{"norte", "sur"} {
				fmt.Fprintf(w, `<Contents><Key>nodos/%s.json</Key><ETag>&quot;v%d&quot;</ETag></Contents>`, id, version.Load())
			}
			fmt.Fprint(w, `</ListBucketResult>`)
			return
		}
		descargas.Add(1)
		if colgado.Load() {
			<-r.Context().Done()
			return
		}
		id := strings.TrimSuffix(r.URL.Path[strings.LastIndex(r.URL.Path, "/")+1:], ".json")
		_ = json.NewEncoder(w).Encode(tipos.Nodo{NodoID: id})
	}))
	defer srv.Close()
	cliente, err := tipos.CrearClienteS3(tipos.ConfiguracionS3{
		Endpoint: srv.URL, AccessKeyID: "prueba", SecretAccessKey: "prueba", Bucket: "prueba", Region: "auto"})
	require.NoError(t, err)
	m := &GestorDespachador{s3: cliente, config: tipos.ConfiguracionS3{Bucket: "prueba"}, limiteCatalogo: 5 * time.Second}

	require.NoError(t, m.cargarNodosDesdeS3())
	assert.Len(t, m.nodos, 2)
	assert.EqualValues(t, 2, descargas.Swap(0))
	require.NoError(t, m.cargarNodosDesdeS3())
	assert.Zero(t, descargas.Swap(0))

	version.Store(2)
	colgado.Store(true)
	m.limiteCatalogo = 200 * time.Millisecond
	require.NoError(t, m.cargarNodosDesdeS3())
	assert.EqualValues(t, 1, descargas.Swap(0))
	assert.Len(t, m.nodos, 2)

	colgado.Store(false)
	m.limiteCatalogo = 5 * time.Second
	require.NoError(t, m.cargarNodosDesdeS3())
	assert.EqualValues(t, 2, descargas.Swap(0))
}
