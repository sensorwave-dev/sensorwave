package despachador

import (
	"context"
	"errors"
	"fmt"
	"log"
	"strings"
	"sync"

	"github.com/sensorwave-dev/sensorwave/tipos"
)

// Avisos de los nodos: qué catálogos cambiaron en S3. Aceleran la relectura
// periódica, que sigue por si alguno se pierde.

// maxAvisosPendientes acota la memoria: con más nodos por leer, conviene releer
// el listado, que además descarta los que no existen.
const maxAvisosPendientes = 1000

// avisosCatalogo junta los avisos hasta que se atienden: varios del mismo nodo
// son una sola descarga. Agregar no espera, porque lo llama el callback de MQTT.
type avisosCatalogo struct {
	mu    sync.Mutex
	nodos map[string]string // idNodo -> ETag del último aviso
	todos bool              // Releer todos
	señal chan struct{}     // De un lugar: hay algo por atender
}

func nuevosAvisosCatalogo() *avisosCatalogo {
	return &avisosCatalogo{nodos: make(map[string]string), señal: make(chan struct{}, 1)}
}

func (a *avisosCatalogo) agregar(idNodo, etag string) {
	a.mu.Lock()
	if !a.todos {
		a.nodos[idNodo] = etag
		if len(a.nodos) > maxAvisosPendientes {
			a.todos = true
			clear(a.nodos)
		}
	}
	a.mu.Unlock()
	a.señalar()
}

func (a *avisosCatalogo) releerTodo() {
	a.mu.Lock()
	a.todos = true
	clear(a.nodos)
	a.mu.Unlock()
	a.señalar()
}

func (a *avisosCatalogo) señalar() {
	select {
	case a.señal <- struct{}{}:
	default:
	}
}

func (a *avisosCatalogo) sacar() (nodos map[string]string, todos bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	nodos, todos = a.nodos, a.todos
	a.nodos, a.todos = make(map[string]string), false
	return nodos, todos
}

// atenderAvisos relee los catálogos avisados, de a uno y sin frenar las
// consultas, hasta que se cierra el despachador.
func (m *GestorDespachador) atenderAvisos(avisos *avisosCatalogo) {
	for {
		select {
		case <-m.finalizado:
			return
		case <-avisos.señal:
		}
		nodos, todos := avisos.sacar()
		if todos {
			if err := m.cargarNodosDesdeS3(); err != nil {
				log.Printf("Error al cargar nodos desde S3: %v", err)
			}
			continue
		}
		for id, etag := range nodos {
			err := m.cargarCatalogoAvisado(id, etag)
			if err == nil {
				continue
			}
			log.Printf("Error leyendo el catálogo avisado por el nodo %s: %v", id, err)
			if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
				break // S3 no responde: el resto queda para la relectura periódica
			}
		}
	}
}

// cargarCatalogoAvisado descarga el catálogo de un nodo, salvo que ya se haya
// leído el que dice el aviso.
func (m *GestorDespachador) cargarCatalogoAvisado(id, etag string) error {
	m.muCatalogo.Lock()
	defer m.muCatalogo.Unlock()

	clave := "nodos/" + id + ".json"
	etag = normalizarETag(etag)
	if etag != "" && m.catalogos[clave].etag == etag {
		return nil
	}
	nodo, leido, err := m.descargarCatalogo(clave)
	if err != nil {
		return err
	}
	if nodo.NodoID != id {
		return fmt.Errorf("el catálogo es de otro nodo: %s", nodo.NodoID)
	}
	if m.catalogos == nil {
		m.catalogos = make(map[string]catalogoLeido)
	}
	// El ETag es el de lo descargado, que puede ser más nuevo que el del aviso.
	m.catalogos[clave] = catalogoLeido{etag: leido, nodoID: id}

	m.mu.Lock()
	defer m.mu.Unlock()
	if m.reemplaza(nodo) {
		m.nodos[id] = nodo
		delete(m.deComando, id)
	}
	return nil
}

// reemplaza dice si un catálogo recién leído de S3 vale más que el que se tiene.
// Entre dos de S3 vale el último, sin mirar la hora del nodo, que puede estar
// atrasada. El que llegó con un comando puede ser más nuevo que el que el nodo
// subió hasta ahora. Se llama con mu tomado.
func (m *GestorDespachador) reemplaza(nuevo *tipos.Nodo) bool {
	actual, existe := m.nodos[nuevo.NodoID]
	return !existe || !m.deComando[nuevo.NodoID] || actual.Actualizado <= nuevo.Actualizado
}

// normalizarETag quita las comillas y la marca W/, que pueden cambiar entre el
// listado, la subida y la descarga del mismo objeto.
func normalizarETag(etag string) string {
	return strings.Trim(strings.TrimPrefix(etag, "W/"), `"`)
}
