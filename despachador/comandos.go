package despachador

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"strings"
	"time"

	"github.com/sensorwave-dev/sensorwave/internal/opciones"
	"github.com/sensorwave-dev/sensorwave/tipos"
)

// ============================================================================
// ADMINISTRACIÓN DE UN NODO DESDE LA NUBE
// ============================================================================
//
// Cada método envía un comando tipado a un nodo por el plano de control MQTT
// y espera su respuesta. Son los mismos métodos que usan los handlers REST
// (HandlerCrearSerieEnNodo, ...) y SensorWaveQL con USE NODE.
//
// Semántica: el comando es sincrónico y tiene un vencimiento. Si el nodo
// responde a tiempo, el resultado es el mismo que daría el nodo por su propia
// API. Si no responde, el error es ErrEstadoDesconocido: el comando se aplicó
// a lo sumo una vez, y el estado se verifica con LIST RULES / LIST SERIES.
// El nodo decide si acepta comandos (borde.Opciones.AceptarComandosRemotos).

var (
	// ErrNodoNoEncontrado: el nodo no está en el catálogo del despachador.
	ErrNodoNoEncontrado = errors.New("nodo no encontrado")

	// ErrEstadoDesconocido: el nodo no respondió dentro del plazo.
	ErrEstadoDesconocido = errors.New("estado desconocido")

	// ErrSerieNoEncontrada: ninguna serie del catálogo coincide con el path o
	// el patrón de una consulta. El texto queda "serie 'x' no encontrada".
	ErrSerieNoEncontrada = errors.New("no encontrada")

	// ErrComandosNoDisponibles: el despachador no tiene un cliente que pueda
	// enviar comandos (por ejemplo, un cliente de prueba).
	ErrComandosNoDisponibles = errors.New("el despachador no puede enviar comandos a los nodos")
)

// ErrorComando es un rechazo del nodo. Estado es el código HTTP que habría
// dado el nodo por su propia API (400, 403, 404, 409 o 500).
type ErrorComando struct {
	Nodo    string
	Estado  int
	Mensaje string
}

func (e *ErrorComando) Error() string {
	return fmt.Sprintf("el nodo %s rechazó el comando: %s", e.Nodo, e.Mensaje)
}

// errorValidacionComando: los argumentos no son válidos y el comando no se envió.
type errorValidacionComando struct{ mensaje string }

func (e errorValidacionComando) Error() string { return e.mensaje }

// EstadoHTTPErrorComando clasifica un error de los métodos …EnNodo:
// 400 si los argumentos no son válidos, 404 si el nodo no existe, 503 si el
// nodo no respondió (estado desconocido) y, si el nodo rechazó el comando, el
// código que dio el nodo.
func EstadoHTTPErrorComando(err error) int {
	var rechazo *ErrorComando
	var validacion errorValidacionComando
	switch {
	case errors.As(err, &rechazo):
		return rechazo.Estado
	case errors.As(err, &validacion):
		return http.StatusBadRequest
	case errors.Is(err, ErrNodoNoEncontrado):
		return http.StatusNotFound
	case errors.Is(err, ErrEstadoDesconocido):
		return http.StatusServiceUnavailable
	case errors.Is(err, ErrComandosNoDisponibles):
		return http.StatusNotImplemented
	default:
		return http.StatusInternalServerError
	}
}

// ResultadoComandoNodo es la respuesta de un nodo a un comando aplicado.
type ResultadoComandoNodo struct {
	Nodo         string   `json:"nodo"`
	Mensaje      string   `json:"mensaje"`
	Advertencias []string `json:"advertencias,omitempty"`
}

// ejecutorComandos lo implementa el cliente MQTT del despachador. Es una
// interfaz aparte de clienteBorde para no exigirla a los clientes de prueba
// que solo consultan.
type ejecutorComandos interface {
	EjecutarComando(ctx context.Context, solicitud tipos.SolicitudControlComando) (*tipos.RespuestaControlComando, error)
}

// timeoutComandoMinimo evita que un TimeoutBorde corto para consultas deje sin
// tiempo a un comando (crear una serie escribe en el disco del nodo). Es
// variable para que los tests no esperen.
var timeoutComandoMinimo = 10 * time.Second

func (m *GestorDespachador) timeoutComando() time.Duration {
	return max(m.timeoutBordeEfectivo(), timeoutComandoMinimo)
}

// ExisteNodo indica si el nodo está en el catálogo del despachador.
func (m *GestorDespachador) ExisteNodo(nodoID string) bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	_, ok := m.nodos[nodoID]
	return ok
}

// ObtenerNodo devuelve una copia del catálogo de un nodo.
func (m *GestorDespachador) ObtenerNodo(nodoID string) (tipos.Nodo, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	nodo, ok := m.nodos[nodoID]
	if !ok {
		return tipos.Nodo{}, false
	}
	copia := *nodo
	copia.Series = maps.Clone(nodo.Series)
	copia.Tags = maps.Clone(nodo.Tags)
	copia.Reglas = append([]tipos.Regla(nil), nodo.Reglas...)
	return copia, true
}

func (m *GestorDespachador) ejecutarComandoEnNodo(ctx context.Context, nodoID string, operacion tipos.OperacionComando, args tipos.ArgumentosComando) (ResultadoComandoNodo, error) {
	if nodoID == "" {
		return ResultadoComandoNodo{}, errorValidacionComando{"se requiere el nodo destino"}
	}
	if !m.ExisteNodo(nodoID) {
		return ResultadoComandoNodo{}, fmt.Errorf("%w: %s", ErrNodoNoEncontrado, nodoID)
	}
	ejecutor, ok := m.clienteBorde.(ejecutorComandos)
	if !ok {
		return ResultadoComandoNodo{}, ErrComandosNoDisponibles
	}

	plazo := m.timeoutComando()
	solicitud := tipos.SolicitudControlComando{
		IDNodo:        nodoID,
		Operacion:     operacion,
		VenceUnixNano: opciones.Sumar(time.Now(), plazo).UnixNano(),
		Argumentos:    args,
	}
	respuesta, err := ejecutor.EjecutarComando(ctx, solicitud)
	if err != nil {
		if errors.Is(err, errSinRespuestaComando) {
			return ResultadoComandoNodo{}, fmt.Errorf("%w: el nodo %s no respondió en %v (%v); el comando se aplicó a lo sumo una vez: verifique con LIST RULES / LIST SERIES",
				ErrEstadoDesconocido, nodoID, plazo, err)
		}
		return ResultadoComandoNodo{}, err
	}
	if !respuesta.Exito {
		estado := respuesta.Estado
		if estado == 0 {
			estado = http.StatusInternalServerError
		}
		return ResultadoComandoNodo{}, &ErrorComando{Nodo: nodoID, Estado: estado, Mensaje: respuesta.Mensaje}
	}
	if respuesta.Catalogo != nil && respuesta.Catalogo.NodoID == nodoID {
		m.actualizarCatalogoNodo(*respuesta.Catalogo)
	}
	return ResultadoComandoNodo{Nodo: nodoID, Mensaje: respuesta.Mensaje, Advertencias: respuesta.Advertencias}, nil
}

// actualizarCatalogoNodo reemplaza la vista de un nodo por un catálogo más
// nuevo, sin esperar la próxima lectura de S3.
func (m *GestorDespachador) actualizarCatalogoNodo(catalogo tipos.Nodo) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if actual, ok := m.nodos[catalogo.NodoID]; ok && actual.Actualizado > catalogo.Actualizado {
		return
	}
	m.nodos[catalogo.NodoID] = &catalogo
	if m.deComando == nil {
		m.deComando = make(map[string]bool)
	}
	m.deComando[catalogo.NodoID] = true
}

// CrearSerieEnNodo crea una serie en un nodo. Si ya existe, no la cambia.
func (m *GestorDespachador) CrearSerieEnNodo(ctx context.Context, nodoID string, serie tipos.Serie) (ResultadoComandoNodo, error) {
	if serie.Path == "" {
		return ResultadoComandoNodo{}, errorValidacionComando{"la serie requiere un path"}
	}
	if strings.ContainsAny(serie.Path, "+#*{}") {
		return ResultadoComandoNodo{}, errorValidacionComando{fmt.Sprintf("el path de una serie no admite comodines: %q", serie.Path)}
	}
	if serie.TipoDatos == tipos.Desconocido {
		return ResultadoComandoNodo{}, errorValidacionComando{"la serie requiere un tipo de datos (Boolean, Integer, Real o Text)"}
	}
	return m.ejecutarComandoEnNodo(ctx, nodoID, tipos.ComandoCrearSerie, tipos.ArgumentosComando{Serie: &serie})
}

// EliminarSerieEnNodo borra una serie de un nodo y sus datos.
func (m *GestorDespachador) EliminarSerieEnNodo(ctx context.Context, nodoID, path string) (ResultadoComandoNodo, error) {
	if path == "" {
		return ResultadoComandoNodo{}, errorValidacionComando{"se requiere el path de la serie"}
	}
	return m.ejecutarComandoEnNodo(ctx, nodoID, tipos.ComandoEliminarSerie, tipos.ArgumentosComando{Path: path})
}

func validarReglaComando(regla tipos.Regla) error {
	if regla.ID == "" {
		return errorValidacionComando{"la regla requiere un id"}
	}
	if len(regla.Condiciones) == 0 {
		return errorValidacionComando{"la regla requiere al menos una condición"}
	}
	if len(regla.Acciones) == 0 {
		return errorValidacionComando{"la regla requiere al menos una acción"}
	}
	return nil
}

// CrearReglaEnNodo crea una regla en un nodo. El nodo la valida y la activa.
func (m *GestorDespachador) CrearReglaEnNodo(ctx context.Context, nodoID string, regla tipos.Regla) (ResultadoComandoNodo, error) {
	if err := validarReglaComando(regla); err != nil {
		return ResultadoComandoNodo{}, err
	}
	return m.ejecutarComandoEnNodo(ctx, nodoID, tipos.ComandoCrearRegla, tipos.ArgumentosComando{Regla: &regla})
}

// ActualizarReglaEnNodo reemplaza la definición de una regla de un nodo y
// conserva si está activa (eso se cambia con HabilitarReglaEnNodo).
func (m *GestorDespachador) ActualizarReglaEnNodo(ctx context.Context, nodoID string, regla tipos.Regla) (ResultadoComandoNodo, error) {
	if err := validarReglaComando(regla); err != nil {
		return ResultadoComandoNodo{}, err
	}
	return m.ejecutarComandoEnNodo(ctx, nodoID, tipos.ComandoActualizarRegla, tipos.ArgumentosComando{Regla: &regla})
}

// EliminarReglaEnNodo borra una regla de un nodo.
func (m *GestorDespachador) EliminarReglaEnNodo(ctx context.Context, nodoID, idRegla string) (ResultadoComandoNodo, error) {
	if idRegla == "" {
		return ResultadoComandoNodo{}, errorValidacionComando{"se requiere el id de la regla"}
	}
	return m.ejecutarComandoEnNodo(ctx, nodoID, tipos.ComandoEliminarRegla, tipos.ArgumentosComando{IDRegla: idRegla})
}

// HabilitarReglaEnNodo activa o desactiva una regla de un nodo.
func (m *GestorDespachador) HabilitarReglaEnNodo(ctx context.Context, nodoID, idRegla string, habilitar bool) (ResultadoComandoNodo, error) {
	if idRegla == "" {
		return ResultadoComandoNodo{}, errorValidacionComando{"se requiere el id de la regla"}
	}
	return m.ejecutarComandoEnNodo(ctx, nodoID, tipos.ComandoHabilitarRegla, tipos.ArgumentosComando{IDRegla: idRegla, Habilitar: habilitar})
}

// HabilitarMotorEnNodo enciende o apaga el motor de reglas de un nodo.
func (m *GestorDespachador) HabilitarMotorEnNodo(ctx context.Context, nodoID string, habilitar bool) (ResultadoComandoNodo, error) {
	return m.ejecutarComandoEnNodo(ctx, nodoID, tipos.ComandoHabilitarMotor, tipos.ArgumentosComando{Habilitar: habilitar})
}

// ActualizarTagsNodo reemplaza los tags de un nodo. nil o vacío los borra.
func (m *GestorDespachador) ActualizarTagsNodo(ctx context.Context, nodoID string, tags map[string]string) (ResultadoComandoNodo, error) {
	return m.ejecutarComandoEnNodo(ctx, nodoID, tipos.ComandoActualizarTags, tipos.ArgumentosComando{Tags: tags})
}
