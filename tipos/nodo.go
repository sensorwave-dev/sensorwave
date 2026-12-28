package tipos

import (
	"errors"
	"fmt"
	"regexp"
	"strings"

	"github.com/sensorwave-dev/sensorwave/middleware"
)

// Información de un nodo registrado
type Nodo struct {
	NodoID    string            `json:"nodo_id"`          // Identificador del nodo
	Direccion string            `json:"direccion"`        // Dirección pública del nodo
	Series    map[string]Serie  `json:"series"`           // Lista de series gestionadas por el nodo
	Tags      map[string]string `json:"tags,omitempty"`   // Metadatos libres del nodo (nombre, ubicación, etc.)
	Reglas    []Regla           `json:"reglas,omitempty"` // Lista de reglas del motor de reglas

	// Actualizado es la hora del nodo (Unix ns) al armar el catálogo. El
	// despachador no reemplaza un catálogo por otro con un valor menor.
	Actualizado int64 `json:"actualizado,omitempty"`

	// ReglasHabilitadas indica si el motor de reglas del nodo está encendido
	// (nil en catálogos anteriores a este campo).
	ReglasHabilitadas *bool `json:"reglas_habilitadas,omitempty"`
}

// Regla representa una regla del motor de reglas (versión serializable)
type Regla struct {
	ID          string      `json:"id"`
	Nombre      string      `json:"nombre"`
	Activa      bool        `json:"activa"`
	Logica      string      `json:"logica"` // "AND" o "OR"
	Condiciones []Condicion `json:"condiciones"`
	Acciones    []Accion    `json:"acciones"`

	// Optativos: cuándo vuelve a reposo (RECOVER WHEN) y qué se ejecuta al
	// recuperarse (ON RECOVER) o al quedar sin datos (ON NODATA).
	Recuperacion         []Condicion `json:"recuperacion,omitempty"`
	LogicaRecuperacion   string      `json:"logica_recuperacion,omitempty"`
	AccionesRecuperacion []Accion    `json:"acciones_recuperacion,omitempty"`
	AccionesSinDatos     []Accion    `json:"acciones_sin_datos,omitempty"`
}

// Condicion representa una condición de una regla
type Condicion struct {
	Path          string      `json:"path"`
	VentanaT      string      `json:"ventana_t"`  // ej: "5m", "1h"
	Agregacion    string      `json:"agregacion"` // "promedio", "maximo", etc.
	Operador      string      `json:"operador"`   // ">=", "<", "==", etc.
	Valor         interface{} `json:"valor"`      // número, string, bool
	AgregarSeries bool        `json:"agregar_series"`
}

// Accion representa una acción de una regla
type Accion struct {
	Tipo       string            `json:"tipo"`
	Destino    string            `json:"destino"`
	Parametros map[string]string `json:"params"`
}

// Serie representa una serie de datos de tiempo
type Serie struct {
	SerieId              int                  `json:"serie_id"`              // ID de la serie en la base de datos
	Path                 string               `json:"path"`                  // Path jerárquico: "dispositivo_001/temperatura"
	Tags                 map[string]string    `json:"tags"`                  // Tags: {"unidad": "Celsius", "tipo": "DHT22"}
	TipoDatos            TipoDatos            `json:"tipo_datos"`            // Tipo de datos almacenados
	CompresionBloque     TipoCompresionBloque `json:"compresion_bloque"`     // Compresión nivel bloque
	CompresionBytes      TipoCompresion       `json:"compresion_bytes"`      // Compresión nivel valores (algoritmos específicos por tipo)
	TamañoBloque         int                  `json:"tamaño_bloque"`         // Tamaño del bloque
	TiempoAlmacenamiento int64                `json:"tiempo_almacenamiento"` // Cuánto espera un bloque en el nodo antes de subir a S3, en ns. 0 = solo local: nunca sube. Nunca vence antes que la ventana más larga de las reglas
}

// CoincidePath indica si un path de serie coincide con un patrón.
//
// La semántica es la de los filtros MQTT (la misma que usa el middleware):
//   - '+' coincide con exactamente un nivel.
//   - '#' coincide con cero o más niveles y solo puede ir al final
//     ("nodo/#" coincide con "nodo", "nodo/a" y "nodo/a/b").
//   - '{nombre}' se comporta como '+' (en las reglas, además captura el nivel).
//   - Un patrón que empieza con '+' o '#' no alcanza a las series del sistema
//     (primer nivel "swctl") ni a nombres que empiezan con '$'.
//   - '*', '?' y '[' no son comodines.
//
// Ejemplos:
//   - CoincidePath("sensor_01/temp", "+/temp") -> true
//   - CoincidePath("nodo/dev/sensor", "nodo/#") -> true
//   - CoincidePath("nodo", "nodo/#") -> true
//   - CoincidePath("a/b/c/temp", "+/temp") -> false
func CoincidePath(pathStr, patron string) bool {
	return middleware.CoincideFiltro(pathStr, PatronSinVariables(patron))
}

// EsPatronWildcard indica si el path es un patrón: algún nivel es '+', '#' o
// una variable '{nombre}'.
func EsPatronWildcard(path string) bool {
	return middleware.TieneComodines(PatronSinVariables(path))
}

// ErrComodinNoSoportado se devuelve cuando un patrón usa '*'.
var ErrComodinNoSoportado = errors.New("el comodín '*' no está soportado: use '+' (un nivel) o '#' (varios niveles, al final)")

var regexVariablePatron = regexp.MustCompile(`^\{([A-Za-z_][A-Za-z0-9_]*)\}$`)

// ValidarPatron verifica la sintaxis de un path o patrón de consulta o regla:
// sin '*', '+' y '#' como niveles completos, '#' solo al final y variables
// '{nombre}' como niveles completos, con nombre válido y sin repetir.
func ValidarPatron(patron string) error {
	if strings.Contains(patron, "*") {
		return ErrComodinNoSoportado
	}
	if _, err := VariablesPatron(patron); err != nil {
		return err
	}
	if _, err := middleware.NormalizarYValidarTopico(PatronSinVariables(patron), true); err != nil {
		return fmt.Errorf("patrón inválido %q: '+' y '#' deben ocupar un nivel completo y '#' solo puede ir al final", patron)
	}
	return nil
}

// VariablesPatron devuelve, en orden de aparición, los nombres de las variables
// '{nombre}' del patrón. Cada variable debe ocupar un nivel completo, tener un
// nombre válido ([A-Za-z_][A-Za-z0-9_]*) y no repetirse.
func VariablesPatron(patron string) ([]string, error) {
	var nombres []string
	vistos := make(map[string]bool)
	for _, parte := range strings.Split(patron, "/") {
		if !strings.ContainsAny(parte, "{}") {
			continue
		}
		m := regexVariablePatron.FindStringSubmatch(parte)
		if m == nil {
			return nil, fmt.Errorf("variable inválida %q en %q: debe ocupar un nivel completo, por ejemplo {zona}", parte, patron)
		}
		if vistos[m[1]] {
			return nil, fmt.Errorf("la variable {%s} aparece dos veces en %q", m[1], patron)
		}
		vistos[m[1]] = true
		nombres = append(nombres, m[1])
	}
	return nombres, nil
}

// PatronSinVariables reemplaza cada nivel '{nombre}' por '+'.
func PatronSinVariables(patron string) string {
	if !strings.Contains(patron, "{") {
		return patron
	}
	partes := strings.Split(patron, "/")
	for i, parte := range partes {
		if regexVariablePatron.MatchString(parte) {
			partes[i] = "+"
		}
	}
	return strings.Join(partes, "/")
}

// CapturarVariables devuelve el valor de cada variable '{nombre}' del patrón
// para el path dado. El segundo resultado es false si el path no coincide.
func CapturarVariables(path, patron string) (map[string]string, bool) {
	if !CoincidePath(path, patron) {
		return nil, false
	}
	capturas := make(map[string]string)
	partesPath := strings.Split(path, "/")
	for i, parte := range strings.Split(patron, "/") {
		if m := regexVariablePatron.FindStringSubmatch(parte); m != nil && i < len(partesPath) {
			capturas[m[1]] = partesPath[i]
		}
	}
	return capturas, true
}
