package sensorwaveql

import (
	"time"

	"github.com/sensorwave-dev/sensorwave/tipos"
)

// Sentencia es un comando analizado de SensorWaveQL.
type Sentencia interface {
	Posicion() Posicion
	// Escribe indica si la sentencia cambia el estado de un nodo.
	Escribe() bool
}

type base struct{ pos Posicion }

func (b base) Posicion() Posicion { return b.pos }

type lectura struct{}

func (lectura) Escribe() bool { return false }

type escritura struct{}

func (escritura) Escribe() bool { return true }

// CrearSerie: CREATE SERIE <path> TYPE <tipo> [opciones]
type CrearSerie struct {
	base
	escritura
	Serie tipos.Serie
}

// EliminarSerie: DROP SERIE <path>
type EliminarSerie struct {
	base
	escritura
	Path string
}

// Insertar: INSERT INTO <path> VALUES ([<tiempo>,] <valor>)
type Insertar struct {
	base
	escritura
	Path   string
	Tiempo *ExprTiempo // nil = la hora del nodo
	Valor  any         // bool, int64, float64 o string
}

// FormaSeleccion distingue las tres formas de SELECT.
type FormaSeleccion int

const (
	SeleccionPuntos     FormaSeleccion = iota // SELECT *
	SeleccionUltimo                           // SELECT LAST
	SeleccionAgregacion                       // SELECT AVG, MAX, ...
)

// PredicadoTiempo es una comparación "time <op> <tiempo>" de un WHERE.
type PredicadoTiempo struct {
	Operador string // >, >=, <, <=, =
	Tiempo   ExprTiempo
}

// Seleccionar: SELECT ... FROM <path> [WHERE ...] [GROUP BY <dur>] [LIMIT <n>]
type Seleccionar struct {
	base
	lectura
	Forma        FormaSeleccion
	Agregaciones []tipos.TipoAgregacion
	Nombres      []string // nombres de las agregaciones como se escribieron (AVG, MAX...)
	Path         string
	Donde        []PredicadoTiempo // unidos por AND
	Intervalo    time.Duration     // GROUP BY; 0 = sin agrupar
	Limite       int               // 0 = sin límite
}

// ListarSeries: LIST SERIES [<patrón>] [WHERE tag:<clave> = <valor> {AND ...}]
type ListarSeries struct {
	base
	lectura
	Patron string            // "" = todas
	Tags   map[string]string // filtro por tags; nil = sin filtro
}

// Describir: DESCRIBE <path>
type Describir struct {
	base
	lectura
	Path string
}

// ListarReglas: LIST RULES
type ListarReglas struct {
	base
	lectura
}

// ListarNodos: LIST NODES (solo en el despachador)
type ListarNodos struct {
	base
	lectura
}

// MostrarTags: SHOW TAGS
type MostrarTags struct {
	base
	lectura
}

// FijarTags: SET TAGS k=v,... | SET TAGS NONE
type FijarTags struct {
	base
	escritura
	Tags map[string]string // nil = borrar todos
}

// CrearRegla: CREATE RULE ... y ALTER RULE ... (Modificar = true).
type CrearRegla struct {
	base
	escritura
	Regla     tipos.Regla
	Modificar bool
}

// EliminarRegla: DROP RULE <id>
type EliminarRegla struct {
	base
	escritura
	ID string
}

// HabilitarRegla: ENABLE RULE <id> | DISABLE RULE <id>
type HabilitarRegla struct {
	base
	escritura
	ID        string
	Habilitar bool
}

// HabilitarMotor: ENABLE RULES | DISABLE RULES
type HabilitarMotor struct {
	base
	escritura
	Habilitar bool
}

// Estado: STATUS
type Estado struct {
	base
	lectura
}

// Ayuda: HELP [tema]
type Ayuda struct {
	base
	lectura
	Tema string
}
