package borde

import (
	"errors"
	"fmt"
	"log"
	"maps"
	"math"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sensorwave-dev/sensorwave/almacen"
	"github.com/sensorwave-dev/sensorwave/tipos"
)

type TipoOperador string

const (
	OperadorMayorIgual TipoOperador = ">="
	OperadorMenorIgual TipoOperador = "<="
	OperadorIgual      TipoOperador = "=="
	OperadorDistinto   TipoOperador = "!="
	OperadorMayor      TipoOperador = ">"
	OperadorMenor      TipoOperador = "<"
)

// Alias para mantener compatibilidad con código existente en reglas
// Los tipos canónicos están en tipos/consultas.go
type TipoAgregacion = tipos.TipoAgregacion

const (
	AgregacionPromedio = tipos.AgregacionPromedio
	AgregacionMaximo   = tipos.AgregacionMaximo
	AgregacionMinimo   = tipos.AgregacionMinimo
	AgregacionSuma     = tipos.AgregacionSuma
	AgregacionConteo   = tipos.AgregacionConteo
)

type TipoLogica string

const (
	LogicaAND TipoLogica = "AND"
	LogicaOR  TipoLogica = "OR"
)

// Condicion define una condición para evaluar reglas.
// La condición usa las funciones de consulta del sistema (ConsultarUltimoPunto, ConsultarAgregacion)
// para obtener datos, lo que unifica la lógica de obtención de datos entre consultas y reglas.
type Condicion struct {
	// Path especifica la serie o patrón de series a evaluar.
	// Puede ser un path exacto ("sensor_01/temp") o un patrón con comodines MQTT
	// ("+/temp", "nodo/#"). Un nivel "{nombre}" se comporta como "+" y además
	// captura el valor: las series se agrupan por ese valor, la condición se
	// evalúa por grupo y las acciones pueden usar {nombre} en el destino.
	Path string

	// VentanaT define la ventana temporal relativa hacia atrás desde el momento de evaluación.
	// Por ejemplo, 5*time.Minute evalúa los datos de los últimos 5 minutos.
	VentanaT time.Duration

	// Agregacion especifica el tipo de agregación a aplicar sobre los datos.
	// Si está vacía ("") o es "last", se usa el último valor (ConsultarUltimoPunto).
	// Valores soportados: promedio, maximo, minimo, suma, count
	Agregacion TipoAgregacion

	// Operador de comparación para evaluar la condición.
	// Valores: >=, <=, ==, !=, >, <
	Operador TipoOperador

	// Valor umbral para la comparación.
	// Tipos soportados: bool, int64, float64, string
	Valor interface{}

	// AgregarSeries controla cómo se evalúan múltiples series (cuando Path es un patrón).
	// Con variables {nombre}, se aplica dentro de cada grupo:
	//   - false (default): Modo "any" - la condición es verdadera si ALGUNA serie (del grupo) cumple
	//   - true: Modo "all" - primero agrega los valores de las series (del grupo), luego evalúa.
	//     Requiere una Agregacion.
	AgregarSeries bool
}

type Accion struct {
	Tipo       string
	Destino    string
	Parametros map[string]string
}

// Regla ejecuta Acciones cuando se cumplen sus Condiciones, una vez por cada
// grupo que forman las variables {nombre}. Solo ID, Condiciones y Acciones son
// obligatorios. Los ejemplos están en docs/manejo-reglas.md.
type Regla struct {
	ID          string
	Nombre      string
	Condiciones []Condicion
	Acciones    []Accion
	Logica      TipoLogica
	Activa      bool
	UltimaEval  time.Time

	// Recuperacion (RECOVER WHEN) es cuándo una regla disparada vuelve a
	// reposo, por ejemplo humedad > 50 para una que dispara con humedad < 40.
	// Vacía: cuando las Condiciones dejan de cumplirse. Lleva las mismas
	// variables que Condiciones, o ninguna. Con varias series en un grupo y sin
	// AgregarSeries, tienen que cumplir todas las que tienen datos.
	Recuperacion       []Condicion
	LogicaRecuperacion TipoLogica // AND si está vacía
	// AccionesRecuperacion (ON RECOVER) se ejecutan al recuperarse. No se
	// ejecutan al deshabilitar, modificar o eliminar la regla.
	AccionesRecuperacion []Accion
	// AccionesSinDatos (ON NODATA) se ejecutan una vez cuando un grupo entero
	// no tiene datos en la ventana de Condiciones, haya disparado o no. Vacías:
	// sin datos se conserva el estado. Si es para actuar sobre lo que la regla
	// controla va acá; para avisar de una serie callada alcanza con otra regla
	// con AgregacionConteo == 0.
	AccionesSinDatos []Accion
}

// todasLasAcciones devuelve las de THEN, ON RECOVER y ON NODATA, en ese orden.
func (r *Regla) todasLasAcciones() []Accion {
	return slices.Concat(r.Acciones, r.AccionesRecuperacion, r.AccionesSinDatos)
}

// todasLasCondiciones devuelve las de WHEN y RECOVER WHEN, en ese orden.
func (r *Regla) todasLasCondiciones() []Condicion {
	return slices.Concat(r.Condiciones, r.Recuperacion)
}

// ErrReglaExistente se devuelve al agregar una regla con un ID que ya está en
// uso. Para modificarla está ActualizarRegla.
var ErrReglaExistente = errors.New("ya existe una regla con ese ID")

// errReglaNoEncontrada marca los errores de una regla que no existe. El texto
// queda como antes: "regla 'x' no encontrada".
var errReglaNoEncontrada = errors.New("no encontrada")

// EjecutorAccion ejecuta una acción de una regla, por ejemplo enviar una orden a
// una válvula.
//
// Devuelve nil solo cuando la orden se da por cumplida. Con un error, un pánico
// o si no vuelve dentro de Opciones.PlazoAccion, la acción falló: las demás
// acciones de la regla se ejecutan igual, y el motor repite solo esta cada 30 s
// mientras corresponda: las de THEN, hasta que la regla se recupere; las de ON
// RECOVER, hasta que vuelva a disparar; las de ON NODATA, hasta que haya datos.
//
// valores trae el último dato de cada serie de las condiciones. El valor con el
// que se decidió cada condición (por ejemplo, el promedio) está en
// valores["_evaluados"], de tipo []ValorEvaluado, y cuándo se decidió, en
// valores["_timestamp"], de tipo time.Time. En un reintento, los dos son los de
// la decisión original.
//
// Si el destino tiene una variable sin valor para ese grupo, el ejecutor no se
// llama: la orden se descarta, sin reintentos.
//
// Tiene que admitir:
//   - llamadas simultáneas de reglas distintas (las de un mismo destino van de
//     a una y en orden);
//   - recibir la misma orden más de una vez, si se perdió una respuesta o se
//     reinició el nodo: «encender» no cambia nada; «sumar 10 minutos», sí.
//
// Qué significa «cumplida» lo decide la aplicación. Con CrearEjecutorPublicar
// es que el broker o el servidor recibió la orden. Si el actuador informa su
// estado, un ejecutor propio puede esperarlo; el ejemplo está en
// docs/manejo-reglas.md.
type EjecutorAccion func(accion Accion, regla *Regla, valores map[string]interface{}) error

type MotorReglas struct {
	reglas     map[string]*Regla
	ejecutores map[string]EjecutorAccion
	habilitado bool
	mu         sync.RWMutex // Protege reglas, ejecutores y habilitado. No se hace E/S con mu tomado.

	// muCambios serializa los cambios de reglas y del estado del motor (base y
	// memoria). Se toma antes que mu; las evaluaciones no lo usan.
	muCambios sync.Mutex

	gestor *GestorBorde    // Referencia al gestor padre (para acceso a datos)
	db     almacen.Almacen // Persistencia de reglas

	// Estado de los grupos que no están en reposo (reglaID -> clave -> estado).
	// Con ellos, las acciones en curso o por reintentar, la versión de cada
	// regla (cambia al modificarla, deshabilitarla o eliminarla), cuántos
	// grupos estaban sin datos en la última evaluación y las fallas.
	muDisparos  sync.Mutex
	estados     map[string]map[string]*estadoGrupo
	callados    map[string]int
	ejecuciones map[string]map[string]*ejecucion
	versiones   map[string]uint64
	fallidas    int64
	ultimoError string

	// Ejecución fuera de Insertar (reglas_ejecucion.go).
	ahora         func() time.Time     // Reloj; con mu
	inicio        time.Time            // Cuándo arrancó el motor; con mu
	altas         map[string]time.Time // Series creadas desde entonces; con mu
	plazo         time.Duration        // Opciones.PlazoAccion; <= 0, sin límite; con mu
	muMarcas      sync.Mutex
	marcadas      map[string]bool     // Reglas por evaluar; true = además reintenta
	afectadas     map[string][]string // Serie -> reglas que la usan
	evaluando     bool
	aviso         chan struct{} // Hay marcas (capacidad 1)
	fin           chan struct{} // Se cierra al detener
	terminado     chan struct{} // El evaluador terminó
	activas       atomic.Int64  // Ejecuciones corriendo
	grupoAcciones sync.WaitGroup
	muDestinos    sync.Mutex
	destinos      map[string][]*turno // Cola de órdenes de cada destino
	muRegistro    sync.Mutex          // Ordena lo que se escribe en swctl/reglas/...
	detenido      bool                // Con muRegistro: ya no se escribe
}

// EstadoMotorReglas contiene información sobre el estado actual del motor de reglas
type EstadoMotorReglas struct {
	Habilitado    bool // Si el motor está habilitado
	ReglasActivas int  // Cantidad de reglas activas
	ReglasTotal   int  // Cantidad total de reglas

	AccionesEnCurso      int    // Grupos con acciones ejecutándose
	ReintentosPendientes int    // Grupos con acciones fallidas que se van a repetir
	GruposSinDatos       int    // Grupos sin datos en su ventana, en la última evaluación
	AccionesFallidas     int64  // Intentos fallidos desde que arrancó el nodo
	UltimoError          string // Último error de una acción ("" si no hubo)
}

// ObtenerEstado devuelve el estado actual del motor de reglas
func (mr *MotorReglas) ObtenerEstado() EstadoMotorReglas {
	mr.muDisparos.Lock()
	defer mr.muDisparos.Unlock()
	enCurso, pendientes := 0, 0
	for _, grupos := range mr.ejecuciones {
		for _, ej := range grupos {
			if ej.corriendo {
				enCurso++
			} else {
				pendientes++
			}
		}
	}

	sinDatos := 0
	for _, n := range mr.callados {
		sinDatos += n
	}

	mr.mu.RLock()
	defer mr.mu.RUnlock()

	activas := 0
	for _, regla := range mr.reglas {
		if regla.Activa {
			activas++
		}
	}

	return EstadoMotorReglas{
		Habilitado:    mr.habilitado,
		ReglasActivas: activas,
		ReglasTotal:   len(mr.reglas),

		AccionesEnCurso:      enCurso,
		ReintentosPendientes: pendientes,
		GruposSinDatos:       sinDatos,
		AccionesFallidas:     mr.fallidas,
		UltimoError:          mr.ultimoError,
	}
}

// ventanaMaxima es la ventana más larga entre las condiciones de todas las
// reglas, activas o no: una regla deshabilitada puede volver a habilitarse.
func (mr *MotorReglas) ventanaMaxima() time.Duration {
	mr.mu.RLock()
	defer mr.mu.RUnlock()
	var maxima time.Duration
	for _, regla := range mr.reglas {
		for _, c := range regla.todasLasCondiciones() {
			maxima = max(maxima, c.VentanaT)
		}
	}
	return maxima
}

func nuevoMotorReglasIntegrado(gestor *GestorBorde, db almacen.Almacen) *MotorReglas {
	motor := &MotorReglas{
		reglas:     make(map[string]*Regla),
		ejecutores: make(map[string]EjecutorAccion),
		habilitado: true,
		gestor:     gestor,
		db:         db,

		estados:     make(map[string]map[string]*estadoGrupo),
		callados:    make(map[string]int),
		ejecuciones: make(map[string]map[string]*ejecucion),
		versiones:   make(map[string]uint64),
		ahora:       time.Now,
		inicio:      time.Now(),
		altas:       make(map[string]time.Time),
		plazo:       plazoAccionPorDefecto,
		aviso:       make(chan struct{}, 1),
		fin:         make(chan struct{}),
		destinos:    make(map[string][]*turno),
	}

	motor.registrarEjecutoresPorDefecto()
	return motor
}

func (mr *MotorReglas) registrarEjecutoresPorDefecto() {
	// Ejecutor log: útil para debugging y desarrollo
	mr.ejecutores["log"] = func(accion Accion, regla *Regla, valores map[string]interface{}) error {
		log.Printf("Regla '%s' activada - Acción: %s, Destino: %s, Valores: %v",
			regla.ID, accion.Tipo, accion.Destino, valores)
		return nil
	}
	// Nota: Para publicar a actuadores usar PUBLICAR_MQTT, PUBLICAR_HTTP o PUBLICAR_COAP
	// registrados via RegistrarEjecutorMQTT(), RegistrarEjecutorHTTP(), RegistrarEjecutorCoAP() en ejecutores.go
}

// CalcularAgregacionSimple calcula una agregación sobre un slice de valores.
// Función pública para ser usada por consultas y reglas.
// Solo soporta agregaciones numéricas: promedio, maximo, minimo, suma, count.
func CalcularAgregacionSimple(valores []float64, agregacion TipoAgregacion) (float64, error) {
	if len(valores) == 0 {
		return 0, fmt.Errorf("no hay valores para agregar")
	}

	switch agregacion {
	case AgregacionPromedio:
		suma := 0.0
		for _, v := range valores {
			suma += v
		}
		return suma / float64(len(valores)), nil

	case AgregacionMaximo:
		maximo := valores[0]
		for _, v := range valores[1:] {
			if v > maximo {
				maximo = v
			}
		}
		return maximo, nil

	case AgregacionMinimo:
		minimo := valores[0]
		for _, v := range valores[1:] {
			if v < minimo {
				minimo = v
			}
		}
		return minimo, nil

	case AgregacionSuma:
		suma := 0.0
		for _, v := range valores {
			suma += v
		}
		return suma, nil

	case AgregacionConteo:
		return float64(len(valores)), nil

	default:
		return 0, fmt.Errorf("tipo de agregación no soportado: %s", agregacion)
	}
}

// aplicarOperador compara dos valores. Con tipos incompatibles devuelve false sin
// registrar nada, porque se llama en cada inserción: el aviso se da al crear la
// regla o la serie (ver registrarAdvertencias y avisarSerieNueva).
func (mr *MotorReglas) aplicarOperador(valor1 interface{}, operador TipoOperador, valor2 interface{}) bool {
	const epsilon = 1e-9

	// Caso 1: Comparación Boolean
	if v1, ok1 := valor1.(bool); ok1 {
		if v2, ok2 := valor2.(bool); ok2 {
			switch operador {
			case OperadorIgual:
				return v1 == v2
			case OperadorDistinto:
				return v1 != v2
			default:
				log.Printf("Operador %s no soportado para boolean", operador)
				return false
			}
		}
		return false // Tipos incompatibles
	}

	// Caso 2: Comparación String (case-insensitive)
	if v1, ok1 := valor1.(string); ok1 {
		if v2, ok2 := valor2.(string); ok2 {
			v1Lower := strings.ToLower(v1)
			v2Lower := strings.ToLower(v2)

			switch operador {
			case OperadorIgual:
				return v1Lower == v2Lower
			case OperadorDistinto:
				return v1Lower != v2Lower
			default:
				log.Printf("Operador %s no soportado para string", operador)
				return false
			}
		}
		return false // Tipos incompatibles
	}

	// Caso 3: Comparación Numérica (int64 y float64 son intercambiables)
	var v1Float, v2Float float64
	var ok1, ok2 bool

	// Convertir valor1 a float64
	switch v := valor1.(type) {
	case int64:
		v1Float = float64(v)
		ok1 = true
	case float64:
		v1Float = v
		ok1 = true
	}

	// Convertir valor2 a float64
	switch v := valor2.(type) {
	case int64:
		v2Float = float64(v)
		ok2 = true
	case float64:
		v2Float = v
		ok2 = true
	}

	if ok1 && ok2 {
		// Comparación numérica
		switch operador {
		case OperadorMayorIgual:
			return v1Float >= v2Float
		case OperadorMenorIgual:
			return v1Float <= v2Float
		case OperadorIgual:
			return math.Abs(v1Float-v2Float) < epsilon
		case OperadorDistinto:
			return math.Abs(v1Float-v2Float) >= epsilon
		case OperadorMayor:
			return v1Float > v2Float
		case OperadorMenor:
			return v1Float < v2Float
		default:
			return false
		}
	}

	// Tipos incompatibles (ej: número vs string)
	return false
}

// valoresAcciones arma lo que reciben las acciones de un grupo: el último valor
// de cada una de sus series, los valores con los que se decidió y los datos
// para resolver las plantillas. series son las de cada condición, por grupo (ver
// seriesPorGrupo). Sin datos (ON NODATA) no hay valores, pero {serie} se
// resuelve igual, con la primera serie del grupo.
func (mr *MotorReglas) valoresAcciones(regla *Regla, timestamp time.Time, grupo grupoRegla, condiciones []Condicion, series []map[string][]tipos.Serie, evaluados []ValorEvaluado) map[string]interface{} {
	valores := make(map[string]interface{})
	if len(evaluados) > 0 {
		valores["_evaluados"] = evaluados
	}
	var primera, seriePrincipal string // la primera del grupo y la primera con datos

	for i := range condiciones {
		// Una condición sin variables aporta todas sus series a cada grupo.
		clave := grupo.clave
		if vars, _ := tipos.VariablesPatron(condiciones[i].Path); len(vars) == 0 {
			clave = ""
		}
		ultimo := condiciones[i]
		ultimo.Agregacion = ""
		for _, serie := range series[i][clave] {
			if primera == "" {
				primera = serie.Path
			}
			lectura := mr.leerSerie(&ultimo, serie, timestamp)
			if lectura.valor == nil {
				continue
			}
			valores[serie.Path] = lectura.valor
			if seriePrincipal == "" {
				seriePrincipal = serie.Path
			}
		}
	}
	if seriePrincipal == "" {
		seriePrincipal = primera
	}

	// Agregar metadatos de contexto para resolución de plantillas
	if seriePrincipal != "" {
		valores["_serie"] = seriePrincipal
		partes := strings.Split(seriePrincipal, "/")
		for i, parte := range partes {
			valores[fmt.Sprintf("_serie_%d", i)] = parte
		}
	}
	for nombre, valor := range grupo.capturas {
		valores[prefijoVariable+nombre] = valor
	}
	valores["_regla_id"] = regla.ID
	valores["_regla_nombre"] = regla.Nombre
	valores["_timestamp"] = timestamp
	return valores
}

// RegistrarEjecutor asocia un tipo de acción con la función que la ejecuta. El
// contrato del ejecutor está en EjecutorAccion.
func (mr *MotorReglas) RegistrarEjecutor(tipoAccion string, ejecutor EjecutorAccion) error {
	if tipoAccion == "" {
		return fmt.Errorf("tipo de acción no puede estar vacío")
	}
	if ejecutor == nil {
		return fmt.Errorf("ejecutor no puede ser nil")
	}

	mr.mu.Lock()
	defer mr.mu.Unlock()

	mr.ejecutores[tipoAccion] = ejecutor
	log.Printf("Ejecutor registrado para tipo de acción: %s", tipoAccion)
	return nil
}

// Habilitar enciende o apaga el motor completo. Es una parada de mantenimiento:
// no cambia el campo Activa de las reglas ni olvida sus disparos, y se conserva
// al reiniciar. No cancela una acción ya iniciada ni apaga los actuadores.
//
// El cambio se aplica aunque falle la escritura, porque detener las acciones no
// debe depender del disco. En ese caso el error indica que no quedó guardado.
func (mr *MotorReglas) Habilitar(habilitado bool) error {
	mr.muCambios.Lock()
	defer mr.muCambios.Unlock()

	mr.mu.Lock()
	mr.habilitado = habilitado
	mr.mu.Unlock()

	estado := "deshabilitado"
	if habilitado {
		estado = "habilitado"
	}
	log.Printf("Motor de reglas %s", estado)
	if habilitado {
		mr.repasar()
	}

	// El catálogo informa si el motor está habilitado.
	defer mr.informarCatalogo()

	if mr.db == nil {
		return nil
	}
	valor := []byte{0}
	if habilitado {
		valor[0] = 1
	}
	if err := mr.db.GuardarEstadoMotor(valor); err != nil {
		return fmt.Errorf("motor de reglas %s, pero el cambio no quedó guardado y se perderá al reiniciar: %v", estado, err)
	}
	return nil
}

func (mr *MotorReglas) validarRegla(regla *Regla) error {
	if regla.ID == "" {
		return fmt.Errorf("ID de regla no puede estar vacío")
	}

	if len(regla.Condiciones) == 0 {
		return fmt.Errorf("regla debe tener al menos una condición")
	}

	if len(regla.Acciones) == 0 {
		return fmt.Errorf("regla debe tener al menos una acción")
	}

	if !regexIDRegla.MatchString(regla.ID) {
		return fmt.Errorf("ID de regla inválido %q: solo se admiten letras, números, '_' y '-'", regla.ID)
	}

	for i, condicion := range regla.Condiciones {
		if err := mr.validarCondicion(&condicion); err != nil {
			return fmt.Errorf("condición %d inválida: %v", i, err)
		}
	}

	for i, condicion := range regla.Recuperacion {
		if err := mr.validarCondicion(&condicion); err != nil {
			return fmt.Errorf("condición de recuperación %d inválida: %v", i, err)
		}
	}
	if len(regla.AccionesSinDatos) > 0 && !slices.ContainsFunc(regla.Condiciones, func(c Condicion) bool { return c.Agregacion != AgregacionConteo }) {
		return fmt.Errorf("las acciones sin datos (ON NODATA) nunca se ejecutarían: sin datos, el conteo vale 0")
	}

	variables, err := validarVariablesRegla(regla)
	if err != nil {
		return err
	}

	for i, accion := range regla.todasLasAcciones() {
		if err := mr.validarAccionConVariables(&accion, variables); err != nil {
			return fmt.Errorf("acción %d inválida: %v", i, err)
		}
	}

	if err := validarNivelesDestino(regla); err != nil {
		return err
	}

	if regla.Logica != LogicaAND && regla.Logica != LogicaOR {
		regla.Logica = LogicaAND
	}
	if regla.LogicaRecuperacion != LogicaOR {
		regla.LogicaRecuperacion = ""
		if len(regla.Recuperacion) > 0 {
			regla.LogicaRecuperacion = LogicaAND
		}
	}

	return nil
}

// validarNivelesDestino rechaza un destino con {serie_N} si la serie de alguna
// condición no puede tener ese nivel. Con '#' depende de cada serie: se
// comprueba al ejecutar la acción.
func validarNivelesDestino(regla *Regla) error {
	validar := func(clase string, acciones []Accion, condiciones []Condicion) error {
		for i, a := range acciones {
			for _, v := range ExtraerVariables(a.Destino) {
				if _, enParametros := a.Parametros[v]; enParametros {
					continue
				}
				var n int
				if _, err := fmt.Sscanf(v, "serie_%d", &n); err != nil || !variablesContexto[v] {
					continue
				}
				for _, c := range condiciones {
					niveles := strings.Count(c.Path, "/") + 1
					if n >= niveles && !strings.HasSuffix(c.Path, "#") {
						return fmt.Errorf("acción %d%s inválida: el destino usa {%s} y '%s' tiene %d niveles, de {serie_0} a {serie_%d}",
							i, clase, v, c.Path, niveles, niveles-1)
					}
				}
			}
		}
		return nil
	}
	if err := validar("", regla.Acciones, regla.Condiciones); err != nil {
		return err
	}
	if err := validar(" de recuperación", regla.AccionesRecuperacion, regla.todasLasCondiciones()); err != nil {
		return err
	}
	return validar(" sin datos", regla.AccionesSinDatos, regla.Condiciones)
}

// validarNombreUsado rechaza un destino con {regla_nombre} si la regla no tiene
// nombre. Va aparte de validarRegla porque ALTER RULE sin NAME conserva el
// nombre actual, que se conoce después.
func validarNombreUsado(regla *Regla) error {
	if regla.Nombre != "" {
		return nil
	}
	for _, a := range regla.todasLasAcciones() {
		if _, enParametros := a.Parametros["regla_nombre"]; !enParametros && slices.Contains(ExtraerVariables(a.Destino), "regla_nombre") {
			return errorValidacion{fmt.Sprintf("regla inválida: el destino '%s' usa {regla_nombre} y la regla no tiene nombre", a.Destino)}
		}
	}
	return nil
}

func (mr *MotorReglas) validarCondicion(condicion *Condicion) error {
	// VALIDACIÓN 1: Path no puede estar vacío y debe ser un patrón válido (+, #, {variable}; sin *)
	if condicion.Path == "" {
		return fmt.Errorf("Path de condición no puede estar vacío")
	}
	if err := tipos.ValidarPatron(condicion.Path); err != nil {
		return err
	}

	// VALIDACIÓN 2: Ventana temporal debe ser positiva
	if condicion.VentanaT <= 0 {
		return fmt.Errorf("ventana temporal debe ser mayor a cero")
	}

	// VALIDACIÓN 3: Operador válido
	operadoresValidos := []TipoOperador{OperadorMayorIgual, OperadorMenorIgual, OperadorIgual, OperadorDistinto, OperadorMayor, OperadorMenor}
	operadorValido := false
	for _, op := range operadoresValidos {
		if condicion.Operador == op {
			operadorValido = true
			break
		}
	}
	if !operadorValido {
		return fmt.Errorf("operador inválido: %s", condicion.Operador)
	}

	// VALIDACIÓN 4: Valor no puede ser nil
	if condicion.Valor == nil {
		return fmt.Errorf("valor de condición no puede ser nil")
	}

	// VALIDACIÓN 5: Solo tipos de valor soportados
	switch condicion.Valor.(type) {
	case bool, int64, float64, string:
		// OK
	default:
		return fmt.Errorf("tipo de valor no soportado: %T (use bool, int64, float64 o string)", condicion.Valor)
	}

	// VALIDACIÓN 6: Operadores restringidos para bool/string
	switch condicion.Valor.(type) {
	case bool, string:
		if condicion.Operador != OperadorIgual && condicion.Operador != OperadorDistinto {
			return fmt.Errorf("tipo %T solo soporta operadores == y != (recibido: %s)",
				condicion.Valor, condicion.Operador)
		}
	}

	// VALIDACIÓN 7: Agregación válida (si se especifica)
	// Nota: "last" es aceptado pero se maneja como caso especial (usa ConsultarUltimoPunto)
	if condicion.Agregacion != "" && condicion.Agregacion != "last" {
		agregacionesValidas := []TipoAgregacion{
			AgregacionPromedio, AgregacionMaximo, AgregacionMinimo,
			AgregacionSuma, AgregacionConteo,
		}
		agregacionValida := false
		for _, agg := range agregacionesValidas {
			if condicion.Agregacion == agg {
				agregacionValida = true
				break
			}
		}
		if !agregacionValida {
			return fmt.Errorf("agregación inválida: %s (use: promedio, maximo, minimo, suma, count)", condicion.Agregacion)
		}
	}

	if condicion.AgregarSeries && condicion.sinAgregacion() {
		return errors.New(errALLSinAgregacion)
	}

	// VALIDACIÓN 8: Verificar compatibilidad de tipos con agregación
	// Solo validar para agregaciones numéricas (no para "" ni "last" ni "count")
	if condicion.Agregacion != "" && condicion.Agregacion != "last" && condicion.Agregacion != AgregacionConteo {
		if err := mr.validarAgregacionCompatible(condicion); err != nil {
			return err
		}
	}

	// VALIDACIÓN 9: el umbral debe poder compararse con lo que se evalúa
	return mr.validarTipoValor(condicion)
}

// errALLSinAgregacion: con varias series no se sabe cuál de los últimos valores
// comparar (falencia 4).
const errALLSinAgregacion = "AgregarSeries (ALL) junta varias series en un valor y necesita una agregación: " +
	"MAX(...) < 40 ALL es que todas estén por debajo de 40; AVG(...) < 40 ALL, que lo esté el promedio; " +
	"si alcanza con una, va sin ALL"

// sinAgregacion indica si la condición compara el último valor de cada serie.
func (c *Condicion) sinAgregacion() bool {
	return c.Agregacion == "" || c.Agregacion == "last"
}

func esNumerico(valor interface{}) bool {
	switch valor.(type) {
	case int64, float64:
		return true
	}
	return false
}

// serieCompatible indica si la condición puede evaluarse sobre una serie de ese tipo.
func (c *Condicion) serieCompatible(tipo tipos.TipoDatos) bool {
	numerica := tipo == tipos.Integer || tipo == tipos.Real
	switch {
	case c.Agregacion == AgregacionConteo:
		return true // cuenta puntos de cualquier tipo
	case !c.sinAgregacion():
		return numerica
	case tipo == tipos.Boolean:
		_, ok := c.Valor.(bool)
		return ok
	case tipo == tipos.Text:
		_, ok := c.Valor.(string)
		return ok
	case numerica:
		return esNumerico(c.Valor)
	}
	return true
}

// validarTipoValor rechaza un umbral que nunca podría compararse: no numérico
// con una agregación, o de otro tipo que alguna de las series existentes.
func (mr *MotorReglas) validarTipoValor(condicion *Condicion) error {
	if !condicion.sinAgregacion() {
		if !esNumerico(condicion.Valor) {
			return fmt.Errorf("la agregación '%s' da un número y no se puede comparar con un valor de tipo %T",
				condicion.Agregacion, condicion.Valor)
		}
		return nil
	}
	if incompatibles := mr.seriesIncompatibles(condicion); len(incompatibles) > 0 {
		return fmt.Errorf("la serie '%s' es de tipo %s y no se puede comparar con un valor de tipo %T",
			incompatibles[0].Path, incompatibles[0].TipoDatos, condicion.Valor)
	}
	return nil
}

// seriesIncompatibles devuelve, ordenadas por path, las series existentes que
// coinciden con la condición pero no se pueden evaluar con ella.
func (mr *MotorReglas) seriesIncompatibles(condicion *Condicion) []tipos.Serie {
	if mr.gestor == nil {
		return nil
	}
	series, err := mr.gestor.ListarSeriesPorPath(condicion.Path)
	if err != nil {
		return nil
	}
	series = slices.DeleteFunc(series, func(s tipos.Serie) bool { return condicion.serieCompatible(s.TipoDatos) })
	slices.SortFunc(series, func(a, b tipos.Serie) int { return strings.Compare(a.Path, b.Path) })
	return series
}

// AdvertenciasRegla devuelve los problemas que no impiden crear la regla pero
// hacen que por ahora no funcione: un path exacto sin serie, series de un tipo
// que la condición no puede evaluar o una acción sin ejecutor registrado.
func (mr *MotorReglas) AdvertenciasRegla(regla *Regla) []string {
	avisos := mr.advertenciasCondiciones(regla)
	if mr.gestor == nil || regla == nil {
		return avisos
	}
	mr.mu.RLock()
	defer mr.mu.RUnlock()
	for i, a := range regla.todasLasAcciones() {
		if _, existe := mr.ejecutores[a.Tipo]; !existe {
			avisos = append(avisos, fmt.Sprintf("acción %d: no hay un ejecutor registrado para '%s'; fallará y se reintentará hasta que se registre", i, a.Tipo))
		}
	}
	return avisos
}

func (mr *MotorReglas) advertenciasCondiciones(regla *Regla) []string {
	if mr.gestor == nil || regla == nil {
		return nil
	}
	var avisos []string
	condiciones := regla.todasLasCondiciones()
	for i := range condiciones {
		c := &condiciones[i]
		if c.AgregarSeries && c.sinAgregacion() { // guardada antes de que se rechazara
			avisos = append(avisos, fmt.Sprintf("condición %d: no se evalúa; %s", i, errALLSinAgregacion))
		}
		if !tipos.EsPatronWildcard(c.Path) {
			if _, err := mr.gestor.ObtenerSeries(c.Path); err != nil {
				avisos = append(avisos, fmt.Sprintf("condición %d: la serie '%s' no existe; no se cumplirá hasta que se cree y reciba datos", i, c.Path))
				continue
			}
		}
		for _, serie := range mr.seriesIncompatibles(c) {
			avisos = append(avisos, avisoIncompatible(i, c, serie))
		}
	}
	return avisos
}

func avisoIncompatible(i int, c *Condicion, serie tipos.Serie) string {
	if !c.sinAgregacion() {
		return fmt.Sprintf("condición %d: la serie '%s' es de tipo %s y no admite la agregación '%s'; se ignora",
			i, serie.Path, serie.TipoDatos, c.Agregacion)
	}
	return fmt.Sprintf("condición %d: la serie '%s' es de tipo %s y no se puede comparar con un valor de tipo %T; se ignora",
		i, serie.Path, serie.TipoDatos, c.Valor)
}

func (mr *MotorReglas) registrarAdvertencias(regla *Regla) {
	for _, aviso := range mr.AdvertenciasRegla(regla) {
		log.Printf("Advertencia: regla '%s', %s", regla.ID, aviso)
	}
}

// avisarSerieNueva registra, una sola vez, las condiciones que coinciden con
// una serie recién creada pero no pueden evaluarla.
// Anota además desde cuándo existe: no se la considera callada antes de una
// ventana.
func (mr *MotorReglas) avisarSerieNueva(serie tipos.Serie) {
	mr.mu.Lock()
	defer mr.mu.Unlock()
	mr.altas[serie.Path] = mr.ahora()
	for id, regla := range mr.reglas {
		condiciones := regla.todasLasCondiciones()
		for i := range condiciones {
			c := &condiciones[i]
			if !c.serieCompatible(serie.TipoDatos) && tipos.CoincidePath(serie.Path, c.Path) {
				log.Printf("Advertencia: regla '%s', %s", id, avisoIncompatible(i, c, serie))
			}
		}
	}
}

// validarAgregacionCompatible verifica que la agregación sea compatible con los tipos de las series.
// Usa el Path para resolver las series (puede incluir wildcards).
func (mr *MotorReglas) validarAgregacionCompatible(condicion *Condicion) error {
	if mr.gestor == nil {
		return nil // No podemos validar sin manager
	}

	// Resolver series por Path (puede ser exacto o patrón wildcard)
	series, err := mr.gestor.ListarSeriesPorPath(condicion.Path)
	if err != nil {
		// Si no se pueden resolver las series, no validar estrictamente
		return nil
	}

	// Validar cada serie
	tiposEncontrados := make(map[tipos.TipoDatos]bool)

	for _, serie := range series {
		tiposEncontrados[serie.TipoDatos] = true

		// Text y Boolean NO permiten agregaciones numéricas (excepto count)
		if serie.TipoDatos == tipos.Text || serie.TipoDatos == tipos.Boolean {
			return fmt.Errorf("agregación '%s' no soportada para serie '%s' de tipo %s (solo 'count' es válido)",
				condicion.Agregacion, serie.Path, serie.TipoDatos)
		}
	}

	// Grupos heterogéneos no permiten agregaciones numéricas
	if len(tiposEncontrados) > 1 {
		return fmt.Errorf("no se puede agregar series de tipos diferentes (encontrados: %v)",
			getTiposKeys(tiposEncontrados))
	}

	return nil
}

// Helper para extraer keys de map
func getTiposKeys(m map[tipos.TipoDatos]bool) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k.String())
	}
	return keys
}

func (mr *MotorReglas) validarAccion(accion *Accion) error {
	return mr.validarAccionConVariables(accion, nil)
}

// validarAccionConVariables valida la acción admitiendo en el destino las
// variables {nombre} capturadas por las condiciones de la regla.
func (mr *MotorReglas) validarAccionConVariables(accion *Accion, variables map[string]bool) error {
	if accion.Tipo == "" {
		return fmt.Errorf("tipo de acción no puede estar vacío")
	}

	if accion.Destino == "" {
		return fmt.Errorf("destino de acción no puede estar vacío")
	}

	// Validar sintaxis de plantilla en Destino
	if err := ValidarPlantilla(accion.Destino); err != nil {
		return fmt.Errorf("plantilla de destino inválida: %v", err)
	}

	// Validar que variables requeridas estén en Parametros (excepto las de contexto)
	if err := ValidarVariablesRequeridasCon(accion.Destino, accion.Parametros, variables); err != nil {
		return fmt.Errorf("variables faltantes en params: %v", err)
	}
	for _, v := range ExtraerVariables(accion.Destino) {
		if valor, existe := accion.Parametros[v]; existe && valor == "" {
			return fmt.Errorf("el destino usa {%s} y ese parámetro está vacío", v)
		}
	}

	return nil
}

// clonarRegla copia la regla con sus condiciones, acciones y parámetros, para
// que quien la recibe no comparta memoria con la del motor.
func clonarRegla(regla *Regla) *Regla {
	copia := *regla
	copia.Condiciones = slices.Clone(regla.Condiciones)
	copia.Recuperacion = slices.Clone(regla.Recuperacion)
	copia.Acciones = clonarAcciones(regla.Acciones)
	copia.AccionesRecuperacion = clonarAcciones(regla.AccionesRecuperacion)
	copia.AccionesSinDatos = clonarAcciones(regla.AccionesSinDatos)
	return &copia
}

func clonarAcciones(acciones []Accion) []Accion {
	copia := slices.Clone(acciones)
	for i := range copia {
		copia[i].Parametros = maps.Clone(copia[i].Parametros)
	}
	return copia
}

// ListarReglas devuelve una copia de las reglas, indexadas por ID. Modificarlas
// no cambia las del motor: para eso están ActualizarRegla y HabilitarRegla.
func (mr *MotorReglas) ListarReglas() map[string]*Regla {
	mr.mu.RLock()
	defer mr.mu.RUnlock()

	copia := make(map[string]*Regla, len(mr.reglas))
	for id, regla := range mr.reglas {
		copia[id] = clonarRegla(regla)
	}
	return copia
}

// ObtenerRegla devuelve una copia de la regla.
func (mr *MotorReglas) ObtenerRegla(id string) (*Regla, error) {
	mr.mu.RLock()
	defer mr.mu.RUnlock()

	regla, existe := mr.reglas[id]
	if !existe {
		return nil, fmt.Errorf("regla '%s' %w", id, errReglaNoEncontrada)
	}

	return clonarRegla(regla), nil
}

func (mr *MotorReglas) existeRegla(id string) bool {
	mr.mu.RLock()
	defer mr.mu.RUnlock()
	_, existe := mr.reglas[id]
	return existe
}

// AgregarReglaEnMemoria agrega una copia de la regla al motor sin persistencia
func (mr *MotorReglas) AgregarReglaEnMemoria(regla *Regla) error {
	defer mr.olvidarAfectadas()
	mr.mu.Lock()
	defer mr.mu.Unlock()

	mr.reglas[regla.ID] = clonarRegla(regla)
	return nil
}

// EliminarReglaEnMemoria elimina una regla del motor sin persistencia
func (mr *MotorReglas) EliminarReglaEnMemoria(id string) error {
	defer mr.olvidarAfectadas()
	mr.mu.Lock()
	defer mr.mu.Unlock()

	if _, existe := mr.reglas[id]; !existe {
		return fmt.Errorf("regla '%s' %w", id, errReglaNoEncontrada)
	}

	delete(mr.reglas, id)
	return nil
}

// ActualizarReglaEnMemoria reemplaza una regla del motor por una copia de la
// recibida, sin persistencia
func (mr *MotorReglas) ActualizarReglaEnMemoria(regla *Regla) error {
	defer mr.olvidarAfectadas()
	mr.mu.Lock()
	defer mr.mu.Unlock()

	if _, existe := mr.reglas[regla.ID]; !existe {
		return fmt.Errorf("regla '%s' %w", regla.ID, errReglaNoEncontrada)
	}

	mr.reglas[regla.ID] = clonarRegla(regla)
	return nil
}

func generarClaveRegla(id string) []byte {
	return []byte("reglas/" + id)
}

func serializarRegla(regla *Regla) ([]byte, error) {
	return tipos.SerializarGob(regla)
}

func deserializarRegla(data []byte) (*Regla, error) {
	var regla Regla
	if err := tipos.DeserializarGob(data, &regla); err != nil {
		return nil, err
	}
	return &regla, nil
}

func (mr *MotorReglas) cargarReglasExistentes() error {
	if mr.db == nil {
		return nil
	}

	iter, err := mr.db.ListarReglas()
	if err != nil {
		return err
	}
	defer iter.Close()

	for iter.Siguiente() {
		regla, err := deserializarRegla(iter.Valor())
		if err != nil {
			continue
		}

		mr.AgregarReglaEnMemoria(regla)
		// Los ejecutores se registran después de Crear: su falta no se avisa acá.
		for _, aviso := range mr.advertenciasCondiciones(regla) {
			log.Printf("Advertencia: regla '%s', %s", regla.ID, aviso)
		}
	}

	return iter.Error()
}

// cargarEstadoMotor restaura si el motor estaba habilitado. Sin un estado
// guardado, queda habilitado.
func (mr *MotorReglas) cargarEstadoMotor() error {
	if mr.db == nil {
		return nil
	}
	valor, existe, err := mr.db.ObtenerEstadoMotor()
	if err != nil {
		return err
	}
	if !existe || len(valor) == 0 || valor[0] != 0 {
		return nil
	}
	mr.mu.Lock()
	mr.habilitado = false
	mr.mu.Unlock()
	log.Printf("ADVERTENCIA: el motor de reglas está DESHABILITADO (se deshabilitó antes del reinicio): no se evaluará ninguna regla hasta habilitarlo")
	return nil
}

// guardarRegla persiste la regla. No toma mr.mu: la escritura no debe frenar
// las evaluaciones.
func (mr *MotorReglas) guardarRegla(regla *Regla) error {
	if mr.db == nil {
		return nil
	}
	reglaBytes, err := serializarRegla(regla)
	if err != nil {
		return fmt.Errorf("error al serializar regla: %v", err)
	}
	if err := mr.db.GuardarRegla(regla.ID, reglaBytes); err != nil {
		return fmt.Errorf("error al guardar regla: %v", err)
	}
	return nil
}

func (mr *MotorReglas) informarCatalogo() {
	if mr.gestor != nil {
		mr.gestor.informarCatalogoS3()
	}
}

// AgregarRegla valida, activa y guarda una regla nueva. Si ya hay una con el
// mismo ID devuelve ErrReglaExistente y no la modifica. Si la regla usa series
// que todavía no existen se acepta con un aviso (ver AdvertenciasRegla).
func (mr *MotorReglas) AgregarRegla(regla *Regla) error {
	if regla == nil {
		return fmt.Errorf("regla no puede ser nil")
	}

	if err := mr.validarRegla(regla); err != nil {
		return errorValidacion{fmt.Sprintf("regla inválida: %v", err)}
	}

	if err := validarNombreUsado(regla); err != nil {
		return err
	}

	if err := mr.agregarReglaNueva(regla); err != nil {
		return err
	}

	log.Printf("Regla '%s' agregada exitosamente", regla.ID)
	mr.registrarAdvertencias(regla)
	mr.informarCatalogo()
	return nil
}

func (mr *MotorReglas) agregarReglaNueva(regla *Regla) error {
	mr.muCambios.Lock()
	defer mr.muCambios.Unlock()

	if mr.existeRegla(regla.ID) {
		return fmt.Errorf("%w: '%s'", ErrReglaExistente, regla.ID)
	}

	// Se activa antes de guardar: antes se guardaba con Activa=false y, al
	// reiniciar el nodo, cargarReglasExistentes la cargaba inactiva (falencia 15).
	regla.Activa = true
	if err := mr.guardarRegla(regla); err != nil {
		return err
	}

	// Una evaluación en curso de una regla eliminada con el mismo ID pudo dejar
	// grupos marcados como disparados: la regla nueva empieza de cero.
	mr.rearmarRegla(regla.ID)
	if err := mr.AgregarReglaEnMemoria(regla); err != nil {
		return err
	}
	mr.marcar(false, regla.ID)
	return nil
}

// EliminarRegla borra una regla. No ejecuta ON RECOVER ni envía ninguna orden:
// si estaba disparada, el actuador queda como estaba y se registra un aviso.
func (mr *MotorReglas) EliminarRegla(id string) error {
	_, err := mr.eliminarConAvisos(id)
	return err
}

// eliminarConAvisos es EliminarRegla, y devuelve además los avisos.
func (mr *MotorReglas) eliminarConAvisos(id string) ([]string, error) {
	disparados, err := mr.eliminarRegla(id)
	if err != nil {
		return nil, err
	}

	log.Printf("Regla '%s' eliminada", id)
	mr.informarCatalogo()
	return registrarAvisos(avisoDisparada(id, disparados)), nil
}

func (mr *MotorReglas) eliminarRegla(id string) ([]grupoRegla, error) {
	mr.muCambios.Lock()
	defer mr.muCambios.Unlock()

	if mr.db != nil {
		if err := mr.db.BorrarRegla(id); err != nil {
			return nil, fmt.Errorf("error al eliminar regla de DB: %v", err)
		}
	}
	if err := mr.EliminarReglaEnMemoria(id); err != nil {
		return nil, err
	}
	return mr.rearmarRegla(id), nil
}

// ActualizarRegla reemplaza una regla existente. Respeta el campo Activa de la
// regla recibida.
func (mr *MotorReglas) ActualizarRegla(regla *Regla) error {
	if regla == nil {
		return fmt.Errorf("regla no puede ser nil")
	}
	return mr.actualizarRegla(regla, false)
}

// ActualizarDefinicionRegla reemplaza el nombre, las condiciones, las acciones
// y la lógica de una regla existente, y conserva si está activa: eso se cambia
// solo con HabilitarRegla. Si la regla no trae nombre, conserva el actual.
// Es lo que hace ALTER RULE en SensorWaveQL.
func (mr *MotorReglas) ActualizarDefinicionRegla(regla *Regla) error {
	if regla == nil {
		return fmt.Errorf("regla no puede ser nil")
	}
	return mr.actualizarRegla(regla, true)
}

func (mr *MotorReglas) actualizarRegla(regla *Regla, conservarActiva bool) error {
	if err := mr.validarRegla(regla); err != nil {
		return errorValidacion{fmt.Sprintf("regla inválida: %v", err)}
	}

	if err := mr.reemplazarRegla(regla, conservarActiva); err != nil {
		return err
	}

	log.Printf("Regla '%s' actualizada", regla.ID)
	mr.registrarAdvertencias(regla)
	mr.informarCatalogo()
	return nil
}

func (mr *MotorReglas) reemplazarRegla(regla *Regla, conservarActiva bool) error {
	mr.muCambios.Lock()
	defer mr.muCambios.Unlock()

	// Se comprueba antes de guardar: si no, quedaba en la base una regla que
	// aparecía recién al reiniciar.
	actual, err := mr.ObtenerRegla(regla.ID)
	if err != nil {
		return err
	}
	if conservarActiva {
		regla.Activa = actual.Activa
		// ALTER RULE sin NAME: se conserva el nombre actual.
		if regla.Nombre == "" {
			regla.Nombre = actual.Nombre
		}
	}
	if err := validarNombreUsado(regla); err != nil {
		return err
	}
	if err := mr.guardarRegla(regla); err != nil {
		return err
	}
	if err := mr.ActualizarReglaEnMemoria(regla); err != nil {
		return err
	}
	mr.rearmarRegla(regla.ID)
	mr.marcar(false, regla.ID)
	return nil
}

// HabilitarRegla activa o desactiva una regla por su ID y guarda el cambio.
// Si no se puede guardar, la regla queda como estaba. Al desactivarla se
// rearman sus grupos, sin enviar ninguna orden: si estaba disparada, el
// actuador queda como estaba y se registra un aviso.
func (mr *MotorReglas) HabilitarRegla(id string, habilitada bool) error {
	_, err := mr.habilitarConAvisos(id, habilitada)
	return err
}

// habilitarConAvisos es HabilitarRegla, y devuelve además los avisos.
func (mr *MotorReglas) habilitarConAvisos(id string, habilitada bool) ([]string, error) {
	disparados, err := mr.cambiarActiva(id, habilitada)
	if err != nil {
		return nil, err
	}

	estado := "habilitada"
	if !habilitada {
		estado = "deshabilitada"
	}
	log.Printf("Regla '%s' %s", id, estado)
	mr.informarCatalogo()
	return registrarAvisos(avisoDisparada(id, disparados)), nil
}

func (mr *MotorReglas) cambiarActiva(id string, habilitada bool) ([]grupoRegla, error) {
	mr.muCambios.Lock()
	defer mr.muCambios.Unlock()

	regla, err := mr.ObtenerRegla(id)
	if err != nil {
		return nil, err
	}
	regla.Activa = habilitada
	if err := mr.guardarRegla(regla); err != nil {
		return nil, err
	}

	mr.mu.Lock()
	mr.reglas[id].Activa = habilitada // muCambios garantiza que sigue existiendo
	mr.mu.Unlock()

	if habilitada {
		mr.marcar(false, id)
		return nil, nil
	}
	return mr.rearmarRegla(id), nil
}
