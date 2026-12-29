package borde

// Evaluación de las condiciones de una regla en un instante.
//
// Una condición tiene tres resultados por grupo: se cumple, no se cumple o no
// se sabe. No se sabe cuando ninguna serie del grupo tiene datos en la ventana,
// o cuando no se pudieron leer: son casos distintos, porque solo el primero
// ejecuta ON NODATA.
//
// Las series se leen de a una, y no con ConsultarUltimoPunto o
// ConsultarAgregacion, porque esas consultas omiten tanto las series sin datos
// como las que dieron error.

import (
	"log"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/sensorwave-dev/sensorwave/internal/opciones"
	"github.com/sensorwave-dev/sensorwave/tipos"
)

type veredicto int8

const (
	noSeSabe veredicto = iota
	noCumple
	cumple
)

func veredictoDe(b bool) veredicto {
	if b {
		return cumple
	}
	return noCumple
}

// resultadoGrupo es el resultado de una condición, o de varias combinadas,
// para un grupo.
type resultadoGrupo struct {
	veredicto veredicto
	// callado: no se sabe, y la causa es que no hay datos. Si es false con
	// noSeSabe, hubo un error de lectura o todavía es pronto para decirlo.
	callado   bool
	evaluados []ValorEvaluado
}

// ValorEvaluado es el valor con el que se decidió una condición. Los
// ejecutores reciben uno por condición en valores["_evaluados"], y
// CrearEjecutorPublicar los envía en el campo "evaluado".
type ValorEvaluado struct {
	Patron     string      `json:"patron"`               // Path de la condición
	Agregacion string      `json:"agregacion,omitempty"` // vacía: último valor
	Serie      string      `json:"serie,omitempty"`      // vacía si se agregaron varias series (ALL)
	Valor      interface{} `json:"valor"`
	// InstanteDato es cuándo se midió el dato que decidió. Solo con el último
	// valor de una serie: una agregación no tiene un único tiempo.
	InstanteDato time.Time `json:"instante_dato,omitzero"`
}

// lecturaSerie es lo que una condición ve de una serie.
type lecturaSerie struct {
	serie string
	valor interface{} // nil: sin datos en la ventana
	// tiempo del dato; cero si valor es una agregación.
	tiempo time.Time
	// indeciso: hubo un error, o la serie está callada pero el nodo la conoce
	// hace menos de una ventana (recién arrancó, o se acaba de crear).
	indeciso bool
}

// ventana devuelve el rango que mira la condición: los últimos VentanaT hasta
// el instante de evaluación. Incluye lo que llegó apenas adelantado, dentro de
// ToleranciaFuturo: el reloj de un dispositivo puede ir unos segundos adelante.
func (mr *MotorReglas) ventana(condicion *Condicion, instante time.Time) (inicio, fin time.Time) {
	fin = instante
	if mr.gestor != nil {
		fin = opciones.Sumar(fin, mr.gestor.local.tolerancia)
	}
	return instante.Add(-condicion.VentanaT), fin
}

// grupoEvaluado reúne lo que se sabe de un grupo en una evaluación.
type grupoEvaluado struct {
	grupoRegla
	disparo      resultadoGrupo // condiciones de WHEN
	recuperacion resultadoGrupo // condiciones de RECOVER WHEN; sin ellas, la negación de disparo
}

// evaluarGrupos evalúa la regla para cada grupo. Las condiciones con variables
// se combinan por grupo; las que no tienen variables valen para todos. Los
// grupos salen de las series que existen: uno sin datos también está.
func (mr *MotorReglas) evaluarGrupos(regla *Regla, instante time.Time) map[string]grupoEvaluado {
	grupos := make(map[string]grupoEvaluado)
	if len(regla.Condiciones) == 0 {
		return grupos
	}

	series, existe := mr.seriesYGrupos(regla)

	rec := make([]map[string][]tipos.Serie, len(regla.Recuperacion))
	for i := range regla.Recuperacion {
		rec[i], _ = mr.seriesPorGrupo(&regla.Recuperacion[i])
	}

	// Una condición sin variables se lee una sola vez para todos los grupos.
	comunes := make(map[*Condicion]resultadoGrupo)
	evaluar := func(c *Condicion, porGrupo map[string][]tipos.Serie, clave string, todas bool) resultadoGrupo {
		if vars, _ := tipos.VariablesPatron(c.Path); len(vars) > 0 {
			return mr.evaluarSeries(c, porGrupo[clave], instante, todas)
		}
		r, ya := comunes[c]
		if !ya {
			r = mr.evaluarSeries(c, porGrupo[""], instante, todas)
			comunes[c] = r
		}
		return r
	}

	for clave, capturas := range existe {
		g := grupoEvaluado{grupoRegla: grupoRegla{clave: clave, capturas: capturas}}
		partes := make([]resultadoGrupo, len(regla.Condiciones))
		for i := range regla.Condiciones {
			partes[i] = evaluar(&regla.Condiciones[i], series[i], clave, false)
		}
		g.disparo = combinar(regla.Logica, partes)

		if len(regla.Recuperacion) == 0 {
			g.recuperacion = g.disparo
			switch g.disparo.veredicto {
			case cumple:
				g.recuperacion.veredicto = noCumple
			case noCumple:
				g.recuperacion.veredicto = cumple
			}
		} else {
			partes = make([]resultadoGrupo, len(regla.Recuperacion))
			for i := range regla.Recuperacion {
				partes[i] = evaluar(&regla.Recuperacion[i], rec[i], clave, true)
			}
			g.recuperacion = combinar(regla.LogicaRecuperacion, partes)
		}
		grupos[clave] = g
	}
	return grupos
}

// seriesYGrupos devuelve las series de cada condición de WHEN, por grupo, y las
// capturas de los grupos que existen.
func (mr *MotorReglas) seriesYGrupos(regla *Regla) ([]map[string][]tipos.Serie, map[string]map[string]string) {
	series := make([]map[string][]tipos.Serie, len(regla.Condiciones))
	existe := make(map[string]map[string]string) // clave -> capturas
	conVariables := len(variablesRegla(regla)) > 0
	for i := range regla.Condiciones {
		c := &regla.Condiciones[i]
		vars, _ := tipos.VariablesPatron(c.Path)
		var capturas map[string]map[string]string
		series[i], capturas = mr.seriesPorGrupo(c)
		if conVariables && len(vars) == 0 {
			continue // no define grupos
		}
		for clave, c := range capturas {
			existe[clave] = c
		}
	}
	return series, existe
}

func (mr *MotorReglas) gruposExistentes(regla *Regla) map[string]map[string]string {
	_, existe := mr.seriesYGrupos(regla)
	return existe
}

// seriesPorGrupo reparte por grupo, ordenadas por path, las series existentes
// que la condición puede evaluar. Las de un tipo incompatible se ignoran.
func (mr *MotorReglas) seriesPorGrupo(c *Condicion) (map[string][]tipos.Serie, map[string]map[string]string) {
	porGrupo := make(map[string][]tipos.Serie)
	capturas := make(map[string]map[string]string)
	if mr.gestor == nil {
		return porGrupo, capturas
	}
	series, err := mr.gestor.ListarSeriesPorPath(c.Path)
	if err != nil {
		return porGrupo, capturas
	}
	slices.SortFunc(series, func(a, b tipos.Serie) int { return strings.Compare(a.Path, b.Path) })
	for _, s := range series {
		if !c.serieCompatible(s.TipoDatos) {
			continue
		}
		v, ok := tipos.CapturarVariables(s.Path, c.Path)
		if !ok {
			continue
		}
		clave := claveCapturas(v)
		porGrupo[clave] = append(porGrupo[clave], s)
		capturas[clave] = v
	}
	return porGrupo, capturas
}

// combinar une condiciones con AND u OR. En AND alcanza una que no se cumple, y
// en OR una que se cumple, aunque de otras no se sepa.
func combinar(logica TipoLogica, partes []resultadoGrupo) resultadoGrupo {
	decide, resto := noCumple, cumple // AND
	if logica == LogicaOR {
		decide, resto = cumple, noCumple
	}
	res := resultadoGrupo{veredicto: resto, callado: true}
	for _, p := range partes {
		res.evaluados = append(res.evaluados, p.evaluados...)
		switch {
		case res.veredicto == decide:
		case p.veredicto == decide:
			res.veredicto = decide
		case p.veredicto == noSeSabe:
			res.veredicto = noSeSabe
			res.callado = res.callado && p.callado
		}
	}
	res.callado = res.callado && res.veredicto == noSeSabe
	return res
}

// evaluarSeries evalúa una condición sobre las series de un grupo. Con
// AgregarSeries (ALL) las agrega y compara un solo valor. Si no, con todas en
// false (WHEN) alcanza con que cumpla una; con todas en true (RECOVER WHEN)
// tienen que cumplir todas las que tienen datos.
func (mr *MotorReglas) evaluarSeries(c *Condicion, series []tipos.Serie, instante time.Time, todas bool) resultadoGrupo {
	if len(series) == 0 {
		return resultadoGrupo{veredicto: noCumple} // ninguna serie: nunca se cumplió
	}
	lecturas := make([]lecturaSerie, len(series))
	indecisa := false
	var conDatos []lecturaSerie
	for i, s := range series {
		lecturas[i] = mr.leerSerie(c, s, instante)
		indecisa = indecisa || lecturas[i].indeciso
		if lecturas[i].valor != nil {
			conDatos = append(conDatos, lecturas[i])
		}
	}
	evaluado := func(l lecturaSerie) []ValorEvaluado {
		agregacion := string(c.Agregacion)
		if c.sinAgregacion() {
			agregacion = ""
		}
		return []ValorEvaluado{{Patron: c.Path, Agregacion: agregacion, Serie: l.serie, Valor: l.valor, InstanteDato: l.tiempo}}
	}
	compara := func(valor interface{}) bool { return mr.aplicarOperador(valor, c.Operador, c.Valor) }

	if c.AgregarSeries {
		if c.sinAgregacion() {
			// Guardada antes de que se rechazara (falencia 4): no se sabe qué
			// valor comparar, y no decide nada.
			return resultadoGrupo{}
		}
		if c.Agregacion == AgregacionConteo {
			// Cuenta las series con datos. Las indecisas podrían sumar: solo se
			// sabe el resultado si es el mismo en todos los casos.
			n, dudosas := 0, 0
			for _, l := range lecturas {
				if l.indeciso {
					dudosas++
				} else if l.valor != 0.0 {
					n++
				}
			}
			v := veredictoDe(compara(float64(n)))
			for extra := 1; extra <= dudosas; extra++ {
				if veredictoDe(compara(float64(n+extra))) != v {
					return resultadoGrupo{}
				}
			}
			return resultadoGrupo{veredicto: v, evaluados: evaluado(lecturaSerie{valor: float64(n)})}
		}
		if len(conDatos) == 0 {
			return resultadoGrupo{callado: !indecisa}
		}
		numeros := make([]float64, 0, len(conDatos))
		for _, l := range conDatos {
			numeros = append(numeros, l.valor.(float64))
		}
		valor, err := CalcularAgregacionSimple(numeros, c.Agregacion)
		if err != nil {
			return resultadoGrupo{}
		}
		return resultadoGrupo{veredicto: veredictoDe(compara(valor)), evaluados: evaluado(lecturaSerie{valor: valor})}
	}

	if len(conDatos) == 0 {
		return resultadoGrupo{callado: !indecisa}
	}
	decide := cumple
	if todas {
		decide = noCumple
	}
	for _, l := range conDatos {
		if veredictoDe(compara(l.valor)) == decide {
			return resultadoGrupo{veredicto: decide, evaluados: evaluado(l)}
		}
	}
	if indecisa {
		return resultadoGrupo{} // la que falta podría cambiar el resultado
	}
	resto := noCumple
	if todas {
		resto = cumple
	}
	return resultadoGrupo{veredicto: resto, evaluados: evaluado(conDatos[0])}
}

// leerSerie devuelve el último valor de la serie en la ventana, o su
// agregación. COUNT vale 0 si no hay datos.
func (mr *MotorReglas) leerSerie(c *Condicion, serie tipos.Serie, instante time.Time) lecturaSerie {
	lectura := lecturaSerie{serie: serie.Path}
	if err := mr.gestor.entrar(); err != nil {
		lectura.indeciso = true
		return lectura
	}
	defer mr.gestor.enVuelo.Done()

	inicio, fin := mr.ventana(c, instante)
	puntos, err := mr.gestor.consultarRangoSerie(serie, inicio, fin)
	if err != nil {
		log.Printf("Motor de reglas: no se pudo leer %s: %v", serie.Path, err)
		lectura.indeciso = true
		return lectura
	}
	if len(puntos) == 0 {
		lectura.indeciso = instante.Sub(mr.conocidaDesde(serie.Path)) < c.VentanaT
		if c.Agregacion == AgregacionConteo && !lectura.indeciso {
			lectura.valor = 0.0
		}
		return lectura
	}

	switch {
	case c.sinAgregacion():
		ultimo := puntos[len(puntos)-1] // van ordenados por tiempo
		lectura.valor, lectura.tiempo = ultimo.Valor, time.Unix(0, ultimo.Tiempo)
	case c.Agregacion == AgregacionConteo:
		lectura.valor = float64(len(puntos))
	default:
		numeros := make([]float64, 0, len(puntos))
		for _, p := range puntos {
			if v, err := convertirAFloat64(p.Valor); err == nil && !math.IsNaN(v) {
				numeros = append(numeros, v)
			}
		}
		if valor, err := CalcularAgregacionSimple(numeros, c.Agregacion); err == nil {
			lectura.valor = valor
		}
	}
	return lectura
}

// olvidarSerie descarta lo anotado de una serie eliminada.
func (mr *MotorReglas) olvidarSerie(path string) {
	mr.mu.Lock()
	delete(mr.altas, path)
	mr.mu.Unlock()
}

// conocidaDesde es desde cuándo este proceso puede recibir datos de la serie:
// desde que se creó o, si ya existía, desde que arrancó el nodo. Antes de una
// ventana completa no se la considera callada: después de un apagón, todas lo
// parecerían.
func (mr *MotorReglas) conocidaDesde(path string) time.Time {
	mr.mu.RLock()
	defer mr.mu.RUnlock()
	if alta, ok := mr.altas[path]; ok {
		return alta
	}
	return mr.inicio
}
