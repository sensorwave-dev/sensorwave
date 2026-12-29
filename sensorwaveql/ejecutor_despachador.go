package sensorwaveql

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/sensorwave-dev/sensorwave/despachador"
	"github.com/sensorwave-dev/sensorwave/tipos"
)

// EjecutorDespachador ejecuta SensorWaveQL en la nube.
//   - Las consultas (SELECT) combinan S3 y los nodos, como la API REST del
//     despachador, y avisan qué nodos no respondieron.
//   - LIST SERIES, LIST RULES, DESCRIBE, SHOW TAGS y STATUS leen el catálogo.
//   - Con un nodo destino, todas ellas se limitan a ese nodo; si no, abarcan
//     todos. LIST NODES siempre los muestra todos.
//   - Los comandos de administración necesitan un nodo destino
//     (Opciones.Nodo; USE NODE en el shell) y se envían a ese nodo por el
//     plano de control con los métodos …EnNodo.
//   - INSERT no está disponible: los datos nacen en el borde.
type EjecutorDespachador struct {
	gestor *despachador.GestorDespachador
	reloj  func() time.Time
}

// NuevoEjecutorDespachador crea un ejecutor sobre un despachador.
func NuevoEjecutorDespachador(gestor *despachador.GestorDespachador) *EjecutorDespachador {
	return &EjecutorDespachador{gestor: gestor, reloj: time.Now}
}

// Ejecutar implementa Ejecutor.
func (e *EjecutorDespachador) Ejecutar(ctx context.Context, texto string, opciones Opciones) ([]Resultado, error) {
	if opciones.Nodo != "" && !e.gestor.ExisteNodo(opciones.Nodo) {
		return nil, &Error{Estado: http.StatusNotFound, Mensaje: fmt.Sprintf("nodo no encontrado: %s (LIST NODES muestra los nodos)", opciones.Nodo)}
	}
	ejecutar := func(ctx context.Context, s Sentencia) (Resultado, error) {
		return e.ejecutar(ctx, s, opciones.Nodo)
	}
	return ejecutarSentencias(ctx, texto, ejecutar, clasificarErrorDespachador)
}

func clasificarErrorDespachador(err error) int {
	if errors.Is(err, despachador.ErrSerieNoEncontrada) {
		return http.StatusNotFound
	}
	if errors.Is(err, despachador.ErrConsultaDemasiadoGrande) {
		return http.StatusBadRequest
	}
	return despachador.EstadoHTTPErrorComando(err)
}

func resultadoComando(r despachador.ResultadoComandoNodo, err error) (Resultado, error) {
	if err != nil {
		return Resultado{}, err
	}
	return Resultado{Tipo: ResultadoMensaje, Mensaje: fmt.Sprintf("[%s] %s", r.Nodo, r.Mensaje), Advertencias: r.Advertencias}, nil
}

func (e *EjecutorDespachador) ejecutar(ctx context.Context, s Sentencia, nodo string) (Resultado, error) {
	if _, ok := s.(*Insertar); ok {
		return Resultado{}, errorDe(http.StatusBadRequest, s.Posicion(), "INSERT no está disponible en el despachador: los datos nacen en el borde")
	}
	if s.Escribe() && nodo == "" {
		return Resultado{}, errorDe(http.StatusBadRequest, s.Posicion(),
			"este comando cambia un nodo: elija cuál con USE NODE <id> en el shell (o el campo \"nodo\" de /api/ql); LIST NODES muestra los nodos")
	}

	switch s := s.(type) {
	case *CrearSerie:
		return resultadoComando(e.gestor.CrearSerieEnNodo(ctx, nodo, s.Serie))
	case *EliminarSerie:
		return resultadoComando(e.gestor.EliminarSerieEnNodo(ctx, nodo, s.Path))
	case *CrearRegla:
		if s.Modificar {
			return resultadoComando(e.gestor.ActualizarReglaEnNodo(ctx, nodo, s.Regla))
		}
		return resultadoComando(e.gestor.CrearReglaEnNodo(ctx, nodo, s.Regla))
	case *EliminarRegla:
		return resultadoComando(e.gestor.EliminarReglaEnNodo(ctx, nodo, s.ID))
	case *HabilitarRegla:
		return resultadoComando(e.gestor.HabilitarReglaEnNodo(ctx, nodo, s.ID, s.Habilitar))
	case *HabilitarMotor:
		return resultadoComando(e.gestor.HabilitarMotorEnNodo(ctx, nodo, s.Habilitar))
	case *FijarTags:
		return resultadoComando(e.gestor.ActualizarTagsNodo(ctx, nodo, s.Tags))

	case *Seleccionar:
		return e.seleccionar(despachador.ConNodo(ctx, nodo), s, nodo)
	case *ListarSeries:
		return e.listarSeries(s, nodo), nil
	case *Describir:
		return e.describir(s, nodo)
	case *ListarReglas:
		return e.listarReglas(nodo), nil
	case *ListarNodos:
		return e.listarNodos(), nil
	case *MostrarTags:
		return e.mostrarTags(nodo), nil
	case *Estado:
		return e.estado(nodo), nil
	case *Ayuda:
		return ayuda(s.Tema)
	}
	return Resultado{}, errorDe(http.StatusInternalServerError, s.Posicion(), "sentencia no soportada: %T", s)
}

func (e *EjecutorDespachador) seleccionar(ctx context.Context, s *Seleccionar, nodo string) (Resultado, error) {
	ahora := e.reloj()
	inicio, fin, err := rangoTiempo(s, ahora)
	if err != nil {
		return Resultado{}, errorDe(http.StatusBadRequest, s.Posicion(), "%v", err)
	}
	desde, hasta := time.Unix(0, inicio), time.Unix(0, fin)

	var res Resultado
	var incompletas []string
	switch s.Forma {
	case SeleccionPuntos:
		r, err := e.gestor.ConsultarRango(ctx, s.Path, desde, hasta)
		if err != nil {
			return Resultado{}, err
		}
		r.Series = e.nombresSeries(s.Path, r.Series, r.Nodos, nodo)
		res, incompletas = tablaRango(r, s.Limite), r.SeriesIncompletas
	case SeleccionUltimo:
		var pDesde, pHasta *time.Time
		if len(s.Donde) > 0 {
			pDesde, pHasta = &desde, &hasta
		}
		r, err := e.gestor.ConsultarUltimoPunto(ctx, s.Path, pDesde, pHasta)
		if err != nil {
			return Resultado{}, err
		}
		r.Series = e.nombresSeries(s.Path, r.Series, r.Nodos, nodo)
		res, incompletas = tablaPunto(r), r.SeriesIncompletas
	default:
		if s.Intervalo > 0 {
			if err := validarIntervalos(s, inicio, fin); err != nil {
				return Resultado{}, errorDe(http.StatusBadRequest, s.Posicion(), "%v", err)
			}
			r, err := e.gestor.ConsultarAgregacionTemporal(ctx, s.Path, desde, hasta, s.Agregaciones, s.Intervalo)
			if err != nil {
				return Resultado{}, err
			}
			r.Series = e.nombresSeries(s.Path, r.Series, r.Nodos, nodo)
			res, incompletas = tablaAgregacionTemporal(r, s.Nombres, s.Limite), r.SeriesIncompletas
		} else {
			r, err := e.gestor.ConsultarAgregacion(ctx, s.Path, desde, hasta, s.Agregaciones)
			if err != nil {
				return Resultado{}, err
			}
			r.Series = e.nombresSeries(s.Path, r.Series, r.Nodos, nodo)
			res, incompletas = tablaAgregacion(r, s.Nombres), r.SeriesIncompletas
		}
	}
	if aviso := avisoParcial(incompletas, res.NodosNoDisponibles); aviso != "" {
		res.Advertencias = append(res.Advertencias, aviso)
	}
	return res, nil
}

// avisoParcial dice a qué series les pueden faltar datos y, si fue por un nodo,
// cuál. Nombra pocas: la lista completa está en el resultado de la consulta.
func avisoParcial(incompletas, nodos []string) string {
	if len(incompletas) == 0 {
		return ""
	}
	const maximo = 5
	aviso := "resultado parcial: pueden faltar datos de " + enumerar(incompletas, maximo)
	switch {
	case len(nodos) == 1:
		aviso += fmt.Sprintf(" (%s no respondió o se cortó)", nodos[0])
	case len(nodos) > 1:
		aviso += fmt.Sprintf(" (%s no respondieron o se cortaron)", enumerar(nodos, maximo))
	}
	return aviso
}

// enumerar une los nombres: "a, b y c", o "a, b y 4 más" si superan el máximo.
func enumerar(nombres []string, maximo int) string {
	partes := nombres
	if len(nombres) > maximo {
		partes = append(slices.Clone(nombres[:maximo]), fmt.Sprintf("%d más", len(nombres)-maximo))
	}
	ultimo := len(partes) - 1
	if ultimo == 0 {
		return partes[0]
	}
	return strings.Join(partes[:ultimo], ", ") + " y " + partes[ultimo]
}

// nombresSeries agrega el nodo a los paths que están en más de un nodo. Lo mira
// en el catálogo y no en el resultado, para que el nombre no cambie según qué
// nodo tenga datos o responda. Con un nodo elegido no hace falta.
func (e *EjecutorDespachador) nombresSeries(patron string, series, nodos []string, elegido string) []string {
	if elegido != "" {
		return series
	}
	veces := make(map[string]int)
	for _, info := range e.gestor.ListarSeries(patron) {
		veces[info.Path]++
	}
	nombres := make([]string, len(series))
	for i, path := range series {
		nombres[i] = path
		if veces[path] > 1 && i < len(nodos) {
			nombres[i] = despachador.NombreConNodo(path, nodos[i])
		}
	}
	return nombres
}

func (e *EjecutorDespachador) listarSeries(s *ListarSeries, nodo string) Resultado {
	var series []tipos.Serie
	var nodos []string
	for _, info := range e.gestor.ListarSeries(s.Patron) {
		if nodo != "" && info.NodoID != nodo {
			continue
		}
		if len(s.Tags) > 0 && !tieneTags(info.Tags, s.Tags) {
			continue
		}
		series = append(series, info.Serie)
		nodos = append(nodos, info.NodoID)
	}
	if nodos == nil {
		nodos = []string{}
	}
	return tablaSeries(series, nodos)
}

func (e *EjecutorDespachador) describir(s *Describir, nodo string) (Resultado, error) {
	if nodo != "" {
		catalogo, _ := e.gestor.ObtenerNodo(nodo)
		serie, ok := catalogo.Series[s.Path]
		if !ok {
			return Resultado{}, errorDe(http.StatusNotFound, s.Posicion(), "serie no encontrada en el nodo %s: %s", nodo, s.Path)
		}
		return tablaDetalleSerie(serie, nodo), nil
	}
	info := e.gestor.ObtenerSerie(s.Path)
	if info == nil {
		return Resultado{}, errorDe(http.StatusNotFound, s.Posicion(), "serie no encontrada: %s", s.Path)
	}
	res := tablaDetalleSerie(info.Serie, info.NodoID)
	var otros []string
	for _, otra := range e.gestor.ListarSeries(s.Path) {
		if otra.NodoID != info.NodoID {
			otros = append(otros, otra.NodoID)
		}
	}
	if len(otros) > 0 {
		res.Advertencias = append(res.Advertencias, fmt.Sprintf("la serie también está en %s: elija el nodo con USE NODE <id> en el shell (o el campo \"nodo\" de /api/ql)", strings.Join(otros, ", ")))
	}
	return res, nil
}

func (e *EjecutorDespachador) listarReglas(nodo string) Resultado {
	infos := e.gestor.ListarReglas(nodo, false)
	sort.Slice(infos, func(i, j int) bool {
		if infos[i].NodoID != infos[j].NodoID {
			return infos[i].NodoID < infos[j].NodoID
		}
		return infos[i].ID < infos[j].ID
	})
	reglas := make([]tipos.Regla, len(infos))
	nodos := make([]string, len(infos))
	apagados := map[string]bool{}
	for i, info := range infos {
		reglas[i], nodos[i] = info.Regla, info.NodoID
	}
	res := tablaReglas(reglas, nodos)
	for _, n := range e.gestor.ListarNodos() {
		if (nodo == "" || n.NodoID == nodo) && n.ReglasHabilitadas != nil && !*n.ReglasHabilitadas && !apagados[n.NodoID] {
			apagados[n.NodoID] = true
			res.Advertencias = append(res.Advertencias, fmt.Sprintf("el motor de reglas del nodo %s está deshabilitado: no evalúa ninguna regla", n.NodoID))
		}
	}
	return res
}

func (e *EjecutorDespachador) listarNodos() Resultado {
	nodos := e.gestor.ListarNodos()
	sort.Slice(nodos, func(i, j int) bool { return nodos[i].NodoID < nodos[j].NodoID })
	res := Resultado{Tipo: ResultadoTabla, Columnas: []string{"nodo", "direccion", "series", "reglas", "motor_reglas", "actualizado", "tags"}}
	for _, n := range nodos {
		var motor, actualizado any
		if n.ReglasHabilitadas != nil {
			motor = textoHabilitado(*n.ReglasHabilitadas)
		}
		if n.Actualizado > 0 {
			actualizado = formatearTiempo(n.Actualizado)
		}
		res.Filas = append(res.Filas, []any{n.NodoID, n.Direccion, len(n.Series), len(n.Reglas), motor, actualizado, formatearTags(n.Tags)})
	}
	return res
}

func (e *EjecutorDespachador) mostrarTags(nodo string) Resultado {
	if nodo != "" {
		catalogo, _ := e.gestor.ObtenerNodo(nodo)
		return tablaTags(catalogo.Tags)
	}
	nodos := e.gestor.ListarNodos()
	sort.Slice(nodos, func(i, j int) bool { return nodos[i].NodoID < nodos[j].NodoID })
	res := Resultado{Tipo: ResultadoTabla, Columnas: []string{"nodo", "clave", "valor"}}
	for _, n := range nodos {
		for _, fila := range tablaTags(n.Tags).Filas {
			res.Filas = append(res.Filas, append([]any{n.NodoID}, fila...))
		}
	}
	return res
}

func (e *EjecutorDespachador) estado(nodo string) Resultado {
	res := Resultado{Tipo: ResultadoTabla, Columnas: []string{"campo", "valor"}}
	if nodo == "" {
		stats := e.gestor.ObtenerEstadisticas()
		res.Filas = [][]any{
			{"modo", "despachador"},
			{"nodos", stats.NumNodos},
			{"series", stats.NumSeries},
			{"reglas", stats.NumReglas},
		}
		return res
	}
	catalogo, _ := e.gestor.ObtenerNodo(nodo)
	activas := 0
	for _, r := range catalogo.Reglas {
		if r.Activa {
			activas++
		}
	}
	var motor, actualizado any
	if catalogo.ReglasHabilitadas != nil {
		motor = textoHabilitado(*catalogo.ReglasHabilitadas)
	}
	if catalogo.Actualizado > 0 {
		actualizado = formatearTiempo(catalogo.Actualizado)
	}
	res.Filas = [][]any{
		{"modo", "despachador"},
		{"nodo", nodo},
		{"series", len(catalogo.Series)},
		{"reglas", len(catalogo.Reglas)},
		{"reglas_activas", activas},
		{"motor_reglas", motor},
		{"catalogo_actualizado", actualizado},
		{"tags", formatearTags(catalogo.Tags)},
	}
	return res
}
