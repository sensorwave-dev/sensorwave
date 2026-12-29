package despachador

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net/http"
	"time"

	"github.com/sensorwave-dev/sensorwave/tipos"
)

func responderErrorConsulta(w http.ResponseWriter, err error) {
	if errors.Is(err, context.Canceled) {
		// El cliente abortó; no hace falta (ni suele ser posible) responder.
		return
	}
	tipos.EnviarError(w, EstadoHTTPErrorConsulta(err), err.Error())
}

// EstadoHTTPErrorConsulta clasifica un error de una consulta: 404 si ninguna
// serie coincide, 400 si es demasiado grande y 500 en otro caso.
func EstadoHTTPErrorConsulta(err error) int {
	if errors.Is(err, ErrConsultaDemasiadoGrande) {
		return http.StatusBadRequest
	}
	if errors.Is(err, ErrSerieNoEncontrada) {
		return http.StatusNotFound
	}
	return http.StatusInternalServerError
}

// FloatNulo es un alias para tipos.FloatNulo para uso en este paquete
type FloatNulo = tipos.FloatNulo

// ============================================================================
// HANDLERS EXPORTADOS - API REST del despachador
// Cada handler recibe el gestor y retorna un http.HandlerFunc
// ============================================================================

// HandlerStatus retorna el estado actual del despachador (nodos y series)
func HandlerStatus(gestor *GestorDespachador) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		stats := gestor.ObtenerEstadisticas()
		respuesta := StatusResponse{
			NumNodos:  stats.NumNodos,
			NumSeries: stats.NumSeries,
		}
		tipos.EnviarJSON(w, respuesta)
	}
}

// HandlerListarNodos lista todos los nodos registrados
func HandlerListarNodos(gestor *GestorDespachador) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		nodos := gestor.ListarNodos()
		tipos.EnviarJSON(w, nodos)
	}
}

// HandlerListarSeries lista series según patrón de búsqueda.
// Query param: ?patron=<filtro MQTT> (opcional, default: "#"). El patrón debe ir
// escapado en la URL ('+' y '#' tienen significado propio en una URL).
func HandlerListarSeries(gestor *GestorDespachador) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		patron := r.URL.Query().Get("patron")
		if patron == "" {
			patron = "#"
		}
		if err := tipos.ValidarPatron(patron); err != nil {
			tipos.EnviarError(w, http.StatusBadRequest, err.Error())
			return
		}

		series := gestor.ListarSeries(patron)

		// Convertir a formato JSON
		respuesta := make([]SerieResponse, len(series))
		for i, si := range series {
			respuesta[i] = serieToResponse(si)
		}

		tipos.EnviarJSON(w, respuesta)
	}
}

// HandlerObtenerSerie obtiene información de una serie específica por path
// Path param: /api/series/{path...}
func HandlerObtenerSerie(gestor *GestorDespachador) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		path := r.PathValue("path")
		if path == "" {
			tipos.EnviarError(w, http.StatusBadRequest, "path de serie requerido")
			return
		}

		serie := gestor.ObtenerSerie(path)
		if serie == nil {
			tipos.EnviarError(w, http.StatusNotFound, fmt.Sprintf("serie '%s' no encontrada", path))
			return
		}

		tipos.EnviarJSON(w, serieToResponse(*serie))
	}
}

// HandlerConsultarRango consulta datos de una serie en un rango de tiempo
// POST /api/consulta/rango
// Body: {"serie": "...", "tiempo_inicio": nanos, "tiempo_fin": nanos}
func HandlerConsultarRango(gestor *GestorDespachador) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req ConsultaRangoRequest
		if err := tipos.LeerJSON(r, &req); err != nil {
			tipos.EnviarError(w, tipos.EstadoErrorCuerpo(err), err.Error())
			return
		}

		if req.Serie == "" {
			tipos.EnviarError(w, http.StatusBadRequest, "serie requerida")
			return
		}

		tiempoInicio := time.Unix(0, req.TiempoInicio)
		tiempoFin := time.Unix(0, req.TiempoFin)

		ctx, crono := medirSolicitud(r)
		resultado, err := gestor.ConsultarRango(ctx, req.Serie, tiempoInicio, tiempoFin)
		escribirTiempos(w, crono)
		if err != nil {
			responderErrorConsulta(w, err)
			return
		}

		respuesta := ConsultaRangoResponse{
			Series:             resultado.Series,
			Nodos:              resultado.Nodos,
			Tiempos:            resultado.Tiempos,
			Valores:            matrizParaJSON(resultado.Valores),
			NodosNoDisponibles: resultado.NodosNoDisponibles,
			SeriesIncompletas:  resultado.SeriesIncompletas,
		}

		tipos.EnviarJSON(w, respuesta)
	}
}

// HandlerConsultarUltimo consulta el último punto de una serie
// POST /api/consulta/ultimo
// Body: {"serie": "...", "tiempo_inicio": nanos (opc), "tiempo_fin": nanos (opc)}
func HandlerConsultarUltimo(gestor *GestorDespachador) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req ConsultaUltimoRequest
		if err := tipos.LeerJSON(r, &req); err != nil {
			tipos.EnviarError(w, tipos.EstadoErrorCuerpo(err), err.Error())
			return
		}

		if req.Serie == "" {
			tipos.EnviarError(w, http.StatusBadRequest, "serie requerida")
			return
		}

		var tiempoInicio, tiempoFin *time.Time
		if req.TiempoInicio != nil {
			t := time.Unix(0, *req.TiempoInicio)
			tiempoInicio = &t
		}
		if req.TiempoFin != nil {
			t := time.Unix(0, *req.TiempoFin)
			tiempoFin = &t
		}

		ctx, crono := medirSolicitud(r)
		resultado, err := gestor.ConsultarUltimoPunto(ctx, req.Serie, tiempoInicio, tiempoFin)
		escribirTiempos(w, crono)
		if err != nil {
			responderErrorConsulta(w, err)
			return
		}

		respuesta := ConsultaUltimoResponse{
			Series:             resultado.Series,
			Nodos:              resultado.Nodos,
			Tiempos:            resultado.Tiempos,
			Valores:            filaParaJSON(resultado.Valores),
			NodosNoDisponibles: resultado.NodosNoDisponibles,
			SeriesIncompletas:  resultado.SeriesIncompletas,
		}

		tipos.EnviarJSON(w, respuesta)
	}
}

// HandlerConsultarAgregacion consulta agregaciones de una serie
// POST /api/consulta/agregacion
// Body: {"serie": "...", "tiempo_inicio": nanos, "tiempo_fin": nanos, "agregaciones": ["promedio", "maximo"]}
func HandlerConsultarAgregacion(gestor *GestorDespachador) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req ConsultaAgregacionRequest
		if err := tipos.LeerJSON(r, &req); err != nil {
			tipos.EnviarError(w, tipos.EstadoErrorCuerpo(err), err.Error())
			return
		}

		if req.Serie == "" {
			tipos.EnviarError(w, http.StatusBadRequest, "serie requerida")
			return
		}
		if len(req.Agregaciones) == 0 {
			tipos.EnviarError(w, http.StatusBadRequest, "debe especificar al menos una agregación")
			return
		}

		// Convertir strings a TipoAgregacion
		agregaciones := make([]tipos.TipoAgregacion, len(req.Agregaciones))
		for i, a := range req.Agregaciones {
			agregaciones[i] = tipos.TipoAgregacion(a)
		}

		tiempoInicio := time.Unix(0, req.TiempoInicio)
		tiempoFin := time.Unix(0, req.TiempoFin)

		ctx, crono := medirSolicitud(r)
		resultado, err := gestor.ConsultarAgregacion(ctx, req.Serie, tiempoInicio, tiempoFin, agregaciones)
		escribirTiempos(w, crono)
		if err != nil {
			responderErrorConsulta(w, err)
			return
		}

		// Convertir TipoAgregacion a strings
		agregacionesStr := make([]string, len(resultado.Agregaciones))
		for i, a := range resultado.Agregaciones {
			agregacionesStr[i] = string(a)
		}

		// NaN (una serie sin datos legibles) no es JSON válido: va como null.
		valores := make([][]FloatNulo, len(resultado.Valores))
		for i, fila := range resultado.Valores {
			valores[i] = make([]FloatNulo, len(fila))
			for j, valor := range fila {
				valores[i][j] = FloatNulo(valor)
			}
		}

		respuesta := ConsultaAgregacionResponse{
			Series:             resultado.Series,
			Nodos:              resultado.Nodos,
			Agregaciones:       agregacionesStr,
			Valores:            valores,
			NodosNoDisponibles: resultado.NodosNoDisponibles,
			SeriesIncompletas:  resultado.SeriesIncompletas,
		}

		tipos.EnviarJSON(w, respuesta)
	}
}

// HandlerConsultarAgregacionTemporal consulta agregaciones temporales (downsampling)
// POST /api/consulta/agregacion-temporal
// Body: {"serie": "...", "tiempo_inicio": nanos, "tiempo_fin": nanos, "agregaciones": [...], "intervalo": nanos}
func HandlerConsultarAgregacionTemporal(gestor *GestorDespachador) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req ConsultaAgregacionTemporalRequest
		if err := tipos.LeerJSON(r, &req); err != nil {
			tipos.EnviarError(w, tipos.EstadoErrorCuerpo(err), err.Error())
			return
		}

		if req.Serie == "" {
			tipos.EnviarError(w, http.StatusBadRequest, "serie requerida")
			return
		}
		if len(req.Agregaciones) == 0 {
			tipos.EnviarError(w, http.StatusBadRequest, "debe especificar al menos una agregación")
			return
		}
		if req.Intervalo <= 0 {
			tipos.EnviarError(w, http.StatusBadRequest, "intervalo debe ser mayor a cero")
			return
		}

		// Convertir strings a TipoAgregacion
		agregaciones := make([]tipos.TipoAgregacion, len(req.Agregaciones))
		for i, a := range req.Agregaciones {
			agregaciones[i] = tipos.TipoAgregacion(a)
		}

		tiempoInicio := time.Unix(0, req.TiempoInicio)
		tiempoFin := time.Unix(0, req.TiempoFin)
		intervalo := time.Duration(req.Intervalo)

		ctx, crono := medirSolicitud(r)
		resultado, err := gestor.ConsultarAgregacionTemporal(ctx, req.Serie, tiempoInicio, tiempoFin, agregaciones, intervalo)
		escribirTiempos(w, crono)
		if err != nil {
			responderErrorConsulta(w, err)
			return
		}

		// Convertir TipoAgregacion a strings
		agregacionesStr := make([]string, len(resultado.Agregaciones))
		for i, a := range resultado.Agregaciones {
			agregacionesStr[i] = string(a)
		}

		// Convertir [][][]float64 a [][][]FloatNulo para serializar NaN como null en JSON
		valoresFloatNulo := make([][][]FloatNulo, len(resultado.Valores))
		for i, agregacion := range resultado.Valores {
			valoresFloatNulo[i] = make([][]FloatNulo, len(agregacion))
			for j, bucket := range agregacion {
				valoresFloatNulo[i][j] = make([]FloatNulo, len(bucket))
				for k, valor := range bucket {
					valoresFloatNulo[i][j][k] = FloatNulo(valor)
				}
			}
		}

		respuesta := ConsultaAgregacionTemporalResponse{
			Series:             resultado.Series,
			Nodos:              resultado.Nodos,
			Tiempos:            resultado.Tiempos,
			Agregaciones:       agregacionesStr,
			Valores:            valoresFloatNulo,
			NodosNoDisponibles: resultado.NodosNoDisponibles,
			SeriesIncompletas:  resultado.SeriesIncompletas,
		}

		tipos.EnviarJSON(w, respuesta)
	}
}

// ============================================================================
// HANDLERS DE REGLAS
// ============================================================================

// ReglaResponse es la respuesta JSON para una regla
type ReglaResponse struct {
	ID          string            `json:"id"`
	Nombre      string            `json:"nombre"`
	Activa      bool              `json:"activa"`
	Logica      string            `json:"logica"`
	NodoID      string            `json:"nodo_id"`
	Condiciones []tipos.Condicion `json:"condiciones"`
	Acciones    []tipos.Accion    `json:"acciones"`

	Recuperacion         []tipos.Condicion `json:"recuperacion,omitempty"`
	LogicaRecuperacion   string            `json:"logica_recuperacion,omitempty"`
	AccionesRecuperacion []tipos.Accion    `json:"acciones_recuperacion,omitempty"`
	AccionesSinDatos     []tipos.Accion    `json:"acciones_sin_datos,omitempty"`
}

func reglaAResponse(r tipos.Regla, nodoID string) ReglaResponse {
	return ReglaResponse{
		ID: r.ID, Nombre: r.Nombre, Activa: r.Activa, Logica: r.Logica, NodoID: nodoID,
		Condiciones: r.Condiciones, Acciones: r.Acciones,
		Recuperacion: r.Recuperacion, LogicaRecuperacion: r.LogicaRecuperacion,
		AccionesRecuperacion: r.AccionesRecuperacion, AccionesSinDatos: r.AccionesSinDatos,
	}
}

// HandlerListarReglas lista todas las reglas de todos los nodos
// Query param: ?nodo=xxx (opcional, filtra por nodo específico)
// Query param: ?activas=true (opcional, solo reglas activas)
func HandlerListarReglas(gestor *GestorDespachador) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		nodoFiltro := r.URL.Query().Get("nodo")
		soloActivas := r.URL.Query().Get("activas") == "true"

		reglas := gestor.ListarReglas(nodoFiltro, soloActivas)

		// Convertir a formato de respuesta
		respuesta := make([]ReglaResponse, len(reglas))
		for i, reglaInfo := range reglas {
			respuesta[i] = reglaAResponse(reglaInfo.Regla, reglaInfo.NodoID)
		}

		tipos.EnviarJSON(w, respuesta)
	}
}

// HandlerObtenerRegla obtiene una regla específica por ID
// Path param: /api/reglas/{id}
func HandlerObtenerRegla(gestor *GestorDespachador) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		if id == "" {
			tipos.EnviarError(w, http.StatusBadRequest, "id de regla requerido")
			return
		}

		regla, nodoID, encontrada := gestor.ObtenerRegla(id)
		if !encontrada {
			tipos.EnviarError(w, http.StatusNotFound, fmt.Sprintf("regla '%s' no encontrada", id))
			return
		}

		respuesta := reglaAResponse(*regla, nodoID)

		tipos.EnviarJSON(w, respuesta)
	}
}

// HandlerListarReglasPorNodo lista reglas de un nodo específico
// Path param: /api/nodos/{nodoID}/reglas
func HandlerListarReglasPorNodo(gestor *GestorDespachador) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		nodoID := r.PathValue("nodoID")
		if nodoID == "" {
			tipos.EnviarError(w, http.StatusBadRequest, "nodoID requerido")
			return
		}

		reglas := gestor.ListarReglasPorNodo(nodoID)

		respuesta := make([]ReglaResponse, len(reglas))
		for i, regla := range reglas {
			respuesta[i] = reglaAResponse(regla, nodoID)
		}

		tipos.EnviarJSON(w, respuesta)
	}
}

// serieToResponse convierte SerieInfo a SerieResponse
func serieToResponse(si SerieInfo) SerieResponse {
	return SerieResponse{
		Path:                 si.Path,
		NodoID:               si.NodoID,
		TipoDatos:            si.TipoDatos,
		Tags:                 si.Tags,
		TamanoBloque:         si.TamañoBloque,
		TiempoAlmacenamiento: si.TiempoAlmacenamiento,
		CompresionBytes:      si.CompresionBytes,
		CompresionBloque:     si.CompresionBloque,
	}
}

// filaParaJSON cambia por nulo los valores que JSON no puede representar: con
// uno solo, la respuesta entera salía vacía.
func filaParaJSON(fila []any) []any {
	for i, valor := range fila {
		if f, ok := valor.(float64); ok && (math.IsNaN(f) || math.IsInf(f, 0)) {
			fila[i] = nil
		}
	}
	return fila
}

func matrizParaJSON(filas [][]any) [][]any {
	for _, fila := range filas {
		filaParaJSON(fila)
	}
	return filas
}
