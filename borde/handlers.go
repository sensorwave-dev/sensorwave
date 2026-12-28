package borde

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"strings"
	"time"

	"github.com/sensorwave-dev/sensorwave/tipos"
)

// ============================================================================
// HANDLERS EXPORTADOS - API REST del borde
// Cada handler recibe el gestor y retorna un http.HandlerFunc
// ============================================================================

// HandlerStatus retorna el estado actual del borde (series y reglas)
func HandlerStatus(gestor *GestorBorde) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		series, _ := gestor.ListarSeries()
		reglas := gestor.ListarReglas()
		estadoMotor := gestor.ObtenerEstadoMotorReglas()

		respuesta := map[string]interface{}{
			"nodo_id":       gestor.ObtenerNodoID(),
			"series_count":  len(series),
			"rules_count":   len(reglas),
			"rules_enabled": estadoMotor.Habilitado,
			"rules_active":  estadoMotor.ReglasActivas,

			"rules_actions_running": estadoMotor.AccionesEnCurso,
			"rules_retries_pending": estadoMotor.ReintentosPendientes,
			"rules_groups_nodata":   estadoMotor.GruposSinDatos,
			"rules_actions_failed":  estadoMotor.AccionesFallidas,
			"rules_last_error":      estadoMotor.UltimoError,
		}

		if tags := gestor.ObtenerTags(); len(tags) > 0 {
			respuesta["tags"] = tags
		}

		tipos.EnviarJSON(w, respuesta)
	}
}

// HandlerListarSeries lista todas las series del nodo
func HandlerListarSeries(gestor *GestorBorde) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		patron := r.URL.Query().Get("patron")
		if patron == "" {
			patron = "#"
		}
		if err := tipos.ValidarPatron(patron); err != nil {
			tipos.EnviarError(w, http.StatusBadRequest, err.Error())
			return
		}

		// "#" no incluye las series del sistema (swctl/...): se listan con "swctl/#".
		series, err := gestor.ListarSeriesPorPath(patron)
		if err != nil {
			tipos.EnviarError(w, http.StatusInternalServerError, err.Error())
			return
		}

		tipos.EnviarJSON(w, series)
	}
}

// HandlerObtenerSerie obtiene información de una serie específica por path
func HandlerObtenerSerie(gestor *GestorBorde) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		path := r.PathValue("path")
		if path == "" {
			tipos.EnviarError(w, http.StatusBadRequest, "path de serie requerido")
			return
		}

		serie, err := gestor.ObtenerSeries(path)
		if err != nil {
			tipos.EnviarError(w, http.StatusNotFound, fmt.Sprintf("serie '%s' no encontrada", path))
			return
		}

		tipos.EnviarJSON(w, serie)
	}
}

// HandlerCrearSerie crea una nueva serie
func HandlerCrearSerie(gestor *GestorBorde) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			tipos.EnviarError(w, http.StatusMethodNotAllowed, "método no permitido")
			return
		}

		var req struct {
			Path                 string            `json:"path"`
			Tipo                 string            `json:"tipo"`
			TamañoBloque         int               `json:"tamano_bloque,omitempty"`
			CompresionBytes      string            `json:"compresion_bytes,omitempty"`
			CompresionBloque     string            `json:"compresion_bloque,omitempty"`
			TiempoAlmacenamiento int64             `json:"tiempo_almacenamiento,omitempty"`
			Tags                 map[string]string `json:"tags,omitempty"`
		}

		if err := tipos.LeerJSON(r, &req); err != nil {
			tipos.EnviarError(w, tipos.EstadoErrorCuerpo(err), err.Error())
			return
		}

		if req.Path == "" || req.Tipo == "" {
			tipos.EnviarError(w, http.StatusBadRequest, "se requiere path y tipo")
			return
		}

		serie := CompletarSerie(tipos.Serie{
			Path:                 req.Path,
			TipoDatos:            parsearTipoDatos(req.Tipo),
			TamañoBloque:         req.TamañoBloque,
			TiempoAlmacenamiento: req.TiempoAlmacenamiento,
			Tags:                 req.Tags,
			CompresionBytes:      tipos.TipoCompresion(req.CompresionBytes),
			CompresionBloque:     tipos.TipoCompresionBloque(req.CompresionBloque),
		})

		if _, err := gestor.ObtenerSeries(req.Path); err == nil {
			tipos.EnviarJSON(w, map[string]any{
				"exito":   true,
				"mensaje": fmt.Sprintf("Serie %s ya existe", req.Path),
			})
			return
		}

		if err := gestor.CrearSerie(serie); err != nil {
			tipos.EnviarError(w, estadoErrorOperacion(err), err.Error())
			return
		}

		tipos.EnviarJSON(w, map[string]any{
			"exito":   true,
			"mensaje": fmt.Sprintf("Serie %s creada correctamente", req.Path),
		})
	}
}

// enviarExito responde a una operación, con sus advertencias si las hay.
func enviarExito(w http.ResponseWriter, mensaje string, avisos []string) {
	respuesta := map[string]interface{}{"exito": true, "mensaje": mensaje}
	if len(avisos) > 0 {
		respuesta["advertencias"] = avisos
	}
	tipos.EnviarJSON(w, respuesta)
}

// HandlerEliminarSerie elimina una serie
func HandlerEliminarSerie(gestor *GestorBorde) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodDelete {
			tipos.EnviarError(w, http.StatusMethodNotAllowed, "método no permitido")
			return
		}

		path := r.PathValue("path")
		if path == "" {
			tipos.EnviarError(w, http.StatusBadRequest, "path de serie requerido")
			return
		}

		avisos, err := gestor.eliminarSerieConAvisos(path)
		if err != nil {
			tipos.EnviarError(w, estadoErrorOperacion(err), err.Error())
			return
		}

		enviarExito(w, fmt.Sprintf("Serie %s eliminada", path), avisos)
	}
}

// HandlerInsertar inserta un dato en una serie
func HandlerInsertar(gestor *GestorBorde) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			tipos.EnviarError(w, http.StatusMethodNotAllowed, "método no permitido")
			return
		}

		var req struct {
			Path        string `json:"path"`
			Valor       any    `json:"valor"`
			MarcaTiempo int64  `json:"marca_tiempo,omitempty"`
		}

		cuerpo, err := tipos.LeerCuerpo(r, tipos.MaxCuerpoJSON)
		if err != nil {
			tipos.EnviarError(w, tipos.EstadoErrorCuerpo(err), err.Error())
			return
		}
		dec := json.NewDecoder(bytes.NewReader(cuerpo))
		dec.UseNumber()
		if err := dec.Decode(&req); err != nil {
			tipos.EnviarError(w, http.StatusBadRequest, err.Error())
			return
		}

		if req.Path == "" || req.Valor == nil {
			tipos.EnviarError(w, http.StatusBadRequest, "se requiere path y valor")
			return
		}

		if req.MarcaTiempo == 0 {
			req.MarcaTiempo = time.Now().UnixNano()
		}

		serie, err := gestor.ObtenerSeries(req.Path)
		if err != nil {
			tipos.EnviarError(w, http.StatusNotFound, err.Error())
			return
		}
		valor, err := valorParaSerie(serie, req.Valor)
		if err != nil {
			tipos.EnviarError(w, http.StatusBadRequest, err.Error())
			return
		}

		if err := gestor.Insertar(req.Path, req.MarcaTiempo, valor); err != nil {
			tipos.EnviarError(w, estadoErrorOperacion(err), err.Error())
			return
		}

		tipos.EnviarJSON(w, map[string]interface{}{
			"exito":   true,
			"mensaje": "Dato insertado correctamente",
		})
	}
}

// HandlerConsultarRango consulta datos de una serie en un rango de tiempo
func HandlerConsultarRango(gestor *GestorBorde) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			tipos.EnviarError(w, http.StatusMethodNotAllowed, "método no permitido")
			return
		}

		var req struct {
			Serie        string `json:"serie"`
			TiempoInicio int64  `json:"tiempo_inicio"`
			TiempoFin    int64  `json:"tiempo_fin"`
		}

		if err := tipos.LeerJSON(r, &req); err != nil {
			tipos.EnviarError(w, tipos.EstadoErrorCuerpo(err), err.Error())
			return
		}

		if req.Serie == "" {
			tipos.EnviarError(w, http.StatusBadRequest, "se requiere el parámetro 'serie'")
			return
		}

		inicio := time.Unix(0, req.TiempoInicio)
		fin := time.Unix(0, req.TiempoFin)

		resultado, err := gestor.ConsultarRango(req.Serie, inicio, fin)
		if err != nil {
			tipos.EnviarError(w, http.StatusInternalServerError, err.Error())
			return
		}

		tipos.EnviarJSON(w, resultado)
	}
}

// HandlerConsultarUltimo consulta el último punto de una serie
func HandlerConsultarUltimo(gestor *GestorBorde) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			tipos.EnviarError(w, http.StatusMethodNotAllowed, "método no permitido")
			return
		}

		var req struct {
			Serie        string `json:"serie"`
			TiempoInicio *int64 `json:"tiempo_inicio,omitempty"`
			TiempoFin    *int64 `json:"tiempo_fin,omitempty"`
		}

		if err := tipos.LeerJSON(r, &req); err != nil {
			tipos.EnviarError(w, tipos.EstadoErrorCuerpo(err), err.Error())
			return
		}

		if req.Serie == "" {
			tipos.EnviarError(w, http.StatusBadRequest, "se requiere el parámetro 'serie'")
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

		resultado, err := gestor.ConsultarUltimoPunto(req.Serie, tiempoInicio, tiempoFin)
		if err != nil {
			tipos.EnviarError(w, http.StatusInternalServerError, err.Error())
			return
		}

		tipos.EnviarJSON(w, resultado)
	}
}

// HandlerConsultarAgregacion consulta agregaciones de una serie
func HandlerConsultarAgregacion(gestor *GestorBorde) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			tipos.EnviarError(w, http.StatusMethodNotAllowed, "método no permitido")
			return
		}

		var req struct {
			Serie        string   `json:"serie"`
			TiempoInicio int64    `json:"tiempo_inicio"`
			TiempoFin    int64    `json:"tiempo_fin"`
			Agregaciones []string `json:"agregaciones"`
		}

		if err := tipos.LeerJSON(r, &req); err != nil {
			tipos.EnviarError(w, tipos.EstadoErrorCuerpo(err), err.Error())
			return
		}

		if req.Serie == "" {
			tipos.EnviarError(w, http.StatusBadRequest, "se requiere el parámetro 'serie'")
			return
		}

		if len(req.Agregaciones) == 0 {
			tipos.EnviarError(w, http.StatusBadRequest, "se requiere al menos una agregación")
			return
		}

		var tiposAgregacion []tipos.TipoAgregacion
		for _, nombre := range req.Agregaciones {
			tipo := parsearTipoAgregacion(nombre)
			if tipo == "" {
				tipos.EnviarError(w, http.StatusBadRequest, fmt.Sprintf("agregación desconocida: %s", nombre))
				return
			}
			tiposAgregacion = append(tiposAgregacion, tipo)
		}

		inicio := time.Unix(0, req.TiempoInicio)
		fin := time.Unix(0, req.TiempoFin)

		resultado, err := gestor.ConsultarAgregacion(req.Serie, inicio, fin, tiposAgregacion)
		if err != nil {
			tipos.EnviarError(w, http.StatusInternalServerError, err.Error())
			return
		}

		tipos.EnviarJSON(w, resultado)
	}
}

// HandlerConsultarAgregacionTemporal consulta agregaciones temporales
func HandlerConsultarAgregacionTemporal(gestor *GestorBorde) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			tipos.EnviarError(w, http.StatusMethodNotAllowed, "método no permitido")
			return
		}

		var req struct {
			Serie        string   `json:"serie"`
			TiempoInicio int64    `json:"tiempo_inicio"`
			TiempoFin    int64    `json:"tiempo_fin"`
			Agregaciones []string `json:"agregaciones"`
			Intervalo    int64    `json:"intervalo"`
		}

		if err := tipos.LeerJSON(r, &req); err != nil {
			tipos.EnviarError(w, tipos.EstadoErrorCuerpo(err), err.Error())
			return
		}

		if req.Serie == "" {
			tipos.EnviarError(w, http.StatusBadRequest, "se requiere el parámetro 'serie'")
			return
		}

		if len(req.Agregaciones) == 0 {
			tipos.EnviarError(w, http.StatusBadRequest, "se requiere al menos una agregación")
			return
		}

		if req.Intervalo <= 0 {
			tipos.EnviarError(w, http.StatusBadRequest, "intervalo debe ser mayor a cero")
			return
		}

		var tiposAgregacion []tipos.TipoAgregacion
		for _, nombre := range req.Agregaciones {
			tipo := parsearTipoAgregacion(nombre)
			if tipo == "" {
				tipos.EnviarError(w, http.StatusBadRequest, fmt.Sprintf("agregación desconocida: %s", nombre))
				return
			}
			tiposAgregacion = append(tiposAgregacion, tipo)
		}

		intervalo := time.Duration(req.Intervalo)
		inicio := time.Unix(0, req.TiempoInicio)
		fin := time.Unix(0, req.TiempoFin)

		resultado, err := gestor.ConsultarAgregacionTemporal(req.Serie, inicio, fin, tiposAgregacion, intervalo)
		if err != nil {
			tipos.EnviarError(w, http.StatusInternalServerError, err.Error())
			return
		}

		tipos.EnviarJSON(w, resultado)
	}
}

// HandlerListarReglas lista todas las reglas
func HandlerListarReglas(gestor *GestorBorde) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		reglas := gestor.ListarReglas()

		var lista []*Regla
		for _, regla := range reglas {
			lista = append(lista, regla)
		}

		tipos.EnviarJSON(w, lista)
	}
}

// HandlerCrearRegla crea una nueva regla
func HandlerCrearRegla(gestor *GestorBorde) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			tipos.EnviarError(w, http.StatusMethodNotAllowed, "método no permitido")
			return
		}

		var regla Regla
		if err := tipos.LeerJSON(r, &regla); err != nil {
			tipos.EnviarError(w, tipos.EstadoErrorCuerpo(err), err.Error())
			return
		}

		if regla.Nombre == "" {
			tipos.EnviarError(w, http.StatusBadRequest, "se requiere el campo 'nombre'")
			return
		}

		if regla.ID == "" {
			regla.ID = fmt.Sprintf("regla-%d", time.Now().UnixNano())
		}

		if err := gestor.AgregarRegla(&regla); err != nil {
			tipos.EnviarError(w, estadoErrorOperacion(err), err.Error())
			return
		}

		respuesta := map[string]interface{}{
			"exito":   true,
			"mensaje": fmt.Sprintf("Regla '%s' creada correctamente", regla.Nombre),
			"datos":   regla,
		}
		if avisos := gestor.AdvertenciasRegla(&regla); len(avisos) > 0 {
			respuesta["advertencias"] = avisos
		}
		tipos.EnviarJSON(w, respuesta)
	}
}

// HandlerObtenerRegla obtiene una regla específica por ID
func HandlerObtenerRegla(gestor *GestorBorde) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		if id == "" {
			tipos.EnviarError(w, http.StatusBadRequest, "id de regla requerido")
			return
		}

		reglas := gestor.ListarReglas()
		regla, existe := reglas[id]
		if !existe {
			tipos.EnviarError(w, http.StatusNotFound, fmt.Sprintf("regla '%s' no encontrada", id))
			return
		}

		tipos.EnviarJSON(w, regla)
	}
}

// HandlerEliminarRegla elimina una regla
func HandlerEliminarRegla(gestor *GestorBorde) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodDelete {
			tipos.EnviarError(w, http.StatusMethodNotAllowed, "método no permitido")
			return
		}

		id := r.PathValue("id")
		if id == "" {
			tipos.EnviarError(w, http.StatusBadRequest, "id de regla requerido")
			return
		}

		avisos, err := gestor.motorReglas.eliminarConAvisos(id)
		if err != nil {
			tipos.EnviarError(w, estadoErrorOperacion(err), err.Error())
			return
		}

		enviarExito(w, fmt.Sprintf("Regla %s eliminada", id), avisos)
	}
}

// HandlerHabilitarRegla habilita/deshabilita una regla
func HandlerHabilitarRegla(gestor *GestorBorde) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPut {
			tipos.EnviarError(w, http.StatusMethodNotAllowed, "método no permitido")
			return
		}

		id := r.PathValue("id")
		if id == "" {
			tipos.EnviarError(w, http.StatusBadRequest, "id de regla requerido")
			return
		}

		var req struct {
			Activa bool `json:"activa"`
		}

		if err := tipos.LeerJSON(r, &req); err != nil {
			tipos.EnviarError(w, tipos.EstadoErrorCuerpo(err), err.Error())
			return
		}

		avisos, err := gestor.motorReglas.habilitarConAvisos(id, req.Activa)
		if err != nil {
			tipos.EnviarError(w, estadoErrorOperacion(err), err.Error())
			return
		}

		estado := "deshabilitada"
		if req.Activa {
			estado = "habilitada"
		}

		enviarExito(w, fmt.Sprintf("Regla %s %s", id, estado), avisos)
	}
}

// HandlerHabilitarMotorReglas enciende el motor completo, sin cambiar qué reglas están activas
func HandlerHabilitarMotorReglas(gestor *GestorBorde) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			tipos.EnviarError(w, http.StatusMethodNotAllowed, "método no permitido")
			return
		}

		if err := gestor.HabilitarMotorReglas(true); err != nil {
			tipos.EnviarError(w, http.StatusInternalServerError, err.Error())
			return
		}

		tipos.EnviarJSON(w, map[string]interface{}{
			"exito":   true,
			"mensaje": "Motor de reglas habilitado",
		})
	}
}

// HandlerDeshabilitarMotorReglas apaga el motor completo, sin cambiar qué reglas están activas
func HandlerDeshabilitarMotorReglas(gestor *GestorBorde) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			tipos.EnviarError(w, http.StatusMethodNotAllowed, "método no permitido")
			return
		}

		if err := gestor.HabilitarMotorReglas(false); err != nil {
			tipos.EnviarError(w, http.StatusInternalServerError, err.Error())
			return
		}

		tipos.EnviarJSON(w, map[string]interface{}{
			"exito":   true,
			"mensaje": "Motor de reglas deshabilitado",
		})
	}
}

// HandlerObtenerTags obtiene los tags del nodo
func HandlerObtenerTags(gestor *GestorBorde) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		tags := gestor.ObtenerTags()
		tipos.EnviarJSON(w, tags)
	}
}

// HandlerActualizarTags actualiza los tags del nodo
func HandlerActualizarTags(gestor *GestorBorde) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPut {
			tipos.EnviarError(w, http.StatusMethodNotAllowed, "método no permitido")
			return
		}

		var tags map[string]string
		if err := tipos.LeerJSON(r, &tags); err != nil {
			tipos.EnviarError(w, tipos.EstadoErrorCuerpo(err), err.Error())
			return
		}

		if err := gestor.ActualizarTags(tags); err != nil {
			tipos.EnviarError(w, http.StatusInternalServerError, err.Error())
			return
		}

		tipos.EnviarJSON(w, map[string]interface{}{
			"exito":   true,
			"mensaje": "Tags actualizados correctamente",
		})
	}
}

// ============================================================================
// HELPERS
// ============================================================================

// CompletarSerie aplica los valores por defecto de una serie nueva: bloques de
// 100 mediciones y sin compresión. La usan la API REST, SensorWaveQL y los
// comandos remotos, para que una serie creada por cualquier vía quede igual.
func CompletarSerie(serie tipos.Serie) tipos.Serie {
	if serie.TamañoBloque <= 0 {
		serie.TamañoBloque = 100
	}
	if serie.CompresionBytes == "" {
		serie.CompresionBytes = tipos.SinCompresionBytes
	}
	if serie.CompresionBloque == "" {
		serie.CompresionBloque = tipos.SinCompresionBloque
	}
	return serie
}

// EstadoHTTPError clasifica un error de una operación del gestor en un código
// HTTP: 400 si los datos son inválidos, 404 si la serie o la regla no existe,
// 409 si la regla ya existe y 500 en otro caso. La usan los handlers REST y
// SensorWaveQL, para que las dos vías respondan igual.
func EstadoHTTPError(err error) int {
	var validacion errorValidacion
	if errors.As(err, &validacion) || errors.Is(err, errTipoIncompatible) || errors.Is(err, errTiempoFueraDeRango) {
		return http.StatusBadRequest
	}
	if errors.Is(err, ErrAlmacenLleno) {
		return http.StatusInsufficientStorage
	}
	if errors.Is(err, ErrReglaExistente) {
		return http.StatusConflict
	}
	if errors.Is(err, errSerieNoEncontrada) || errors.Is(err, errReglaNoEncontrada) || errors.Is(err, errSinDatos) {
		return http.StatusNotFound
	}
	return http.StatusInternalServerError
}

func estadoErrorOperacion(err error) int { return EstadoHTTPError(err) }

// valorParaSerie convierte el número JSON al tipo de la serie.
// En Integer exige que el texto entre en int64.
func valorParaSerie(serie tipos.Serie, valor any) (any, error) {
	switch serie.TipoDatos {
	case tipos.Integer:
		numero, ok := valor.(json.Number)
		if !ok {
			return nil, errorValidacion{fmt.Sprintf("tipo de dato incompatible: esperado Integer, recibido %T", valor)}
		}
		entero, err := numero.Int64()
		if err != nil {
			return nil, errorValidacion{fmt.Sprintf("el valor no entra en int64: %v", err)}
		}
		return entero, nil
	case tipos.Real:
		numero, ok := valor.(json.Number)
		if !ok {
			return valor, nil
		}
		real, err := numero.Float64()
		if err != nil {
			return nil, errorValidacion{fmt.Sprintf("valor real inválido: %v", err)}
		}
		return real, nil
	default:
		return valor, nil
	}
}

// adecuarValor convierte un número JSON entero al tipo de la serie.
// Un real con fracción se deja como está y Insertar lo rechaza en una serie Integer.
func adecuarValor(tipo tipos.TipoDatos, valor any) any {
	if tipo != tipos.Integer {
		return valor
	}
	numero, ok := valor.(float64)
	if !ok || math.IsNaN(numero) || math.IsInf(numero, 0) || numero != math.Trunc(numero) {
		return valor
	}
	return int64(numero)
}

func parsearTipoDatos(s string) tipos.TipoDatos {
	s = strings.ToLower(s)
	switch s {
	case "boolean", "bool":
		return tipos.Boolean
	case "integer", "int":
		return tipos.Integer
	case "real", "float", "float64", "double":
		return tipos.Real
	case "text", "string":
		return tipos.Text
	default:
		return tipos.Real
	}
}

func parsearTipoAgregacion(s string) tipos.TipoAgregacion {
	s = strings.ToLower(strings.TrimSpace(s))
	switch s {
	case "avg", "average", "promedio":
		return tipos.AgregacionPromedio
	case "max", "maximum", "maximo":
		return tipos.AgregacionMaximo
	case "min", "minimum", "minimo":
		return tipos.AgregacionMinimo
	case "sum", "suma":
		return tipos.AgregacionSuma
	case "count", "conteo":
		return tipos.AgregacionConteo
	default:
		return ""
	}
}
