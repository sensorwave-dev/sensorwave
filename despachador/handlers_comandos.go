package despachador

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"

	"github.com/sensorwave-dev/sensorwave/tipos"
)

// ============================================================================
// HANDLERS DE ADMINISTRACIÓN DE UN NODO
// ============================================================================
//
// Rutas sugeridas (cada aplicación decide qué monta y detrás de qué
// autenticación):
//
//	POST   /api/nodos/{nodoID}/series             HandlerCrearSerieEnNodo
//	DELETE /api/nodos/{nodoID}/series/{path...}   HandlerEliminarSerieEnNodo
//	POST   /api/nodos/{nodoID}/reglas             HandlerCrearReglaEnNodo
//	PUT    /api/nodos/{nodoID}/reglas/{id}        HandlerActualizarReglaEnNodo
//	DELETE /api/nodos/{nodoID}/reglas/{id}        HandlerEliminarReglaEnNodo
//	PUT    /api/nodos/{nodoID}/reglas/{id}/activa HandlerHabilitarReglaEnNodo
//	PUT    /api/nodos/{nodoID}/motor-reglas       HandlerHabilitarMotorEnNodo
//	PUT    /api/nodos/{nodoID}/tags               HandlerActualizarTagsNodo
//
// Cada handler llama al método …EnNodo del mismo nombre: son los mismos que
// usa SensorWaveQL con USE NODE. Responden con el código que da el nodo, 404
// si el nodo no existe y 503 si no respondió a tiempo (estado desconocido).

func leerCuerpoComando(r *http.Request, v any) error {
	cuerpo, err := tipos.LeerCuerpo(r, tipos.MaxCuerpoJSON)
	if err != nil {
		return err
	}
	dec := json.NewDecoder(bytes.NewReader(cuerpo))
	dec.UseNumber() // los valores de las reglas conservan si son enteros
	if err := dec.Decode(v); err != nil {
		return fmt.Errorf("error parseando JSON: %v", err)
	}
	return nil
}

func responderComando(w http.ResponseWriter, resultado ResultadoComandoNodo, err error) {
	if err != nil {
		tipos.EnviarError(w, EstadoHTTPErrorComando(err), err.Error())
		return
	}
	tipos.EnviarJSON(w, map[string]any{
		"exito":        true,
		"nodo":         resultado.Nodo,
		"mensaje":      resultado.Mensaje,
		"advertencias": resultado.Advertencias,
	})
}

// HandlerCrearSerieEnNodo crea una serie en un nodo.
// Body: {"path", "tipo", "tamano_bloque", "compresion_bytes", "compresion_bloque", "tiempo_almacenamiento", "tags"}
// (el mismo de la API REST del borde).
func HandlerCrearSerieEnNodo(gestor *GestorDespachador) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Path                 string            `json:"path"`
			Tipo                 string            `json:"tipo"`
			TamañoBloque         int               `json:"tamano_bloque,omitempty"`
			CompresionBytes      string            `json:"compresion_bytes,omitempty"`
			CompresionBloque     string            `json:"compresion_bloque,omitempty"`
			TiempoAlmacenamiento int64             `json:"tiempo_almacenamiento,omitempty"`
			Tags                 map[string]string `json:"tags,omitempty"`
		}
		if err := leerCuerpoComando(r, &req); err != nil {
			tipos.EnviarError(w, tipos.EstadoErrorCuerpo(err), err.Error())
			return
		}
		tipo, ok := tipos.ParsearTipoDatos(req.Tipo)
		if !ok {
			tipos.EnviarError(w, http.StatusBadRequest, fmt.Sprintf("tipo de datos inválido %q (Boolean, Integer, Real o Text)", req.Tipo))
			return
		}
		resultado, err := gestor.CrearSerieEnNodo(r.Context(), r.PathValue("nodoID"), tipos.Serie{
			Path:                 req.Path,
			TipoDatos:            tipo,
			TamañoBloque:         req.TamañoBloque,
			CompresionBytes:      tipos.TipoCompresion(req.CompresionBytes),
			CompresionBloque:     tipos.TipoCompresionBloque(req.CompresionBloque),
			TiempoAlmacenamiento: req.TiempoAlmacenamiento,
			Tags:                 req.Tags,
		})
		responderComando(w, resultado, err)
	}
}

// HandlerEliminarSerieEnNodo borra una serie de un nodo.
func HandlerEliminarSerieEnNodo(gestor *GestorDespachador) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		resultado, err := gestor.EliminarSerieEnNodo(r.Context(), r.PathValue("nodoID"), r.PathValue("path"))
		responderComando(w, resultado, err)
	}
}

// HandlerCrearReglaEnNodo crea una regla en un nodo. Body: tipos.Regla (la
// misma forma que devuelve GET /api/reglas).
func HandlerCrearReglaEnNodo(gestor *GestorDespachador) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var regla tipos.Regla
		if err := leerCuerpoComando(r, &regla); err != nil {
			tipos.EnviarError(w, tipos.EstadoErrorCuerpo(err), err.Error())
			return
		}
		resultado, err := gestor.CrearReglaEnNodo(r.Context(), r.PathValue("nodoID"), regla)
		responderComando(w, resultado, err)
	}
}

// HandlerActualizarReglaEnNodo reemplaza la definición de una regla. El id del
// path manda; la regla conserva si está activa.
func HandlerActualizarReglaEnNodo(gestor *GestorDespachador) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var regla tipos.Regla
		if err := leerCuerpoComando(r, &regla); err != nil {
			tipos.EnviarError(w, tipos.EstadoErrorCuerpo(err), err.Error())
			return
		}
		id := r.PathValue("id")
		if regla.ID != "" && regla.ID != id {
			tipos.EnviarError(w, http.StatusBadRequest, fmt.Sprintf("el id del cuerpo (%q) no coincide con el de la ruta (%q)", regla.ID, id))
			return
		}
		regla.ID = id
		resultado, err := gestor.ActualizarReglaEnNodo(r.Context(), r.PathValue("nodoID"), regla)
		responderComando(w, resultado, err)
	}
}

// HandlerEliminarReglaEnNodo borra una regla de un nodo.
func HandlerEliminarReglaEnNodo(gestor *GestorDespachador) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		resultado, err := gestor.EliminarReglaEnNodo(r.Context(), r.PathValue("nodoID"), r.PathValue("id"))
		responderComando(w, resultado, err)
	}
}

// HandlerHabilitarReglaEnNodo activa o desactiva una regla. Body: {"activa": bool}
func HandlerHabilitarReglaEnNodo(gestor *GestorDespachador) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Activa *bool `json:"activa"`
		}
		if err := leerCuerpoComando(r, &req); err != nil && tipos.EstadoErrorCuerpo(err) == http.StatusRequestEntityTooLarge {
			tipos.EnviarError(w, http.StatusRequestEntityTooLarge, err.Error())
			return
		} else if err != nil || req.Activa == nil {
			tipos.EnviarError(w, http.StatusBadRequest, `se requiere {"activa": true|false}`)
			return
		}
		resultado, err := gestor.HabilitarReglaEnNodo(r.Context(), r.PathValue("nodoID"), r.PathValue("id"), *req.Activa)
		responderComando(w, resultado, err)
	}
}

// HandlerHabilitarMotorEnNodo enciende o apaga el motor de reglas. Body: {"habilitado": bool}
func HandlerHabilitarMotorEnNodo(gestor *GestorDespachador) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Habilitado *bool `json:"habilitado"`
		}
		if err := leerCuerpoComando(r, &req); err != nil || req.Habilitado == nil {
			tipos.EnviarError(w, http.StatusBadRequest, `se requiere {"habilitado": true|false}`)
			return
		}
		resultado, err := gestor.HabilitarMotorEnNodo(r.Context(), r.PathValue("nodoID"), *req.Habilitado)
		responderComando(w, resultado, err)
	}
}

// HandlerActualizarTagsNodo reemplaza los tags de un nodo. Body: {"clave": "valor", ...}
// (null o {} los borra).
func HandlerActualizarTagsNodo(gestor *GestorDespachador) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var tags map[string]string
		if err := leerCuerpoComando(r, &tags); err != nil {
			tipos.EnviarError(w, tipos.EstadoErrorCuerpo(err), err.Error())
			return
		}
		resultado, err := gestor.ActualizarTagsNodo(r.Context(), r.PathValue("nodoID"), tags)
		responderComando(w, resultado, err)
	}
}
