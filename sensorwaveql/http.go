package sensorwaveql

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
)

// MaxCuerpoConsulta limita el cuerpo de POST /api/ql.
const MaxCuerpoConsulta = 1 << 20

// SolicitudQL es el cuerpo de POST /api/ql.
type SolicitudQL struct {
	Consulta string `json:"consulta"`
	Nodo     string `json:"nodo,omitempty"` // nodo destino (despachador; USE NODE)
}

// RespuestaQL es el cuerpo de la respuesta. Si una sentencia falla, Error
// trae el mensaje y su posición, y Resultados las sentencias anteriores que
// sí se ejecutaron.
type RespuestaQL struct {
	Resultados []Resultado `json:"resultados"`
	Error      string      `json:"error,omitempty"`
	Linea      int         `json:"linea,omitempty"`
	Columna    int         `json:"columna,omitempty"`
}

// Handler devuelve el handler de POST /api/ql para un ejecutor (de borde o
// de despachador). Responde 200 si todas las sentencias se ejecutaron; si
// no, el código de la que falló: 400 (sintaxis o datos inválidos), 403 (el
// nodo no acepta comandos remotos), 404 (serie, regla o nodo inexistente),
// 409 (la regla ya existe), 503 (el nodo no respondió: estado desconocido) o
// 500. Usa el contexto de la petición: si el cliente corta, la consulta se
// cancela. La autenticación es responsabilidad de quien monta el handler.
func Handler(ejecutor Ejecutor) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			responder(w, http.StatusMethodNotAllowed, RespuestaQL{Error: "método no permitido: use POST"})
			return
		}
		cuerpo, err := io.ReadAll(io.LimitReader(r.Body, MaxCuerpoConsulta+1))
		if err != nil {
			responder(w, http.StatusBadRequest, RespuestaQL{Error: fmt.Sprintf("error leyendo el cuerpo: %v", err)})
			return
		}
		if len(cuerpo) > MaxCuerpoConsulta {
			responder(w, http.StatusRequestEntityTooLarge, RespuestaQL{Error: fmt.Sprintf("la consulta supera %d bytes", MaxCuerpoConsulta)})
			return
		}
		var solicitud SolicitudQL
		if err := json.Unmarshal(cuerpo, &solicitud); err != nil {
			responder(w, http.StatusBadRequest, RespuestaQL{Error: fmt.Sprintf(`cuerpo inválido: se esperaba {"consulta": "...", "nodo": "..."}: %v`, err)})
			return
		}
		if strings.TrimSpace(solicitud.Consulta) == "" {
			responder(w, http.StatusBadRequest, RespuestaQL{Error: "la consulta está vacía"})
			return
		}

		resultados, err := ejecutor.Ejecutar(r.Context(), solicitud.Consulta, Opciones{Nodo: solicitud.Nodo})
		respuesta := RespuestaQL{Resultados: resultados}
		if respuesta.Resultados == nil {
			respuesta.Resultados = []Resultado{}
		}
		if err == nil {
			responder(w, http.StatusOK, respuesta)
			return
		}
		if r.Context().Err() != nil {
			return // el cliente cortó: no hay a quién responder
		}
		estado := http.StatusInternalServerError
		var e *Error
		if errors.As(err, &e) {
			estado = e.Estado
			respuesta.Error = e.Mensaje
			respuesta.Linea, respuesta.Columna = e.Pos.Linea, e.Pos.Columna
		} else {
			respuesta.Error = err.Error()
		}
		if estado < 400 || estado > 599 {
			estado = http.StatusInternalServerError
		}
		responder(w, estado, respuesta)
	}
}

func responder(w http.ResponseWriter, estado int, respuesta RespuestaQL) {
	if respuesta.Resultados == nil {
		respuesta.Resultados = []Resultado{}
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(estado)
	_ = json.NewEncoder(w).Encode(respuesta)
}
