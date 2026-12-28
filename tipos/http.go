package tipos

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
)

// EnviarJSON envía una respuesta JSON con Content-Type application/json
func EnviarJSON(w http.ResponseWriter, data interface{}) {
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(data); err != nil {
		log.Printf("Error encodificando JSON: %v", err)
	}
}

// EnviarError envía una respuesta de error en formato JSON
func EnviarError(w http.ResponseWriter, codigo int, mensaje string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(codigo)
	json.NewEncoder(w).Encode(map[string]string{"error": mensaje})
}

// MaxCuerpoJSON es el tamaño máximo del cuerpo de una solicitud a la API
// REST (54). Alcanza de sobra: las solicitudes llevan un punto, una consulta o
// una regla; las respuestas no tienen límite.
const MaxCuerpoJSON = 1 << 20

// ErrCuerpoDemasiadoGrande: el cuerpo de la solicitud supera el máximo. Los
// handlers responden 413.
var ErrCuerpoDemasiadoGrande = errors.New("el cuerpo de la solicitud es demasiado grande")

// LeerCuerpo lee el cuerpo de la solicitud hasta max bytes. Si es más
// grande, devuelve ErrCuerpoDemasiadoGrande sin leer el resto.
func LeerCuerpo(r *http.Request, max int64) ([]byte, error) {
	defer r.Body.Close()
	cuerpo, err := io.ReadAll(io.LimitReader(r.Body, max+1))
	if err != nil {
		return nil, fmt.Errorf("error leyendo body: %v", err)
	}
	if int64(len(cuerpo)) > max {
		return nil, fmt.Errorf("%w: supera %d bytes", ErrCuerpoDemasiadoGrande, max)
	}
	return cuerpo, nil
}

// LeerJSON lee y parsea el body de una request como JSON, hasta MaxCuerpoJSON.
func LeerJSON(r *http.Request, v interface{}) error {
	body, err := LeerCuerpo(r, MaxCuerpoJSON)
	if err != nil {
		return err
	}
	if err := json.Unmarshal(body, v); err != nil {
		return fmt.Errorf("error parseando JSON: %v", err)
	}
	return nil
}

// EstadoErrorCuerpo es el código HTTP para un error al leer el cuerpo: 413
// si es demasiado grande, 400 en otro caso.
func EstadoErrorCuerpo(err error) int {
	var maxBytes *http.MaxBytesError
	if errors.Is(err, ErrCuerpoDemasiadoGrande) || errors.As(err, &maxBytes) {
		return http.StatusRequestEntityTooLarge
	}
	return http.StatusBadRequest
}
