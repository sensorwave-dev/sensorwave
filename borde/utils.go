package borde

import (
	"fmt"
	"os"
	"regexp"
	"strings"

	"github.com/google/uuid"

	"github.com/sensorwave-dev/sensorwave/middleware"
	"github.com/sensorwave-dev/sensorwave/tipos"
)

// reNivelValido es la regla de cada nivel de un path de serie.
var reNivelValido = regexp.MustCompile(`^[a-zA-Z0-9_-]+$`)

// reCaracterInvalido es lo que no puede aparecer en un nivel de path.
var reCaracterInvalido = regexp.MustCompile(`[^a-zA-Z0-9_-]`)

// esNivelValido indica si s sirve como un nivel de path de serie.
func esNivelValido(s string) bool {
	return reNivelValido.MatchString(s)
}

// generarNodoID genera un ID único para el nodo borde. Cumple las reglas de
// un nivel de path (35), porque una aplicación puede usarlo como primer nivel
// de sus series (Huerta arma {nodo}/zona/...): los caracteres del hostname
// que no las cumplen pasan a '-' (pi.local -> pi-local).
func generarNodoID() string {
	hostname, err := os.Hostname()
	if err != nil {
		hostname = ""
	}
	return nodoIDDesdeHostname(hostname, uuid.New().String())
}

func nodoIDDesdeHostname(hostname, id string) string {
	hostname = reCaracterInvalido.ReplaceAllString(hostname, "-")
	if hostname == "" {
		hostname = "unknown"
	}
	return fmt.Sprintf("borde-%s-%s", hostname, id)
}

// generarClaveDatos genera una clave PebbleDB incluyendo el tipo de datos
func generarClaveDatos(serieId int, tiempoInicio, tiempoFin int64) []byte {
	clave := fmt.Sprintf("datos/%010d/%020d_%020d", serieId, tiempoInicio, tiempoFin)
	return []byte(clave)
}

// esPathReservado indica si el primer nivel del path es el nivel de control
// (swctl), reservado para las series del sistema.
func esPathReservado(path string) bool {
	return middleware.EsTopicoControl(path)
}

// esPathValido valida que un path de serie tenga el formato correcto
func esPathValido(path string) bool {
	if path == "" || strings.HasPrefix(path, "/") || strings.HasSuffix(path, "/") {
		return false
	}

	// Verificar que no tenga componentes vacíos
	parts := strings.Split(path, "/")
	for _, part := range parts {
		if part == "" {
			return false
		}
		// Verificar caracteres válidos (solo alfanuméricos, _ y -)
		if !esNivelValido(part) {
			return false
		}
	}
	return true
}

// inferirTipo determina el tipo de datos basado en el valor proporcionado
func inferirTipo(valor any) tipos.TipoDatos {
	switch valor.(type) {
	case bool:
		return tipos.Boolean
	case int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64:
		return tipos.Integer
	case float32, float64:
		return tipos.Real
	case string:
		return tipos.Text
	default:
		return tipos.Desconocido
	}
}

// esCompatibleConTipo verifica si un valor es compatible con el tipo de serie
func esCompatibleConTipo(valor any, tipoDatos tipos.TipoDatos) bool {
	tipoValor := inferirTipo(valor)

	if tipoValor == tipos.Desconocido {
		return false
	}

	return tipoValor == tipoDatos
}

// coincidirTags verifica si una serie tiene todos los tags especificados
func coincidirTags(serieTags, filterTags map[string]string) bool {
	if len(filterTags) == 0 {
		return true
	}

	for clave, valor := range filterTags {
		if serieValue, existe := serieTags[clave]; !existe || serieValue != valor {
			return false
		}
	}

	return true
}

// errorConCausa conserva un mensaje propio y permite reconocer su causa con
// errors.Is.
type errorConCausa struct {
	mensaje string
	causa   error
}

func (e errorConCausa) Error() string { return e.mensaje }
func (e errorConCausa) Unwrap() error { return e.causa }

func conCausa(causa error, formato string, args ...any) error {
	return errorConCausa{mensaje: fmt.Sprintf(formato, args...), causa: causa}
}

// sinDatos arma un error de errSinDatos con su mensaje.
func sinDatos(formato string, args ...any) error {
	return conCausa(errSinDatos, formato, args...)
}
