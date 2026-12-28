package pebble

import (
	"fmt"
	"math"
	"strconv"
	"strings"
)

func claveIngesta(serieID int, tiempo int64) []byte {
	return fmt.Appendf(nil, "ingesta/%010d/%020d", serieID, tiempo)
}

func cotaIngesta(serieID int) (desde, hasta []byte) {
	desde = fmt.Appendf(nil, "ingesta/%010d/", serieID)
	hasta = fmt.Appendf(nil, "ingesta/%010d0", serieID)
	return desde, hasta
}

// claveDatos identifica un bloque por serie, inicio, fin y secuencia (N20).
// Las claves quedan ordenadas por inicio.
func claveDatos(serieID int, inicio, fin, seq int64) []byte {
	return fmt.Appendf(nil, "datos/%010d/%020d_%020d_%020d", serieID, inicio, fin, seq)
}

// cotaDatosHasta es la primera clave de la serie con inicio mayor que hasta:
// ningún bloque desde ahí empieza dentro del rango.
func cotaDatosHasta(serieID int, hasta int64) []byte {
	if hasta == math.MaxInt64 {
		_, cota := cotaDatos(serieID)
		return cota
	}
	return fmt.Appendf(nil, "datos/%010d/%020d", serieID, hasta+1)
}

func cotaDatos(serieID int) (desde, hasta []byte) {
	desde = fmt.Appendf(nil, "datos/%010d/", serieID)
	hasta = fmt.Appendf(nil, "datos/%010d0", serieID)
	return desde, hasta
}

func claveSerie(path string) []byte {
	return []byte("series/" + path)
}

func claveRegla(id string) []byte {
	return []byte("reglas/" + id)
}

func clavePendiente(serieID int) []byte {
	return fmt.Appendf(nil, "pendientes/eliminar/%010d", serieID)
}

func tiempoDeClaveIngesta(clave string) (int64, bool) {
	resto, ok := strings.CutPrefix(clave, "ingesta/")
	if !ok {
		return 0, false
	}
	_, tiempo, ok := strings.Cut(resto, "/")
	if !ok {
		return 0, false
	}
	n, err := strconv.ParseInt(tiempo, 10, 64)
	if err != nil {
		return 0, false
	}
	return n, true
}

// parseClaveDatos lee inicio, fin y secuencia. Una clave sin secuencia (el
// formato anterior a N20) no se reconoce.
func parseClaveDatos(clave string) (inicio, fin, seq int64, ok bool) {
	partes := strings.Split(clave, "/")
	if len(partes) != 3 || partes[0] != "datos" {
		return 0, 0, 0, false
	}
	campos := strings.Split(partes[2], "_")
	if len(campos) != 3 {
		return 0, 0, 0, false
	}
	inicio, err1 := strconv.ParseInt(campos[0], 10, 64)
	fin, err2 := strconv.ParseInt(campos[1], 10, 64)
	seq, err3 := strconv.ParseInt(campos[2], 10, 64)
	if err1 != nil || err2 != nil || err3 != nil {
		return 0, 0, 0, false
	}
	return inicio, fin, seq, true
}

func serieDeClavePendiente(clave string) (int, bool) {
	resto, ok := strings.CutPrefix(clave, "pendientes/eliminar/")
	if !ok {
		return 0, false
	}
	n, err := strconv.Atoi(resto)
	if err != nil {
		return 0, false
	}
	return n, true
}
