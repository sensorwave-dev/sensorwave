package sensorwaveql

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/sensorwave-dev/sensorwave/tipos"
)

// Clases de resultado.
const (
	ResultadoTabla   = "tabla"
	ResultadoMensaje = "mensaje"
	ResultadoAyuda   = "ayuda"
)

// Resultado es la respuesta de una sentencia. Una tabla trae Columnas y Filas
// (los valores faltantes son null y los tiempos, texto RFC 3339 en UTC); un
// mensaje o una ayuda traen Mensaje. NodosNoDisponibles lista los nodos que
// no respondieron a una consulta global del despachador: el resultado es
// parcial.
type Resultado struct {
	Tipo               string   `json:"tipo"`
	Columnas           []string `json:"columnas,omitempty"`
	Filas              [][]any  `json:"filas,omitempty"`
	Mensaje            string   `json:"mensaje,omitempty"`
	Advertencias       []string `json:"advertencias,omitempty"`
	NodosNoDisponibles []string `json:"nodos_no_disponibles,omitempty"`
}

// Opciones de una ejecución.
type Opciones struct {
	// Nodo destino de los comandos de administración en el despachador (lo
	// que el shell fija con USE NODE). En el borde, si se indica, debe ser el
	// id del propio nodo.
	Nodo string
}

// Ejecutor ejecuta texto SensorWaveQL. Lo implementan EjecutorBorde y
// EjecutorDespachador.
type Ejecutor interface {
	// Ejecutar analiza el texto y ejecuta sus sentencias en orden. Se detiene
	// en la primera que falla: devuelve los resultados de las anteriores y un
	// *Error.
	Ejecutar(ctx context.Context, texto string, opciones Opciones) ([]Resultado, error)
}

// Error es un error de SensorWaveQL con el código HTTP que corresponde y la
// posición de la sentencia (o del token, si es de sintaxis).
type Error struct {
	Estado  int
	Mensaje string
	Pos     Posicion
}

func (e *Error) Error() string {
	if e.Pos.Linea > 0 {
		return fmt.Sprintf("%s: %s", e.Pos, e.Mensaje)
	}
	return e.Mensaje
}

func errorDe(estado int, pos Posicion, formato string, args ...any) *Error {
	return &Error{Estado: estado, Mensaje: fmt.Sprintf(formato, args...), Pos: pos}
}

// ejecutarSentencias es el ciclo común de los dos ejecutores.
func ejecutarSentencias(ctx context.Context, texto string, ejecutar func(context.Context, Sentencia) (Resultado, error), clasificar func(error) int) ([]Resultado, error) {
	sentencias, err := Analizar(texto)
	if err != nil {
		var sintaxis *ErrorSintaxis
		if errors.As(err, &sintaxis) {
			return nil, &Error{Estado: http.StatusBadRequest, Mensaje: sintaxis.Mensaje, Pos: sintaxis.Pos}
		}
		return nil, &Error{Estado: http.StatusBadRequest, Mensaje: err.Error()}
	}
	resultados := make([]Resultado, 0, len(sentencias))
	for _, s := range sentencias {
		if err := ctx.Err(); err != nil {
			return resultados, &Error{Estado: 499, Mensaje: "consulta cancelada", Pos: s.Posicion()}
		}
		r, err := ejecutar(ctx, s)
		if err != nil {
			var propio *Error
			if errors.As(err, &propio) {
				if propio.Pos.Linea == 0 {
					propio.Pos = s.Posicion()
				}
				return resultados, propio
			}
			return resultados, &Error{Estado: clasificar(err), Mensaje: err.Error(), Pos: s.Posicion()}
		}
		resultados = append(resultados, r)
	}
	return resultados, nil
}

// ============================================================================
// CONVERSIÓN DE RESULTADOS A TABLAS
// ============================================================================

func formatearTiempo(ns int64) string {
	return time.Unix(0, ns).UTC().Format(time.RFC3339Nano)
}

func valorTabla(v any) any {
	if f, ok := v.(float64); ok && (math.IsNaN(f) || math.IsInf(f, 0)) {
		return nil
	}
	return v
}

func mensaje(formato string, args ...any) Resultado {
	return Resultado{Tipo: ResultadoMensaje, Mensaje: fmt.Sprintf(formato, args...)}
}

func tablaRango(r tipos.ResultadoConsultaRango, limite int) Resultado {
	res := Resultado{Tipo: ResultadoTabla, Columnas: append([]string{"tiempo"}, r.Series...), NodosNoDisponibles: r.NodosNoDisponibles}
	for i, t := range r.Tiempos {
		if limite > 0 && i >= limite {
			res.Advertencias = append(res.Advertencias, fmt.Sprintf("se muestran %d de %d filas (LIMIT %d)", limite, len(r.Tiempos), limite))
			break
		}
		fila := []any{formatearTiempo(t)}
		for j := range r.Series {
			var v any
			if i < len(r.Valores) && j < len(r.Valores[i]) {
				v = valorTabla(r.Valores[i][j])
			}
			fila = append(fila, v)
		}
		res.Filas = append(res.Filas, fila)
	}
	return res
}

func tablaPunto(r tipos.ResultadoConsultaPunto) Resultado {
	res := Resultado{Tipo: ResultadoTabla, Columnas: []string{"serie", "tiempo", "valor"}, NodosNoDisponibles: r.NodosNoDisponibles}
	for i, serie := range r.Series {
		var t, v any
		if i < len(r.Tiempos) {
			t = formatearTiempo(r.Tiempos[i])
		}
		if i < len(r.Valores) {
			v = valorTabla(r.Valores[i])
		}
		res.Filas = append(res.Filas, []any{serie, t, v})
	}
	return res
}

func tablaAgregacion(r tipos.ResultadoAgregacion, nombres []string) Resultado {
	res := Resultado{Tipo: ResultadoTabla, Columnas: append([]string{"serie"}, nombres...), NodosNoDisponibles: r.NodosNoDisponibles}
	for j, serie := range r.Series {
		fila := []any{serie}
		for i := range nombres {
			var v any
			if i < len(r.Valores) && j < len(r.Valores[i]) {
				v = valorTabla(r.Valores[i][j])
			}
			fila = append(fila, v)
		}
		res.Filas = append(res.Filas, fila)
	}
	return res
}

// tablaAgregacionTemporal pone una fila por intervalo y serie.
func tablaAgregacionTemporal(r tipos.ResultadoAgregacionTemporal, nombres []string, limite int) Resultado {
	res := Resultado{Tipo: ResultadoTabla, Columnas: append([]string{"tiempo", "serie"}, nombres...), NodosNoDisponibles: r.NodosNoDisponibles}
	for b, t := range r.Tiempos {
		if limite > 0 && b >= limite {
			res.Advertencias = append(res.Advertencias, fmt.Sprintf("se muestran %d de %d intervalos (LIMIT %d)", limite, len(r.Tiempos), limite))
			break
		}
		for j, serie := range r.Series {
			fila := []any{formatearTiempo(t), serie}
			vacia := true
			for i := range nombres {
				var v any
				if i < len(r.Valores) && b < len(r.Valores[i]) && j < len(r.Valores[i][b]) {
					v = valorTabla(r.Valores[i][b][j])
				}
				if v != nil {
					vacia = false
				}
				fila = append(fila, v)
			}
			if !vacia {
				res.Filas = append(res.Filas, fila)
			}
		}
	}
	return res
}

func formatearTags(tags map[string]string) string {
	if len(tags) == 0 {
		return ""
	}
	claves := make([]string, 0, len(tags))
	for k := range tags {
		claves = append(claves, k)
	}
	sort.Strings(claves)
	partes := make([]string, len(claves))
	for i, k := range claves {
		partes[i] = k + "=" + tags[k]
	}
	return strings.Join(partes, ", ")
}

func formatearRetencion(ns int64) string {
	if ns <= 0 {
		return "sin límite"
	}
	d := time.Duration(ns)
	if d%(24*time.Hour) == 0 {
		return fmt.Sprintf("%dd", d/(24*time.Hour))
	}
	return d.String()
}

func tablaSeries(series []tipos.Serie, nodos []string) Resultado {
	columnas := []string{"path", "tipo", "bloque", "compresion", "retencion", "tags"}
	if nodos != nil {
		columnas = append([]string{"nodo"}, columnas...)
	}
	res := Resultado{Tipo: ResultadoTabla, Columnas: columnas}
	for i, s := range series {
		fila := []any{s.Path, s.TipoDatos.String(), s.TamañoBloque,
			fmt.Sprintf("%s/%s", s.CompresionBytes, s.CompresionBloque),
			formatearRetencion(s.TiempoAlmacenamiento), formatearTags(s.Tags)}
		if nodos != nil {
			fila = append([]any{nodos[i]}, fila...)
		}
		res.Filas = append(res.Filas, fila)
	}
	return res
}

func tablaDetalleSerie(s tipos.Serie, nodo string) Resultado {
	res := Resultado{Tipo: ResultadoTabla, Columnas: []string{"campo", "valor"}}
	if nodo != "" {
		res.Filas = append(res.Filas, []any{"nodo", nodo})
	}
	res.Filas = append(res.Filas,
		[]any{"path", s.Path},
		[]any{"tipo", s.TipoDatos.String()},
		[]any{"bloque", s.TamañoBloque},
		[]any{"compresion", string(s.CompresionBytes)},
		[]any{"compresion_bloque", string(s.CompresionBloque)},
		[]any{"retencion", formatearRetencion(s.TiempoAlmacenamiento)},
		[]any{"tags", formatearTags(s.Tags)},
	)
	return res
}

var nombresAgregacionRegla = map[string]string{
	"": "LAST", "last": "LAST", string(tipos.AgregacionPromedio): "AVG", string(tipos.AgregacionMaximo): "MAX",
	string(tipos.AgregacionMinimo): "MIN", string(tipos.AgregacionSuma): "SUM", string(tipos.AgregacionConteo): "COUNT",
}

// TextoCondiciones escribe las condiciones de una regla en SensorWaveQL, con
// RECOVER WHEN si lo tiene.
func TextoCondiciones(r tipos.Regla) string {
	texto := textoCondiciones(r.Condiciones, r.Logica)
	if len(r.Recuperacion) > 0 {
		texto += " RECOVER WHEN " + textoCondiciones(r.Recuperacion, r.LogicaRecuperacion)
	}
	return texto
}

func textoCondiciones(condiciones []tipos.Condicion, logica string) string {
	partes := make([]string, len(condiciones))
	for i, c := range condiciones {
		nombre, ok := nombresAgregacionRegla[c.Agregacion]
		if !ok {
			nombre = strings.ToUpper(c.Agregacion)
		}
		valor := fmt.Sprintf("%v", c.Valor)
		if texto, ok := c.Valor.(string); ok {
			valor = "'" + strings.ReplaceAll(texto, "'", "''") + "'"
		}
		texto := fmt.Sprintf("%s(%s) %s %s", nombre, c.Path, c.Operador, valor)
		if c.VentanaT != "" && c.VentanaT != "0s" {
			ventana := c.VentanaT
			if d, err := time.ParseDuration(ventana); err == nil {
				ventana = duracionCorta(d)
			}
			texto += " WINDOW " + ventana
		}
		if c.AgregarSeries {
			texto += " ALL"
		}
		partes[i] = texto
	}
	if logica == "" {
		logica = "AND"
	}
	return strings.Join(partes, " "+logica+" ")
}

// duracionCorta escribe 1h en vez de 1h0m0s y 5m en vez de 5m0s.
func duracionCorta(d time.Duration) string {
	texto := d.String()
	if strings.HasSuffix(texto, "m0s") {
		texto = strings.TrimSuffix(texto, "0s")
	}
	if strings.HasSuffix(texto, "h0m") {
		texto = strings.TrimSuffix(texto, "0m")
	}
	return texto
}

// TextoAcciones escribe las acciones de una regla en SensorWaveQL, con ON
// RECOVER y ON NODATA si los tiene.
func TextoAcciones(r tipos.Regla) string {
	texto := textoAcciones(r.Acciones)
	if len(r.AccionesRecuperacion) > 0 {
		texto += " ON RECOVER " + textoAcciones(r.AccionesRecuperacion)
	}
	if len(r.AccionesSinDatos) > 0 {
		texto += " ON NODATA " + textoAcciones(r.AccionesSinDatos)
	}
	return texto
}

func textoAcciones(acciones []tipos.Accion) string {
	partes := make([]string, len(acciones))
	for i, a := range acciones {
		texto := fmt.Sprintf("%s '%s'", strings.ToUpper(a.Tipo), a.Destino)
		if len(a.Parametros) > 0 {
			texto += " WITH " + strings.ReplaceAll(formatearTags(a.Parametros), ", ", ",")
		}
		partes[i] = texto
	}
	return strings.Join(partes, " THEN ")
}

func tablaReglas(reglas []tipos.Regla, nodos []string) Resultado {
	columnas := []string{"id", "nombre", "activa", "condiciones", "acciones"}
	if nodos != nil {
		columnas = append([]string{"nodo"}, columnas...)
	}
	res := Resultado{Tipo: ResultadoTabla, Columnas: columnas}
	for i, r := range reglas {
		fila := []any{r.ID, r.Nombre, r.Activa, TextoCondiciones(r), TextoAcciones(r)}
		if nodos != nil {
			fila = append([]any{nodos[i]}, fila...)
		}
		res.Filas = append(res.Filas, fila)
	}
	return res
}

func tablaTags(tags map[string]string) Resultado {
	res := Resultado{Tipo: ResultadoTabla, Columnas: []string{"clave", "valor"}}
	claves := make([]string, 0, len(tags))
	for k := range tags {
		claves = append(claves, k)
	}
	sort.Strings(claves)
	for _, k := range claves {
		res.Filas = append(res.Filas, []any{k, tags[k]})
	}
	return res
}

// ============================================================================
// AUXILIARES DE EJECUCIÓN
// ============================================================================

// rangoTiempo resuelve el WHERE de un SELECT: el inicio es el mayor de los
// límites inferiores y el fin, el menor de los superiores. > y < excluyen el
// extremo. Sin límites, el rango va de 1970 a la hora actual.
func rangoTiempo(s *Seleccionar, ahora time.Time) (inicio, fin int64, err error) {
	inicio, fin = 0, ahora.UnixNano()
	tieneInicio, tieneFin := false, false
	desde := func(t int64) {
		if !tieneInicio || t > inicio {
			inicio, tieneInicio = t, true
		}
	}
	hasta := func(t int64) {
		if !tieneFin || t < fin {
			fin, tieneFin = t, true
		}
	}
	for _, p := range s.Donde {
		t := p.Tiempo.Resolver(ahora)
		switch p.Operador {
		case ">":
			desde(t + 1)
		case ">=":
			desde(t)
		case "<":
			hasta(t - 1)
		case "<=":
			hasta(t)
		case "=":
			desde(t)
			hasta(t)
		}
	}
	if inicio > fin {
		return 0, 0, fmt.Errorf("el rango de tiempo está vacío: el inicio es posterior al fin")
	}
	return inicio, fin, nil
}

func validarIntervalos(s *Seleccionar, inicio, fin int64) error {
	if s.Intervalo <= 0 {
		return nil
	}
	if tipos.ValidarIntervalos(inicio, fin, int64(s.Intervalo)) != nil {
		return fmt.Errorf("GROUP BY %v genera más de %d intervalos: acote el rango (por ejemplo WHERE time > now-24h) o use un intervalo mayor", s.Intervalo, tipos.MaxIntervalos)
	}
	return nil
}

// valorParaTipo convierte el valor de un INSERT al tipo de la serie.
func valorParaTipo(tipo tipos.TipoDatos, valor any) (any, error) {
	switch tipo {
	case tipos.Integer:
		if n, ok := valor.(int64); ok {
			return n, nil
		}
	case tipos.Real:
		switch v := valor.(type) {
		case float64:
			return v, nil
		case int64:
			return float64(v), nil
		}
	case tipos.Boolean:
		if b, ok := valor.(bool); ok {
			return b, nil
		}
	case tipos.Text:
		if t, ok := valor.(string); ok {
			return t, nil
		}
	}
	return nil, fmt.Errorf("la serie es %s y el valor %v no lo es", tipo, valor)
}
