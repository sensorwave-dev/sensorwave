package borde

// Package borde - funciones de consulta para series temporales.
// Este archivo contiene las operaciones de lectura y consulta sobre datos almacenados.

import (
	"fmt"
	"log"
	"math"
	"sort"
	"time"

	"github.com/sensorwave-dev/sensorwave/almacen"
	"github.com/sensorwave-dev/sensorwave/tipos"
)

// ConsultarRango consulta mediciones de una o más series dentro de un rango de tiempo
// y retorna los resultados en formato tabular.
// El parámetro path puede ser:
//   - Path exacto: "sensor_01/temperatura"
//   - Patrón con comodines MQTT: "+/temperatura", "sensor_1/#" o "+/{zona}/temperatura"
//
// El resultado es una matriz donde:
//   - Cada columna representa una serie (ordenadas alfabéticamente por path)
//   - Cada fila representa un timestamp único (ordenados ascendente)
//   - Los valores faltantes se representan como nil
func (me *GestorBorde) ConsultarRango(path string, tiempoInicio, tiempoFin time.Time) (tipos.ResultadoConsultaRango, error) {
	if err := me.entrar(); err != nil {
		return tipos.ResultadoConsultaRango{}, err
	}
	defer me.enVuelo.Done()

	// Resolver series (path exacto o patrón wildcard)
	series, err := me.resolverSeries(path)
	if err != nil {
		return tipos.ResultadoConsultaRango{}, err
	}

	// Mapa para almacenar mediciones por serie: path -> timestamp -> valor
	medicionesPorSerie := make(map[string]map[int64]interface{})
	timestampsUnicos := make(map[int64]struct{})

	// Recolectar mediciones de cada serie
	for _, serie := range series {
		mediciones, err := me.consultarRangoSerie(serie, tiempoInicio, tiempoFin)
		if err != nil {
			continue // Ignorar series con error
		}

		// Solo agregar la serie si tiene mediciones
		if len(mediciones) == 0 {
			continue
		}

		// Inicializar mapa para esta serie
		if medicionesPorSerie[serie.Path] == nil {
			medicionesPorSerie[serie.Path] = make(map[int64]interface{})
		}

		// Almacenar cada medición
		for _, m := range mediciones {
			medicionesPorSerie[serie.Path][m.Tiempo] = m.Valor
			timestampsUnicos[m.Tiempo] = struct{}{}
		}
	}

	// Construir resultado tabular
	return construirResultadoTabular(medicionesPorSerie, timestampsUnicos), nil
}

// construirResultadoTabular convierte las mediciones por serie a formato tabular
func construirResultadoTabular(medicionesPorSerie map[string]map[int64]interface{}, timestampsUnicos map[int64]struct{}) tipos.ResultadoConsultaRango {
	// Extraer y ordenar nombres de series alfabéticamente
	seriesOrdenadas := make([]string, 0, len(medicionesPorSerie))
	for path := range medicionesPorSerie {
		seriesOrdenadas = append(seriesOrdenadas, path)
	}
	sort.Strings(seriesOrdenadas)

	// Extraer y ordenar timestamps ascendente
	tiemposOrdenados := make([]int64, 0, len(timestampsUnicos))
	for t := range timestampsUnicos {
		tiemposOrdenados = append(tiemposOrdenados, t)
	}
	sort.Slice(tiemposOrdenados, func(i, j int) bool {
		return tiemposOrdenados[i] < tiemposOrdenados[j]
	})

	// Crear índice de serie -> columna
	indiceColumna := make(map[string]int)
	for i, path := range seriesOrdenadas {
		indiceColumna[path] = i
	}

	// Construir matriz de valores [fila][columna]
	numFilas := len(tiemposOrdenados)
	numColumnas := len(seriesOrdenadas)
	valores := make([][]interface{}, numFilas)

	for i, tiempo := range tiemposOrdenados {
		valores[i] = make([]interface{}, numColumnas)
		for j, path := range seriesOrdenadas {
			if valorMap, existe := medicionesPorSerie[path]; existe {
				if valor, tieneValor := valorMap[tiempo]; tieneValor {
					valores[i][j] = valor
				}
				// Si no tiene valor, queda nil (valor por defecto)
			}
		}
	}

	return tipos.ResultadoConsultaRango{
		Series:  seriesOrdenadas,
		Tiempos: tiemposOrdenados,
		Valores: valores,
	}
}

// consultarRangoSerie devuelve las mediciones de una serie en el rango, una
// por tiempo y ordenadas.
//
// Los bloques y la ingesta se leen bajo cs.mu, el mismo lock que toma la
// compactación: la consulta ve el estado de antes o el de después de una
// compactación, nunca uno en el que los puntos ya salieron de la ingesta y el
// bloque todavía no se leyó (51). Se descomprime después de soltarlo.
//
// Si un tiempo está en varios bloques (un dato atrasado o reenviado), vale el
// de mayor secuencia, que es el escrito último; la ingesta, todavía más nueva,
// gana sobre todos (N20).
func (me *GestorBorde) consultarRangoSerie(serie tipos.Serie, tiempoInicio, tiempoFin time.Time) ([]tipos.Medicion, error) {
	desde := tiempoInicio.UnixNano()
	hasta := tiempoFin.UnixNano()

	var bloques []almacen.Bloque
	var ingesta []tipos.Medicion
	leer := func() error {
		iter, err := me.db.BloquesEnRango(serie.SerieId, desde, hasta)
		if err != nil {
			return fmt.Errorf("error al crear iterador: %v", err)
		}
		defer iter.Close()
		for iter.Siguiente() {
			bloques = append(bloques, iter.Bloque())
		}
		if err := iter.Error(); err != nil {
			return fmt.Errorf("error al iterar sobre datos: %v", err)
		}
		ingesta, err = me.leerPuntosIngestaEnRango(serie.SerieId, desde, hasta)
		return err
	}
	var err error
	if csInterface, ok := me.coordinadores.Load(serie.Path); ok {
		cs := csInterface.(*CoordinadorSerie)
		cs.mu.Lock()
		err = leer()
		cs.mu.Unlock()
	} else {
		err = leer()
	}
	if err != nil {
		return nil, err
	}

	sort.SliceStable(bloques, func(i, j int) bool { return bloques[i].Seq < bloques[j].Seq })
	valores := make(map[int64]any)
	for _, bloque := range bloques {
		mediciones, err := me.descomprimirBloque(bloque.Datos, serie)
		if err != nil {
			log.Printf("Error al descomprimir un bloque de %s (%d–%d): %v", serie.Path, bloque.Inicio, bloque.Fin, err)
			continue
		}
		for _, medicion := range mediciones {
			if medicion.Tiempo >= desde && medicion.Tiempo <= hasta {
				valores[medicion.Tiempo] = medicion.Valor
			}
		}
	}
	for _, medicion := range ingesta {
		if medicion.Tiempo >= desde && medicion.Tiempo <= hasta {
			valores[medicion.Tiempo] = medicion.Valor
		}
	}

	resultados := make([]tipos.Medicion, 0, len(valores))
	for tiempo, valor := range valores {
		resultados = append(resultados, tipos.Medicion{Tiempo: tiempo, Valor: valor})
	}
	sort.Slice(resultados, func(i, j int) bool { return resultados[i].Tiempo < resultados[j].Tiempo })
	return resultados, nil
}

// ConsultarUltimoPunto obtiene la última medición de cada serie que coincida con el patrón.
// El parámetro path puede ser:
//   - Path exacto: "sensor_01/temperatura"
//   - Patrón con comodines MQTT: "+/temperatura" o "sensor_1/#"
//
// Los parámetros tiempoInicio y tiempoFin son opcionales:
//   - Si ambos son nil: retorna el último punto absoluto de cada serie
//   - Si se especifican: retorna el último punto dentro del rango temporal
//
// Retorna el último punto de CADA serie en formato columnar.
// Las series sin datos son excluidas del resultado.
func (me *GestorBorde) ConsultarUltimoPunto(path string, tiempoInicio, tiempoFin *time.Time) (tipos.ResultadoConsultaPunto, error) {
	if err := me.entrar(); err != nil {
		return tipos.ResultadoConsultaPunto{}, err
	}
	defer me.enVuelo.Done()

	// Resolver series (path exacto o patrón wildcard)
	series, err := me.resolverSeries(path)
	if err != nil {
		return tipos.ResultadoConsultaPunto{}, err
	}

	// Recolectar último punto de cada serie
	type puntoSerie struct {
		path   string
		tiempo int64
		valor  interface{}
	}
	var puntos []puntoSerie

	for _, serie := range series {
		medicion, err := me.consultarUltimoPuntoSerie(serie, tiempoInicio, tiempoFin)
		if err != nil {
			continue // Ignorar series sin datos
		}
		puntos = append(puntos, puntoSerie{
			path:   serie.Path,
			tiempo: medicion.Tiempo,
			valor:  medicion.Valor,
		})
	}

	if len(puntos) == 0 {
		return tipos.ResultadoConsultaPunto{}, sinDatos("no hay mediciones para el patrón: %s", path)
	}

	// Ordenar alfabéticamente por path
	sort.Slice(puntos, func(i, j int) bool {
		return puntos[i].path < puntos[j].path
	})

	// Construir resultado columnar
	resultado := tipos.ResultadoConsultaPunto{
		Series:  make([]string, len(puntos)),
		Tiempos: make([]int64, len(puntos)),
		Valores: make([]interface{}, len(puntos)),
	}

	for i, p := range puntos {
		resultado.Series[i] = p.path
		resultado.Tiempos[i] = p.tiempo
		resultado.Valores[i] = p.valor
	}

	return resultado, nil
}

// consultarUltimoPuntoSerie obtiene la última medición de una serie específica.
// Si tiempoInicio y tiempoFin son nil, retorna el último punto absoluto.
// Si se especifican, retorna el último punto dentro del rango.
func (me *GestorBorde) consultarUltimoPuntoSerie(serie tipos.Serie, tiempoInicio, tiempoFin *time.Time) (tipos.Medicion, error) {
	// Si hay rango temporal, usar ConsultarRango y encontrar el último
	if tiempoInicio != nil && tiempoFin != nil {
		resultado, err := me.consultarRangoSerie(serie, *tiempoInicio, *tiempoFin)
		if err != nil {
			return tipos.Medicion{}, err
		}
		if len(resultado) == 0 {
			return tipos.Medicion{}, sinDatos("no hay mediciones en el rango para la serie: %s", serie.Path)
		}
		// Encontrar la medición más reciente
		ultimaMedicion := resultado[0]
		for _, m := range resultado[1:] {
			if m.Tiempo > ultimaMedicion.Tiempo {
				ultimaMedicion = m
			}
		}
		return ultimaMedicion, nil
	}

	if csInterface, ok := me.coordinadores.Load(serie.Path); ok {
		cs := csInterface.(*CoordinadorSerie)
		cs.mu.Lock()
		defer cs.mu.Unlock()
	}

	ultimaIngesta, hayIngesta, err := me.leerUltimoPuntoIngesta(serie.SerieId)
	if err != nil {
		return tipos.Medicion{}, err
	}

	bloque, hayBloque, err := me.bloqueDeMayorFin(serie.SerieId)
	if err != nil {
		return tipos.Medicion{}, err
	}

	if hayBloque && (!hayIngesta || bloque.Fin > ultimaIngesta.Tiempo) {
		return me.puntoDelBloque(bloque.Datos, serie)
	}
	if hayIngesta {
		return ultimaIngesta, nil
	}
	return tipos.Medicion{}, sinDatos("no hay mediciones para la serie: %s", serie.Path)
}

// bloqueDeMayorFin devuelve el bloque cuyo fin es el mayor; si hay dos con
// el mismo fin, el de mayor secuencia (N20). Elige con InfoBloques, sin
// cargar datos, y lee solo ese bloque (43).
func (me *GestorBorde) bloqueDeMayorFin(serieId int) (almacen.Bloque, bool, error) {
	infos, err := me.db.InfoBloques(serieId)
	if err != nil {
		return almacen.Bloque{}, false, fmt.Errorf("error al listar bloques: %v", err)
	}
	var mejor almacen.InfoBloque
	hay := false
	for _, info := range infos {
		if !hay || info.Fin > mejor.Fin || (info.Fin == mejor.Fin && info.Seq > mejor.Seq) {
			hay = true
			mejor = info
		}
	}
	if !hay {
		return almacen.Bloque{}, false, nil
	}
	datos, ok, err := me.db.ObtenerBloque(serieId, mejor.Inicio, mejor.Fin, mejor.Seq)
	if err != nil || !ok {
		return almacen.Bloque{}, false, err
	}
	return almacen.Bloque{SerieID: serieId, Inicio: mejor.Inicio, Fin: mejor.Fin, Seq: mejor.Seq, Datos: datos}, true, nil
}

func (me *GestorBorde) puntoDelBloque(datos []byte, serie tipos.Serie) (tipos.Medicion, error) {
	mediciones, err := me.descomprimirBloque(datos, serie)
	if err != nil {
		return tipos.Medicion{}, fmt.Errorf("error al descomprimir último bloque: %v", err)
	}
	if len(mediciones) == 0 {
		return tipos.Medicion{}, fmt.Errorf("bloque vacío para serie: %s", serie.Path)
	}
	ultima := mediciones[0]
	for _, m := range mediciones[1:] {
		if m.Tiempo > ultima.Tiempo {
			ultima = m
		}
	}
	return ultima, nil
}

// resolverSeries resuelve un path (exacto o con patrón) a una lista de series.
// Si el path tiene comodines ('+', '#' o '{variable}'), busca por patrón con
// ListarSeriesPorPath. Si no, busca la serie exacta con ObtenerSeries.
// Un patrón con '*' o mal formado devuelve error.
func (me *GestorBorde) resolverSeries(path string) ([]tipos.Serie, error) {
	if err := tipos.ValidarPatron(path); err != nil {
		return nil, err
	}
	if tipos.EsPatronWildcard(path) {
		series, err := me.ListarSeriesPorPath(path)
		if err != nil {
			return nil, err
		}
		if len(series) == 0 {
			return nil, conCausa(errSerieNoEncontrada, "no se encontraron series para el patrón: %s", path)
		}
		return series, nil
	}

	// Path exacto
	serie, err := me.ObtenerSeries(path)
	if err != nil {
		return nil, fmt.Errorf("%w: %s", errSerieNoEncontrada, path)
	}
	return []tipos.Serie{serie}, nil
}

// ConsultarAgregacion calcula una o más agregaciones sobre una o más series.
// El parámetro path puede ser:
//   - Path exacto: "sensor_01/temperatura"
//   - Patrón con comodines MQTT: "+/temperatura" o "sensor_1/#"
//
// Soporta múltiples agregaciones en una sola pasada sobre los datos.
// Retorna un valor agregado por cada serie y cada agregación.
// Las series sin datos en el rango son excluidas del resultado.
func (me *GestorBorde) ConsultarAgregacion(
	path string,
	tiempoInicio, tiempoFin time.Time,
	agregaciones []tipos.TipoAgregacion,
) (tipos.ResultadoAgregacion, error) {
	if err := me.entrar(); err != nil {
		return tipos.ResultadoAgregacion{}, err
	}
	defer me.enVuelo.Done()

	if len(agregaciones) == 0 {
		return tipos.ResultadoAgregacion{}, fmt.Errorf("debe especificar al menos una agregación")
	}

	// Usar ConsultarRango para obtener datos en formato tabular (una sola lectura)
	resultado, err := me.ConsultarRango(path, tiempoInicio, tiempoFin)
	if err != nil {
		return tipos.ResultadoAgregacion{}, err
	}

	if len(resultado.Series) == 0 || len(resultado.Tiempos) == 0 {
		return tipos.ResultadoAgregacion{}, sinDatos("no hay datos en el rango especificado para: %s", path)
	}

	// Extraer valores por columna (serie) una sola vez
	// cantidades cuenta los puntos de cualquier tipo: count no necesita convertirlos.
	valoresPorSerie := make([][]float64, len(resultado.Series))
	cantidades := make([]int, len(resultado.Series))
	for colIdx := range resultado.Series {
		var valoresColumna []float64
		for filaIdx := range resultado.Tiempos {
			if v := resultado.Valores[filaIdx][colIdx]; v != nil {
				cantidades[colIdx]++
				valorFloat, err := convertirAFloat64(v)
				if err == nil {
					valoresColumna = append(valoresColumna, valorFloat)
				}
			}
		}
		valoresPorSerie[colIdx] = valoresColumna
	}

	// Calcular todas las agregaciones sobre los valores extraídos
	// Estructura: [agregacion][serie]
	valoresResultado := make([][]float64, len(agregaciones))
	for aggIdx, agregacion := range agregaciones {
		valoresResultado[aggIdx] = make([]float64, len(resultado.Series))
		for colIdx, valoresColumna := range valoresPorSerie {
			if agregacion == tipos.AgregacionConteo && cantidades[colIdx] > 0 {
				valoresResultado[aggIdx][colIdx] = float64(cantidades[colIdx])
				continue
			}
			if len(valoresColumna) == 0 {
				valoresResultado[aggIdx][colIdx] = math.NaN()
				continue
			}
			valor, err := CalcularAgregacionSimple(valoresColumna, agregacion)
			if err != nil {
				valoresResultado[aggIdx][colIdx] = math.NaN()
			} else {
				valoresResultado[aggIdx][colIdx] = valor
			}
		}
	}

	return tipos.ResultadoAgregacion{
		Series:       resultado.Series, // Ya ordenadas alfabéticamente por ConsultarRango
		Agregaciones: agregaciones,
		Valores:      valoresResultado,
	}, nil
}

// ConsultarAgregacionTemporal calcula agregaciones agrupadas por intervalos de tiempo (downsampling).
// Soporta múltiples agregaciones en una sola pasada sobre los datos.
// Retorna una matriz donde cada agregación tiene una matriz [bucket][serie].
// Los valores faltantes (bucket sin datos para una serie) se representan como math.NaN().
//
// El parámetro path puede ser:
//   - Path exacto: "sensor_01/temperatura"
//   - Patrón con comodines MQTT: "+/temperatura"
//
// Ejemplo: ConsultarAgregacionTemporal("sensor_01/temp", inicio, fin, []TipoAgregacion{AgregacionMinimo, AgregacionMaximo}, time.Hour)
// retorna el mínimo y máximo por cada hora en el rango para cada serie.
func (me *GestorBorde) ConsultarAgregacionTemporal(
	path string,
	tiempoInicio, tiempoFin time.Time,
	agregaciones []tipos.TipoAgregacion,
	intervalo time.Duration,
) (tipos.ResultadoAgregacionTemporal, error) {
	if err := me.entrar(); err != nil {
		return tipos.ResultadoAgregacionTemporal{}, err
	}
	defer me.enVuelo.Done()

	if intervalo <= 0 {
		return tipos.ResultadoAgregacionTemporal{}, fmt.Errorf("el intervalo debe ser mayor a cero")
	}
	if len(agregaciones) == 0 {
		return tipos.ResultadoAgregacionTemporal{}, fmt.Errorf("debe especificar al menos una agregación")
	}
	if err := tipos.ValidarIntervalos(tiempoInicio.UnixNano(), tiempoFin.UnixNano(), intervalo.Nanoseconds()); err != nil {
		return tipos.ResultadoAgregacionTemporal{}, errorValidacion{err.Error()}
	}

	// Usar ConsultarRango para obtener datos en formato tabular
	resultado, err := me.ConsultarRango(path, tiempoInicio, tiempoFin)
	if err != nil {
		return tipos.ResultadoAgregacionTemporal{}, err
	}

	// Si no hay datos, retornar error
	if len(resultado.Series) == 0 || len(resultado.Tiempos) == 0 {
		return tipos.ResultadoAgregacionTemporal{}, sinDatos("no hay datos en el rango especificado para: %s", path)
	}

	// Generar buckets temporales
	intervalos := tipos.GenerarIntervalos(tiempoInicio.UnixNano(), tiempoFin.UnixNano(), intervalo.Nanoseconds())
	numIntervalos := len(intervalos)
	numSeries := len(resultado.Series)

	// Inicializar acumuladores para cada [bucket][serie]
	// Usamos slices para acumular valores antes de calcular la agregación
	// cantidades cuenta los puntos de cualquier tipo: count no necesita convertirlos.
	acumuladores := make([][][]float64, numIntervalos)
	cantidades := make([][]int, numIntervalos)
	for b := 0; b < numIntervalos; b++ {
		acumuladores[b] = make([][]float64, numSeries)
		cantidades[b] = make([]int, numSeries)
		for s := 0; s < numSeries; s++ {
			acumuladores[b][s] = make([]float64, 0)
		}
	}

	// Distribuir valores en acumuladores
	intervaloNano := intervalo.Nanoseconds()
	tiempoInicioNano := tiempoInicio.UnixNano()

	for filaIdx, tiempo := range resultado.Tiempos {
		bucketIdx := calcularIndiceIntervalo(tiempo, tiempoInicioNano, intervaloNano, numIntervalos)
		if bucketIdx < 0 || bucketIdx >= numIntervalos {
			continue
		}

		for colIdx := 0; colIdx < numSeries; colIdx++ {
			valor := resultado.Valores[filaIdx][colIdx]
			if valor == nil {
				continue
			}

			cantidades[bucketIdx][colIdx]++
			valorFloat, err := convertirAFloat64(valor)
			if err != nil {
				continue
			}
			acumuladores[bucketIdx][colIdx] = append(acumuladores[bucketIdx][colIdx], valorFloat)
		}
	}

	// Calcular todas las agregaciones y construir matriz de resultados
	// Estructura: [agregacion][bucket][serie]
	valores := make([][][]float64, len(agregaciones))
	for aggIdx, agregacion := range agregaciones {
		valores[aggIdx] = make([][]float64, numIntervalos)
		for b := 0; b < numIntervalos; b++ {
			valores[aggIdx][b] = make([]float64, numSeries)
			for s := 0; s < numSeries; s++ {
				if agregacion == tipos.AgregacionConteo && cantidades[b][s] > 0 {
					valores[aggIdx][b][s] = float64(cantidades[b][s])
				} else if len(acumuladores[b][s]) == 0 {
					valores[aggIdx][b][s] = math.NaN()
				} else {
					valorAgregado, err := CalcularAgregacionSimple(acumuladores[b][s], agregacion)
					if err != nil {
						valores[aggIdx][b][s] = math.NaN()
					} else {
						valores[aggIdx][b][s] = valorAgregado
					}
				}
			}
		}
	}

	return tipos.ResultadoAgregacionTemporal{
		Series:       resultado.Series, // Ya ordenadas alfabéticamente por ConsultarRango
		Tiempos:      intervalos,
		Agregaciones: agregaciones,
		Valores:      valores,
	}, nil
}

// calcularIndiceIntervalo calcula el índice del bucket para un timestamp dado
func calcularIndiceIntervalo(tiempo, tiempoInicio, intervalo int64, numIntervalos int) int {
	if tiempo < tiempoInicio {
		return -1
	}
	idx := int((tiempo - tiempoInicio) / intervalo)
	if idx >= numIntervalos {
		return numIntervalos - 1 // Último bucket captura valores hasta tiempoFin
	}
	return idx
}

// convertirAFloat64 convierte un valor interface{} a float64 para agregaciones numéricas
func convertirAFloat64(valor interface{}) (float64, error) {
	switch v := valor.(type) {
	case float64:
		return v, nil
	case int64:
		return float64(v), nil
	default:
		return 0, fmt.Errorf("tipo %T no se puede convertir a float64", valor)
	}
}
