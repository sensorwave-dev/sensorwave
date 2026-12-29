package despachador

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log"
	"maps"
	"math"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/sensorwave-dev/sensorwave/internal/agregacion"
	"github.com/sensorwave-dev/sensorwave/tipos"
)

// ============================================================================
// CONSULTAS A LOS NODOS
// ============================================================================
//
// A cada nodo se le hace un solo pedido con todas las series que le tocan (39).
//
// La última mirada a S3 va siempre después de la respuesta del nodo. El nodo
// borra un bloque recién cuando ya lo subió: si al leer le faltaba, el bloque se
// ve en S3 después. Al revés, un bloque subido y borrado entre las dos lecturas
// no aparecería en ninguna, sin aviso.

// Un pedido con más series que esto se parte en varios.
const (
	maxSeriesPorPedido = 500
	maxBytesPorPedido  = 48 * 1024 // de paths
)

var errNodoIncompleto = errors.New("el nodo no terminó de responder")

// errorLecturaNodo: el nodo respondió, pero no pudo leer la serie.
type errorLecturaNodo struct{ mensaje string }

func (e errorLecturaNodo) Error() string { return "el nodo no pudo leer la serie: " + e.mensaje }

// respuestaSerie es lo que respondió el nodo de una serie. Si err no es nil no
// tiene datos: una serie recibida a medias se descarta, porque un promedio con
// parte de los puntos sería creíble pero equivocado.
type respuestaSerie struct {
	tiempos  []int64
	columnas [][]any
	completa bool
	err      error
}

// mediciones convierte la respuesta de un rango o de un último punto, ordenada
// por tiempo. Un punto siempre tiene valor: un nulo es un NaN o un infinito, que
// no existen en JSON.
func (r respuestaSerie) mediciones() []tipos.Medicion {
	if len(r.columnas) == 0 {
		return nil
	}
	mediciones := make([]tipos.Medicion, 0, len(r.tiempos))
	for i, tiempo := range r.tiempos {
		if i >= len(r.columnas[0]) {
			break
		}
		valor := r.columnas[0][i]
		if valor == nil {
			valor = math.NaN()
		}
		mediciones = append(mediciones, tipos.Medicion{Tiempo: tiempo, Valor: valor})
	}
	return mediciones
}

// numeros convierte la respuesta de una agregación. Un nulo es NaN.
func (r respuestaSerie) numeros() [][]float64 {
	columnas := make([][]float64, len(r.columnas))
	for c, columna := range r.columnas {
		columnas[c] = make([]float64, len(columna))
		for i, valor := range columna {
			numero, ok := agregacion.AFloat64(valor)
			if !ok {
				numero = math.NaN()
			}
			columnas[c][i] = numero
		}
	}
	return columnas
}

// porNodo pide las series a sus nodos, un pedido por nodo, y llama a hacer con
// la respuesta de cada una, en paralelo. i es la posición en series. Vuelve
// cuando todas terminaron o cuando se corta la consulta, con la causa.
func (m *GestorDespachador) porNodo(ctx context.Context, series []serieConNodo, tipo tipos.TipoConsulta, args tipos.ConsultaArgs, hacer func(i int, sn serieConNodo, r respuestaSerie)) error {
	var wg sync.WaitGroup
	for _, pedido := range armarPedidos(series) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			respuestas := m.pedirAlNodo(ctx, series, pedido, tipo, args)
			for j, i := range pedido {
				if ctx.Err() != nil {
					return
				}
				wg.Add(1)
				go func() {
					defer wg.Done()
					hacer(i, series[i], respuestas[j])
				}()
			}
		}()
	}
	return esperar(ctx, &wg)
}

// esperar vuelve cuando terminan las goroutines o cuando se corta la consulta:
// en ese caso devuelve la causa sin esperarlas, y lo que hayan dejado no se usa.
func esperar(ctx context.Context, wg *sync.WaitGroup) error {
	fin := make(chan struct{})
	go func() {
		wg.Wait()
		close(fin)
	}()
	select {
	case <-fin:
	case <-ctx.Done():
	}
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	return nil
}

// armarPedidos agrupa las posiciones de las series por nodo.
func armarPedidos(series []serieConNodo) [][]int {
	var pedidos [][]int
	abiertos := make(map[string]int) // nodo -> posición de su pedido abierto
	bytes := make(map[string]int)
	for i, sn := range series {
		nodo := sn.nodo.NodoID
		p, ok := abiertos[nodo]
		if !ok || len(pedidos[p]) >= maxSeriesPorPedido || bytes[nodo]+len(sn.path) > maxBytesPorPedido {
			p = len(pedidos)
			pedidos = append(pedidos, nil)
			abiertos[nodo], bytes[nodo] = p, 0
		}
		pedidos[p] = append(pedidos[p], i)
		bytes[nodo] += len(sn.path) + 3
	}
	return pedidos
}

// pedirAlNodo hace un pedido y devuelve la respuesta de cada serie, en el orden
// del pedido.
func (m *GestorDespachador) pedirAlNodo(ctx context.Context, series []serieConNodo, pedido []int, tipo tipos.TipoConsulta, args tipos.ConsultaArgs) []respuestaSerie {
	inicio := time.Now()
	defer func() { tiemposDe(ctx).sumarMQTT(time.Since(inicio)) }()

	respuestas := make([]respuestaSerie, len(pedido))
	posicion := make(map[string]int, len(pedido))
	args.Series = make([]string, len(pedido))
	for j, i := range pedido {
		args.Series[j] = series[i].path
		posicion[series[i].path] = j
	}
	nodoID := series[pedido[0]].nodo.NodoID

	err := m.clienteBorde.ConsultarSeries(ctx, nodoID, m.timeoutBordeEfectivo(), tipo, args, func(trozos []tipos.TrozoSerie) error {
		for _, trozo := range trozos {
			j, ok := posicion[trozo.Serie]
			if !ok || respuestas[j].completa {
				continue
			}
			r := &respuestas[j]
			if trozo.Error != "" {
				*r = respuestaSerie{completa: true, err: errorLecturaNodo{trozo.Error}}
				continue
			}
			// Los puntos se cuentan a medida que llegan: al superar el máximo se
			// corta la consulta y el nodo deja de mandar (55).
			if tipo == tipos.ConsultaRango {
				if err := contarPuntos(ctx, len(trozo.Tiempos)); err != nil {
					return err
				}
			}
			r.tiempos = append(r.tiempos, trozo.Tiempos...)
			if r.columnas == nil {
				r.columnas = make([][]any, len(trozo.Valores))
			}
			for c, columna := range trozo.Valores {
				if c < len(r.columnas) {
					r.columnas[c] = append(r.columnas[c], columna...)
				}
			}
			r.completa = trozo.Completa
		}
		return nil
	})
	if err != nil && ctx.Err() == nil {
		log.Printf("Advertencia: error consultando el borde %s (%d series): %v", nodoID, len(pedido), err)
	}
	for j := range respuestas {
		if !respuestas[j].completa {
			causa := errNodoIncompleto
			if err != nil {
				causa = fmt.Errorf("%w: %w", errNodoIncompleto, err)
			}
			respuestas[j] = respuestaSerie{err: causa}
		}
	}
	return respuestas
}

// faltas junta lo que no se pudo leer en una consulta.
type faltas struct {
	mu           sync.Mutex
	nodos        map[string]struct{} // no terminaron de responder
	series       map[string]struct{} // les pueden faltar datos, por el nodo o por S3
	ilegibles    map[string]struct{} // series con datos que existen y no se pudieron leer
	sinRespuesta int                 // series para las que S3 no respondió
	errS3        error               // el de la primera de ellas
}

func nuevasFaltas() *faltas {
	return &faltas{nodos: map[string]struct{}{}, series: map[string]struct{}{}, ilegibles: map[string]struct{}{}}
}

func (f *faltas) anotar(sn serieConNodo, errNodo, errS3 error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if errNodo != nil {
		f.series[sn.nombre] = struct{}{}
		var lectura errorLecturaNodo
		if errors.As(errNodo, &lectura) {
			f.ilegibles[sn.nombre] = struct{}{}
			log.Printf("Advertencia: %s en el nodo %s: %v", sn.path, sn.nodo.NodoID, errNodo)
		} else {
			f.nodos[sn.nodo.NodoID] = struct{}{}
		}
	}
	if errS3 != nil {
		log.Printf("Advertencia: datos incompletos de S3 para la serie %s: %v", sn.nombre, errS3)
		f.series[sn.nombre] = struct{}{}
		f.ilegibles[sn.nombre] = struct{}{}
		if sinRespuestaS3(errS3) {
			f.sinRespuesta++
			if f.errS3 == nil {
				f.errS3 = fmt.Errorf("error consultando S3: %s: %w", sn.nombre, errS3)
			}
		}
	}
}

// errorS3 devuelve el error si S3 no respondió para ninguna de las series.
func (f *faltas) errorS3(series int) error {
	if f.sinRespuesta == series {
		return f.errS3
	}
	return nil
}

// errorSinDatos es el error de una consulta sin ningún dato. Si hubo datos que
// no se pudieron leer, o un nodo que no respondió, lo dice: no es lo mismo que
// no tenerlos (59).
func (f *faltas) errorSinDatos(formato string, args ...any) error {
	if len(f.ilegibles) > 0 {
		return fmt.Errorf("no se pudieron leer los datos de %s", strings.Join(clavesOrdenadas(f.ilegibles), ", "))
	}
	err := fmt.Errorf(formato, args...)
	if len(f.nodos) > 0 {
		err = fmt.Errorf("%w; sin respuesta de %s", err, strings.Join(clavesOrdenadas(f.nodos), ", "))
	}
	return err
}

func (f *faltas) sumar(otras *faltas) {
	maps.Copy(f.nodos, otras.nodos)
	maps.Copy(f.series, otras.series)
	maps.Copy(f.ilegibles, otras.ilegibles)
	f.sinRespuesta += otras.sinRespuesta
	if f.errS3 == nil {
		f.errS3 = otras.errS3
	}
}

// leerPuntos lee los puntos de cada serie, del nodo y después de S3, y los
// combina. El resultado sigue el orden de series.
func (m *GestorDespachador) leerPuntos(ctx context.Context, series []serieConNodo, inicio, fin int64) ([][]tipos.Medicion, *faltas, error) {
	leidas := make([][]tipos.Medicion, len(series))
	faltas := nuevasFaltas()
	args := tipos.ConsultaArgs{TiempoInicio: inicio, TiempoFin: fin}
	err := m.porNodo(ctx, series, tipos.ConsultaRango, args, func(i int, sn serieConNodo, r respuestaSerie) {
		inicioR2 := time.Now()
		datosS3, errS3 := m.consultarDatosS3(ctx, sn.nodo, sn.serie, inicio, fin)
		tiemposDe(ctx).sumarR2(time.Since(inicioR2))
		if ctx.Err() != nil {
			return // Cancelada o demasiado grande: quien espera ya lo sabe.
		}
		inicioUnion := time.Now()
		leidas[i] = combinarMediciones(datosS3, r.mediciones())
		tiemposDe(ctx).sumarUnion(time.Since(inicioUnion))
		faltas.anotar(sn, r.err, errS3)
	})
	if err != nil {
		return nil, nil, err
	}
	return leidas, faltas, nil
}

// combinarMediciones une los puntos de S3 y del nodo, ordenados y uno por
// tiempo. Si un tiempo está repetido vale el último: los de S3 vienen en orden
// de secuencia (N20) y el nodo tiene prioridad.
func combinarMediciones(deS3, delNodo []tipos.Medicion) []tipos.Medicion {
	todas := make([]tipos.Medicion, 0, len(deS3)+len(delNodo))
	todas = append(append(todas, deS3...), delNodo...)
	slices.SortStableFunc(todas, func(a, b tipos.Medicion) int { return cmp.Compare(a.Tiempo, b.Tiempo) })
	unicas := todas[:0]
	for _, med := range todas {
		if n := len(unicas); n > 0 && unicas[n-1].Tiempo == med.Tiempo {
			unicas[n-1] = med
			continue
		}
		unicas = append(unicas, med)
	}
	return unicas
}

// serieAgregada es el resultado de una serie con datos: una fila por intervalo
// con datos o, sin intervalo, una sola sin tiempo.
type serieAgregada struct {
	serieConNodo
	tiempos  []int64
	columnas [][]float64 // [agregacion][fila]
}

// agregar calcula las agregaciones de cada serie. Si todos los datos del rango
// están en el nodo, calcula el nodo y no viaja ningún punto; si S3 tiene alguno,
// el nodo manda los suyos y se calcula acá: un tiempo puede estar en los dos
// lados, y combinar dos agregaciones lo contaría dos veces (39).
//
// Devuelve solo las series con datos, ordenadas por path y nodo.
func (m *GestorDespachador) agregar(ctx context.Context, patron string, tipo tipos.TipoConsulta, args tipos.ConsultaArgs) ([]serieAgregada, *faltas, error) {
	series, err := m.buscarSeriesPorPath(patron, nodoDe(ctx))
	if err != nil {
		return nil, nil, err
	}
	ctx, terminar := m.iniciarConsulta(ctx)
	defer terminar()

	// ¿S3 tiene algo de la serie en el rango? Si no se puede saber, se tratan
	// los puntos, que además informa qué falló.
	enS3 := func(sn serieConNodo) bool {
		inicioR2 := time.Now()
		defer func() { tiemposDe(ctx).sumarR2(time.Since(inicioR2)) }()
		hay, err := m.hayBloquesEnRango(ctx, sn.nodo.NodoID, sn.serie.SerieId, args.TiempoInicio, args.TiempoFin)
		return hay || err != nil
	}
	conPuntos := make([]bool, len(series))
	var wg sync.WaitGroup
	for i, sn := range series {
		wg.Add(1)
		go func() {
			defer wg.Done()
			conPuntos[i] = enS3(sn)
		}()
	}
	if err := esperar(ctx, &wg); err != nil {
		return nil, nil, err
	}

	resultados := make([]serieAgregada, len(series))
	todas := nuevasFaltas()
	calcular := func(posiciones []int) error {
		leidas, faltas, err := m.leerPuntos(ctx, elegir(series, posiciones), args.TiempoInicio, args.TiempoFin)
		if err != nil {
			return err
		}
		inicioUnion := time.Now()
		for j, i := range posiciones {
			resultados[i] = agregarMediciones(leidas[j], tipo, args)
		}
		tiemposDe(ctx).sumarUnion(time.Since(inicioUnion))
		todas.mu.Lock()
		todas.sumar(faltas)
		todas.mu.Unlock()
		return nil
	}

	var enNodo, enDespachador []int
	for i, puntos := range conPuntos {
		if puntos {
			enDespachador = append(enDespachador, i)
		} else {
			enNodo = append(enNodo, i)
		}
	}

	errPuntos := make(chan error, 1)
	go func() {
		if len(enDespachador) == 0 {
			errPuntos <- nil
			return
		}
		errPuntos <- calcular(enDespachador)
	}()

	// Después de la respuesta del nodo se vuelve a mirar S3: si justo subió y
	// borró un bloque, calculó sin él.
	migraron := make([]bool, len(series))
	err = m.porNodo(ctx, elegir(series, enNodo), tipo, args, func(j int, sn serieConNodo, r respuestaSerie) {
		i := enNodo[j]
		if enS3(sn) {
			migraron[i] = true
			return
		}
		resultados[i] = serieAgregada{tiempos: r.tiempos, columnas: r.numeros()}
		todas.anotar(sn, r.err, nil)
	})
	if err := cmp.Or(err, <-errPuntos); err != nil {
		return nil, nil, err
	}
	var repetir []int
	for i, migro := range migraron {
		if migro {
			repetir = append(repetir, i)
		}
	}
	if len(repetir) > 0 {
		if err := calcular(repetir); err != nil {
			return nil, nil, err
		}
	}
	if err := todas.errorS3(len(series)); err != nil {
		return nil, nil, err
	}

	conDatos := make([]serieAgregada, 0, len(series))
	for i, r := range resultados {
		if len(r.columnas) == len(args.Agregaciones) && len(r.columnas[0]) > 0 {
			r.serieConNodo = series[i]
			conDatos = append(conDatos, r)
		}
	}
	return conDatos, todas, nil
}

func elegir(series []serieConNodo, posiciones []int) []serieConNodo {
	elegidas := make([]serieConNodo, len(posiciones))
	for j, i := range posiciones {
		elegidas[j] = series[i]
	}
	return elegidas
}

// agregarMediciones calcula sobre los puntos de una serie lo mismo que calcula
// el nodo.
func agregarMediciones(mediciones []tipos.Medicion, tipo tipos.TipoConsulta, args tipos.ConsultaArgs) serieAgregada {
	if len(mediciones) == 0 {
		return serieAgregada{}
	}
	var r serieAgregada
	if tipo == tipos.ConsultaAgregacionTemporal {
		intervalos := tipos.GenerarIntervalos(args.TiempoInicio, args.TiempoFin, args.Intervalo)
		var indices []int
		indices, r.columnas = agregacion.PorIntervalo(mediciones, args.Agregaciones, intervalos, args.Intervalo)
		for _, i := range indices {
			r.tiempos = append(r.tiempos, intervalos[i])
		}
		return r
	}
	for _, valor := range agregacion.Mediciones(mediciones, args.Agregaciones) {
		r.columnas = append(r.columnas, []float64{valor})
	}
	return r
}
