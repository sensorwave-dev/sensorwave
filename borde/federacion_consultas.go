package borde

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"log"
	"math"
	"strconv"
	"sync"
	"time"

	"github.com/sensorwave-dev/sensorwave/internal/agregacion"
	"github.com/sensorwave-dev/sensorwave/tipos"
)

// ============================================================================
// CONSULTAS FEDERADAS
// ============================================================================
//
// El nodo lee pocas series a la vez y manda la respuesta en partes a medida que
// avanza: no arma el resultado completo en memoria, y una respuesta grande no
// depende del tamaño máximo de mensaje del broker (55).

const (
	// maxBytesParte es el tamaño al que se cierra una parte: 64 KB menos lo que
	// ocupa el encabezado. Un solo valor de texto más grande viaja igual, en su
	// propia parte.
	maxBytesParte = 63 * 1024

	// maxPartesSinAcuse es la cantidad de partes publicadas que el broker
	// todavía no confirmó: más allá, el nodo espera.
	maxPartesSinAcuse = 4

	// seriesALaVez es la cantidad de series que una consulta lee en paralelo, y
	// por lo tanto las que tiene en memoria.
	seriesALaVez = 4

	// señalesPorEspera: si no tiene nada para mandar, el nodo publica una parte
	// vacía cada (espera del despachador / señalesPorEspera).
	señalesPorEspera = 3
)

func (f *federacionMQTT) manejarCancelacion(idConsulta string) {
	if idConsulta == "" {
		return
	}
	f.canceladasMu.Lock()
	defer f.canceladasMu.Unlock()
	f.canceladas[idConsulta] = time.Now()
	if cortar, ok := f.enCurso[idConsulta]; ok {
		cortar()
	}
}

// empezarConsulta devuelve el contexto de una consulta, que termina si el
// despachador la cancela, si el nodo se cierra o al vencer el plazo. ok es
// false si ya estaba cancelada o si es un duplicado de una en curso (QoS 1).
func (f *federacionMQTT) empezarConsulta(idConsulta string, plazo time.Duration) (ctx context.Context, terminar func(), ok bool) {
	f.canceladasMu.Lock()
	defer f.canceladasMu.Unlock()
	_, cancelada := f.canceladas[idConsulta]
	_, repetida := f.enCurso[idConsulta]
	if cancelada || repetida {
		return nil, nil, false
	}
	ctx, cortar := context.WithTimeout(context.Background(), plazo)
	f.enCurso[idConsulta] = cortar
	go func() {
		select {
		case <-f.finalizado:
			cortar()
		case <-ctx.Done():
		}
	}()
	return ctx, func() {
		cortar()
		f.canceladasMu.Lock()
		delete(f.enCurso, idConsulta)
		f.canceladasMu.Unlock()
	}, true
}

func (f *federacionMQTT) manejarConsulta(payload []byte, idConsulta string) {
	// Corre en su propia goroutine: un pánico (por ejemplo, un bloque corrupto
	// en un camino sin validar) tiraba abajo el nodo completo (falencia 41).
	// Se convierte en una respuesta de error para el despachador.
	var idDespachador string
	defer func() {
		if r := recover(); r != nil {
			log.Printf("[federación] Error interno en la consulta %s: %v", idConsulta, r)
			f.publicarErrorConsulta(idDespachador, idConsulta, "consulta_error", fmt.Sprintf("error interno: %v", r))
		}
	}()

	var solicitud tipos.SolicitudControlConsulta
	if err := json.Unmarshal(payload, &solicitud); err != nil {
		f.publicarErrorConsulta("", idConsulta, "parse_error", err.Error())
		return
	}
	idDespachador = solicitud.IDDespachador
	if idDespachador == "" {
		f.publicarErrorConsulta("", idConsulta, "reply_to_faltante", "id_despachador es requerido")
		return
	}
	leer, err := f.gestor.lectorFederado(solicitud)
	if err != nil {
		f.publicarErrorConsulta(idDespachador, idConsulta, "consulta_error", err.Error())
		return
	}

	espera := time.Duration(solicitud.TiempoEsperaMs) * time.Millisecond
	if espera <= 0 {
		espera = 5 * time.Second
	}
	ctx, terminar, ok := f.empezarConsulta(idConsulta, tipos.PlazoTotalConsulta(espera))
	if !ok {
		return
	}
	defer terminar()

	e := &emisorPartes{
		ctx:     ctx,
		parte:   tipos.RespuestaControlConsultaParte{IDConsulta: idConsulta, IDNodo: f.gestor.nodoID},
		lugares: make(chan struct{}, maxPartesSinAcuse),
		publicar: func(indice int, datos []byte) <-chan struct{} {
			token := f.cliente.Publish(tipos.ConstruirTopicoConsultaParte(idDespachador, idConsulta, indice), 1, false, datos)
			return token.Done()
		},
	}
	go e.darSeñales(espera / señalesPorEspera)

	for lectura := range leerEnOrden(ctx, leer, solicitud.Argumentos.Series) {
		if errors.Is(lectura.err, errNodoCerrado) {
			return
		}
		var err error
		if lectura.err != nil {
			log.Printf("[federación] No se pudo leer %s para la consulta %s: %v", lectura.path, idConsulta, lectura.err)
			err = e.cerrarSerie(tipos.TrozoSerie{Serie: lectura.path, Error: lectura.err.Error()})
		} else {
			err = e.agregarSerie(lectura.path, lectura.filas)
		}
		if err != nil {
			return
		}
	}
	if ctx.Err() == nil {
		_ = e.enviar(true)
	}
}

// filasSerie es lo que se responde de una serie: una fila por tiempo o, en una
// agregación sin intervalo, una sola sin tiempo.
type filasSerie struct {
	tiempos  []int64
	columnas [][]any
}

func (s filasSerie) cantidad() int {
	if len(s.columnas) == 0 {
		return 0
	}
	return len(s.columnas[0])
}

type lectorSerie func(path string) (filasSerie, error)

// leerProtegido convierte un pánico en el error de esa serie: las demás de la
// consulta se responden igual.
func leerProtegido(leer lectorSerie, path string) (filas filasSerie, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("error interno: %v", r)
		}
	}()
	return leer(path)
}

type serieLeida struct {
	path  string
	filas filasSerie
	err   error
}

// leerEnOrden lee las series y las entrega en el orden pedido. Lee hasta
// seriesALaVez por adelantado: las que ya se leyeron y todavía no se entregaron
// cuentan, para acotar la memoria aunque el envío sea lento.
func leerEnOrden(ctx context.Context, leer lectorSerie, paths []string) iter.Seq[serieLeida] {
	return func(entregar func(serieLeida) bool) {
		enCurso := make([]chan serieLeida, 0, seriesALaVez)
		for siguiente := 0; siguiente < len(paths) || len(enCurso) > 0; {
			for siguiente < len(paths) && len(enCurso) < seriesALaVez {
				path, resultado := paths[siguiente], make(chan serieLeida, 1)
				go func() {
					filas, err := leerProtegido(leer, path)
					resultado <- serieLeida{path, filas, err}
				}()
				enCurso = append(enCurso, resultado)
				siguiente++
			}
			select {
			case lectura := <-enCurso[0]:
				enCurso = enCurso[1:]
				if ctx.Err() != nil || !entregar(lectura) {
					return
				}
			case <-ctx.Done():
				return
			}
		}
	}
}

// lectorFederado valida la solicitud y devuelve la función que lee cada serie.
// Una serie que no existe o no tiene datos no es un error: no tiene filas.
func (me *GestorBorde) lectorFederado(solicitud tipos.SolicitudControlConsulta) (lectorSerie, error) {
	args := solicitud.Argumentos
	if len(args.Series) == 0 {
		return nil, fmt.Errorf("la consulta no indica ninguna serie")
	}
	desde, hasta := time.Unix(0, args.TiempoInicio), time.Unix(0, args.TiempoFin)

	var leer func(serie tipos.Serie) (filasSerie, error)
	switch solicitud.TipoConsulta {
	case tipos.ConsultaRango:
		leer = func(serie tipos.Serie) (filasSerie, error) {
			mediciones, err := me.consultarRangoSerie(serie, desde, hasta)
			return filasDeMediciones(mediciones), err
		}
	case tipos.ConsultaUltimo:
		instante := func(nanos *int64) *time.Time {
			if nanos == nil {
				return nil
			}
			t := time.Unix(0, *nanos)
			return &t
		}
		leer = func(serie tipos.Serie) (filasSerie, error) {
			m, err := me.consultarUltimoPuntoSerie(serie, instante(args.TiempoInicioPtr), instante(args.TiempoFinPtr))
			if errors.Is(err, errSinDatos) {
				return filasSerie{}, nil
			}
			return filasDeMediciones([]tipos.Medicion{m}), err
		}
	case tipos.ConsultaAgregacion, tipos.ConsultaAgregacionTemporal:
		if len(args.Agregaciones) == 0 {
			return nil, fmt.Errorf("debe especificar al menos una agregación")
		}
		var intervalos []int64
		temporal := solicitud.TipoConsulta == tipos.ConsultaAgregacionTemporal
		if temporal {
			if err := tipos.ValidarIntervalos(args.TiempoInicio, args.TiempoFin, args.Intervalo); err != nil {
				return nil, err
			}
			intervalos = tipos.GenerarIntervalos(args.TiempoInicio, args.TiempoFin, args.Intervalo)
		}
		leer = func(serie tipos.Serie) (filasSerie, error) {
			mediciones, err := me.consultarRangoSerie(serie, desde, hasta)
			if err != nil || len(mediciones) == 0 {
				return filasSerie{}, err
			}
			var filas filasSerie
			var valores [][]float64
			if temporal {
				var indices []int
				indices, valores = agregacion.PorIntervalo(mediciones, args.Agregaciones, intervalos, args.Intervalo)
				for _, i := range indices {
					filas.tiempos = append(filas.tiempos, intervalos[i])
				}
			} else {
				for _, valor := range agregacion.Mediciones(mediciones, args.Agregaciones) {
					valores = append(valores, []float64{valor})
				}
			}
			for _, columna := range valores {
				celdas := make([]any, len(columna))
				for i, valor := range columna {
					celdas[i] = valor
				}
				filas.columnas = append(filas.columnas, celdas)
			}
			return filas, nil
		}
	default:
		return nil, fmt.Errorf("tipo de consulta no soportado: %s", solicitud.TipoConsulta)
	}

	return func(path string) (filasSerie, error) {
		if err := me.entrar(); err != nil {
			return filasSerie{}, err
		}
		defer me.enVuelo.Done()
		serie, err := me.ObtenerSeries(path)
		if err != nil {
			return filasSerie{}, nil // Se borró, o el despachador tiene un catálogo anterior
		}
		return leer(serie)
	}, nil
}

func filasDeMediciones(mediciones []tipos.Medicion) filasSerie {
	filas := filasSerie{tiempos: make([]int64, len(mediciones)), columnas: [][]any{make([]any, len(mediciones))}}
	for i, m := range mediciones {
		filas.tiempos[i], filas.columnas[0][i] = m.Tiempo, m.Valor
	}
	return filas
}

// emisorPartes junta filas en partes numeradas y las publica.
type emisorPartes struct {
	ctx      context.Context
	lugares  chan struct{} // partes sin acuse del broker
	publicar func(indice int, datos []byte) <-chan struct{}

	mu     sync.Mutex // numeración: publican la consulta y las señales de vida
	parte  tipos.RespuestaControlConsultaParte
	ultima time.Time // última publicación

	// Solo los usa la goroutine de la consulta.
	pendientes []tipos.TrozoSerie
	bytes      int
}

// agregarSerie manda las filas de una serie, repartidas en las partes que hagan
// falta. Devuelve un error si la consulta terminó.
func (e *emisorPartes) agregarSerie(path string, filas filasSerie) error {
	total := filas.cantidad()
	desde := 0
	trozo := func(hasta int) tipos.TrozoSerie {
		t := tipos.TrozoSerie{Serie: path}
		if hasta > desde {
			if filas.tiempos != nil {
				t.Tiempos = filas.tiempos[desde:hasta]
			}
			for _, columna := range filas.columnas {
				t.Valores = append(t.Valores, columna[desde:hasta])
			}
		}
		return t
	}
	e.bytes += len(path) + 64
	for fila := range total {
		tamaño := 0
		if filas.tiempos != nil {
			tamaño = 20
		}
		for _, columna := range filas.columnas {
			var bytes int
			columna[fila], bytes = valorParaJSON(columna[fila])
			tamaño += bytes + 1
		}
		if e.bytes+tamaño > maxBytesParte && (fila > desde || len(e.pendientes) > 0) {
			if fila > desde {
				e.pendientes = append(e.pendientes, trozo(fila))
				desde = fila
			}
			if err := e.enviar(false); err != nil {
				return err
			}
			e.bytes = len(path) + 64
		}
		e.bytes += tamaño
	}
	return e.cerrarSerie(trozo(total))
}

// cerrarSerie agrega el último trozo de una serie.
func (e *emisorPartes) cerrarSerie(trozo tipos.TrozoSerie) error {
	trozo.Completa = trozo.Error == ""
	e.pendientes = append(e.pendientes, trozo)
	if e.bytes >= maxBytesParte {
		return e.enviar(false)
	}
	return nil
}

// enviar publica lo pendiente. Espera si hay demasiadas partes sin acuse.
func (e *emisorPartes) enviar(ultima bool) error {
	select {
	case e.lugares <- struct{}{}:
	case <-e.ctx.Done():
		return e.ctx.Err()
	}
	series := e.pendientes
	e.pendientes, e.bytes = nil, 0
	return e.publicarParte(series, ultima)
}

// publicarParte numera y publica una parte. El lugar ya está ocupado.
func (e *emisorPartes) publicarParte(series []tipos.TrozoSerie, ultima bool) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.parte.EsUltimaParte || e.ctx.Err() != nil {
		<-e.lugares
		return e.ctx.Err()
	}
	e.parte.Series, e.parte.EsUltimaParte = series, ultima
	datos, err := json.Marshal(e.parte)
	if err != nil {
		<-e.lugares
		return err
	}
	acuse := e.publicar(e.parte.IndiceParte, datos)
	e.parte.IndiceParte++
	e.ultima = time.Now()
	go func() {
		<-acuse
		<-e.lugares
	}()
	return nil
}

// darSeñales publica una parte vacía si pasa un intervalo sin publicar nada: el
// despachador sabe que el nodo sigue trabajando. Si hay partes esperando el
// acuse del broker no agrega más.
func (e *emisorPartes) darSeñales(intervalo time.Duration) {
	reloj := time.NewTicker(max(intervalo, 10*time.Millisecond))
	defer reloj.Stop()
	for {
		select {
		case <-e.ctx.Done():
			return
		case <-reloj.C:
		}
		e.mu.Lock()
		callado := time.Since(e.ultima) >= intervalo
		e.mu.Unlock()
		if !callado {
			continue
		}
		select {
		case e.lugares <- struct{}{}:
			_ = e.publicarParte(nil, false)
		default:
		}
	}
}

// valorParaJSON devuelve el valor como viaja y cuántos bytes ocupa. JSON no
// tiene NaN ni infinito: viajan como nulo.
func valorParaJSON(valor any) (any, int) {
	var numero [32]byte
	switch v := valor.(type) {
	case float64:
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return nil, 4
		}
		formato := byte('e')
		if abs := math.Abs(v); abs == 0 || (abs >= 1e-6 && abs < 1e21) { // Como encoding/json
			formato = 'f'
		}
		return v, len(strconv.AppendFloat(numero[:0], v, formato, -1, 64))
	case int64:
		return v, len(strconv.AppendInt(numero[:0], v, 10))
	case bool:
		return v, 5
	}
	datos, _ := json.Marshal(valor)
	return valor, len(datos)
}

func (f *federacionMQTT) publicarErrorConsulta(idDespachador, idConsulta, codigo, mensaje string) {
	payload, _ := json.Marshal(tipos.RespuestaControlConsultaError{
		IDConsulta: idConsulta,
		IDNodo:     f.gestor.nodoID,
		Codigo:     codigo,
		Mensaje:    mensaje,
	})
	if idDespachador == "" {
		log.Printf("Error de consulta %s sin id_despachador (%s: %s); no se publica respuesta", idConsulta, codigo, mensaje)
		return
	}
	f.cliente.Publish(tipos.ConstruirTopicoConsultaError(idDespachador, idConsulta), 1, false, payload)
}
