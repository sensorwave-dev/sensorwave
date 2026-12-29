package borde

// Cuidado del almacenamiento local (falencias 47, 53 y N19): fechas válidas,
// cierre de bloques parciales y límite de espacio. Corre en un ciclo de
// mantenimiento propio, con o sin S3.

import (
	"errors"
	"fmt"
	"log"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sensorwave-dev/sensorwave/internal/opciones"
	"github.com/sensorwave-dev/sensorwave/tipos"
)

// PoliticaLlenado decide qué hace el nodo cuando el almacenamiento local supera
// LimiteAlmacenLocal y la subida anticipada no alcanza.
type PoliticaLlenado int

const (
	// DescartarMasViejo borra bloques completos, del de último punto más
	// antiguo al más nuevo, hasta bajar del 90 % del límite. El nodo sigue
	// registrando y las reglas siguen funcionando.
	DescartarMasViejo PoliticaLlenado = iota
	// RechazarNuevos rechaza las mediciones nuevas hasta bajar del 90 % del
	// límite. No se pierde nada guardado, pero como las reglas se evalúan al
	// llegar cada medición, también dejan de reaccionar.
	RechazarNuevos
)

func (p PoliticaLlenado) String() string {
	switch p {
	case DescartarMasViejo:
		return "descartar lo más viejo"
	case RechazarNuevos:
		return "rechazar mediciones nuevas"
	}
	return fmt.Sprintf("política %d", int(p))
}

const (
	cierreBloqueParcialPorDefecto    = 24 * time.Hour
	intervaloMantenimientoPorDefecto = 5 * time.Minute
	intervaloS3PorDefecto            = 5 * time.Minute
	toleranciaFuturoPorDefecto       = 10 * time.Minute
	esperaLogFueraDeRango            = time.Minute
)

// tiempoMinimoPorDefecto atrapa 1970 y los errores de unidades: un tiempo en
// milisegundos o en segundos, leído como nanosegundos, cae en 1970.
var tiempoMinimoPorDefecto = time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)

var (
	// errTiempoFueraDeRango: la marca de tiempo es anterior a TiempoMinimoValido
	// o posterior a ahora + ToleranciaFuturo. REST y SensorWaveQL responden 400.
	errTiempoFueraDeRango = errors.New("marca de tiempo fuera de rango")

	// ErrAlmacenLleno: el almacenamiento local superó su límite y la política
	// es RechazarNuevos. REST y SensorWaveQL responden 507.
	ErrAlmacenLleno = errors.New("almacenamiento local lleno: se rechazan mediciones nuevas hasta liberar espacio")
)

// configLocal son las opciones numéricas del nodo y las del almacenamiento
// local, ya validadas y con sus valores por defecto.
type configLocal struct {
	cierreParcial time.Duration
	limite        int64 // 0: sin límite
	alLlenarse    PoliticaLlenado
	intervalo     time.Duration
	intervaloS3   time.Duration // Ciclo de registro, borrados pendientes y migración
	tiempoMinimo  int64
	tolerancia    time.Duration
	plazoAccion   time.Duration

	sincronizacion time.Duration // 0: cada punto se fuerza al disco
}

func nuevaConfigLocal(opts Opciones) (configLocal, error) {
	cfg := configLocal{alLlenarse: opts.AlLlenarse, tiempoMinimo: tiempoMinimoPorDefecto.UnixNano()}
	for _, o := range []struct {
		nombre     string
		destino    *time.Duration
		valor      time.Duration
		porDefecto time.Duration
	}{
		{"CierreBloqueParcial", &cfg.cierreParcial, opts.CierreBloqueParcial, cierreBloqueParcialPorDefecto},
		{"IntervaloMantenimiento", &cfg.intervalo, opts.IntervaloMantenimiento, intervaloMantenimientoPorDefecto},
		{"IntervaloS3", &cfg.intervaloS3, opts.IntervaloS3, intervaloS3PorDefecto},
		{"IntervaloSincronizacion", &cfg.sincronizacion, opts.IntervaloSincronizacion, 0},
		{"ToleranciaFuturo", &cfg.tolerancia, opts.ToleranciaFuturo, toleranciaFuturoPorDefecto},
		{"PlazoAccion", &cfg.plazoAccion, opts.PlazoAccion, plazoAccionPorDefecto},
	} {
		var err error
		if *o.destino, err = opciones.Valor(o.nombre, o.valor, o.porDefecto); err != nil {
			return cfg, err
		}
	}
	var err error
	if cfg.limite, err = opciones.Valor("LimiteAlmacenLocal", opts.LimiteAlmacenLocal, 0); err != nil {
		return cfg, err
	}
	if cfg.alLlenarse != DescartarMasViejo && cfg.alLlenarse != RechazarNuevos {
		return cfg, fmt.Errorf("AlLlenarse inválido: %d", int(cfg.alLlenarse))
	}
	if !opts.TiempoMinimoValido.IsZero() {
		if opts.TiempoMinimoValido.Before(time.Unix(0, 0)) {
			return cfg, fmt.Errorf("TiempoMinimoValido no puede ser anterior a 1970: %v", opts.TiempoMinimoValido)
		}
		cfg.tiempoMinimo = opts.TiempoMinimoValido.UnixNano()
	}
	return cfg, nil
}

// estadoLocal son los contadores y estados que muestra STATUS.
type estadoLocal struct {
	bytes            atomic.Int64 // Bytes de bloques en la última medición
	descartados      atomic.Int64 // Bloques descartados por el límite
	fueraDeRango     atomic.Int64 // Mediciones rechazadas por su marca de tiempo
	rechazadasLimite atomic.Int64 // Mediciones rechazadas por el límite (RechazarNuevos)
	rechazando       atomic.Bool  // RechazarNuevos activo
	erroresCompact   atomic.Int64 // Compactaciones fallidas (56)
	sobreLimite      atomic.Bool  // El descarte no pudo bajar del límite
	sinForzar        atomic.Bool  // Hay puntos guardados sin forzar al disco (44)

	muLog     sync.Mutex
	ultimoLog map[string]time.Time // Último aviso limitado, por clave (fechas, compactación)
}

// EstadoAlmacen resume el almacenamiento local para STATUS.
type EstadoAlmacen struct {
	BytesLocales                  int64  // Bytes de bloques comprimidos (no cuenta la ingesta)
	Limite                        int64  // LimiteAlmacenLocal; 0 = sin límite
	Estado                        string // "normal", "sobre el límite" o "rechazando mediciones"
	BloquesDescartados            int64  // Por el límite, desde que arrancó el nodo
	MedicionesFueraDeRango        int64  // Rechazadas por su marca de tiempo
	MedicionesRechazadasPorLimite int64  // Rechazadas con RechazarNuevos
	ErroresCompactacion           int64  // Compactaciones fallidas desde que arrancó el nodo
	RelojSincronizado             bool   // La hora del nodo no es anterior a TiempoMinimoValido
}

// EstadoAlmacen devuelve el estado del almacenamiento local. Los bytes son los
// de la última vuelta del ciclo de mantenimiento.
func (me *GestorBorde) EstadoAlmacen() EstadoAlmacen {
	estado := "normal"
	switch {
	case me.estadoLocal.rechazando.Load():
		estado = "rechazando mediciones"
	case me.estadoLocal.sobreLimite.Load():
		estado = "sobre el límite"
	}
	return EstadoAlmacen{
		BytesLocales:                  me.estadoLocal.bytes.Load(),
		Limite:                        me.local.limite,
		Estado:                        estado,
		BloquesDescartados:            me.estadoLocal.descartados.Load(),
		MedicionesFueraDeRango:        me.estadoLocal.fueraDeRango.Load(),
		MedicionesRechazadasPorLimite: me.estadoLocal.rechazadasLimite.Load(),
		ErroresCompactacion:           me.estadoLocal.erroresCompact.Load(),
		RelojSincronizado:             me.relojSincronizado(),
	}
}

func (me *GestorBorde) relojSincronizado() bool {
	return time.Now().UnixNano() >= me.local.tiempoMinimo
}

// validarMedicion rechaza una medición con fecha imposible (53) o, con
// RechazarNuevos, cuando el almacenamiento está lleno.
func (me *GestorBorde) validarMedicion(path string, tiempo int64) error {
	ahora := time.Now()
	maximo := opciones.Sumar(ahora, me.local.tolerancia).UnixNano()
	if tiempo < me.local.tiempoMinimo || tiempo > maximo {
		me.estadoLocal.fueraDeRango.Add(1)
		err := errorTiempoFueraDeRango(tiempo, me.local.tiempoMinimo, maximo)
		me.avisarFueraDeRango(path, ahora, err)
		return err
	}
	if me.estadoLocal.rechazando.Load() {
		me.estadoLocal.rechazadasLimite.Add(1)
		return ErrAlmacenLleno
	}
	return nil
}

func errorTiempoFueraDeRango(tiempo, minimo, maximo int64) error {
	formato := func(t int64) string { return time.Unix(0, t).UTC().Format(time.RFC3339) }
	pista := ""
	if tiempo >= 0 && tiempo < minimo && tiempo < int64(1e17) {
		pista = "; SensorWave usa nanosegundos: ¿se envió en milisegundos o en segundos?"
	}
	return fmt.Errorf("%w: %d (%s); se aceptan tiempos entre %s y %s%s",
		errTiempoFueraDeRango, tiempo, formato(tiempo), formato(minimo), formato(maximo), pista)
}

// avisarFueraDeRango deja una línea en el log por serie, como máximo una vez
// por minuto, para que un dispositivo mal configurado no llene el log.
func (me *GestorBorde) avisarFueraDeRango(path string, ahora time.Time, err error) {
	me.avisarLimitado("fecha:"+path, ahora, "Medición rechazada en %s: %v", path, err)
}

// avisarLimitado escribe en el log como máximo una vez por minuto por clave.
func (me *GestorBorde) avisarLimitado(clave string, ahora time.Time, formato string, args ...any) {
	me.estadoLocal.muLog.Lock()
	defer me.estadoLocal.muLog.Unlock()
	if me.estadoLocal.ultimoLog == nil {
		me.estadoLocal.ultimoLog = make(map[string]time.Time)
	}
	if ahora.Sub(me.estadoLocal.ultimoLog[clave]) < esperaLogFueraDeRango {
		return
	}
	me.estadoLocal.ultimoLog[clave] = ahora
	log.Printf(formato, args...)
}

// falloCompactacion cuenta el fallo, lo informa (una vez por minuto por
// serie) y duplica la espera antes del próximo intento, desde 1 s hasta
// IntervaloMantenimiento. Se llama con cs.mu tomado (56).
func (me *GestorBorde) falloCompactacion(cs *CoordinadorSerie, paso string, err error) {
	me.estadoLocal.erroresCompact.Add(1)
	cs.fallosCompactacion++
	espera := time.Second << min(cs.fallosCompactacion-1, 20)
	espera = min(espera, me.local.intervalo)
	ahora := time.Now()
	cs.reintentarDesde = ahora.Add(espera)
	me.avisarLimitado("compactacion:"+cs.serie.Path, ahora,
		"Error al %s de la serie %s (fallo %d; próximo intento en %v): %v",
		paso, cs.serie.Path, cs.fallosCompactacion, espera, err)
}

// iniciarMantenimiento lanza el ciclo que cierra bloques parciales y controla
// el límite. Arranca siempre, con o sin S3.
func (me *GestorBorde) iniciarMantenimiento() {
	me.fondo.Add(1)
	go func() {
		defer me.fondo.Done()
		me.ejecutarMantenimiento()

		ticker := time.NewTicker(me.local.intervalo)
		defer ticker.Stop()
		for {
			select {
			case <-me.finalizado:
				return
			case <-ticker.C:
				me.ejecutarMantenimiento()
			}
		}
	}()
}

// iniciarSincronizacion fuerza al disco los puntos nuevos cada
// IntervaloSincronizacion. Con cero no hace falta: Insertar fuerza cada uno.
func (me *GestorBorde) iniciarSincronizacion() {
	if me.local.sincronizacion == 0 {
		return
	}
	me.fondo.Add(1)
	go func() {
		defer me.fondo.Done()
		ticker := time.NewTicker(me.local.sincronizacion)
		defer ticker.Stop()
		for {
			select {
			case <-me.finalizado:
				return // Cerrar sincroniza lo que quede
			case <-ticker.C:
				me.sincronizarPuntos()
			}
		}
	}()
}

// sincronizarPuntos fuerza los puntos pendientes, si los hay. La marca se baja
// antes de forzar: un punto que llega mientras tanto la vuelve a subir. Si
// falla, queda para la próxima vuelta.
func (me *GestorBorde) sincronizarPuntos() {
	if !me.estadoLocal.sinForzar.Swap(false) {
		return
	}
	if err := me.db.Sincronizar(); err != nil {
		me.estadoLocal.sinForzar.Store(true)
		me.avisarLimitado("sincronizacion", time.Now(),
			"Error al forzar los puntos al disco (un corte de luz puede perderlos): %v", err)
	}
}

// EjecutarMantenimiento corre una vuelta del ciclo de mantenimiento: reloj,
// bloques parciales y límite local.
func (me *GestorBorde) EjecutarMantenimiento() {
	me.ejecutarMantenimiento()
}

func (me *GestorBorde) ejecutarMantenimiento() {
	me.muMantenimiento.Lock()
	defer me.muMantenimiento.Unlock()
	if me.cerrando() {
		return
	}
	if !me.relojSincronizado() {
		log.Printf("Advertencia: el reloj del nodo (%s) es anterior a %s: se rechazan las mediciones fechadas por el nodo. Configure NTP o un reloj de hardware",
			time.Now().UTC().Format(time.RFC3339), time.Unix(0, me.local.tiempoMinimo).UTC().Format(time.RFC3339))
	}
	me.cerrarBloquesParciales()
	me.controlarLimite()
}

// cerrarBloquesParciales compacta los puntos que esperan en la ingesta de las
// series que llevan más de CierreBloqueParcial sin recibir datos, aunque no
// completen un bloque. Así un sensor detenido no deja puntos varados (47), y
// uno lento que sigue midiendo completa los suyos (N27).
func (me *GestorBorde) cerrarBloquesParciales() {
	ahora := time.Now().UnixNano()
	me.coordinadores.Range(func(_, valor any) bool {
		cs := valor.(*CoordinadorSerie)
		// Bloques completos que quedaron sin compactar (por ejemplo, tras un
		// fallo): se reintentan sin esperar otra medición (56).
		for cs.contador.Load() >= int64(cs.serie.TamañoBloque) && !me.cerrando() {
			if !me.compactarUnBloque(cs) {
				break
			}
		}
		pendientes := cs.contador.Load()
		if pendientes <= 0 {
			return true
		}
		ultima := cs.ultimaLlegada.Load()
		if ultima == 0 || ahora-ultima < int64(me.local.cierreParcial) {
			return true
		}
		n := min(int(pendientes), cs.serie.TamañoBloque)
		if me.compactarBloque(cs, n) {
			log.Printf("Serie '%s': bloque parcial cerrado con %d puntos (la serie llevaba más de %v sin recibir datos)",
				cs.serie.Path, n, me.local.cierreParcial)
		}
		return !me.cerrando()
	})
}

// infoBloqueLocal es un bloque del nodo para el control del límite.
type infoBloqueLocal struct {
	serie   tipos.Serie
	inicio  int64
	fin     int64
	seq     int64
	tamaño  int64
	quitado bool
}

// relevarBloques lista los bloques de todas las series con su tamaño, sin
// cargar sus datos.
func (me *GestorBorde) relevarBloques() ([]infoBloqueLocal, int64, error) {
	me.cache.mu.RLock()
	series := make([]tipos.Serie, 0, len(me.cache.datos))
	for _, serie := range me.cache.datos {
		series = append(series, serie)
	}
	me.cache.mu.RUnlock()

	var bloques []infoBloqueLocal
	var total int64
	for _, serie := range series {
		infos, err := me.db.InfoBloques(serie.SerieId)
		if err != nil {
			return nil, 0, fmt.Errorf("serie %s: %w", serie.Path, err)
		}
		for _, info := range infos {
			bloques = append(bloques, infoBloqueLocal{serie: serie, inicio: info.Inicio, fin: info.Fin, seq: info.Seq, tamaño: info.Tamaño})
			total += info.Tamaño
		}
	}
	return bloques, total, nil
}

// controlarLimite mide el almacenamiento y, si supera LimiteAlmacenLocal:
//  1. con S3, sube antes de tiempo los bloques más viejos de las series que
//     suben (no se pierde nada);
//  2. si no alcanza, aplica AlLlenarse.
//
// Nunca toca los bloques que la ventana de alguna regla todavía necesita.
func (me *GestorBorde) controlarLimite() {
	bloques, total, err := me.relevarBloques()
	if err != nil {
		log.Printf("Error midiendo el almacenamiento local: %v", err)
		return
	}
	me.estadoLocal.bytes.Store(total)

	limite := me.local.limite
	if limite <= 0 {
		me.estadoLocal.rechazando.Store(false)
		me.estadoLocal.sobreLimite.Store(false)
		return
	}
	objetivo := limite / 10 * 9
	rechazando := me.estadoLocal.rechazando.Load()
	if total <= limite && !(rechazando && total >= objetivo) {
		me.estadoLocal.sobreLimite.Store(false)
		if rechazando {
			me.estadoLocal.rechazando.Store(false)
			log.Printf("Almacenamiento local: %d de %d bytes; se vuelven a aceptar mediciones", total, limite)
		}
		return
	}

	// Los bloques más viejos primero; los que necesitan las reglas, nunca.
	sort.Slice(bloques, func(i, j int) bool { return bloques[i].fin < bloques[j].fin })
	protegidoDesde := time.Now().UnixNano() - int64(me.ventanaMaximaReglas())

	total = me.subirAnticipado(bloques, total, objetivo, protegidoDesde)

	switch me.local.alLlenarse {
	case RechazarNuevos:
		me.estadoLocal.sobreLimite.Store(false)
		switch {
		case total > limite && !rechazando:
			me.estadoLocal.rechazando.Store(true)
			log.Printf("Almacenamiento local lleno (%d de %d bytes): se rechazan mediciones nuevas hasta bajar de %d. Las reglas dejan de reaccionar",
				total, limite, objetivo)
		case total < objetivo && rechazando:
			me.estadoLocal.rechazando.Store(false)
			log.Printf("Almacenamiento local: %d de %d bytes; se vuelven a aceptar mediciones", total, limite)
		}
	default:
		if total > limite {
			total = me.descartarMasViejos(bloques, total, objetivo, protegidoDesde)
		}
		sobre := total > limite
		if sobre {
			log.Printf("Advertencia: el almacenamiento local sigue sobre el límite (%d de %d bytes): lo que queda lo necesitan las reglas. El límite es demasiado chico para este nodo",
				total, limite)
		}
		me.estadoLocal.sobreLimite.Store(sobre)
	}
	me.estadoLocal.bytes.Store(total)
}

// subirAnticipado sube y borra, antes de que venzan, los bloques más viejos de
// las series que suben, hasta llegar al objetivo. Si el ciclo de subida está
// corriendo, no hace nada: esa pasada ya libera espacio.
func (me *GestorBorde) subirAnticipado(bloques []infoBloqueLocal, total, objetivo, protegidoDesde int64) int64 {
	if me.clienteS3 == nil || !me.muCicloS3.TryLock() {
		return total
	}
	defer me.muCicloS3.Unlock()
	if !me.asegurarBucket() {
		return total
	}
	subidos := 0
	for i := range bloques {
		if total <= objetivo || me.cerrando() {
			break
		}
		b := &bloques[i]
		if b.serie.TiempoAlmacenamiento <= 0 || b.fin >= protegidoDesde {
			continue
		}
		if !me.serieVigente(b.serie.Path, b.serie.SerieId) {
			continue
		}
		datos, ok, err := me.db.ObtenerBloque(b.serie.SerieId, b.inicio, b.fin, b.seq)
		if err != nil || !ok {
			continue
		}
		clave := tipos.GenerarClaveS3Datos(me.nodoID, b.serie.SerieId, b.inicio, b.fin, b.seq)
		if err := me.subirBloqueS3(clave, datos); err != nil {
			log.Printf("Error en la subida anticipada (serie %s): %v", b.serie.Path, err)
			if s3SinRespuesta(err) {
				break
			}
			continue
		}
		if err := me.db.BorrarBloque(b.serie.SerieId, b.inicio, b.fin, b.seq); err != nil {
			log.Printf("Error borrando un bloque subido: %v", err)
			continue
		}
		b.quitado = true
		total -= b.tamaño
		subidos++
	}
	if subidos > 0 {
		log.Printf("Almacenamiento local sobre el límite: %d bloques subidos antes de vencer", subidos)
	}
	return total
}

// descartarMasViejos borra bloques, del más viejo al más nuevo y sin importar
// la serie, hasta llegar al objetivo. Es pérdida de datos: queda en el log y en
// el contador.
func (me *GestorBorde) descartarMasViejos(bloques []infoBloqueLocal, total, objetivo, protegidoDesde int64) int64 {
	descartados := 0
	var bytes int64
	for i := range bloques {
		if total <= objetivo {
			break
		}
		b := &bloques[i]
		if b.quitado || b.fin >= protegidoDesde {
			continue
		}
		if err := me.db.BorrarBloque(b.serie.SerieId, b.inicio, b.fin, b.seq); err != nil {
			log.Printf("Error descartando un bloque de %s: %v", b.serie.Path, err)
			continue
		}
		b.quitado = true
		total -= b.tamaño
		bytes += b.tamaño
		descartados++
		log.Printf("Almacenamiento local lleno: descartado el bloque %s %s–%s (%d bytes)",
			b.serie.Path, time.Unix(0, b.inicio).UTC().Format(time.RFC3339), time.Unix(0, b.fin).UTC().Format(time.RFC3339), b.tamaño)
	}
	if descartados > 0 {
		me.estadoLocal.descartados.Add(int64(descartados))
		log.Printf("Almacenamiento local: %d bloques descartados (%d bytes); quedan %d bytes", descartados, bytes, total)
	}
	return total
}

// ventanaMaximaReglas es la ventana más larga de las reglas del nodo. Los
// bloques más nuevos que eso no suben ni se descartan: las reglas solo leen
// datos locales (N19).
func (me *GestorBorde) ventanaMaximaReglas() time.Duration {
	if me.motorReglas == nil {
		return 0
	}
	return me.motorReglas.ventanaMaxima()
}

// avisarCrecimientoSinLimite advierte al arrancar si los datos locales pueden
// crecer sin tope.
func (me *GestorBorde) avisarCrecimientoSinLimite() {
	if me.local.limite > 0 {
		return
	}
	if me.clienteS3 == nil {
		log.Printf("Advertencia: sin S3 y sin LimiteAlmacenLocal, los datos locales crecen sin límite")
		return
	}
	me.cache.mu.RLock()
	defer me.cache.mu.RUnlock()
	for _, serie := range me.cache.datos {
		if serie.TiempoAlmacenamiento <= 0 {
			log.Printf("Advertencia: hay series solo locales y no hay LimiteAlmacenLocal: sus datos crecen sin límite")
			return
		}
	}
}
