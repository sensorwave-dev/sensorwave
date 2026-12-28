package borde

// Ejecución de reglas fuera de Insertar (falencias 2, 9, 11 y 20).
//
// Insertar solo marca las reglas que usan la serie. Una única goroutine, el
// evaluador, toma las marcas, evalúa el estado actual y lanza las acciones,
// que corren aparte. Las marcas son un conjunto: varias inserciones seguidas
// producen una sola evaluación, y nada se pierde aunque el evaluador demore.
//
// Cada repaso (30 s) evalúa todas las reglas y reintenta las acciones que
// fallaron, mientras corresponda (ver transicion).
//
// Orden de los locks: muRegistro, muDisparos, mu. Aparte, muMarcas antes que
// mu, y muDestinos siempre solo.

import (
	"errors"
	"fmt"
	"log"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/sensorwave-dev/sensorwave/tipos"
)

// plazoAccionPorDefecto es el PlazoAccion que se usa si la opción es cero.
const plazoAccionPorDefecto = 30 * time.Second

// Variables solo para acortarlas en los tests.
var (
	// intervaloRepaso es cada cuánto se evalúan todas las reglas sin esperar
	// datos nuevos, y se reintentan las acciones fallidas.
	intervaloRepaso = 30 * time.Second
	// esperaCierreAcciones es lo que Cerrar espera a las acciones en curso.
	esperaCierreAcciones = 5 * time.Second
)

var (
	errReglasDetenidas = errors.New("el motor de reglas se está cerrando")
	errNoVigente       = errors.New("la regla cambió o el motor está deshabilitado")
	errOrdenDescartada = errors.New("orden descartada")
)

// faseRegla indica qué acciones de la regla se ejecutan.
type faseRegla int8

const (
	faseDisparo      faseRegla = iota // THEN
	faseRecuperacion                  // ON RECOVER
	faseSinDatos                      // ON NODATA
)

// ejecucion son las acciones que un grupo tiene que completar. Mientras corren,
// el grupo no cambia de estado.
type ejecucion struct {
	regla    *Regla
	grupo    grupoRegla
	fase     faseRegla
	version  uint64 // versión de la regla al lanzarla
	valores  map[string]interface{}
	turnos   map[int]*turno     // uno por acción pendiente
	llamadas map[int]chan error // llamadas que vencieron sin volver

	// Protegidos por muDisparos.
	corriendo  bool
	pendientes []int // acciones sin completar, en el orden de la regla
	fallo      bool  // ya se registró la primera falla
	restaurada bool  // viene de antes del reinicio: no espera al repaso
}

func (ej *ejecucion) acciones() []Accion {
	switch ej.fase {
	case faseRecuperacion:
		return ej.regla.AccionesRecuperacion
	case faseSinDatos:
		return ej.regla.AccionesSinDatos
	}
	return ej.regla.Acciones
}

// turno es un lugar en la cola de un destino. listo se cierra al llegar al frente.
type turno struct {
	destino string
	listo   chan struct{}
}

// ---------------------------------------------------------------------------
// Marcas
// ---------------------------------------------------------------------------

// marcarSerie marca las reglas con alguna condición que alcanza la serie.
func (mr *MotorReglas) marcarSerie(path string) {
	mr.muMarcas.Lock()
	ids, ok := mr.afectadas[path]
	if !ok {
		ids = mr.reglasDeSerie(path)
		if mr.afectadas == nil {
			mr.afectadas = make(map[string][]string)
		}
		mr.afectadas[path] = ids
	}
	mr.marcarConLock(ids, false)
	mr.muMarcas.Unlock()
}

func (mr *MotorReglas) reglasDeSerie(path string) []string {
	mr.mu.RLock()
	defer mr.mu.RUnlock()
	var ids []string
	for id, regla := range mr.reglas {
		if slices.ContainsFunc(regla.todasLasCondiciones(), func(c Condicion) bool { return tipos.CoincidePath(path, c.Path) }) {
			ids = append(ids, id)
		}
	}
	return ids
}

// olvidarAfectadas descarta la relación serie → reglas. Se llama después de
// cambiar mr.reglas.
func (mr *MotorReglas) olvidarAfectadas() {
	mr.muMarcas.Lock()
	mr.afectadas = nil
	mr.muMarcas.Unlock()
}

func (mr *MotorReglas) marcar(reintentar bool, ids ...string) {
	mr.muMarcas.Lock()
	mr.marcarConLock(ids, reintentar)
	mr.muMarcas.Unlock()
}

func (mr *MotorReglas) marcarConLock(ids []string, reintentar bool) {
	if len(ids) == 0 {
		return
	}
	if mr.marcadas == nil {
		mr.marcadas = make(map[string]bool)
	}
	for _, id := range ids {
		mr.marcadas[id] = mr.marcadas[id] || reintentar
	}
	select {
	case mr.aviso <- struct{}{}:
	default: // el evaluador ya tiene un aviso pendiente
	}
}

// repasar marca todas las reglas y habilita los reintentos.
func (mr *MotorReglas) repasar() {
	mr.mu.RLock()
	ids := slices.Collect(maps.Keys(mr.reglas))
	mr.mu.RUnlock()
	mr.marcar(true, ids...)
}

// ---------------------------------------------------------------------------
// Evaluador
// ---------------------------------------------------------------------------

func (mr *MotorReglas) iniciar() {
	mr.terminado = make(chan struct{})
	reloj := time.NewTicker(intervaloRepaso)
	go func() {
		defer close(mr.terminado)
		defer reloj.Stop()
		for {
			select {
			case <-mr.fin:
				return
			case <-reloj.C:
				mr.repasar()
			case <-mr.aviso:
				mr.evaluarMarcadas()
			}
		}
	}()
}

// detener corta el evaluador y espera las acciones en curso un tiempo acotado.
// Lo que no terminó no queda registrado: si la condición sigue cumpliéndose,
// se ejecuta de nuevo al reiniciar el nodo.
func (mr *MotorReglas) detener() {
	if mr.terminado == nil {
		return // no llegó a iniciar
	}
	close(mr.fin)
	<-mr.terminado

	listas := make(chan struct{})
	go func() {
		mr.grupoAcciones.Wait()
		close(listas)
	}()
	select {
	case <-listas:
	case <-time.After(esperaCierreAcciones):
		log.Printf("Motor de reglas: se cierra con acciones en curso; se repetirán al reiniciar si la condición se sigue cumpliendo")
	}

	// Desde acá, un resultado tardío no escribe en la base.
	mr.muRegistro.Lock()
	mr.detenido = true
	mr.muRegistro.Unlock()
}

func (mr *MotorReglas) deteniendo() bool {
	select {
	case <-mr.fin:
		return true
	default:
		return false
	}
}

func (mr *MotorReglas) evaluarMarcadas() {
	mr.muMarcas.Lock()
	marcadas := mr.marcadas
	mr.marcadas = nil
	mr.evaluando = true
	mr.muMarcas.Unlock()

	for _, id := range slices.Sorted(maps.Keys(marcadas)) {
		if mr.deteniendo() {
			break
		}
		mr.evaluarRegla(id, marcadas[id])
	}

	mr.muMarcas.Lock()
	mr.evaluando = false
	mr.muMarcas.Unlock()
}

// evaluarRegla evalúa una regla en el instante actual, cambia el estado de sus
// grupos y lanza las acciones que correspondan. Con reintentar, repite además
// las que habían fallado.
func (mr *MotorReglas) evaluarRegla(id string, reintentar bool) {
	// La versión se lee antes que la regla: si la regla cambia después, la
	// decisión se descarta.
	mr.muDisparos.Lock()
	version := mr.versiones[id]
	mr.muDisparos.Unlock()

	mr.mu.RLock()
	actual, existe := mr.reglas[id]
	if !existe || !actual.Activa || !mr.habilitado {
		mr.mu.RUnlock()
		return
	}
	regla := clonarRegla(actual)
	instante := mr.ahora()
	mr.mu.RUnlock()

	grupos := mr.evaluarGrupos(regla, instante)
	d, vigente := mr.decidir(regla, version, grupos, reintentar)
	if !vigente {
		return
	}

	// Los estados se escriben antes de enviar órdenes: si el nodo se corta en
	// el medio, al volver sabe que el actuador pudo haber cambiado.
	mr.registrarSiVigente(id, version, func() {
		for _, ej := range d.abandonar {
			mr.registrarAcciones(id, ej.grupo, "abandonada: la condición cambió")
			log.Printf("Regla '%s' %s: se abandona el reintento, la condición cambió", id, ej.grupo.clave)
		}
		for _, c := range d.cambios {
			mr.registrarEstado(id, c.grupo, c.valor)
		}
	})
	// Las series se reparten por grupo una sola vez: con 200 dispositivos,
	// cada grupo lee las suyas y no las de todos.
	var series []map[string][]tipos.Serie
	if len(d.lanzar) > 0 {
		todas := regla.todasLasCondiciones()
		for i := range todas {
			porGrupo, _ := mr.seriesPorGrupo(&todas[i])
			series = append(series, porGrupo)
		}
	}
	for _, ej := range d.lanzar {
		g := grupos[ej.grupo.clave]
		condiciones, evaluados := regla.Condiciones, g.disparo.evaluados
		if ej.fase == faseRecuperacion {
			evaluados = g.recuperacion.evaluados
			condiciones = regla.todasLasCondiciones()
		}
		original := ej.valores
		ej.valores = mr.valoresAcciones(regla, instante, ej.grupo, condiciones, series, evaluados)
		if original != nil {
			// Es un reintento: la orden se decidió antes, con otro valor.
			for _, clave := range []string{"_timestamp", "_evaluados"} {
				delete(ej.valores, clave)
				if v, hay := original[clave]; hay {
					ej.valores[clave] = v
				}
			}
		}
		// Los turnos se toman acá, en el orden en que disparan las reglas: dos
		// órdenes a un mismo destino no se cruzan.
		ej.turnos = make(map[int]*turno, len(ej.pendientes))
		for _, i := range ej.pendientes {
			a := ej.acciones()[i]
			ej.turnos[i] = mr.tomarTurno(ResolverPlantilla(a.Destino, a.Parametros, regla, ej.valores))
		}
		mr.activas.Add(1)
		mr.grupoAcciones.Add(1)
		go mr.correr(ej)
	}

	mr.mu.Lock()
	if r, ok := mr.reglas[id]; ok {
		r.UltimaEval = instante
	}
	mr.mu.Unlock()
}

// decision es lo que cambia en una regla después de evaluarla.
type decision struct {
	lanzar    []*ejecucion  // nuevas o reintentos
	abandonar []*ejecucion  // reintentos que ya no corresponden
	cambios   []estadoGrupo // estados a registrar
}

// decidir aplica a cada grupo la transición que corresponde. Un grupo con
// acciones corriendo no cambia: al terminar, se vuelve a marcar la regla.
func (mr *MotorReglas) decidir(regla *Regla, version uint64, grupos map[string]grupoEvaluado, reintentar bool) (d decision, vigente bool) {
	mr.muDisparos.Lock()
	defer mr.muDisparos.Unlock()
	if mr.versiones[regla.ID] != version {
		return d, false
	}

	callados := 0
	claves := make(map[string]bool)
	for clave, g := range grupos {
		claves[clave] = true
		if g.disparo.callado {
			callados++
		}
	}
	mr.callados[regla.ID] = callados
	for clave := range mr.estados[regla.ID] {
		claves[clave] = true
	}
	for clave := range mr.ejecuciones[regla.ID] {
		claves[clave] = true
	}

	for _, clave := range slices.Sorted(maps.Keys(claves)) {
		ej := mr.ejecuciones[regla.ID][clave]
		if ej != nil && ej.corriendo {
			continue
		}
		g, existe := grupos[clave]
		if !existe {
			// Se eliminaron sus series: queda en reposo, sin acciones.
			if ej != nil {
				delete(mr.ejecuciones[regla.ID], clave)
				d.abandonar = append(d.abandonar, ej)
			}
			if est := mr.estados[regla.ID][clave]; est != nil {
				mr.ponerEstado(regla.ID, est.grupo, estadoReposo)
				d.cambios = append(d.cambios, estadoGrupo{grupo: est.grupo, valor: estadoReposo})
			}
			continue
		}
		mr.transicion(&d, regla, version, g, ej, reintentar)
	}
	return d, true
}

// transicion decide qué hace un grupo sin acciones corriendo. ej son las que
// quedaron pendientes, si hay. Se llama con muDisparos.
//
//	                  cumple     se recupera         sin datos        ninguna
//	reposo            THEN       -                   ON NODATA        -
//	disparada         -          ON RECOVER          ON NODATA        -
//	callada (reposo)  THEN       reposo              -                reposo (con datos)
//	callada (disp.)   THEN       ON RECOVER          -                espera
//
// «Ninguna» es la banda entre los dos umbrales, o que no se sabe. Las acciones
// pendientes se reintentan mientras el grupo no pase a otra fila.
func (mr *MotorReglas) transicion(d *decision, regla *Regla, version uint64, g grupoEvaluado, ej *ejecucion, reintentar bool) {
	est := mr.estados[regla.ID][g.clave]
	dispara := g.disparo.veredicto == cumple
	seRecupera := !dispara && g.recuperacion.veredicto == cumple
	calla := g.disparo.callado && len(regla.AccionesSinDatos) > 0
	sabe := g.disparo.veredicto != noSeSabe

	abandonar := func() {
		if ej != nil {
			delete(mr.ejecuciones[regla.ID], g.clave)
			d.abandonar = append(d.abandonar, ej)
		}
	}
	poner := func(valor int64) {
		mr.ponerEstado(regla.ID, g.grupoRegla, valor)
		d.cambios = append(d.cambios, estadoGrupo{grupo: g.grupoRegla, valor: valor})
	}
	lanzar := func(fase faseRegla) {
		nueva := &ejecucion{regla: regla, grupo: g.grupoRegla, version: version, fase: fase, corriendo: true}
		mr.agregarEjecucion(nueva)
		d.lanzar = append(d.lanzar, nueva)
	}
	repetir := func(siempre bool) {
		if reintentar || siempre {
			ej.corriendo = true
			ej.restaurada = false
			d.lanzar = append(d.lanzar, ej)
		}
	}
	disparar := func() {
		abandonar()
		poner(estadoDisparadaEnCurso)
		lanzar(faseDisparo)
	}
	recuperar := func() {
		abandonar()
		if len(regla.AccionesRecuperacion) == 0 {
			poner(estadoReposo)
			return
		}
		if est.valor == estadoDisparadaEnCurso {
			// Lo que faltaba de THEN se abandonó: un reinicio no debe repetirlo.
			poner(estadoDisparada)
		}
		lanzar(faseRecuperacion)
	}

	if ej != nil {
		switch ej.fase {
		case faseDisparo:
			switch {
			case seRecupera:
				recuperar()
			case calla:
				abandonar()
				lanzar(faseSinDatos)
			case sabe:
				repetir(ej.restaurada)
			}
		case faseRecuperacion:
			switch {
			case dispara:
				disparar()
			case calla:
				abandonar()
				lanzar(faseSinDatos)
			default:
				repetir(false)
			}
		case faseSinDatos:
			switch {
			case dispara:
				disparar()
			case !sabe:
				repetir(false)
			case !est.disparada():
				abandonar()
			case seRecupera:
				recuperar()
			default:
				// Volvió en la banda: la orden de ON NODATA pudo haber llegado.
				abandonar()
				poner(estadoCalladaDisparada)
				mr.estados[regla.ID][g.clave].volvio = true
			}
		}
		return
	}

	callada := est != nil && (est.valor == estadoCalladaReposo || est.valor == estadoCalladaDisparada)
	switch {
	case dispara && (est == nil || callada):
		disparar()
	case dispara:
	case calla && (!callada || est.volvio):
		lanzar(faseSinDatos)
	case est.disparada() && seRecupera:
		recuperar()
	case callada && sabe && est.valor == estadoCalladaReposo:
		poner(estadoReposo)
	case callada && sabe:
		est.volvio = true
	}
}

// agregarEjecucion se llama con muDisparos.
func (mr *MotorReglas) agregarEjecucion(ej *ejecucion) {
	ej.llamadas = make(map[int]chan error)
	for i := range ej.acciones() {
		ej.pendientes = append(ej.pendientes, i)
	}
	if mr.ejecuciones[ej.regla.ID] == nil {
		mr.ejecuciones[ej.regla.ID] = make(map[string]*ejecucion)
	}
	mr.ejecuciones[ej.regla.ID][ej.grupo.clave] = ej
}

// registrarSiVigente llama a escribir si la regla no cambió desde version y el
// nodo no se cerró. Bajo muRegistro, para que un cambio de la regla (que
// registra el rearme) no quede antes que una escritura de la versión anterior.
func (mr *MotorReglas) registrarSiVigente(id string, version uint64, escribir func()) bool {
	mr.muRegistro.Lock()
	defer mr.muRegistro.Unlock()
	mr.muDisparos.Lock()
	vigente := mr.versiones[id] == version
	mr.muDisparos.Unlock()
	if !vigente || mr.detenido {
		return false
	}
	escribir()
	return true
}

// ---------------------------------------------------------------------------
// Acciones
// ---------------------------------------------------------------------------

// correr ejecuta las acciones pendientes, una tras otra y en el orden escrito.
// Si una falla, sigue con las demás.
func (mr *MotorReglas) correr(ej *ejecucion) {
	defer mr.grupoAcciones.Done()
	id := ej.regla.ID
	var fallidas []int
	var textos []string
	var primerError error
	interrumpida := false
	for _, i := range ej.pendientes {
		accion := ej.acciones()[i]
		err := mr.correrAccion(ej, i)
		if errors.Is(err, errReglasDetenidas) || errors.Is(err, errNoVigente) {
			interrumpida = true
			fallidas = append(fallidas, i)
			continue
		}
		texto := describirAccion(accion, ej.regla, ej.valores)
		if errors.Is(err, errOrdenDescartada) {
			// No queda pendiente: con los mismos datos volvería a fallar.
			err = fmt.Errorf("acción %s: %w", accion.Tipo, err)
			textos = append(textos, texto+" error: "+err.Error())
			log.Printf("Regla '%s' %s: %v", id, ej.grupo.clave, err)
			mr.contarFalla(id, err)
			continue
		}
		if err != nil {
			fallidas = append(fallidas, i)
			err = fmt.Errorf("acción %s: %w", accion.Tipo, err)
			texto += " error: " + err.Error()
			if primerError == nil {
				primerError = err
			}
			mr.contarFalla(id, err)
		}
		textos = append(textos, texto)
	}

	switch ej.fase {
	case faseRecuperacion:
		textos = append([]string{"recuperación"}, textos...)
	case faseSinDatos:
		textos = append([]string{"sin datos"}, textos...)
	}

	completa := len(fallidas) == 0
	vigente := mr.registrarSiVigente(id, ej.version, func() {
		mr.muDisparos.Lock()
		final := estadoDisparada
		switch ej.fase {
		case faseRecuperacion:
			final = estadoReposo
		case faseSinDatos:
			final = estadoCalladaReposo
			if mr.estados[id][ej.grupo.clave].disparada() {
				final = estadoCalladaDisparada
			}
		}
		mr.muDisparos.Unlock()
		switch {
		case completa:
			mr.registrarEstado(id, ej.grupo, final)
			mr.registrarAcciones(id, ej.grupo, strings.Join(textos, "; "))
			if ej.fallo {
				log.Printf("Regla '%s' %s: las acciones que habían fallado se completaron", id, ej.grupo.clave)
			}
		case primerError != nil && !ej.fallo && !interrumpida:
			mr.registrarAcciones(id, ej.grupo, strings.Join(textos, "; "))
			log.Printf("Regla '%s' %s: %v; se reintenta mientras la condición no cambie", id, ej.grupo.clave, primerError)
		}
		// Antes de soltar muRegistro: un cambio de la regla ve el grupo
		// disparado y registra su rearme.
		mr.muDisparos.Lock()
		if completa {
			delete(mr.ejecuciones[id], ej.grupo.clave)
			mr.ponerEstado(id, ej.grupo, final)
		} else {
			ej.pendientes = fallidas
			ej.fallo = ej.fallo || (primerError != nil && !interrumpida)
		}
		ej.corriendo = false
		mr.muDisparos.Unlock()
	})
	if vigente {
		// Lo que cambió mientras corrían las acciones se evalúa ahora.
		mr.marcar(false, id)
	}
	mr.activas.Add(-1)
}

// correrAccion espera el turno del destino y llama al ejecutor, todo dentro de
// PlazoAccion. Un ejecutor no se puede cancelar: si vence el plazo, sigue por
// su cuenta y conserva el turno hasta volver, para que ninguna orden posterior
// al mismo destino lo adelante. El reintento espera primero ese resultado.
func (mr *MotorReglas) correrAccion(ej *ejecucion, i int) error {
	accion := ej.acciones()[i]
	t := ej.turnos[i]
	if _, faltan := resolverPlantilla(accion.Destino, accion.Parametros, ej.regla, ej.valores); len(faltan) > 0 {
		mr.soltarTurno(t)
		return fmt.Errorf("%w: en el destino '%s' no tiene valor {%s}", errOrdenDescartada, accion.Destino, strings.Join(faltan, "}, {"))
	}
	mr.mu.RLock()
	plazo := mr.plazo
	mr.mu.RUnlock()
	var vence <-chan time.Time // nil: sin límite
	if plazo > 0 {
		reloj := time.NewTimer(plazo)
		defer reloj.Stop()
		vence = reloj.C
	}

	if anterior := ej.llamadas[i]; anterior != nil {
		select {
		case err := <-anterior:
			delete(ej.llamadas, i)
			if err == nil {
				mr.soltarTurno(t)
				return nil // terminó bien después del plazo: no se repite
			}
		case <-vence:
			mr.soltarTurno(t)
			return fmt.Errorf("el intento anterior todavía no terminó")
		case <-mr.fin:
			mr.soltarTurno(t)
			return errReglasDetenidas
		}
	}

	select {
	case <-t.listo:
	case <-vence:
		mr.soltarTurno(t)
		return fmt.Errorf("no se envió: el destino %q siguió ocupado durante %v", t.destino, plazo)
	case <-mr.fin:
		mr.soltarTurno(t)
		return errReglasDetenidas
	}
	if err := mr.vigente(ej); err != nil {
		mr.soltarTurno(t)
		return err
	}

	mr.mu.RLock()
	ejecutor, existe := mr.ejecutores[accion.Tipo]
	mr.mu.RUnlock()
	if !existe {
		mr.soltarTurno(t)
		return fmt.Errorf("no hay un ejecutor registrado para ese tipo")
	}

	resultado := make(chan error, 1)
	valores := maps.Clone(ej.valores)
	go func() {
		err := llamarEjecutor(ejecutor, accion, ej.regla, valores)
		mr.soltarTurno(t)
		resultado <- err
	}()
	select {
	case err := <-resultado:
		return err
	case <-vence:
		ej.llamadas[i] = resultado
		return fmt.Errorf("sin respuesta en %v", plazo)
	}
}

// llamarEjecutor convierte un pánico del ejecutor en un error.
func llamarEjecutor(ejecutor EjecutorAccion, accion Accion, regla *Regla, valores map[string]interface{}) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("pánico en el ejecutor: %v", r)
		}
	}()
	return ejecutor(accion, regla, valores)
}

// vigente indica si todavía se pueden enviar órdenes de la ejecución.
func (mr *MotorReglas) vigente(ej *ejecucion) error {
	if mr.deteniendo() {
		return errReglasDetenidas
	}
	mr.muDisparos.Lock()
	defer mr.muDisparos.Unlock()
	mr.mu.RLock()
	defer mr.mu.RUnlock()
	if mr.versiones[ej.regla.ID] != ej.version || !mr.habilitado {
		return errNoVigente
	}
	return nil
}

func (mr *MotorReglas) contarFalla(id string, err error) {
	mr.muDisparos.Lock()
	mr.fallidas++
	mr.ultimoError = fmt.Sprintf("regla '%s': %v", id, err)
	mr.muDisparos.Unlock()
}

// tomarTurno agrega un lugar al final de la cola del destino.
func (mr *MotorReglas) tomarTurno(destino string) *turno {
	mr.muDestinos.Lock()
	defer mr.muDestinos.Unlock()
	t := &turno{destino: destino, listo: make(chan struct{})}
	mr.destinos[destino] = append(mr.destinos[destino], t)
	if len(mr.destinos[destino]) == 1 {
		close(t.listo)
	}
	return t
}

// soltarTurno saca el lugar de la cola y, si era el primero, da paso al siguiente.
func (mr *MotorReglas) soltarTurno(t *turno) {
	mr.muDestinos.Lock()
	defer mr.muDestinos.Unlock()
	cola := mr.destinos[t.destino]
	i := slices.Index(cola, t)
	if i < 0 {
		return
	}
	cola = slices.Delete(cola, i, i+1)
	if len(cola) == 0 {
		delete(mr.destinos, t.destino)
		return
	}
	mr.destinos[t.destino] = cola
	if i == 0 {
		close(cola[0].listo)
	}
}
