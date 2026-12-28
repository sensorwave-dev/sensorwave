package borde

// Grupos de una regla, sus estados y su registro.
//
// Una condición cuyo path tiene variables ({zona}) reparte las series que
// coinciden en grupos, uno por cada combinación de valores capturados. La
// condición se evalúa dentro de cada grupo (con AgregarSeries, la agregación
// es por grupo) y las acciones se ejecutan por cada grupo que cumple.
//
// Disparo único: cada grupo (o la regla entera, si no tiene variables) ejecuta
// las acciones de THEN una sola vez al empezar a cumplir, y queda disparado
// hasta que se recupera: cuando cumple RECOVER WHEN o, si la regla no lo tiene,
// cuando deja de cumplir. Al recuperarse ejecuta ON RECOVER. Sin datos en la
// ventana ejecuta ON NODATA una vez; si la regla no lo tiene, conserva el estado.
//
// Cada transición se registra en series del sistema:
//
//	swctl/reglas/<reglaID>[/<valor>...]/estado   Integer: 0 reposo, 1 disparada, 2 y 3 sin datos, 4 disparada con acciones sin terminar
//	swctl/reglas/<reglaID>[/<valor>...]/acciones Text: acciones ejecutadas, primera falla o abandono
//
// Los valores van ordenados por nombre de variable. Al iniciar el nodo se lee
// el último estado de cada grupo para no repetir acciones tras un reinicio.

import (
	"fmt"
	"log"
	"maps"
	"regexp"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/sensorwave-dev/sensorwave/middleware"
	"github.com/sensorwave-dev/sensorwave/tipos"
)

// grupoRegla identifica un grupo de una regla por sus variables capturadas.
type grupoRegla struct {
	clave    string            // "" si la regla no tiene variables; si no, "a=1,b=2"
	capturas map[string]string // nombre de variable -> valor del nivel
}

var regexIDRegla = regexp.MustCompile(`^[A-Za-z0-9_-]+$`)

// claveCapturas arma una clave estable a partir de las capturas.
func claveCapturas(capturas map[string]string) string {
	if len(capturas) == 0 {
		return ""
	}
	nombres := nombresOrdenados(capturas)
	partes := make([]string, len(nombres))
	for i, n := range nombres {
		partes[i] = n + "=" + capturas[n]
	}
	return strings.Join(partes, ",")
}

func nombresOrdenados(capturas map[string]string) []string {
	nombres := make([]string, 0, len(capturas))
	for n := range capturas {
		nombres = append(nombres, n)
	}
	sort.Strings(nombres)
	return nombres
}

// variablesRegla devuelve las variables de la regla (todas sus condiciones con
// variables declaran el mismo conjunto; lo garantiza validarRegla).
func variablesRegla(regla *Regla) []string {
	for _, c := range regla.Condiciones {
		if vars, err := tipos.VariablesPatron(c.Path); err == nil && len(vars) > 0 {
			sort.Strings(vars)
			return vars
		}
	}
	return nil
}

// Estados de un grupo, como se guardan en .../estado. Los que no están en
// MotorReglas.estados están en reposo.
const (
	estadoReposo           int64 = 0
	estadoDisparada        int64 = 1
	estadoCalladaReposo    int64 = 2 // ON NODATA ejecutado; antes estaba en reposo
	estadoCalladaDisparada int64 = 3 // ON NODATA ejecutado; antes estaba disparada
	estadoDisparadaEnCurso int64 = 4 // disparada, con acciones de THEN sin terminar
)

// estadoGrupo es el estado de un grupo que no está en reposo.
type estadoGrupo struct {
	grupo grupoRegla
	valor int64
	// volvio: después de ON NODATA llegaron datos, pero todavía no deciden. Un
	// silencio nuevo ejecuta ON NODATA otra vez.
	volvio bool
}

// disparada indica si las acciones de THEN se enviaron y no hubo recuperación.
func (e *estadoGrupo) disparada() bool {
	return e != nil && e.valor != estadoReposo && e.valor != estadoCalladaReposo
}

// ponerEstado se llama con muDisparos.
func (mr *MotorReglas) ponerEstado(id string, g grupoRegla, valor int64) {
	if valor == estadoReposo {
		delete(mr.estados[id], g.clave)
		return
	}
	if mr.estados[id] == nil {
		mr.estados[id] = make(map[string]*estadoGrupo)
	}
	mr.estados[id][g.clave] = &estadoGrupo{grupo: g, valor: valor}
}

// rearmarRegla deja la regla en reposo y registra el cambio (0) de cada grupo
// que no lo estaba. Se usa al agregar, eliminar, actualizar o deshabilitar la
// regla. No ejecuta ON RECOVER: no apaga los actuadores. Cambia su versión: las
// acciones en curso no envían más órdenes ni registran nada, y los reintentos se
// abandonan. Devuelve los grupos que estaban disparados.
func (mr *MotorReglas) rearmarRegla(reglaID string) (disparados []grupoRegla) {
	mr.muRegistro.Lock()
	defer mr.muRegistro.Unlock()

	mr.muDisparos.Lock()
	previos := mr.estados[reglaID]
	delete(mr.estados, reglaID)
	delete(mr.ejecuciones, reglaID)
	delete(mr.callados, reglaID)
	mr.versiones[reglaID]++
	mr.muDisparos.Unlock()

	for _, clave := range slices.Sorted(maps.Keys(previos)) {
		mr.registrarEstado(reglaID, previos[clave].grupo, estadoReposo)
		if previos[clave].disparada() {
			disparados = append(disparados, previos[clave].grupo)
		}
	}
	return disparados
}

// maxGruposAviso limita los grupos que nombra un aviso.
const maxGruposAviso = 5

// avisoDisparada avisa que una regla dejó de controlar su actuador estando
// disparada. Sin grupos no hay aviso.
func avisoDisparada(reglaID string, disparados []grupoRegla) []string {
	if len(disparados) == 0 {
		return nil
	}
	var nombres []string
	for _, g := range disparados {
		var partes []string
		for _, n := range nombresOrdenados(g.capturas) {
			partes = append(partes, n+"="+g.capturas[n])
		}
		if len(partes) > 0 {
			nombres = append(nombres, strings.Join(partes, " "))
		}
	}
	donde := ""
	if len(nombres) > 0 {
		resto := ""
		if n := len(nombres) - maxGruposAviso; n > 0 {
			nombres, resto = nombres[:maxGruposAviso], fmt.Sprintf(" y %d más", n)
		}
		donde = " en " + strings.Join(nombres, ", ") + resto
	}
	return []string{fmt.Sprintf("la regla '%s' estaba disparada%s; no se envió ninguna orden: el actuador queda como estaba", reglaID, donde)}
}

func registrarAvisos(avisos []string) []string {
	for _, aviso := range avisos {
		log.Printf("Advertencia: %s", aviso)
	}
	return avisos
}

// reglasQueUsan devuelve, ordenadas por ID, copias de las reglas con alguna
// condición que coincide con la serie.
func (mr *MotorReglas) reglasQueUsan(path string) []*Regla {
	mr.mu.RLock()
	defer mr.mu.RUnlock()
	var usan []*Regla
	for _, id := range slices.Sorted(maps.Keys(mr.reglas)) {
		coincide := func(c Condicion) bool { return tipos.CoincidePath(path, c.Path) }
		if slices.ContainsFunc(mr.reglas[id].todasLasCondiciones(), coincide) {
			usan = append(usan, clonarRegla(mr.reglas[id]))
		}
	}
	return usan
}

// disparadasCon devuelve los grupos disparados de las reglas que usan la serie.
// Se llama antes de borrarla: después, el evaluador puede dejarlos en reposo en
// cualquier momento.
func (mr *MotorReglas) disparadasCon(path string) map[string][]grupoRegla {
	disparadas := make(map[string][]grupoRegla)
	for _, regla := range mr.reglasQueUsan(path) {
		mr.muDisparos.Lock()
		estados := mr.estados[regla.ID]
		for _, clave := range slices.Sorted(maps.Keys(estados)) {
			if estados[clave].disparada() {
				disparadas[regla.ID] = append(disparadas[regla.ID], estados[clave].grupo)
			}
		}
		mr.muDisparos.Unlock()
	}
	return disparadas
}

// avisosSerieEliminada devuelve qué reglas dejan de funcionar porque se borró
// la serie. disparadas viene de disparadasCon. Un grupo que conserva otra serie
// se sigue evaluando y no se avisa.
func (mr *MotorReglas) avisosSerieEliminada(path string, disparadas map[string][]grupoRegla) []string {
	var avisos []string
	for _, regla := range mr.reglasQueUsan(path) {
		if slices.ContainsFunc(regla.todasLasCondiciones(), func(c Condicion) bool { return c.Path == path }) {
			avisos = append(avisos, fmt.Sprintf("la regla '%s' usa la serie '%s'; esa condición no se cumplirá hasta que se vuelva a crear", regla.ID, path))
		}
		if len(disparadas[regla.ID]) == 0 {
			continue
		}
		existe := mr.gruposExistentes(regla)
		perdidos := slices.DeleteFunc(disparadas[regla.ID], func(g grupoRegla) bool {
			_, sigue := existe[g.clave]
			return sigue
		})
		avisos = append(avisos, avisoDisparada(regla.ID, perdidos)...)
	}
	return avisos
}

// pathDisparos arma el path base de las series de disparos de un grupo.
func pathDisparos(reglaID string, g grupoRegla) string {
	partes := []string{middleware.NivelControl, "reglas", reglaID}
	for _, n := range nombresOrdenados(g.capturas) {
		partes = append(partes, g.capturas[n])
	}
	return strings.Join(partes, "/")
}

// registrarEstado escribe el estado de un grupo (estadoReposo, etc.).
func (mr *MotorReglas) registrarEstado(reglaID string, g grupoRegla, estado int64) {
	mr.registrarEnSerie(reglaID, pathDisparos(reglaID, g)+"/estado", tipos.Integer, estado)
}

// registrarAcciones escribe la descripción de las acciones de un grupo.
func (mr *MotorReglas) registrarAcciones(reglaID string, g grupoRegla, texto string) {
	mr.registrarEnSerie(reglaID, pathDisparos(reglaID, g)+"/acciones", tipos.Text, texto)
}

// registrarEnSerie escribe en una serie del sistema. No marca reglas.
func (mr *MotorReglas) registrarEnSerie(reglaID, path string, tipo tipos.TipoDatos, valor any) {
	if mr.gestor == nil || mr.gestor.db == nil || !regexIDRegla.MatchString(reglaID) {
		return
	}
	if err := mr.gestor.crearSerieSistema(path, tipo); err != nil {
		log.Printf("Regla '%s': no se pudo crear %s: %v", reglaID, path, err)
		return
	}
	if err := mr.gestor.insertarMedicion(path, time.Now().UnixNano(), valor, false); err != nil {
		log.Printf("Regla '%s': no se pudo registrar en %s: %v", reglaID, path, err)
	}
}

// restaurarDisparos recupera el último estado registrado de cada grupo. Se
// llama al iniciar el nodo, después de cargar las reglas. Un grupo que quedó con
// acciones de THEN sin terminar las ejecuta todas de nuevo: no se sabe cuáles
// llegaron a salir.
func (mr *MotorReglas) restaurarDisparos() {
	if mr.gestor == nil {
		return
	}
	mr.mu.RLock()
	reglas := make([]*Regla, 0, len(mr.reglas))
	for _, r := range mr.reglas {
		reglas = append(reglas, r)
	}
	mr.mu.RUnlock()

	restaurados := 0
	for _, regla := range reglas {
		if !regexIDRegla.MatchString(regla.ID) {
			continue
		}
		vars := variablesRegla(regla)
		prefijo := middleware.NivelControl + "/reglas/" + regla.ID + "/"
		series, err := mr.gestor.ListarSeriesPorPath(prefijo + "#")
		if err != nil {
			continue
		}
		for _, serie := range series {
			if !strings.HasSuffix(serie.Path, "/estado") {
				continue
			}
			medio := strings.TrimSuffix(strings.TrimPrefix(serie.Path, prefijo), "estado")
			medio = strings.TrimSuffix(medio, "/")
			var valores []string
			if medio != "" {
				valores = strings.Split(medio, "/")
			}
			if len(valores) != len(vars) {
				continue // la regla cambió de variables: el registro viejo no aplica
			}
			punto, err := mr.gestor.ConsultarUltimoPunto(serie.Path, nil, nil)
			if err != nil || len(punto.Valores) == 0 {
				continue
			}
			valor, ok := punto.Valores[0].(int64)
			if !ok || valor <= estadoReposo || valor > estadoDisparadaEnCurso {
				continue
			}
			capturas := make(map[string]string, len(vars))
			for i, n := range vars {
				capturas[n] = valores[i]
			}
			g := grupoRegla{clave: claveCapturas(capturas), capturas: capturas}
			mr.muDisparos.Lock()
			mr.ponerEstado(regla.ID, g, valor)
			if valor == estadoDisparadaEnCurso {
				mr.agregarEjecucion(&ejecucion{
					regla: clonarRegla(regla), grupo: g, version: mr.versiones[regla.ID],
					fase: faseDisparo, restaurada: true,
				})
			}
			mr.muDisparos.Unlock()
			restaurados++
		}
	}
	if restaurados > 0 {
		log.Printf("Motor de reglas: %d grupo(s) con su estado restaurado", restaurados)
	}
}

// validarVariablesRegla verifica las variables de las condiciones y su uso en
// las acciones. Devuelve el conjunto de nombres de variables de la regla.
func validarVariablesRegla(regla *Regla) (map[string]bool, error) {
	var referencia []string
	for i, c := range regla.Condiciones {
		vars, err := tipos.VariablesPatron(c.Path)
		if err != nil {
			return nil, fmt.Errorf("condición %d: %v", i, err)
		}
		if len(vars) == 0 {
			continue
		}
		sort.Strings(vars)
		if referencia == nil {
			referencia = vars
			continue
		}
		if strings.Join(vars, ",") != strings.Join(referencia, ",") {
			return nil, fmt.Errorf("las condiciones con variables deben declarar las mismas variables: {%s} y {%s}",
				strings.Join(referencia, "},{"), strings.Join(vars, "},{"))
		}
	}

	for i, c := range regla.Recuperacion {
		vars, err := tipos.VariablesPatron(c.Path)
		if err != nil {
			return nil, fmt.Errorf("condición de recuperación %d: %v", i, err)
		}
		sort.Strings(vars)
		if len(vars) > 0 && !slices.Equal(vars, referencia) {
			return nil, fmt.Errorf("la recuperación debe declarar las mismas variables que la condición de disparo, o ninguna: tiene {%s}",
				strings.Join(vars, "},{"))
		}
	}

	conjunto := make(map[string]bool, len(referencia))
	for _, n := range referencia {
		if variablesContexto[n] {
			return nil, fmt.Errorf("la variable {%s} choca con una variable de contexto reservada", n)
		}
		for j, a := range regla.todasLasAcciones() {
			if _, existe := a.Parametros[n]; existe {
				return nil, fmt.Errorf("la variable {%s} choca con el parámetro %q de la acción %d", n, n, j)
			}
		}
		conjunto[n] = true
	}
	return conjunto, nil
}

// describirAccion arma el texto que se registra en .../acciones.
func describirAccion(accion Accion, regla *Regla, valores map[string]interface{}) string {
	destino := ResolverPlantilla(accion.Destino, accion.Parametros, regla, valores)
	partes := []string{accion.Tipo, destino}
	claves := make([]string, 0, len(accion.Parametros))
	for k := range accion.Parametros {
		claves = append(claves, k)
	}
	sort.Strings(claves)
	for _, k := range claves {
		partes = append(partes, k+"="+accion.Parametros[k])
	}
	return strings.Join(partes, " ")
}
