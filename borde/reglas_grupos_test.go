package borde

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/sensorwave-dev/sensorwave/middleware"
	"github.com/sensorwave-dev/sensorwave/tipos"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Tests de variables {nombre} en reglas, disparo único y registro de disparos
// en las series del sistema swctl/reglas/...

const nodoTest = "borde-huerta-0f1e"

// reglaRiego arma una regla con una condición y una acción "registrar" con comando.
func reglaRiego(id, path string, agg TipoAgregacion, op TipoOperador, valor float64, destino, comando string) *Regla {
	return &Regla{
		ID:          id,
		Nombre:      id,
		Condiciones: []Condicion{{Path: path, VentanaT: 10 * time.Minute, Agregacion: agg, Operador: op, Valor: valor}},
		Acciones:    []Accion{{Tipo: "registrar", Destino: destino, Parametros: map[string]string{"comando": comando}}},
		Logica:      LogicaAND,
	}
}

func destinos(reg *registroAcciones) []string {
	reg.mu.Lock()
	defer reg.mu.Unlock()
	out := make([]string, len(reg.llamadas))
	for i, l := range reg.llamadas {
		out[i] = l.destino
	}
	return out
}

// ultimoEstado devuelve el último valor de swctl/reglas/<...>/estado, o -1 si no existe.
func ultimoEstado(t *testing.T, g *GestorBorde, path string) int64 {
	t.Helper()
	r, err := g.ConsultarUltimoPunto(path, nil, nil)
	if err != nil || len(r.Valores) == 0 {
		return -1
	}
	v, ok := r.Valores[0].(int64)
	require.True(t, ok, "estado debe ser Integer, es %T", r.Valores[0])
	return v
}

// Huerta: paths UNS <nodo>/<zona>/<disp>/sensor/humedad_suelo.
func crearHuerta(t *testing.T, g *GestorBorde, ahora time.Time, valores map[string]float64) {
	t.Helper()
	for _, zd := range []string{"zona-norte/esp32-1", "zona-norte/esp32-2", "zona-sur/esp32-3", "zona-sur/esp32-4"} {
		p := nodoTest + "/" + zd + "/sensor/humedad_suelo"
		crearSerieFalencia(t, g, p, tipos.Real)
		insertarEn(t, g, p, ahora, valores[zd])
	}
}

func TestVariables_ALLAgregaPorGrupo(t *testing.T) {
	g, reg := gestorConRegistro(t)
	regla := reglaRiego("riego_zona", "+/{zona}/+/sensor/humedad_suelo", AgregacionPromedio, OperadorMenor, 40,
		"huerta/{zona}/comando/riego", "encender")
	regla.Condiciones[0].AgregarSeries = true
	require.NoError(t, g.AgregarRegla(regla))

	ahora := time.Now()
	crearHuerta(t, g, ahora, map[string]float64{
		"zona-norte/esp32-1": 35, "zona-norte/esp32-2": 38, // promedio 36,5 → cumple
		"zona-sur/esp32-3": 60, "zona-sur/esp32-4": 30, // promedio 45 → no cumple
	})

	assert.Equal(t, []string{"huerta/zona-norte/comando/riego"}, destinos(reg))
	llamada := reg.ultima(t)
	assert.Equal(t, "zona-norte", llamada.valores[prefijoVariable+"zona"])
	_, tieneSur := llamada.valores[nodoTest+"/zona-sur/esp32-4/sensor/humedad_suelo"]
	assert.False(t, tieneSur, "la acción recibe solo las series de su grupo")
	assert.Equal(t, int64(1), ultimoEstado(t, g, "swctl/reglas/riego_zona/zona-norte/estado"))
	assert.Equal(t, int64(-1), ultimoEstado(t, g, "swctl/reglas/riego_zona/zona-sur/estado"))
}

func TestVariables_SinALLAlcanzaUnaSerieDelGrupo(t *testing.T) {
	g, reg := gestorConRegistro(t)
	require.NoError(t, g.AgregarRegla(reglaRiego("riego_zona", "+/{zona}/+/sensor/humedad_suelo", "", OperadorMenor, 40,
		"huerta/{zona}/comando/riego", "encender")))

	ahora := time.Now()
	crearHuerta(t, g, ahora, map[string]float64{
		"zona-norte/esp32-1": 35, "zona-norte/esp32-2": 38,
		"zona-sur/esp32-3": 60, "zona-sur/esp32-4": 30,
	})

	assert.ElementsMatch(t, []string{"huerta/zona-norte/comando/riego", "huerta/zona-sur/comando/riego"}, destinos(reg),
		"una acción por cada zona que cumple, una sola vez")
}

func TestVariables_DosVariablesUnGrupoPorDispositivo(t *testing.T) {
	g, reg := gestorConRegistro(t)
	require.NoError(t, g.AgregarRegla(reglaRiego("riego_disp", "+/{zona}/{disp}/sensor/humedad_suelo", "", OperadorMenor, 40,
		"huerta/{zona}/{disp}/comando/riego", "encender")))

	ahora := time.Now()
	crearHuerta(t, g, ahora, map[string]float64{
		"zona-norte/esp32-1": 35, "zona-norte/esp32-2": 45,
		"zona-sur/esp32-3": 60, "zona-sur/esp32-4": 30,
	})

	assert.ElementsMatch(t, []string{"huerta/zona-norte/esp32-1/comando/riego", "huerta/zona-sur/esp32-4/comando/riego"}, destinos(reg))
	// Los valores van como niveles ordenados por nombre de variable: disp, zona.
	assert.Equal(t, int64(1), ultimoEstado(t, g, "swctl/reglas/riego_disp/esp32-1/zona-norte/estado"))
}

func TestVariables_DosCondicionesMismaVariableYUnaGlobal(t *testing.T) {
	g, reg := gestorConRegistro(t)
	ahora := time.Now()
	crearHuerta(t, g, ahora, map[string]float64{
		"zona-norte/esp32-1": 35, "zona-norte/esp32-2": 38,
		"zona-sur/esp32-3": 30, "zona-sur/esp32-4": 30,
	})
	for zd, temp := range map[string]float64{"zona-norte/esp32-1": 32, "zona-sur/esp32-3": 20} {
		p := nodoTest + "/" + zd + "/sensor/temperatura_ambiente"
		crearSerieFalencia(t, g, p, tipos.Real)
		insertarEn(t, g, p, ahora, temp)
	}
	crearSerieFalencia(t, g, nodoTest+"/clima/lluvia", tipos.Boolean)

	regla := &Regla{
		ID: "riego_calor", Nombre: "riego_calor", Logica: LogicaAND,
		Condiciones: []Condicion{
			{Path: "+/{zona}/+/sensor/humedad_suelo", VentanaT: time.Hour, Operador: OperadorMenor, Valor: 40.0},
			{Path: "+/{zona}/+/sensor/temperatura_ambiente", VentanaT: time.Hour, Operador: OperadorMayor, Valor: 30.0},
			{Path: nodoTest + "/clima/lluvia", VentanaT: time.Hour, Operador: OperadorIgual, Valor: false},
		},
		Acciones: []Accion{{Tipo: "registrar", Destino: "huerta/{zona}/comando/riego"}},
	}
	require.NoError(t, g.AgregarRegla(regla))

	insertarEn(t, g, nodoTest+"/clima/lluvia", ahora.Add(time.Second), true)
	assert.Empty(t, destinos(reg), "la condición global (llueve) es falsa para todas las zonas")

	insertarEn(t, g, nodoTest+"/clima/lluvia", ahora.Add(2*time.Second), false)
	assert.Equal(t, []string{"huerta/zona-norte/comando/riego"}, destinos(reg),
		"solo zona-norte cumple humedad y temperatura (zona-sur está a 20°)")
}

func TestVariables_Validaciones(t *testing.T) {
	g, _ := gestorConRegistro(t)
	casos := []struct {
		nombre string
		regla  *Regla
		error  string
	}{
		{"variables distintas entre condiciones", &Regla{ID: "r1", Logica: LogicaAND,
			Condiciones: []Condicion{
				{Path: "+/{zona}/+/sensor/h", VentanaT: time.Hour, Operador: OperadorMenor, Valor: 40.0},
				{Path: "+/+/{disp}/sensor/t", VentanaT: time.Hour, Operador: OperadorMayor, Valor: 30.0},
			},
			Acciones: []Accion{{Tipo: "registrar", Destino: "x"}}}, "mismas variables"},
		{"variable que choca con un parámetro", reglaRiego("r2", "+/{comando}/h", "", OperadorMenor, 40, "x/{comando}", "encender"), "choca con el parámetro"},
		{"variable reservada", reglaRiego("r3", "+/{serie}/h", "", OperadorMenor, 40, "x", "encender"), "reservada"},
		{"plantilla con variable desconocida", reglaRiego("r4", "+/{zona}/h", "", OperadorMenor, 40, "x/{disp}", "encender"), "faltantes"},
		{"variable parcial", reglaRiego("r5", "+/z{ona}/h", "", OperadorMenor, 40, "x", "encender"), "nivel completo"},
		{"asterisco", reglaRiego("r6", "*/h", "", OperadorMenor, 40, "x", "encender"), "no está soportado"},
		{"ID inválido", reglaRiego("riego zona", "+/h", "", OperadorMenor, 40, "x", "encender"), "ID de regla inválido"},
	}
	for _, c := range casos {
		t.Run(c.nombre, func(t *testing.T) {
			assert.ErrorContains(t, g.AgregarRegla(c.regla), c.error)
		})
	}
	assert.NoError(t, g.AgregarRegla(reglaRiego("ok", "+/{zona}/h", "", OperadorMenor, 40, "x/{zona}/{regla_id}", "encender")))
}

func TestVariables_PayloadLlevaVariables(t *testing.T) {
	valores := map[string]interface{}{prefijoVariable + "zona": "zona-norte", "n/zona-norte/h": 35.0, "_regla_id": "r"}
	assert.Equal(t, map[string]string{"zona": "zona-norte"}, variablesCapturadas(valores))
	assert.Equal(t, map[string]interface{}{"n/zona-norte/h": 35.0}, filtrarContextoPublico(valores))
	assert.Equal(t, "huerta/zona-norte/comando/riego",
		ResolverPlantilla("huerta/{zona}/comando/riego", nil, &Regla{ID: "r"}, valores))

	cli := &clienteCaptura{}
	ejecutor := CrearEjecutorPublicar(cli)
	require.NoError(t, ejecutor(Accion{Tipo: "PUBLICAR_MQTT", Destino: "huerta/{zona}/comando/riego",
		Parametros: map[string]string{"comando": "encender"}}, &Regla{ID: "r"}, valores))
	require.Len(t, cli.publicados, 1)
	assert.Equal(t, "huerta/zona-norte/comando/riego", cli.publicados[0].topico)
	var payload PayloadActuador
	require.NoError(t, json.Unmarshal(cli.publicados[0].datos, &payload))
	assert.Equal(t, "encender", payload.Comando)
	assert.Equal(t, map[string]string{"zona": "zona-norte"}, payload.Variables)
}

type publicacion struct {
	topico string
	datos  []byte
}

type clienteCaptura struct {
	mu         sync.Mutex
	publicados []publicacion
}

func (c *clienteCaptura) Desconectar() {}
func (c *clienteCaptura) Publicar(topico string, mensaje interface{}, _ ...middleware.PublicarOpcion) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	datos, _ := mensaje.([]byte)
	c.publicados = append(c.publicados, publicacion{topico: topico, datos: datos})
	return nil
}
func (c *clienteCaptura) Suscribir(string, middleware.CallbackFunc) error { return nil }
func (c *clienteCaptura) Desuscribir(string) error                        { return nil }

func TestSeriesSistema_ReservadasYExcluidasDeComodines(t *testing.T) {
	g, _ := gestorConRegistro(t)
	err := g.CrearSerie(tipos.Serie{Path: "swctl/x", TipoDatos: tipos.Real, TamañoBloque: 100,
		CompresionBloque: tipos.SinCompresionBloque, CompresionBytes: tipos.SinCompresionBytes})
	assert.ErrorContains(t, err, "reservado")

	crearSerieFalencia(t, g, "nodo1/humedad", tipos.Real)
	require.NoError(t, g.AgregarRegla(reglaRiego("r1", "{nodo}/humedad", "", OperadorMenor, 40, "riego/{nodo}", "encender")))
	insertarEn(t, g, "nodo1/humedad", time.Now(), 30.0)

	todas, err := g.ListarSeriesPorPath("#")
	require.NoError(t, err)
	for _, s := range todas {
		assert.NotContains(t, s.Path, "swctl", "# no alcanza a las series del sistema")
	}
	sistema, err := g.ListarSeriesPorPath("swctl/#")
	require.NoError(t, err)
	var paths []string
	for _, s := range sistema {
		paths = append(paths, s.Path)
	}
	assert.ElementsMatch(t, []string{"swctl/reglas/r1/nodo1/estado", "swctl/reglas/r1/nodo1/acciones"}, paths)

	acciones, err := g.ConsultarUltimoPunto("swctl/reglas/r1/nodo1/acciones", nil, nil)
	require.NoError(t, err)
	assert.Equal(t, "registrar riego/nodo1 comando=encender", acciones.Valores[0])
}

// TestReglas_TablaRiego reproduce la tabla "Cuándo dispara: tres sensores" del
// análisis (filas 1 a 13), incluido el reinicio del nodo.
func TestReglas_TablaRiego(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")
	reg := &registroAcciones{}
	abrir := func() *GestorBorde {
		g, err := Crear(Opciones{NombreDB: dir, Direccion: "localhost"})
		require.NoError(t, err)
		require.NoError(t, g.RegistrarEjecutor("registrar", reg.ejecutor))
		return g
	}
	g := abrir()

	sensor := func(n int) string { return fmt.Sprintf("%s/sensor%d/humedad", nodoTest, n) }
	for n := 1; n <= 3; n++ {
		crearSerieFalencia(t, g, sensor(n), tipos.Real)
	}
	require.NoError(t, g.AgregarRegla(reglaRiego("riego_on", "+/{sensor}/humedad", "", OperadorMenor, 40, "riego/{sensor}/valvula", "encender")))
	require.NoError(t, g.AgregarRegla(reglaRiego("riego_off", "+/{sensor}/humedad", "", OperadorMayor, 50, "riego/{sensor}/valvula", "apagar")))

	t0 := time.Now().Add(-time.Hour)
	en := func(d time.Duration, n int, v float64) { insertarEn(t, g, sensor(n), t0.Add(d), v) }
	paso := func(fila int, esperado ...string) {
		t.Helper()
		got := destinos(reg)
		reg.mu.Lock()
		reg.llamadas = nil
		reg.mu.Unlock()
		assert.Equal(t, esperado, append([]string(nil), got...), "fila %d", fila)
	}
	estado := func(regla string, n int) int64 {
		return ultimoEstado(t, g, fmt.Sprintf("swctl/reglas/%s/sensor%d/estado", regla, n))
	}

	en(0, 1, 45)
	en(0, 2, 45)
	en(0, 3, 45)
	paso(1)
	en(time.Second, 1, 38)
	paso(2, "riego/sensor1/valvula")
	en(2*time.Second, 2, 35)
	paso(3, "riego/sensor2/valvula")
	en(3*time.Second, 1, 39)
	paso(4)
	en(4*time.Second, 3, 60)
	paso(5, "riego/sensor3/valvula") // apagar redundante
	en(5*time.Second, 1, 45)
	paso(6)
	assert.Equal(t, int64(0), estado("riego_on", 1), "s1 rearmado en riego_on")
	en(6*time.Second, 1, 52)
	paso(7, "riego/sensor1/valvula") // apagar
	en(7*time.Second, 2, 41)
	paso(8)
	en(8*time.Second, 2, 39)
	paso(9, "riego/sensor2/valvula") // encender repetido
	// Fila 10: s3 deja de reportar más de 10 min; s1 y s2 siguen reportando.
	en(15*time.Minute, 2, 38)
	en(15*time.Minute+time.Second, 1, 47)
	paso(10)
	assert.Equal(t, int64(1), estado("riego_off", 3), "s3 sin datos: conserva el estado (N2)")
	en(15*time.Minute+2*time.Second, 3, 55)
	paso(11) // vuelve en 55: no repite apagar (N2)
	// Fila 12: s2 sigue < 40 durante 30 min (todos siguen reportando).
	for m := 20; m <= 45; m += 5 {
		d := time.Duration(m) * time.Minute
		en(d, 1, 47)
		en(d, 2, 38)
		en(d, 3, 55)
	}
	paso(12)

	// Fila 13: reinicio; el estado se restaura desde swctl/reglas/.../estado.
	g.Cerrar()
	g = abrir()
	t.Cleanup(g.Cerrar)
	en(46*time.Minute, 2, 37)
	paso(13)

	assert.Equal(t, int64(1), estado("riego_on", 2))
	assert.Equal(t, int64(0), estado("riego_on", 1))
	assert.Equal(t, int64(1), estado("riego_off", 3))
	assert.Equal(t, int64(0), estado("riego_off", 1), "s1 rearmado en riego_off al bajar a 47")
}

func TestReglas_EliminarReglaRearmaGrupos(t *testing.T) {
	g, reg := gestorConRegistro(t)
	crearSerieFalencia(t, g, "nodo1/humedad", tipos.Real)
	require.NoError(t, g.AgregarRegla(reglaRiego("r1", "{nodo}/humedad", "", OperadorMenor, 40, "riego/{nodo}", "encender")))
	insertarEn(t, g, "nodo1/humedad", time.Now(), 30.0)
	require.Equal(t, 1, reg.cantidad())
	require.Equal(t, int64(1), ultimoEstado(t, g, "swctl/reglas/r1/nodo1/estado"))

	require.NoError(t, g.EliminarRegla("r1"))
	assert.Equal(t, int64(0), ultimoEstado(t, g, "swctl/reglas/r1/nodo1/estado"), "al eliminar, sus grupos quedan rearmados")

	require.NoError(t, g.AgregarRegla(reglaRiego("r1", "{nodo}/humedad", "", OperadorMenor, 40, "riego/{nodo}", "encender")))
	insertarEn(t, g, "nodo1/humedad", time.Now().Add(time.Second), 30.0)
	assert.Equal(t, 2, reg.cantidad(), "la regla nueva con el mismo ID dispara desde cero")
}

func TestComodines_HandlerBorde(t *testing.T) {
	g := crearGestorBordeParaTest(t)
	crearSerieFalencia(t, g, "nodo1/humedad", tipos.Real)
	crearSerieFalencia(t, g, "nodo1/sub/temp", tipos.Real)
	h := HandlerListarSeries(g)

	rec := httptest.NewRecorder()
	h(rec, httptest.NewRequest("GET", "/api/series?patron=%23", nil)) // "#"
	assert.Equal(t, http.StatusOK, rec.Code)
	assert.Contains(t, rec.Body.String(), "nodo1/sub/temp")

	rec = httptest.NewRecorder()
	h(rec, httptest.NewRequest("GET", "/api/series?patron=%2B%2Fhumedad", nil)) // "+/humedad"
	assert.Contains(t, rec.Body.String(), "nodo1/humedad")
	assert.NotContains(t, rec.Body.String(), "temp")

	rec = httptest.NewRecorder()
	h(rec, httptest.NewRequest("GET", "/api/series?patron=nodo1%2F%2A", nil)) // "nodo1/*"
	assert.Equal(t, http.StatusBadRequest, rec.Code)
}
