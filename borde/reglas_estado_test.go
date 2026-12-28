package borde

// Tests de la administración de reglas: copias, habilitación por regla y del
// motor completo, persistencia y respuestas HTTP (falencias 13, 16, 23 y 24).

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/sensorwave-dev/sensorwave/almacen"
	"github.com/sensorwave-dev/sensorwave/tipos"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// almacenEspia intercepta las escrituras de reglas y del estado del motor.
type almacenEspia struct {
	almacen.Almacen
	alGuardarRegla func()
	errEstado      error
}

func (a *almacenEspia) GuardarRegla(id string, valor []byte) error {
	if a.alGuardarRegla != nil {
		a.alGuardarRegla()
	}
	return a.Almacen.GuardarRegla(id, valor)
}

func (a *almacenEspia) GuardarEstadoMotor(valor []byte) error {
	if a.errEstado != nil {
		return a.errEstado
	}
	return a.Almacen.GuardarEstadoMotor(valor)
}

func reglaHumedad(id string) *Regla {
	return reglaFalencia(id, condicion("nodo1/humedad", "", OperadorMenor, 40.0), "riego/valvula")
}

func TestReglas_ListarYObtenerDevuelvenCopias(t *testing.T) {
	g, _ := gestorConRegistro(t)
	crearSerieFalencia(t, g, "nodo1/humedad", tipos.Real)
	original := reglaHumedad("riego")
	original.Acciones[0].Parametros = map[string]string{"comando": "encender"}
	require.NoError(t, g.AgregarRegla(original))

	alterar := func(r *Regla) {
		r.Activa = false
		r.Condiciones[0].Valor = 99.0
		r.Acciones[0].Destino = "otro"
		r.Acciones[0].Parametros["comando"] = "apagar"
	}
	alterar(original)
	alterar(g.ListarReglas()["riego"])
	obtenida, err := g.ObtenerRegla("riego")
	require.NoError(t, err)
	alterar(obtenida)

	actual, err := g.ObtenerRegla("riego")
	require.NoError(t, err)
	assert.True(t, actual.Activa)
	assert.Equal(t, 40.0, actual.Condiciones[0].Valor)
	assert.Equal(t, "riego/valvula", actual.Acciones[0].Destino)
	assert.Equal(t, "encender", actual.Acciones[0].Parametros["comando"])
}

func TestReglas_ActualizarInexistenteNoGuardaNada(t *testing.T) {
	g, _ := gestorConRegistro(t)
	assert.ErrorContains(t, g.ActualizarRegla(reglaHumedad("nueva")), "no encontrada")
	_, existe, err := g.db.ObtenerRegla("nueva")
	require.NoError(t, err)
	assert.False(t, existe, "antes quedaba en la base y aparecía al reiniciar")
}

// 23. Los dos niveles son independientes y ambos sobreviven al reinicio.
func TestFalencia_23_Resuelta_MotorDeshabilitadoTrasReiniciar(t *testing.T) {
	for _, motor := range []string{"pebble", "sqlite"} {
		t.Run(motor, func(t *testing.T) {
			dir := t.TempDir() + "/nodo"
			abrir := func() (*GestorBorde, *registroAcciones) {
				g, err := Crear(Opciones{NombreDB: dir, Direccion: "localhost", Motor: motor})
				require.NoError(t, err)
				reg := &registroAcciones{}
				require.NoError(t, g.RegistrarEjecutor("registrar", reg.ejecutor))
				return g, reg
			}
			activas := func(g *GestorBorde) map[string]bool {
				res := map[string]bool{}
				for id, r := range g.ListarReglas() {
					res[id] = r.Activa
				}
				return res
			}
			esperadas := map[string]bool{"riego": true, "apagada": false}
			base := time.Now()

			g, reg := abrir()
			assert.True(t, g.ObtenerEstadoMotorReglas().Habilitado, "una base nueva arranca habilitada")
			crearSerieFalencia(t, g, "nodo1/humedad", tipos.Real)
			require.NoError(t, g.AgregarRegla(reglaHumedad("riego")))
			require.NoError(t, g.AgregarRegla(reglaHumedad("apagada")))
			require.NoError(t, g.HabilitarRegla("apagada", false))
			insertarEn(t, g, "nodo1/humedad", base, 30.0)
			require.Equal(t, 1, reg.cantidad())
			require.NoError(t, g.HabilitarMotorReglas(false))
			assert.Equal(t, esperadas, activas(g), "apagar el motor no cambia Activa")
			g.Cerrar()

			salida := capturarLog(t)
			g, reg = abrir()
			assert.False(t, g.ObtenerEstadoMotorReglas().Habilitado)
			assert.Contains(t, salida.String(), "DESHABILITADO", "el arranque lo avisa")
			assert.Equal(t, esperadas, activas(g))
			insertarEn(t, g, "nodo1/humedad", base.Add(time.Second), 55.0)
			insertarEn(t, g, "nodo1/humedad", base.Add(2*time.Second), 30.0)
			assert.Equal(t, 0, reg.cantidad(), "apagado no ejecuta acciones")

			require.NoError(t, g.HabilitarMotorReglas(true))
			assert.Equal(t, esperadas, activas(g))
			insertarEn(t, g, "nodo1/humedad", base.Add(3*time.Second), 30.0)
			assert.Equal(t, 0, reg.cantidad(), "el grupo ya había disparado: no repite la acción")
			insertarEn(t, g, "nodo1/humedad", base.Add(4*time.Second), 55.0)
			insertarEn(t, g, "nodo1/humedad", base.Add(5*time.Second), 30.0)
			assert.Equal(t, 1, reg.cantidad(), "un cruce nuevo sí dispara")
			g.Cerrar()

			g, _ = abrir()
			assert.True(t, g.ObtenerEstadoMotorReglas().Habilitado)
			g.Cerrar()
		})
	}
}

func TestReglas_DeshabilitarMotorSeAplicaAunqueNoSePuedaGuardar(t *testing.T) {
	g, reg := gestorConRegistro(t)
	crearSerieFalencia(t, g, "nodo1/humedad", tipos.Real)
	require.NoError(t, g.AgregarRegla(reglaHumedad("riego")))
	g.motorReglas.db = &almacenEspia{Almacen: g.db, errEstado: errors.New("disco lleno")}

	assert.ErrorContains(t, g.HabilitarMotorReglas(false), "no quedó guardado")
	insertarEn(t, g, "nodo1/humedad", time.Now(), 30.0)
	assert.Equal(t, 0, reg.cantidad(), "detener las acciones no depende del disco")

	rec := httptest.NewRecorder()
	HandlerDeshabilitarMotorReglas(g)(rec, httptest.NewRequest(http.MethodPost, "/", nil))
	assert.Equal(t, http.StatusInternalServerError, rec.Code)
}

// 23. Una escritura lenta en la base no frena las inserciones ni las consultas.
func TestFalencia_23_Resuelta_GuardarReglaNoBloqueaEvaluaciones(t *testing.T) {
	g, reg := gestorConRegistro(t)
	crearSerieFalencia(t, g, "nodo1/humedad", tipos.Real)
	require.NoError(t, g.AgregarRegla(reglaHumedad("riego")))
	require.NoError(t, g.AgregarRegla(reglaHumedad("otra")))

	guardando, seguir := make(chan struct{}), make(chan struct{})
	g.motorReglas.db = &almacenEspia{Almacen: g.db, alGuardarRegla: func() {
		close(guardando)
		<-seguir
	}}
	cambio := make(chan error, 1)
	go func() { cambio <- g.HabilitarRegla("otra", false) }()
	<-guardando

	evaluada := make(chan error, 1)
	go func() { evaluada <- g.Insertar("nodo1/humedad", time.Now().UnixNano(), 30.0) }()
	select {
	case err := <-evaluada:
		assert.NoError(t, err)
		esperarReglas(t, g)
		assert.Equal(t, 2, reg.cantidad(), "la regla sigue activa hasta que el cambio se guarda")
	case <-time.After(5 * time.Second):
		t.Error("Insertar quedó bloqueado por la escritura de la regla")
	}
	close(seguir)
	require.NoError(t, <-cambio)
	otra, err := g.ObtenerRegla("otra")
	require.NoError(t, err)
	assert.False(t, otra.Activa)
}

func TestHandlerCrearRegla_AdvertenciasYConflicto(t *testing.T) {
	g, _ := gestorConRegistro(t)
	crearSerieFalencia(t, g, "nodo1/humedad", tipos.Real)
	crear := func(id, path string) (int, map[string]any) {
		cuerpo := `{"ID":"` + id + `","Nombre":"x","Condiciones":[{"Path":"` + path +
			`","VentanaT":60000000000,"Operador":"<","Valor":40}],"Acciones":[{"Tipo":"registrar","Destino":"d"}]}`
		rec := httptest.NewRecorder()
		HandlerCrearRegla(g)(rec, httptest.NewRequest(http.MethodPost, "/api/reglas", strings.NewReader(cuerpo)))
		var resp map[string]any
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &resp), rec.Body.String())
		return rec.Code, resp
	}

	codigo, resp := crear("a", "nodo1/humedad")
	assert.Equal(t, http.StatusOK, codigo)
	assert.NotContains(t, resp, "advertencias")

	codigo, resp = crear("b", "nodo1/humedda")
	assert.Equal(t, http.StatusOK, codigo)
	assert.Len(t, resp["advertencias"], 1)

	codigo, _ = crear("a", "nodo1/humedad")
	assert.Equal(t, http.StatusConflict, codigo)
}
