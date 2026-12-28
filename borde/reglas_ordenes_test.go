package borde

// Tests de las órdenes que recibe un actuador: destinos sin resolver, tiempos
// del mensaje y avisos al dejar de controlarlo (falencias 10, 14 y 22).

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/sensorwave-dev/sensorwave/middleware"
	"github.com/sensorwave-dev/sensorwave/tipos"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// ------------------------------------------------------------ 10: destinos

func TestDestino_SeValidaAlCrearLaRegla(t *testing.T) {
	corta := condicion("nodo1/humedad", "", OperadorMenor, 40.0)
	larga := condicion("n/{zona}/{disp}/humedad", "", OperadorMenor, 40.0)
	libre := condicion("n/#", "", OperadorMenor, 40.0)
	casos := []struct {
		nombre  string
		regla   func(r *Regla)
		destino string
		params  map[string]string
		falla   string
	}{
		{"nivel que existe", nil, "a/{serie_1}", nil, ""},
		{"nivel que no existe", nil, "a/{serie_2}", nil, "tiene 2 niveles"},
		{"nivel reemplazado por un parámetro", nil, "a/{serie_2}", map[string]string{"serie_2": "x"}, ""},
		{"alcanza con una condición corta", func(r *Regla) { r.Condiciones = []Condicion{larga, corta} }, "a/{serie_3}", nil, "'nodo1/humedad' tiene 2"},
		{"variables", func(r *Regla) { r.Condiciones = []Condicion{larga} }, "a/{serie_3}/{zona}", nil, ""},
		{"con # depende de la serie", func(r *Regla) { r.Condiciones = []Condicion{libre} }, "a/{serie_5}", nil, ""},
		{"parámetro vacío en el destino", nil, "a/{lugar}/b", map[string]string{"lugar": ""}, "{lugar} y ese parámetro está vacío"},
		{"parámetro vacío fuera del destino", nil, "a/b", map[string]string{"lugar": ""}, ""},
		{"sin nombre", func(r *Regla) { r.Nombre = "" }, "a/{regla_nombre}", nil, "la regla no tiene nombre"},
		{"con nombre", func(r *Regla) { r.Nombre = "Riego" }, "a/{regla_nombre}", nil, ""},
	}
	for _, c := range casos {
		t.Run(c.nombre, func(t *testing.T) {
			g, _ := gestorConRegistro(t)
			r := reglaFalencia("riego", corta, c.destino)
			r.Acciones[0].Parametros = c.params
			if c.regla != nil {
				c.regla(r)
			}
			err := g.AgregarRegla(r)
			if c.falla == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, c.falla)
			assert.Equal(t, http.StatusBadRequest, EstadoHTTPError(err))
			assert.Empty(t, g.ListarReglas())
		})
	}

	t.Run("recuperación y sin datos", func(t *testing.T) {
		g, _ := gestorConRegistro(t)
		mala := []Accion{{Tipo: "registrar", Destino: "a/{serie_2}"}}
		r := reglaFalencia("riego", corta, "a")
		r.AccionesRecuperacion = mala
		require.ErrorContains(t, g.AgregarRegla(r), "acción 0 de recuperación inválida")
		r = reglaFalencia("riego", corta, "a")
		r.AccionesSinDatos = mala
		require.ErrorContains(t, g.AgregarRegla(r), "acción 0 sin datos inválida")
	})

	t.Run("ALTER RULE sin nombre conserva el actual", func(t *testing.T) {
		g, _ := gestorConRegistro(t)
		r := reglaFalencia("riego", corta, "a")
		r.Nombre = "Riego"
		require.NoError(t, g.AgregarRegla(r))
		r = reglaFalencia("riego", corta, "a/{regla_nombre}")
		r.Nombre = ""
		require.NoError(t, g.ActualizarDefinicionRegla(r))
		r = reglaFalencia("riego", corta, "a/{regla_nombre}")
		r.Nombre = ""
		require.ErrorContains(t, g.ActualizarRegla(r), "la regla no tiene nombre")
	})
}

// Con # una serie puede no tener el nivel: esa orden no sale ni se reintenta,
// y las demás acciones se ejecutan.
func TestDestino_SinResolverSeDescarta(t *testing.T) {
	g, act := nodoConActuador(t, Opciones{})
	crearSerieFalencia(t, g, "m/a", tipos.Real)
	crearSerieFalencia(t, g, "m/b/c/d", tipos.Real)
	regla := func(id, serie string) *Regla {
		return &Regla{ID: id, Nombre: id, Condiciones: []Condicion{condicion(serie, "", OperadorMenor, 40.0)},
			Acciones: []Accion{orden("riego/{serie_3}/valvula", "encender"), orden("aviso/"+id, "avisar")}}
	}
	require.NoError(t, g.AgregarRegla(regla("corta", "m/a/#")))
	require.NoError(t, g.AgregarRegla(regla("larga", "m/b/#")))

	base := time.Now()
	insertarEn(t, g, "m/a", base, 30.0)
	assert.Equal(t, []string{"aviso/corta avisar"}, act.recibidas())
	assert.Zero(t, act.intentosEn("riego//valvula"), "el ejecutor no se llama")

	estado := g.ObtenerEstadoMotorReglas()
	assert.Contains(t, estado.UltimoError, "orden descartada: en el destino 'riego/{serie_3}/valvula' no tiene valor {serie_3}")
	assert.Equal(t, int64(1), estado.AccionesFallidas)
	assert.Zero(t, estado.ReintentosPendientes)
	assert.Equal(t, estadoDisparada, ultimoEstado(t, g, "swctl/reglas/corta/estado"))
	p, err := g.ConsultarUltimoPunto("swctl/reglas/corta/acciones", nil, nil)
	require.NoError(t, err)
	assert.Contains(t, p.Valores[0], "orden descartada")

	repasar(t, g)
	assert.Equal(t, int64(1), g.ObtenerEstadoMotorReglas().AccionesFallidas, "no se reintenta")

	insertarEn(t, g, "m/b/c/d", base.Add(time.Second), 30.0)
	assert.Contains(t, act.recibidas(), "riego/d/valvula encender")
}

// ------------------------------------------------------------- 22: tiempos

// clientePublicador guarda los mensajes; falla mientras caido sea true.
type clientePublicador struct {
	middleware.Cliente
	caido    bool
	mensajes []PayloadActuador
}

func (c *clientePublicador) Publicar(_ string, datos interface{}, _ ...middleware.PublicarOpcion) error {
	var p PayloadActuador
	if err := json.Unmarshal(datos.([]byte), &p); err != nil {
		return err
	}
	c.mensajes = append(c.mensajes, p)
	if c.caido {
		return errors.New("broker caído")
	}
	return nil
}

func TestTiempos_ElReintentoConservaLaDecision(t *testing.T) {
	g, _ := gestorConRegistro(t)
	crearSerieFalencia(t, g, humedadNorte, tipos.Real)
	cli := &clientePublicador{caido: true}
	require.NoError(t, g.RegistrarEjecutor("mqtt", CrearEjecutorPublicar(cli)))
	regla := reglaZona("riego", OperadorMenor, 40, Accion{Tipo: "mqtt", Destino: "h/{zona}"})
	require.NoError(t, g.AgregarRegla(regla))

	decidido := time.Now().Add(-5 * time.Minute)
	medido := decidido.Add(-12 * time.Second)
	esperarReglas(t, g) // la evaluación por el alta usa el reloj real
	ponerReloj(g, decidido)
	require.NoError(t, g.Insertar(humedadNorte, medido.UnixNano(), 30.0))
	esperarReglas(t, g)
	require.Len(t, cli.mensajes, 1)

	cli.caido = false
	ponerReloj(g, decidido.Add(4*time.Minute))
	require.NoError(t, g.Insertar(humedadNorte, decidido.Add(3*time.Minute).UnixNano(), 35.0))
	esperarReglas(t, g)
	repasar(t, g)
	require.Len(t, cli.mensajes, 2)

	for i, m := range cli.mensajes {
		assert.True(t, m.InstanteEvaluado.Equal(decidido), "mensaje %d: %v", i, m.InstanteEvaluado)
		require.Len(t, m.Evaluado, 1)
		assert.Equal(t, 30.0, m.Evaluado[0].Valor, "mensaje %d", i)
		assert.True(t, m.Evaluado[0].InstanteDato.Equal(medido), "mensaje %d", i)
	}
	assert.True(t, cli.mensajes[1].MarcaTiempo.After(cli.mensajes[0].MarcaTiempo))
	assert.Equal(t, 35.0, cli.mensajes[1].Contexto[humedadNorte], "el contexto sí es el actual")
}

func TestTiempos_UnaAgregacionNoTieneInstanteDelDato(t *testing.T) {
	for _, all := range []bool{false, true} {
		g, reg := gestorConRegistro(t)
		crearSerieFalencia(t, g, "nodo1/humedad", tipos.Real)
		cond := condicion("+/humedad", AgregacionPromedio, OperadorMenor, 40.0)
		cond.AgregarSeries = all
		require.NoError(t, g.AgregarRegla(reglaFalencia("riego", cond, "a")))
		insertarEn(t, g, "nodo1/humedad", time.Now(), 30.0)
		texto, err := json.Marshal(reg.ultima(t).valores["_evaluados"])
		require.NoError(t, err)
		assert.NotContains(t, string(texto), "instante_dato")
	}
	texto, err := json.Marshal(PayloadActuador{})
	require.NoError(t, err)
	assert.NotContains(t, string(texto), "instante_evaluado")
}

// -------------------------------------------------------------- 14: avisos

func TestAvisos_AlDejarDeControlarElActuador(t *testing.T) {
	const s1, s2 = "n/norte/humedad", "n/norte/suelo"
	exacta := func(op TipoOperador, umbral float64) []Condicion { return []Condicion{condicion(s1, "", op, umbral)} }

	const usa = "la regla 'riego' usa la serie 'n/norte/humedad'; esa condición no se cumplirá hasta que se vuelva a crear"
	const disparada = "la regla 'riego' estaba disparada; no se envió ninguna orden: el actuador queda como estaba"
	const enNorte = "la regla 'riego' estaba disparada en zona=norte; no se envió ninguna orden: el actuador queda como estaba"
	casos := []struct {
		nombre string
		cond   []Condicion
		valor  float64
		serie  []string // al borrar la serie
		regla  []string // al borrar o deshabilitar la regla
	}{
		{"exacta disparada", exacta(OperadorMenor, 40), 30, []string{usa, disparada}, []string{disparada}},
		{"exacta en reposo", exacta(OperadorMenor, 40), 60, []string{usa}, nil},
		{"comodín disparada", []Condicion{condicion("+/+/humedad", "", OperadorMenor, 40.0)}, 30, []string{disparada}, []string{disparada}},
		{"variable disparada", []Condicion{condicion("n/{zona}/humedad", "", OperadorMenor, 40.0)}, 30, []string{enNorte}, []string{enNorte}},
		{"variable en reposo", []Condicion{condicion("n/{zona}/humedad", "", OperadorMenor, 40.0)}, 60, nil, nil},
		{"el grupo conserva otra serie", []Condicion{condicion("n/{zona}/+", "", OperadorMenor, 40.0)}, 30, nil, []string{enNorte}},
		{"otra serie", []Condicion{condicion(s2, "", OperadorMenor, 40.0)}, 30, nil, nil},
	}
	vias := map[string]func(t *testing.T, g *GestorBorde, op tipos.OperacionComando) []string{
		"comando": func(t *testing.T, g *GestorBorde, op tipos.OperacionComando) []string {
			r, err := g.AplicarComando(op, tipos.ArgumentosComando{Path: s1, IDRegla: "riego"})
			require.NoError(t, err)
			return r.Advertencias
		},
		"REST": func(t *testing.T, g *GestorBorde, op tipos.OperacionComando) []string {
			mux := http.NewServeMux()
			mux.HandleFunc("DELETE /series/{path...}", HandlerEliminarSerie(g))
			mux.HandleFunc("DELETE /reglas/{id}", HandlerEliminarRegla(g))
			mux.HandleFunc("PUT /reglas/{id}", HandlerHabilitarRegla(g))
			pedido := map[tipos.OperacionComando]*http.Request{
				tipos.ComandoEliminarSerie:  httptest.NewRequest("DELETE", "/series/"+s1, nil),
				tipos.ComandoEliminarRegla:  httptest.NewRequest("DELETE", "/reglas/riego", nil),
				tipos.ComandoHabilitarRegla: httptest.NewRequest("PUT", "/reglas/riego", strings.NewReader(`{"activa":false}`)),
			}[op]
			w := httptest.NewRecorder()
			mux.ServeHTTP(w, pedido)
			require.Equal(t, 200, w.Code, w.Body.String())
			var r struct{ Advertencias []string }
			require.NoError(t, json.Unmarshal(w.Body.Bytes(), &r))
			return r.Advertencias
		},
	}
	for _, c := range casos {
		for via, aplicar := range vias {
			for _, op := range []tipos.OperacionComando{tipos.ComandoEliminarSerie, tipos.ComandoEliminarRegla, tipos.ComandoHabilitarRegla} {
				t.Run(c.nombre+"/"+via+"/"+string(op), func(t *testing.T) {
					g, reg := gestorConRegistro(t)
					crearSerieFalencia(t, g, s1, tipos.Real)
					crearSerieFalencia(t, g, s2, tipos.Real)
					r := reglaFalencia("riego", c.cond[0], "encender")
					r.AccionesRecuperacion = []Accion{{Tipo: "registrar", Destino: "apagar"}}
					require.NoError(t, g.AgregarRegla(r))
					ahora := time.Now()
					insertarEn(t, g, s2, ahora, 60.0)
					insertarEn(t, g, s1, ahora, c.valor)
					antes := reg.cantidad()

					esperado := c.regla
					if op == tipos.ComandoEliminarSerie {
						esperado = c.serie
					}
					assert.Equal(t, esperado, aplicar(t, g, op))
					if c.nombre != "el grupo conserva otra serie" { // sigue controlando: puede cerrar
						esperarReglas(t, g)
						assert.Equal(t, antes, reg.cantidad(), "no se envía ninguna orden")
					}
				})
			}
		}
	}
}

func TestAvisos_MuchosGrupos(t *testing.T) {
	var grupos []grupoRegla
	for _, z := range []string{"a", "b", "c", "d", "e", "f", "g"} {
		grupos = append(grupos, grupoRegla{clave: z, capturas: map[string]string{"zona": z, "disp": "1"}})
	}
	avisos := avisoDisparada("riego", grupos)
	require.Len(t, avisos, 1)
	assert.Contains(t, avisos[0], "en disp=1 zona=a, ")
	assert.Contains(t, avisos[0], "disp=1 zona=e y 2 más;")
}
