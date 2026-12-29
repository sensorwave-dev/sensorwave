package borde

// Tests de la ejecución de reglas fuera de Insertar: orden, plazos, reintentos,
// repaso y cierre (falencias 2, 9, 11 y 20; docs/manejo-reglas.md).

import (
	"errors"
	"fmt"
	"net"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/sensorwave-dev/sensorwave/middleware/cliente_mqtt"
	"github.com/sensorwave-dev/sensorwave/tipos"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const humedadNorte = "n/norte/humedad"

// actuador simula el ejecutor de una válvula, una bomba o una alerta.
type actuador struct {
	mu       sync.Mutex
	ordenes  []string        // "destino comando", al terminar bien
	intentos map[string]int  // por destino
	fallan   map[string]bool // destinos que devuelven error
	bloqueo  map[string]chan struct{}
	entro    chan string // avisa cada llamada, si no es nil
}

func nuevoActuador() *actuador {
	return &actuador{intentos: map[string]int{}, fallan: map[string]bool{}, bloqueo: map[string]chan struct{}{}, entro: make(chan string, 100)}
}

func (a *actuador) ejecutar(accion Accion, regla *Regla, valores map[string]interface{}) error {
	destino := ResolverPlantilla(accion.Destino, accion.Parametros, regla, valores)
	a.mu.Lock()
	a.intentos[destino]++
	bloqueo := a.bloqueo[destino]
	a.mu.Unlock()
	a.entro <- destino
	if bloqueo != nil {
		<-bloqueo
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.fallan[destino] {
		return errors.New("actuador caído")
	}
	a.ordenes = append(a.ordenes, destino+" "+accion.Parametros["comando"])
	return nil
}

func (a *actuador) poner(f func()) {
	a.mu.Lock()
	defer a.mu.Unlock()
	f()
}

func (a *actuador) recibidas() []string {
	a.mu.Lock()
	defer a.mu.Unlock()
	return append([]string(nil), a.ordenes...)
}

func (a *actuador) intentosEn(destino string) int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.intentos[destino]
}

func nodoConActuador(t *testing.T, opts Opciones) (*GestorBorde, *actuador) {
	t.Helper()
	if opts.NombreDB == "" {
		opts.NombreDB = filepath.Join(t.TempDir(), "db")
	}
	opts.Direccion = "localhost"
	g, err := Crear(opts)
	require.NoError(t, err)
	t.Cleanup(g.Cerrar)
	act := nuevoActuador()
	require.NoError(t, g.RegistrarEjecutor("orden", act.ejecutar))
	crearSerieFalencia(t, g, humedadNorte, tipos.Real)
	return g, act
}

func orden(destino, comando string) Accion {
	return Accion{Tipo: "orden", Destino: destino, Parametros: map[string]string{"comando": comando}}
}

// reglaZona usa la variable {zona}; dispara con humedad op umbral.
func reglaZona(id string, op TipoOperador, umbral float64, acciones ...Accion) *Regla {
	return &Regla{
		ID: id, Nombre: id, Logica: LogicaAND, Acciones: acciones,
		Condiciones: []Condicion{{Path: "n/{zona}/humedad", VentanaT: 10 * time.Minute, Operador: op, Valor: umbral}},
	}
}

func repasar(t *testing.T, g *GestorBorde) {
	t.Helper()
	g.motorReglas.repasar()
	esperarReglas(t, g)
}

func ponerPlazo(g *GestorBorde, plazo time.Duration) {
	g.motorReglas.mu.Lock()
	defer g.motorReglas.mu.Unlock()
	g.motorReglas.plazo = plazo
}

func textoAcciones(t *testing.T, g *GestorBorde, regla string) string {
	t.Helper()
	r, err := g.ConsultarUltimoPunto("swctl/reglas/"+regla+"/norte/acciones", nil, nil)
	require.NoError(t, err)
	return r.Valores[0].(string)
}

// 9. Válvula, bomba y alerta van en el orden escrito. Si la válvula falla, las
// otras salen y se reintenta solo la válvula, mientras la condición se cumpla.
func TestEjecucion_ReintentaSoloLaQueFallo(t *testing.T) {
	g, act := nodoConActuador(t, Opciones{})
	require.NoError(t, g.AgregarRegla(reglaZona("riego", OperadorMenor, 40,
		orden("{zona}/valvula", "encender"), orden("{zona}/bomba", "encender"), orden("alerta", "avisar"))))
	act.poner(func() { act.fallan["norte/valvula"] = true })

	ahora := time.Now()
	insertarEn(t, g, humedadNorte, ahora, 35.0)
	assert.Equal(t, []string{"norte/bomba encender", "alerta avisar"}, act.recibidas())
	assert.Equal(t, 1, g.ObtenerEstadoMotorReglas().ReintentosPendientes)
	assert.Equal(t, estadoDisparadaEnCurso, ultimoEstado(t, g, "swctl/reglas/riego/norte/estado"))
	assert.Contains(t, textoAcciones(t, g, "riego"), "actuador caído")

	// Un dato nuevo no reintenta; el repaso, sí.
	insertarEn(t, g, humedadNorte, ahora.Add(time.Second), 34.0)
	assert.Equal(t, 1, act.intentosEn("norte/valvula"))
	repasar(t, g)
	repasar(t, g)
	assert.Equal(t, 3, act.intentosEn("norte/valvula"))
	registros, err := g.ConsultarRango("swctl/reglas/riego/norte/acciones", ahora.Add(-time.Hour), ahora.Add(time.Hour))
	require.NoError(t, err)
	assert.Len(t, registros.Tiempos, 1, "se registra la primera falla, no cada intento")

	act.poner(func() { act.fallan["norte/valvula"] = false })
	repasar(t, g)
	repasar(t, g)
	assert.Equal(t, []string{"norte/bomba encender", "alerta avisar", "norte/valvula encender"}, act.recibidas())
	assert.Equal(t, int64(1), ultimoEstado(t, g, "swctl/reglas/riego/norte/estado"))
	assert.Equal(t, "orden norte/valvula comando=encender", textoAcciones(t, g, "riego"))
	estado := g.ObtenerEstadoMotorReglas()
	assert.Equal(t, 0, estado.ReintentosPendientes)
	assert.Equal(t, int64(3), estado.AccionesFallidas)
}

func TestEjecucion_OrdenEscrito(t *testing.T) {
	g, act := nodoConActuador(t, Opciones{})
	var acciones []Accion
	var esperadas []string
	for i := range 8 {
		acciones = append(acciones, orden(fmt.Sprintf("d%d", i), "x"))
		esperadas = append(esperadas, fmt.Sprintf("d%d x", i))
	}
	require.NoError(t, g.AgregarRegla(reglaZona("riego", OperadorMenor, 40, acciones...)))
	insertarEn(t, g, humedadNorte, time.Now(), 35.0)
	assert.Equal(t, esperadas, act.recibidas())
}

func TestEjecucion_AbandonaSiDejaDeCumplirse(t *testing.T) {
	g, act := nodoConActuador(t, Opciones{})
	require.NoError(t, g.AgregarRegla(reglaZona("riego", OperadorMenor, 40, orden("valvula", "encender"))))
	act.poner(func() { act.fallan["valvula"] = true })
	ahora := time.Now()
	insertarEn(t, g, humedadNorte, ahora, 35.0)
	insertarEn(t, g, humedadNorte, ahora.Add(time.Second), 55.0)
	assert.Equal(t, 0, g.ObtenerEstadoMotorReglas().ReintentosPendientes)
	assert.Contains(t, textoAcciones(t, g, "riego"), "abandonada")

	act.poner(func() { act.fallan["valvula"] = false })
	repasar(t, g)
	assert.Empty(t, act.recibidas(), "no llega una orden vieja")

	insertarEn(t, g, humedadNorte, ahora.Add(2*time.Second), 35.0)
	assert.Equal(t, []string{"valvula encender"}, act.recibidas(), "un cruce nuevo dispara")
}

func TestEjecucion_EjecutorRegistradoTardeYPanico(t *testing.T) {
	g, _ := nodoConActuador(t, Opciones{})
	require.NoError(t, g.RegistrarEjecutor("rota", func(Accion, *Regla, map[string]interface{}) error { panic("nil") }))
	require.NoError(t, g.AgregarRegla(reglaZona("riego", OperadorMenor, 40,
		Accion{Tipo: "tarde", Destino: "a"}, Accion{Tipo: "rota", Destino: "b"})))
	insertarEn(t, g, humedadNorte, time.Now(), 35.0)
	assert.Contains(t, textoAcciones(t, g, "riego"), "no hay un ejecutor")
	assert.Contains(t, textoAcciones(t, g, "riego"), "pánico")

	reg := &registroAcciones{}
	require.NoError(t, g.RegistrarEjecutor("tarde", reg.ejecutor))
	require.NoError(t, g.RegistrarEjecutor("rota", reg.ejecutor))
	repasar(t, g)
	assert.Equal(t, 2, reg.cantidad())
	assert.Equal(t, int64(1), ultimoEstado(t, g, "swctl/reglas/riego/norte/estado"))
}

// «encender» y «apagar» de una válvula vienen de reglas distintas: no se cruzan
// aunque la primera demore. Una regla con otro destino no espera.
func TestEjecucion_MismoDestinoNoSeCruza(t *testing.T) {
	g, act := nodoConActuador(t, Opciones{})
	require.NoError(t, g.AgregarRegla(reglaZona("riego_on", OperadorMenor, 40, orden("{zona}/valvula", "encender"))))
	require.NoError(t, g.AgregarRegla(reglaZona("riego_off", OperadorMayor, 50, orden("{zona}/valvula", "apagar"))))
	require.NoError(t, g.AgregarRegla(reglaZona("aviso", OperadorMayor, 50, orden("alerta", "avisar"))))
	seguir := make(chan struct{})
	act.poner(func() { act.bloqueo["norte/valvula"] = seguir })

	ahora := time.Now()
	ponerReloj(g, ahora)
	require.NoError(t, g.Insertar(humedadNorte, ahora.UnixNano(), 35.0))
	require.Equal(t, "norte/valvula", <-act.entro)
	require.NoError(t, g.Insertar(humedadNorte, ahora.Add(time.Second).UnixNano(), 55.0))
	require.Equal(t, "alerta", <-act.entro, "la alerta no espera a la válvula")
	assert.Never(t, func() bool { return act.intentosEn("norte/valvula") > 1 }, 50*time.Millisecond, 5*time.Millisecond,
		"«apagar» espera a que termine «encender»")

	act.poner(func() { delete(act.bloqueo, "norte/valvula") })
	close(seguir)
	esperarReglas(t, g)
	assert.Equal(t, []string{"alerta avisar", "norte/valvula encender", "norte/valvula apagar"}, act.recibidas())
	assert.Equal(t, int64(0), ultimoEstado(t, g, "swctl/reglas/riego_on/norte/estado"), "se rearma al terminar")
	assert.Equal(t, int64(1), ultimoEstado(t, g, "swctl/reglas/riego_off/norte/estado"))
}

// Vence el plazo: la regla sigue con la alerta. La orden colgada no se repite
// mientras no vuelva, y si al final salió bien no se manda otra vez.
func TestEjecucion_PlazoVencido(t *testing.T) {
	g, act := nodoConActuador(t, Opciones{PlazoAccion: 50 * time.Millisecond})
	require.NoError(t, g.AgregarRegla(reglaZona("riego", OperadorMenor, 40, orden("valvula", "encender"), orden("alerta", "avisar"))))
	seguir := make(chan struct{})
	act.poner(func() { act.bloqueo["valvula"] = seguir })

	insertarEn(t, g, humedadNorte, time.Now(), 35.0)
	assert.Equal(t, []string{"alerta avisar"}, act.recibidas())
	assert.Contains(t, g.ObtenerEstadoMotorReglas().UltimoError, "sin respuesta")
	for range 3 {
		repasar(t, g)
	}
	assert.Equal(t, 1, act.intentosEn("valvula"), "no se acumulan llamadas a un ejecutor colgado")

	close(seguir)
	require.Eventually(t, func() bool { return len(act.recibidas()) == 2 }, 5*time.Second, time.Millisecond)
	ponerPlazo(g, 5*time.Second)
	repasar(t, g)
	assert.Equal(t, 1, act.intentosEn("valvula"), "terminó bien después del plazo: no se repite")
	assert.Equal(t, int64(1), ultimoEstado(t, g, "swctl/reglas/riego/norte/estado"))
	assert.Empty(t, g.motorReglas.destinos, "no quedan turnos tomados")
}

// Una orden que no llega a salir porque el destino sigue ocupado no se envía
// después por su cuenta.
func TestEjecucion_PlazoEsperandoDestino(t *testing.T) {
	g, act := nodoConActuador(t, Opciones{PlazoAccion: 50 * time.Millisecond})
	require.NoError(t, g.AgregarRegla(reglaZona("riego_on", OperadorMenor, 40, orden("valvula", "encender"))))
	require.NoError(t, g.AgregarRegla(reglaZona("riego_off", OperadorMayor, 50, orden("valvula", "apagar"))))
	seguir := make(chan struct{})
	act.poner(func() { act.bloqueo["valvula"] = seguir })
	ahora := time.Now()
	insertarEn(t, g, humedadNorte, ahora, 35.0)
	insertarEn(t, g, humedadNorte, ahora.Add(time.Second), 55.0)
	assert.Contains(t, g.ObtenerEstadoMotorReglas().UltimoError, "siguió ocupado")
	assert.Equal(t, 1, act.intentosEn("valvula"))

	close(seguir)
	ponerPlazo(g, 5*time.Second)
	repasar(t, g)
	assert.Equal(t, []string{"valvula encender", "valvula apagar"}, act.recibidas())
}

func TestEjecucion_PlazoPorDefectoYMuyLargo(t *testing.T) {
	g, _ := nodoConActuador(t, Opciones{})
	assert.Equal(t, 30*time.Second, g.motorReglas.plazo)

	g, act := nodoConActuador(t, Opciones{PlazoAccion: 24 * time.Hour})
	seguir := make(chan struct{})
	act.poner(func() { act.bloqueo["valvula"] = seguir })
	require.NoError(t, g.AgregarRegla(reglaZona("riego", OperadorMenor, 40, orden("valvula", "encender"))))
	require.NoError(t, g.Insertar(humedadNorte, time.Now().UnixNano(), 35.0))
	<-act.entro
	time.Sleep(20 * time.Millisecond)
	assert.Equal(t, 1, g.ObtenerEstadoMotorReglas().AccionesEnCurso, "espera mientras no venza el plazo")
	close(seguir)
	esperarReglas(t, g)
	assert.Equal(t, int64(0), g.ObtenerEstadoMotorReglas().AccionesFallidas)
}

// El repaso detecta lo que cambia sin datos nuevos: quedan menos de 3
// mediciones en la ventana. Corre solo, por tiempo.
func TestEjecucion_RepasoSinDatosNuevos(t *testing.T) {
	original := intervaloRepaso
	intervaloRepaso = 20 * time.Millisecond
	defer func() { intervaloRepaso = original }()
	g, act := nodoConActuador(t, Opciones{})
	regla := reglaZona("pocos", OperadorMenor, 3, orden("alerta", "avisar"))
	regla.Condiciones[0].Agregacion = AgregacionConteo
	ahora := time.Now()
	for i := range 3 {
		insertarEn(t, g, humedadNorte, ahora.Add(time.Duration(i)*time.Minute), 45.0)
	}
	require.NoError(t, g.AgregarRegla(regla))
	esperarReglas(t, g)
	require.Empty(t, act.recibidas())

	ponerReloj(g, ahora.Add(11*time.Minute)) // salió la primera de la ventana
	require.Eventually(t, func() bool { return len(act.recibidas()) == 1 }, 5*time.Second, time.Millisecond)
}

func TestEjecucion_ReglaNuevaSeEvaluaEnseguida(t *testing.T) {
	g, act := nodoConActuador(t, Opciones{})
	insertarEn(t, g, humedadNorte, time.Now(), 35.0)
	require.NoError(t, g.AgregarRegla(reglaZona("riego", OperadorMenor, 40, orden("valvula", "encender"))))
	esperarReglas(t, g)
	assert.Equal(t, []string{"valvula encender"}, act.recibidas())
}

// Cambiar, deshabilitar o eliminar la regla con una acción en curso corta las
// siguientes, y el resultado tardío no queda registrado.
func TestEjecucion_CambioConAccionEnCurso(t *testing.T) {
	cambios := map[string]func(*GestorBorde) error{
		"eliminar":     func(g *GestorBorde) error { return g.EliminarRegla("riego") },
		"deshabilitar": func(g *GestorBorde) error { return g.HabilitarRegla("riego", false) },
		"apagar motor": func(g *GestorBorde) error { return g.HabilitarMotorReglas(false) },
		"cambiar regla": func(g *GestorBorde) error {
			return g.ActualizarRegla(reglaZona("riego", OperadorMenor, 10, orden("otra", "x")))
		},
	}
	for nombre, cambiar := range cambios {
		t.Run(nombre, func(t *testing.T) {
			g, act := nodoConActuador(t, Opciones{})
			seguir := make(chan struct{})
			act.poner(func() { act.bloqueo["valvula"] = seguir })
			require.NoError(t, g.AgregarRegla(reglaZona("riego", OperadorMenor, 40, orden("valvula", "encender"), orden("alerta", "avisar"))))
			require.NoError(t, g.Insertar(humedadNorte, time.Now().UnixNano(), 35.0))
			<-act.entro
			require.NoError(t, cambiar(g))
			close(seguir)
			esperarReglas(t, g)
			repasar(t, g)
			assert.Equal(t, []string{"valvula encender"}, act.recibidas(), "la alerta no sale")
			assert.NotEqual(t, int64(1), ultimoEstado(t, g, "swctl/reglas/riego/norte/estado"))
			if nombre == "apagar motor" {
				require.NoError(t, g.HabilitarMotorReglas(true))
				esperarReglas(t, g)
				assert.Equal(t, []string{"valvula encender", "alerta avisar"}, act.recibidas(), "al encenderlo sigue con lo que faltaba")
			}
		})
	}
}

func TestEjecucion_CambioConReintentoPendiente(t *testing.T) {
	g, act := nodoConActuador(t, Opciones{})
	act.poner(func() { act.fallan["valvula"] = true })
	require.NoError(t, g.AgregarRegla(reglaZona("riego", OperadorMenor, 40, orden("valvula", "encender"))))
	insertarEn(t, g, humedadNorte, time.Now(), 35.0)
	require.NoError(t, g.EliminarRegla("riego"))
	act.poner(func() { act.fallan["valvula"] = false })
	repasar(t, g)
	assert.Empty(t, act.recibidas())
	assert.Equal(t, 0, g.ObtenerEstadoMotorReglas().ReintentosPendientes)
}

// 20. Cerrar no espera a una acción colgada. Al reiniciar se repite lo que no
// terminó, y no lo que sí.
func TestFalencia_20_Resuelta_CierreAcotado(t *testing.T) {
	original := esperaCierreAcciones
	esperaCierreAcciones = 100 * time.Millisecond
	defer func() { esperaCierreAcciones = original }()
	dir := filepath.Join(t.TempDir(), "db")
	g, act := nodoConActuador(t, Opciones{NombreDB: dir})
	seguir := make(chan struct{})
	consulta := make(chan error, 1)
	require.NoError(t, g.RegistrarEjecutor("colgada", func(Accion, *Regla, map[string]interface{}) error {
		act.entro <- "colgada"
		<-seguir
		_, err := g.ConsultarUltimoPunto(humedadNorte, nil, nil)
		consulta <- err
		return nil
	}))
	require.NoError(t, g.AgregarRegla(reglaZona("termina", OperadorMenor, 40, orden("alerta", "avisar"))))
	require.NoError(t, g.AgregarRegla(reglaZona("cuelga", OperadorMenor, 40, Accion{Tipo: "colgada", Destino: "valvula"})))
	require.NoError(t, g.Insertar(humedadNorte, time.Now().UnixNano(), 35.0))
	<-act.entro
	<-act.entro

	inicio := time.Now()
	g.Cerrar()
	assert.Less(t, time.Since(inicio), 5*time.Second)
	close(seguir)
	assert.ErrorIs(t, <-consulta, errNodoCerrado, "un ejecutor que sigue recibe un error")
	g.motorReglas.grupoAcciones.Wait()

	g, act = nodoConActuador(t, Opciones{NombreDB: dir})
	reg := &registroAcciones{}
	require.NoError(t, g.RegistrarEjecutor("colgada", reg.ejecutor))
	repasar(t, g)
	assert.Equal(t, 1, reg.cantidad(), "lo que no terminó se repite")
	assert.Empty(t, act.recibidas(), "lo que terminó, no")
}

// Ejemplo de docs/manejo-reglas.md: un ejecutor de la aplicación que da la
// orden por cumplida recién cuando la válvula informa su estado.
func esperarEstado(g *GestorBorde, serie string, esperado bool, desde time.Time, espera time.Duration) error {
	limite := time.Now().Add(espera)
	for {
		// Un error (serie sin datos todavía) equivale a "aún no informó".
		r, err := g.ConsultarUltimoPunto(serie, nil, nil)
		if err == nil && len(r.Valores) == 1 &&
			r.Tiempos[0] >= desde.UnixNano() && r.Valores[0] == esperado {
			return nil // confirmada
		}
		if time.Now().After(limite) {
			return fmt.Errorf("%s no informó %v en %v", serie, esperado, espera)
		}
		time.Sleep(5 * time.Millisecond) // en la aplicación, un segundo
	}
}

func TestEjecucion_EjecutorConConfirmacion(t *testing.T) {
	g, act := nodoConActuador(t, Opciones{})
	const estado = "n/norte/esp32-1/actuador/riego"
	crearSerieFalencia(t, g, "n/norte/esp32-1/sensor/humedad_suelo", tipos.Real)
	crearSerieFalencia(t, g, estado, tipos.Boolean)
	require.NoError(t, g.Insertar(estado, time.Now().Add(-time.Hour).UnixNano(), true)) // de antes: no sirve
	require.NoError(t, g.RegistrarEjecutor("valvula_confirmada", func(a Accion, r *Regla, v map[string]any) error {
		enviada := time.Now()
		if err := act.ejecutar(a, r, v); err != nil {
			return err
		}
		serie := ResolverPlantilla("+/{zona}/{disp}/actuador/riego", a.Parametros, r, v)
		return esperarEstado(g, serie, a.Parametros["comando"] == "encender", enviada, 50*time.Millisecond)
	}))
	require.NoError(t, g.AgregarRegla(&Regla{
		ID: "riego_on",
		Condiciones: []Condicion{{
			Path: "+/{zona}/{disp}/sensor/humedad_suelo", VentanaT: 10 * time.Minute,
			Operador: OperadorMenor, Valor: 40.0,
		}},
		Acciones: []Accion{{
			Tipo: "valvula_confirmada", Destino: "huerta/{zona}/{disp}/comando/riego",
			Parametros: map[string]string{"comando": "encender"},
		}},
	}))
	const destino = "huerta/norte/esp32-1/comando/riego"

	insertarEn(t, g, "n/norte/esp32-1/sensor/humedad_suelo", time.Now(), 35.0)
	assert.Contains(t, g.ObtenerEstadoMotorReglas().UltimoError, "no informó true")
	repasar(t, g)
	assert.Equal(t, 2, act.intentosEn(destino))

	// La válvula vuelve: informa su estado al recibir la orden.
	for len(act.entro) > 0 {
		<-act.entro
	}
	go func() {
		<-act.entro
		_ = g.Insertar(estado, time.Now().UnixNano(), true)
	}()
	repasar(t, g)
	assert.Equal(t, 0, g.ObtenerEstadoMotorReglas().ReintentosPendientes)
	repasar(t, g)
	assert.Equal(t, 3, act.intentosEn(destino), "confirmada: no se repite")
}

// 9. Con el broker caído la orden falla, no llega sola al reconectar y la
// entrega el reintento.
func TestEjecucion_BrokerCaido(t *testing.T) {
	direccion := direccionLibre(t)
	srv := iniciarBroker(t, direccion)
	host, puerto, err := net.SplitHostPort(direccion)
	require.NoError(t, err)
	cli, err := cliente_mqtt.Conectar(host, puerto)
	require.NoError(t, err)
	defer cli.Desconectar()

	g, _ := nodoConActuador(t, Opciones{})
	require.NoError(t, g.RegistrarEjecutor("mqtt", CrearEjecutorPublicar(cli)))
	require.NoError(t, g.AgregarRegla(reglaZona("riego", OperadorMenor, 40,
		Accion{Tipo: "mqtt", Destino: "huerta/{zona}/valvula", Parametros: map[string]string{"comando": "encender"}})))

	require.NoError(t, srv.Close())
	// Si la conexión se corta en medio de una publicación, Publicar espera su
	// confirmación hasta TimeoutPublicar.
	require.Eventually(t, func() bool { return cli.Publicar("huerta/prueba", "x") != nil },
		cliente_mqtt.TimeoutPublicar+5*time.Second, 5*time.Millisecond)
	insertarEn(t, g, humedadNorte, time.Now(), 35.0)
	assert.Contains(t, g.ObtenerEstadoMotorReglas().UltimoError, "sin conexión")

	srv = iniciarBroker(t, direccion)
	defer srv.Close()
	recibidas := make(chan []byte, 10)
	otro, err := cliente_mqtt.Conectar(host, puerto)
	require.NoError(t, err)
	defer otro.Desconectar()
	require.NoError(t, otro.Suscribir("huerta/#", func(topico string, payload []byte) {
		if topico == "huerta/norte/valvula" {
			recibidas <- payload
		}
	}))
	require.Eventually(t, func() bool { return cli.Publicar("huerta/prueba", "x") == nil }, 20*time.Second, 20*time.Millisecond)
	time.Sleep(100 * time.Millisecond)
	assert.Empty(t, recibidas, "la orden vieja no llega sola al reconectar")

	repasar(t, g)
	select {
	case p := <-recibidas:
		assert.Contains(t, string(p), "encender")
	case <-time.After(5 * time.Second):
		t.Fatal("el reintento no entregó la orden")
	}
	assert.Equal(t, int64(1), ultimoEstado(t, g, "swctl/reglas/riego/norte/estado"))
}
