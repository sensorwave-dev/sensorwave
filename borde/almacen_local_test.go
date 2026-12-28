package borde

// Almacenamiento local: puntos varados, retención efectiva, límite de espacio
// (falencias 47 y N19) y fechas imposibles (53).

import (
	"bytes"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/sensorwave-dev/sensorwave/almacen"
	"github.com/sensorwave-dev/sensorwave/tipos"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// nodoLocal crea un nodo real sin S3. El ciclo de mantenimiento queda en una
// hora: las pruebas lo llaman con EjecutarMantenimiento.
func nodoLocal(t *testing.T, opts Opciones) *GestorBorde {
	t.Helper()
	opts.NombreDB = t.TempDir() + "/nodo"
	opts.Direccion = "localhost"
	if opts.IntervaloMantenimiento == 0 {
		opts.IntervaloMantenimiento = time.Hour
	}
	g, err := Crear(opts)
	require.NoError(t, err)
	t.Cleanup(g.Cerrar)
	return g
}

func serieDe(t *testing.T, g *GestorBorde, path string) tipos.Serie {
	t.Helper()
	g.cache.mu.RLock()
	defer g.cache.mu.RUnlock()
	serie, ok := g.cache.datos[path]
	require.True(t, ok, path)
	return serie
}

// plantarBloques escribe n bloques de 100 bytes, uno por segundo desde inicio.
// Sus datos no se descomprimen: solo cuenta su tamaño.
func plantarBloques(t *testing.T, g *GestorBorde, serie tipos.Serie, inicio time.Time, n int) []int64 {
	t.Helper()
	var tiempos []int64
	for i := range n {
		tiempo := inicio.Add(time.Duration(i) * time.Second).UnixNano()
		plantarBloque(t, g.db, serie.SerieId, tiempo, tiempo, bytes.Repeat([]byte{1}, 100))
		tiempos = append(tiempos, tiempo)
	}
	return tiempos
}

func presentes(t *testing.T, g *GestorBorde, serie tipos.Serie, tiempos []int64) []bool {
	t.Helper()
	var r []bool
	for _, tiempo := range tiempos {
		r = append(r, bloquePresente(t, g.db, serie.SerieId, tiempo, tiempo))
	}
	return r
}

func reglaVentana(id, path string, ventana time.Duration) *Regla {
	return &Regla{
		ID: id, Nombre: id, Logica: LogicaAND, Activa: true,
		Condiciones: []Condicion{{Path: path, VentanaT: ventana, Agregacion: AgregacionPromedio, Operador: OperadorMenor, Valor: 40.0}},
		Acciones:    []Accion{{Tipo: "registrar", Destino: "x"}},
	}
}

// InfoBloques da los tamaños y las secuencias sin los datos, en Pebble y en
// SQLite.
func TestAlmacenLocal_InfoBloques(t *testing.T) {
	for _, motor := range []string{"pebble", "sqlite"} {
		t.Run(motor, func(t *testing.T) {
			g := nodoLocal(t, Opciones{Motor: motor})
			require.NoError(t, g.CrearSerie(serieReal("inv/temp")))
			serie := serieDe(t, g, "inv/temp")
			plantarBloque(t, g.db, serie.SerieId, 10, 20, make([]byte, 7))
			plantarBloque(t, g.db, serie.SerieId, 30, 40, make([]byte, 9))
			infos, err := g.db.InfoBloques(serie.SerieId)
			require.NoError(t, err)
			assert.Equal(t, []almacen.InfoBloque{{Inicio: 10, Fin: 20, Seq: 1, Tamaño: 7}, {Inicio: 30, Fin: 40, Seq: 2, Tamaño: 9}}, infos)
		})
	}
}

// Una serie con TiempoAlmacenamiento 0 es solo local: nunca sube.
func TestAlmacenLocal_SerieSoloLocalNuncaSube(t *testing.T) {
	nube := &s3Falso{}
	g := crearGestorBordeParaTest(t)
	g.clienteS3 = nube
	require.NoError(t, g.CrearSerie(serieReal("inv/local")))
	serie := serieDe(t, g, "inv/local")
	tiempos := plantarBloques(t, g, serie, time.Now().Add(-30*24*time.Hour), 3)

	require.NoError(t, g.migrarPorTiempoAlmacenamiento())
	assert.Zero(t, nube.subidas(g.nodoID+"/"))
	assert.Equal(t, []bool{true, true, true}, presentes(t, g, serie, tiempos))
}

// N19: un bloque no vence antes que la ventana más larga de las reglas, así
// que la regla de 10 minutos ve todos sus puntos aunque la serie guarde 5.
func TestAlmacenLocal_RetencionEfectivaN19(t *testing.T) {
	nube := &s3Falso{}
	g, _ := crearNodoConS3(t, nube, "b")
	serie := serieReal("inv/humedad")
	serie.TamañoBloque = 4
	serie.TiempoAlmacenamiento = int64(5 * time.Minute)
	require.NoError(t, g.CrearSerie(serie))
	require.NoError(t, g.AgregarRegla(reglaVentana("riego", "inv/humedad", 10*time.Minute)))

	ahora := time.Now()
	for i := range 4 { // 9, 8, 7 y 6 minutos atrás: un bloque completo
		require.NoError(t, g.Insertar("inv/humedad", ahora.Add(-time.Duration(9-i)*time.Minute).UnixNano(), 30.0))
	}
	require.Eventually(t, func() bool {
		infos, err := g.db.InfoBloques(serieDe(t, g, "inv/humedad").SerieId)
		return err == nil && len(infos) == 1
	}, enseguida, 10*time.Millisecond)

	// Con 5 minutos habría subido (su último punto tiene 6); con la regla, no.
	require.NoError(t, g.migrarPorTiempoAlmacenamiento())
	assert.Zero(t, nube.subidas(g.nodoID+"/"), "el bloque todavía lo necesita la regla")
	res, err := g.ConsultarRango("inv/humedad", ahora.Add(-10*time.Minute), ahora)
	require.NoError(t, err)
	assert.Len(t, res.Tiempos, 4, "la ventana de la regla ve sus 4 puntos")

	// Sin la regla, vence a los 5 minutos y sube.
	require.NoError(t, g.EliminarRegla("riego"))
	require.NoError(t, g.migrarPorTiempoAlmacenamiento())
	assert.Equal(t, 1, nube.subidas(g.nodoID+"/"))
}

// Los puntos que esperan más que CierreBloqueParcial se compactan en un bloque
// parcial, que sube al vencer. Con un valor negativo, no se cierran.
func TestAlmacenLocal_BloqueParcial(t *testing.T) {
	t.Run("se cierra y sube", func(t *testing.T) {
		g := nodoLocal(t, Opciones{CierreBloqueParcial: 2 * time.Second})
		nube := &s3Falso{}
		g.clienteS3 = nube
		serie := serieReal("inv/co2")
		serie.TiempoAlmacenamiento = 1 // vence enseguida
		require.NoError(t, g.CrearSerie(serie))
		for i := range 3 {
			require.NoError(t, g.Insertar("inv/co2", time.Now().Add(-time.Duration(3-i)*time.Second).UnixNano(), 400.0))
		}
		g.EjecutarMantenimiento()
		infos, err := g.db.InfoBloques(serieDe(t, g, "inv/co2").SerieId)
		require.NoError(t, err)
		assert.Empty(t, infos, "todavía no pasó el plazo")

		time.Sleep(2100 * time.Millisecond)
		g.EjecutarMantenimiento()
		infos, err = g.db.InfoBloques(serieDe(t, g, "inv/co2").SerieId)
		require.NoError(t, err)
		assert.Len(t, infos, 1, "los 3 puntos quedan en un bloque parcial")
		assert.Zero(t, g.contarPuntosIngesta(serieDe(t, g, "inv/co2").SerieId))

		res, err := g.ConsultarRango("inv/co2", time.Now().Add(-time.Minute), time.Now())
		require.NoError(t, err)
		assert.Len(t, res.Tiempos, 3, "el bloque parcial se lee como cualquier otro")

		require.NoError(t, g.migrarPorTiempoAlmacenamiento())
		assert.Equal(t, 1, nube.subidas(g.nodoID+"/"))
	})
	t.Run("desactivado", func(t *testing.T) {
		g := nodoLocal(t, Opciones{CierreBloqueParcial: -1})
		require.NoError(t, g.CrearSerie(serieReal("inv/co2")))
		require.NoError(t, g.Insertar("inv/co2", time.Now().UnixNano(), 400.0))
		time.Sleep(20 * time.Millisecond)
		g.EjecutarMantenimiento()
		infos, err := g.db.InfoBloques(serieDe(t, g, "inv/co2").SerieId)
		require.NoError(t, err)
		assert.Empty(t, infos)
	})
}

// Sin S3, DescartarMasViejo borra del más viejo al más nuevo, sin importar la
// serie, hasta bajar del 90 % del límite.
func TestAlmacenLocal_DescartarMasViejo(t *testing.T) {
	g := nodoLocal(t, Opciones{LimiteAlmacenLocal: 500})
	require.NoError(t, g.CrearSerie(serieReal("inv/a")))
	require.NoError(t, g.CrearSerie(serieReal("inv/b")))
	a, b := serieDe(t, g, "inv/a"), serieDe(t, g, "inv/b")
	base := time.Now().Add(-5 * time.Hour)
	ta := plantarBloques(t, g, a, base, 5)                  // los 5 más viejos
	tb := plantarBloques(t, g, b, base.Add(time.Minute), 5) // los 5 más nuevos

	g.EjecutarMantenimiento()
	// 1000 bytes; el objetivo es 450: se descartan 6 (quedan 400).
	assert.Equal(t, []bool{false, false, false, false, false}, presentes(t, g, a, ta))
	assert.Equal(t, []bool{false, true, true, true, true}, presentes(t, g, b, tb))
	estado := g.EstadoAlmacen()
	assert.Equal(t, int64(6), estado.BloquesDescartados)
	assert.Equal(t, int64(400), estado.BytesLocales)
	assert.Equal(t, "normal", estado.Estado)

	// Por debajo del límite no se descarta nada más.
	g.EjecutarMantenimiento()
	assert.Equal(t, int64(6), g.EstadoAlmacen().BloquesDescartados)
}

// El descarte no toca lo que la ventana de una regla necesita. Si solo queda
// eso, el nodo queda "sobre el límite" y sigue registrando.
func TestAlmacenLocal_DescarteRespetaLasReglas(t *testing.T) {
	g := nodoLocal(t, Opciones{LimiteAlmacenLocal: 250})
	reg := &registroAcciones{}
	require.NoError(t, g.RegistrarEjecutor("registrar", reg.ejecutor))
	require.NoError(t, g.CrearSerie(serieReal("inv/humedad")))
	require.NoError(t, g.AgregarRegla(reglaVentana("riego", "inv/humedad", 10*time.Minute)))
	serie := serieDe(t, g, "inv/humedad")
	viejos := plantarBloques(t, g, serie, time.Now().Add(-time.Hour), 2)
	recientes := plantarBloques(t, g, serie, time.Now().Add(-5*time.Minute), 3)

	g.EjecutarMantenimiento()
	assert.Equal(t, []bool{false, false}, presentes(t, g, serie, viejos))
	assert.Equal(t, []bool{true, true, true}, presentes(t, g, serie, recientes))
	estado := g.EstadoAlmacen()
	assert.Equal(t, "sobre el límite", estado.Estado)
	assert.Equal(t, int64(300), estado.BytesLocales)
	require.NoError(t, g.Insertar("inv/humedad", time.Now().UnixNano(), 30.0), "el nodo sigue registrando")
}

// RechazarNuevos rechaza al superar el límite y vuelve a aceptar al bajar del
// 90 %; entre el 90 % y el límite sigue rechazando.
func TestAlmacenLocal_RechazarNuevos(t *testing.T) {
	g := nodoLocal(t, Opciones{LimiteAlmacenLocal: 500, AlLlenarse: RechazarNuevos})
	require.NoError(t, g.CrearSerie(serieReal("inv/a")))
	serie := serieDe(t, g, "inv/a")
	tiempos := plantarBloques(t, g, serie, time.Now().Add(-5*time.Hour), 6)

	g.EjecutarMantenimiento()
	assert.Equal(t, []bool{true, true, true, true, true, true}, presentes(t, g, serie, tiempos), "no se descarta nada")
	assert.Equal(t, "rechazando mediciones", g.EstadoAlmacen().Estado)
	err := g.Insertar("inv/a", time.Now().UnixNano(), 1.0)
	require.ErrorIs(t, err, ErrAlmacenLleno)
	assert.Equal(t, http.StatusInsufficientStorage, EstadoHTTPError(err))

	require.NoError(t, g.db.BorrarBloque(serie.SerieId, tiempos[0], tiempos[0], seqDeBloque(t, g.db, serie.SerieId, tiempos[0], tiempos[0]))) // 500: entre el 90 % y el límite
	g.EjecutarMantenimiento()
	assert.ErrorIs(t, g.Insertar("inv/a", time.Now().UnixNano(), 1.0), ErrAlmacenLleno)

	require.NoError(t, g.db.BorrarBloque(serie.SerieId, tiempos[1], tiempos[1], seqDeBloque(t, g.db, serie.SerieId, tiempos[1], tiempos[1]))) // 400
	g.EjecutarMantenimiento()
	require.NoError(t, g.Insertar("inv/a", time.Now().UnixNano(), 1.0))
	estado := g.EstadoAlmacen()
	assert.Equal(t, "normal", estado.Estado)
	assert.Equal(t, int64(2), estado.MedicionesRechazadasPorLimite)
	assert.Zero(t, estado.BloquesDescartados)
}

// Con S3, primero se suben antes de tiempo los bloques más viejos de las
// series que suben; las solo locales no suben. Si no alcanza, se descarta.
func TestAlmacenLocal_SubidaAnticipada(t *testing.T) {
	g := nodoLocal(t, Opciones{LimiteAlmacenLocal: 500})
	nube := &s3Falso{}
	g.clienteS3 = nube
	sube := serieReal("inv/riego")
	sube.TiempoAlmacenamiento = int64(7 * 24 * time.Hour)
	require.NoError(t, g.CrearSerie(sube))
	require.NoError(t, g.CrearSerie(serieReal("inv/germinacion")))
	a, b := serieDe(t, g, "inv/riego"), serieDe(t, g, "inv/germinacion")
	base := time.Now().Add(-5 * time.Hour)
	ta := plantarBloques(t, g, a, base, 4)
	tb := plantarBloques(t, g, b, base.Add(time.Minute), 6)

	g.EjecutarMantenimiento()
	// 1000 bytes: suben los 4 de riego (600) y se descartan 2 de germinación (400).
	assert.Equal(t, 4, nube.subidas(g.nodoID+"/"))
	assert.Equal(t, []bool{false, false, false, false}, presentes(t, g, a, ta))
	assert.Equal(t, []bool{false, false, true, true, true, true}, presentes(t, g, b, tb))
	assert.Equal(t, int64(2), g.EstadoAlmacen().BloquesDescartados)
}

// El ciclo de mantenimiento corre aunque no haya S3.
func TestAlmacenLocal_MantenimientoSinS3(t *testing.T) {
	g, err := Crear(Opciones{
		NombreDB: t.TempDir() + "/nodo", Direccion: "localhost",
		LimiteAlmacenLocal: 150, IntervaloMantenimiento: 20 * time.Millisecond,
	})
	require.NoError(t, err)
	t.Cleanup(g.Cerrar)
	require.NoError(t, g.CrearSerie(serieReal("inv/a")))
	plantarBloques(t, g, serieDe(t, g, "inv/a"), time.Now().Add(-time.Hour), 3)
	require.Eventually(t, func() bool { return g.EstadoAlmacen().BloquesDescartados == 2 }, enseguida, 10*time.Millisecond)
}

// 53: se rechazan 1970, milisegundos, segundos, negativos y el futuro lejano.
func TestAlmacenLocal_FechasImposibles(t *testing.T) {
	g := nodoLocal(t, Opciones{})
	require.NoError(t, g.CrearSerie(serieReal("inv/temp")))
	ahora := time.Now()
	invalidos := map[string]int64{
		"1970":             1000,
		"milisegundos":     ahora.UnixMilli(),
		"segundos":         ahora.Unix(),
		"negativo":         -5,
		"una hora después": ahora.Add(time.Hour).UnixNano(),
		"2019":             time.Date(2019, 12, 31, 0, 0, 0, 0, time.UTC).UnixNano(),
	}
	for nombre, tiempo := range invalidos {
		err := g.Insertar("inv/temp", tiempo, 1.0)
		require.ErrorIs(t, err, errTiempoFueraDeRango, nombre)
		assert.Equal(t, http.StatusBadRequest, EstadoHTTPError(err), nombre)
	}
	assert.Contains(t, g.Insertar("inv/temp", ahora.UnixMilli(), 1.0).Error(), "milisegundos")

	require.NoError(t, g.Insertar("inv/temp", ahora.UnixNano(), 1.0))
	require.NoError(t, g.Insertar("inv/temp", ahora.Add(5*time.Minute).UnixNano(), 1.0), "dentro de la tolerancia")
	require.NoError(t, g.Insertar("inv/temp", time.Date(2021, 1, 1, 0, 0, 0, 0, time.UTC).UnixNano(), 1.0), "datos viejos válidos")
	estado := g.EstadoAlmacen()
	assert.Equal(t, int64(len(invalidos)+1), estado.MedicionesFueraDeRango)
	assert.True(t, estado.RelojSincronizado)

	// Por REST, 400.
	cuerpo := `{"path":"inv/temp","valor":1,"marca_tiempo":` + strconv.FormatInt(ahora.UnixMilli(), 10) + `}`
	rec := httptest.NewRecorder()
	HandlerInsertar(g)(rec, httptest.NewRequest(http.MethodPost, "/api/insertar", strings.NewReader(cuerpo)))
	assert.Equal(t, http.StatusBadRequest, rec.Code)
}

// Las opciones de fechas se pueden cambiar, pero no a valores imposibles.
func TestAlmacenLocal_OpcionesDeFechas(t *testing.T) {
	g := nodoLocal(t, Opciones{
		TiempoMinimoValido: time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC),
		ToleranciaFuturo:   2 * time.Hour,
	})
	require.NoError(t, g.CrearSerie(serieReal("inv/temp")))
	assert.ErrorIs(t, g.Insertar("inv/temp", time.Date(2024, 6, 1, 0, 0, 0, 0, time.UTC).UnixNano(), 1.0), errTiempoFueraDeRango)
	require.NoError(t, g.Insertar("inv/temp", time.Now().Add(time.Hour).UnixNano(), 1.0))

	malas := []Opciones{
		{TiempoMinimoValido: time.Date(1969, 1, 1, 0, 0, 0, 0, time.UTC)},
		{ToleranciaFuturo: -time.Second},
		{LimiteAlmacenLocal: -1},
		{AlLlenarse: PoliticaLlenado(7)},
	}
	for _, opts := range malas {
		opts.NombreDB, opts.Direccion = t.TempDir()+"/nodo", "localhost"
		_, err := Crear(opts)
		assert.Error(t, err, "%+v", opts)
	}
}

// Un reloj del nodo anterior al mínimo se informa en el estado.
func TestAlmacenLocal_RelojSinSincronizar(t *testing.T) {
	g := crearGestorBordeParaTest(t)
	g.local.tiempoMinimo = time.Now().Add(time.Hour).UnixNano()
	assert.False(t, g.EstadoAlmacen().RelojSincronizado)
	require.NoError(t, g.CrearSerie(serieReal("inv/temp")))
	err := g.Insertar("inv/temp", time.Now().UnixNano(), 1.0)
	assert.True(t, errors.Is(err, errTiempoFueraDeRango), "con el reloj atrasado, también se rechaza la hora del nodo")
}

// Un nodo en una carpeta con caracteres especiales conserva su identidad y sus
// datos al reiniciar, igual con los dos motores (N28).
func TestAlmacenLocal_RutaConCaracteresEspeciales(t *testing.T) {
	for _, motor := range []string{"pebble", "sqlite"} {
		t.Run(motor, func(t *testing.T) {
			raiz := t.TempDir()
			abrir := func(carpeta string) *GestorBorde {
				g, err := Crear(Opciones{Motor: motor, NombreDB: raiz + "/Proyectos C#/" + carpeta, Direccion: "localhost", IntervaloMantenimiento: time.Hour})
				require.NoError(t, err)
				return g
			}
			g := abrir("invernadero #1")
			require.NoError(t, g.CrearSerie(serieReal("norte/temp")))
			ahora := time.Now()
			require.NoError(t, g.Insertar("norte/temp", ahora.UnixNano(), 24.5))
			id := g.nodoID
			g.Cerrar()

			otro := abrir("invernadero #2")
			assert.NotEqual(t, id, otro.nodoID, "es otro nodo")
			otro.Cerrar()

			g = abrir("invernadero #1")
			defer g.Cerrar()
			assert.Equal(t, id, g.nodoID)
			res, err := g.ConsultarRango("norte/temp", ahora.Add(-time.Minute), ahora.Add(time.Minute))
			require.NoError(t, err)
			assert.Len(t, res.Tiempos, 1)
		})
	}
}
