package sqlite

import (
	"database/sql"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/sensorwave-dev/sensorwave/almacen"
	"github.com/stretchr/testify/require"
)

func TestCerrarBloque_PuntoIntermedioPermanece(t *testing.T) {
	db, err := Abrir(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { db.Cerrar() })

	for _, tiempo := range []int64{10, 30, 50} {
		_, err := db.AgregarPunto(almacen.Punto{
			SerieID: 1,
			Tiempo:  tiempo,
			Datos:   []byte{byte(tiempo)},
		}, true)
		require.NoError(t, err)
	}

	antiguos, err := db.PuntosIngestaAntiguos(1, 2)
	require.NoError(t, err)
	require.Len(t, antiguos, 2)
	tiempos := []int64{antiguos[0].Tiempo, antiguos[1].Tiempo}
	require.Equal(t, []int64{10, 30}, tiempos)

	_, err = db.AgregarPunto(almacen.Punto{
		SerieID: 1,
		Tiempo:  20,
		Datos:   []byte("medio"),
	}, true)
	require.NoError(t, err)

	_, err = db.CerrarBloque(almacen.Bloque{
		SerieID: 1,
		Inicio:  10,
		Fin:     30,
		Datos:   []byte("bloque"),
	}, tiempos)
	require.NoError(t, err)

	quedan, err := db.PuntosEnRango(1, math.MinInt64, math.MaxInt64)
	require.NoError(t, err)
	require.Len(t, quedan, 2)
	require.Equal(t, int64(20), quedan[0].Tiempo)
	require.Equal(t, []byte("medio"), quedan[0].Datos)
	require.Equal(t, int64(50), quedan[1].Tiempo)

	iter, err := db.BloquesEnRango(1, 10, 30)
	require.NoError(t, err)
	defer iter.Close()
	require.True(t, iter.Siguiente())
	bloque := iter.Bloque()
	require.Equal(t, int64(10), bloque.Inicio)
	require.Equal(t, int64(30), bloque.Fin)
	require.Equal(t, []byte("bloque"), bloque.Datos)
	require.False(t, iter.Siguiente())
}

// Una base con la tabla de bloques anterior a N20 (sin secuencia) no se
// migra: Abrir falla con un mensaje que dice qué hacer.
func TestAbrir_FormatoAnteriorDeBloques(t *testing.T) {
	ruta := t.TempDir()
	viejo, err := sql.Open("sqlite", "file:"+filepath.Join(ruta, nombreArchivo))
	require.NoError(t, err)
	_, err = viejo.Exec(`CREATE TABLE bloques (
	serie_id INTEGER NOT NULL,
	inicio INTEGER NOT NULL,
	fin INTEGER NOT NULL,
	datos BLOB NOT NULL,
	PRIMARY KEY (serie_id, inicio, fin)
)`)
	require.NoError(t, err)
	require.NoError(t, viejo.Close())

	_, err = Abrir(ruta)
	require.ErrorContains(t, err, "formato anterior")
}

// rutasEspeciales tienen caracteres con significado propio en una dirección
// "file:" (N28), en la última carpeta o en una de arriba.
var rutasEspeciales = []string{
	"nodo",
	"nodo #1",
	"nodo?1",
	"nodo%41",
	"humedad 50%",
	"zona norte ñ&a=b",
	"Proyectos C#/invernadero/datos",
	"50%25/que?/datos",
}

func guardarPunto(t *testing.T, ruta string, dato string) {
	t.Helper()
	db, err := Abrir(ruta)
	require.NoError(t, err)
	_, err = db.AgregarPunto(almacen.Punto{SerieID: 1, Tiempo: 10, Datos: []byte(dato)}, true)
	require.NoError(t, err)
	require.NoError(t, db.Cerrar())
}

func leerPunto(t *testing.T, ruta string) string {
	t.Helper()
	db, err := Abrir(ruta)
	require.NoError(t, err)
	defer db.Cerrar()
	puntos, err := db.PuntosEnRango(1, 0, 100)
	require.NoError(t, err)
	require.Len(t, puntos, 1)
	return string(puntos[0].Datos)
}

func archivosEn(t *testing.T, raiz string) []string {
	t.Helper()
	var archivos []string
	require.NoError(t, filepath.WalkDir(raiz, func(p string, d fs.DirEntry, err error) error {
		if err == nil && !d.IsDir() {
			relativo, _ := filepath.Rel(raiz, p)
			archivos = append(archivos, relativo)
		}
		return err
	}))
	return archivos
}

// La base queda siempre en <ruta>/sensorwave.db, con cualquier nombre de
// carpeta y con rutas absolutas o relativas.
func TestAbrir_RutasConCaracteresEspeciales(t *testing.T) {
	for _, ruta := range rutasEspeciales {
		t.Run("absoluta "+ruta, func(t *testing.T) {
			raiz := t.TempDir()
			guardarPunto(t, filepath.Join(raiz, ruta), "24.5")
			require.Equal(t, []string{filepath.Join(ruta, nombreArchivo)}, archivosEn(t, raiz))
			require.Equal(t, "24.5", leerPunto(t, filepath.Join(raiz, ruta)))
		})
		t.Run("relativa "+ruta, func(t *testing.T) {
			raiz := t.TempDir()
			t.Chdir(raiz)
			guardarPunto(t, ruta, "24.5")
			require.Equal(t, []string{filepath.Join(ruta, nombreArchivo)}, archivosEn(t, raiz))
			require.Equal(t, "24.5", leerPunto(t, ruta))
		})
	}
}

// Dos rutas parecidas son dos bases distintas.
func TestAbrir_RutasParecidasNoCompartenDatos(t *testing.T) {
	for _, par := range [][2]string{{"nodo #1", "nodo #2"}, {"nodoA", "nodo%41"}, {"nodo?1", "nodo?2"}} {
		t.Run(par[0]+" y "+par[1], func(t *testing.T) {
			raiz := t.TempDir()
			guardarPunto(t, filepath.Join(raiz, par[0]), "norte")
			guardarPunto(t, filepath.Join(raiz, par[1]), "sur")
			require.Equal(t, "norte", leerPunto(t, filepath.Join(raiz, par[0])))
			require.Equal(t, "sur", leerPunto(t, filepath.Join(raiz, par[1])))
		})
	}
}

// 44: solo el punto sin forzar se escribe en NORMAL; después la conexión
// vuelve a FULL, también si la escritura falla. No simula un corte de luz.
func TestAgregarPunto_VuelveAFull(t *testing.T) {
	db, err := Abrir(t.TempDir())
	require.NoError(t, err)
	defer db.Cerrar()
	m := db.(*motor)

	// Un disparador guarda el modo que ve cada INSERT.
	_, err = m.db.Exec(`CREATE TABLE modos (modo INTEGER);
		CREATE TRIGGER anotar AFTER INSERT ON ingesta BEGIN
			INSERT INTO modos SELECT synchronous FROM pragma_synchronous;
		END`)
	require.NoError(t, err)

	modoActual := func() (modo int) {
		require.NoError(t, m.db.QueryRow(`PRAGMA synchronous`).Scan(&modo))
		return modo
	}
	for i, forzar := range []bool{true, false, true, false} {
		_, err := db.AgregarPunto(almacen.Punto{SerieID: 1, Tiempo: int64(i), Datos: []byte{1}}, forzar)
		require.NoError(t, err)
		require.Equal(t, 2, modoActual(), "FULL después de cada punto")
	}
	filas, err := m.db.Query(`SELECT modo FROM modos ORDER BY rowid`)
	require.NoError(t, err)
	var modos []int
	for filas.Next() {
		var modo int
		require.NoError(t, filas.Scan(&modo))
		modos = append(modos, modo)
	}
	require.NoError(t, filas.Close())
	require.Equal(t, []int{2, 1, 2, 1}, modos)

	_, err = m.db.Exec(`DROP TRIGGER anotar; DROP TABLE ingesta; CREATE VIEW ingesta AS SELECT 1 AS serie_id, 1 AS tiempo, 1 AS datos`)
	require.NoError(t, err)
	_, err = db.AgregarPunto(almacen.Punto{SerieID: 1, Tiempo: 9, Datos: []byte{1}}, false)
	require.Error(t, err)
	require.Equal(t, 2, modoActual(), "FULL después de un error")
}

// Sincronizar escribe una transacción, y en FULL: sin escribir nada, SQLite no
// forzaría el WAL.
func TestSincronizar_EscribeEnFull(t *testing.T) {
	ruta := t.TempDir()
	db, err := Abrir(ruta)
	require.NoError(t, err)
	defer db.Cerrar()
	wal := func() int64 {
		info, err := os.Stat(filepath.Join(ruta, nombreArchivo+"-wal"))
		require.NoError(t, err)
		return info.Size()
	}
	_, err = db.AgregarPunto(almacen.Punto{SerieID: 1, Tiempo: 1, Datos: []byte{1}}, false)
	require.NoError(t, err)
	for range 2 {
		antes := wal()
		require.NoError(t, db.Sincronizar())
		require.Greater(t, wal(), antes)
	}
	var modo int
	require.NoError(t, db.(*motor).db.QueryRow(`PRAGMA synchronous`).Scan(&modo))
	require.Equal(t, 2, modo)
}
