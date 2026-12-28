// Package pebble implementa almacen.Almacen sobre Pebble.
// Las claves son las que el borde ya escribía: un directorio existente se lee igual.
package pebble

import (
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"

	pebbledb "github.com/cockroachdb/pebble"

	"github.com/sensorwave-dev/sensorwave/almacen"
)

const (
	claveNodoID      = "metadatos/nodo_id"
	claveTagsNodo    = "metadatos/tags"
	claveContador    = "metadatos/contador"
	claveEstadoMotor = "metadatos/motor_reglas"
	claveSecuencia   = "metadatos/secuencia_bloques"
	prefijoSeries    = "series/"
	cotaSeries       = "series0"
	prefijoReglas    = "reglas/"
	cotaReglas       = "reglas0"
	prefijoPend      = "pendientes/eliminar/"
	cotaPend         = "pendientes/eliminar0"
)

type motor struct {
	db *pebbledb.DB

	// muSeq protege seq, la última secuencia de bloque asignada (N20).
	muSeq sync.Mutex
	seq   int64
}

// Abrir abre o crea un directorio Pebble.
func Abrir(ruta string) (almacen.Almacen, error) {
	return abrir(ruta, &pebbledb.Options{})
}

func abrir(ruta string, opciones *pebbledb.Options) (almacen.Almacen, error) {
	db, err := pebbledb.Open(ruta, opciones)
	if err != nil {
		return nil, err
	}
	m := &motor{db: db}
	valor, ok, err := m.obtener([]byte(claveSecuencia))
	if err == nil && ok {
		m.seq, err = strconv.ParseInt(string(valor), 10, 64)
	}
	if err != nil {
		db.Close()
		return nil, fmt.Errorf("secuencia de bloques: %w", err)
	}
	return m, nil
}

func (m *motor) AgregarPunto(p almacen.Punto, forzar bool) (bool, error) {
	clave := claveIngesta(p.SerieID, p.Tiempo)
	nuevo := true
	_, cierre, err := m.db.Get(clave)
	switch {
	case err == nil:
		nuevo = false
		cierre.Close()
	case !errors.Is(err, pebbledb.ErrNotFound):
		return false, err
	}
	modo := pebbledb.Sync
	if !forzar {
		modo = pebbledb.NoSync
	}
	if err := m.db.Set(clave, p.Datos, modo); err != nil {
		return false, err
	}
	return nuevo, nil
}

// Sincronizar agrega al WAL un registro sin datos y lo fuerza al disco, y con
// él todo lo anterior.
func (m *motor) Sincronizar() error {
	return m.db.LogData(nil, pebbledb.Sync)
}

func (m *motor) PuntosIngestaAntiguos(serieID, n int) ([]almacen.Punto, error) {
	if n <= 0 {
		return nil, nil
	}
	desde, hasta := cotaIngesta(serieID)
	var puntos []almacen.Punto
	err := m.recorrer(desde, hasta, func(clave, valor []byte) error {
		if len(puntos) >= n {
			return errCorte
		}
		tiempo, ok := tiempoDeClaveIngesta(string(clave))
		if !ok {
			return nil
		}
		puntos = append(puntos, almacen.Punto{
			SerieID: serieID,
			Tiempo:  tiempo,
			Datos:   slices.Clone(valor),
		})
		return nil
	})
	if err != nil {
		return nil, err
	}
	return puntos, nil
}

func (m *motor) PuntosEnRango(serieID int, desdeT, hastaT int64) ([]almacen.Punto, error) {
	if desdeT > hastaT {
		return nil, nil
	}
	desde := claveIngesta(serieID, desdeT)
	hasta := append(claveIngesta(serieID, hastaT), '~')
	var puntos []almacen.Punto
	err := m.recorrer(desde, hasta, func(clave, valor []byte) error {
		tiempo, ok := tiempoDeClaveIngesta(string(clave))
		if !ok {
			return nil
		}
		puntos = append(puntos, almacen.Punto{
			SerieID: serieID,
			Tiempo:  tiempo,
			Datos:   slices.Clone(valor),
		})
		return nil
	})
	if err != nil {
		return nil, err
	}
	return puntos, nil
}

func (m *motor) UltimoPunto(serieID int) (almacen.Punto, bool, error) {
	desde, hasta := cotaIngesta(serieID)
	iter, err := m.db.NewIter(&pebbledb.IterOptions{
		LowerBound: desde,
		UpperBound: hasta,
	})
	if err != nil {
		return almacen.Punto{}, false, err
	}
	defer iter.Close()
	if !iter.Last() {
		return almacen.Punto{}, false, iter.Error()
	}
	tiempo, ok := tiempoDeClaveIngesta(string(iter.Key()))
	if !ok {
		return almacen.Punto{}, false, nil
	}
	return almacen.Punto{
		SerieID: serieID,
		Tiempo:  tiempo,
		Datos:   slices.Clone(iter.Value()),
	}, true, nil
}

func (m *motor) CerrarBloque(b almacen.Bloque, tiempos []int64) (int64, error) {
	batch := m.db.NewBatch()
	defer batch.Close()
	var seq int64
	if len(b.Datos) > 0 {
		// La secuencia y el bloque se escriben en el mismo batch.
		m.muSeq.Lock()
		defer m.muSeq.Unlock()
		seq = m.seq + 1
		if err := batch.Set(claveDatos(b.SerieID, b.Inicio, b.Fin, seq), b.Datos, nil); err != nil {
			return 0, err
		}
		if err := batch.Set([]byte(claveSecuencia), strconv.AppendInt(nil, seq, 10), nil); err != nil {
			return 0, err
		}
	}
	for _, tiempo := range tiempos {
		if err := batch.Delete(claveIngesta(b.SerieID, tiempo), nil); err != nil {
			return 0, err
		}
	}
	if err := m.db.Apply(batch, pebbledb.Sync); err != nil {
		return 0, err
	}
	if seq > 0 {
		m.seq = seq
	}
	return seq, nil
}

func (m *motor) BloquesEnRango(serieID int, desdeT, hastaT int64) (almacen.IterBloques, error) {
	if desdeT > hastaT {
		return almacen.NuevosBloques(nil), nil
	}
	// Las claves están ordenadas por inicio: no se recorren los bloques que
	// empiezan después del rango (43).
	desde, _ := cotaDatos(serieID)
	hasta := cotaDatosHasta(serieID, hastaT)
	var bloques []almacen.Bloque
	err := m.recorrer(desde, hasta, func(clave, valor []byte) error {
		inicio, fin, seq, ok := parseClaveDatos(string(clave))
		if !ok {
			return nil
		}
		if fin < desdeT || inicio > hastaT {
			return nil
		}
		bloques = append(bloques, almacen.Bloque{
			SerieID: serieID,
			Inicio:  inicio,
			Fin:     fin,
			Seq:     seq,
			Datos:   slices.Clone(valor),
		})
		return nil
	})
	if err != nil {
		return nil, err
	}
	return almacen.NuevosBloques(bloques), nil
}

func (m *motor) InfoBloques(serieID int) ([]almacen.InfoBloque, error) {
	desde, hasta := cotaDatos(serieID)
	var infos []almacen.InfoBloque
	err := m.recorrer(desde, hasta, func(clave, valor []byte) error {
		inicio, fin, seq, ok := parseClaveDatos(string(clave))
		if ok {
			infos = append(infos, almacen.InfoBloque{Inicio: inicio, Fin: fin, Seq: seq, Tamaño: int64(len(valor))})
		}
		return nil
	})
	return infos, err
}

func (m *motor) ObtenerBloque(serieID int, inicio, fin, seq int64) ([]byte, bool, error) {
	return m.obtener(claveDatos(serieID, inicio, fin, seq))
}

func (m *motor) BorrarBloque(serieID int, inicio, fin, seq int64) error {
	return m.db.Delete(claveDatos(serieID, inicio, fin, seq), pebbledb.Sync)
}

func (m *motor) BorrarDatosDeSerie(serieID int) error {
	batch := m.db.NewBatch()
	defer batch.Close()
	if err := borrarRangosDeSerie(batch, serieID); err != nil {
		return err
	}
	return m.db.Apply(batch, pebbledb.Sync)
}

func (m *motor) GuardarSerie(path string, valor []byte) error {
	return m.db.Set(claveSerie(path), valor, pebbledb.Sync)
}

func (m *motor) ObtenerSerie(path string) ([]byte, bool, error) {
	return m.obtener(claveSerie(path))
}

func (m *motor) ListarSeries() (almacen.IterClave, error) {
	return m.listarPrefijo(prefijoSeries, cotaSeries, prefijoSeries)
}

func (m *motor) BorrarSerie(path string, serieID int) error {
	batch := m.db.NewBatch()
	defer batch.Close()
	if err := borrarRangosDeSerie(batch, serieID); err != nil {
		return err
	}
	if err := batch.Delete(claveSerie(path), nil); err != nil {
		return err
	}
	return m.db.Apply(batch, pebbledb.Sync)
}

func (m *motor) GuardarRegla(id string, valor []byte) error {
	return m.db.Set(claveRegla(id), valor, pebbledb.Sync)
}

func (m *motor) ObtenerRegla(id string) ([]byte, bool, error) {
	return m.obtener(claveRegla(id))
}

func (m *motor) ListarReglas() (almacen.IterClave, error) {
	return m.listarPrefijo(prefijoReglas, cotaReglas, prefijoReglas)
}

func (m *motor) BorrarRegla(id string) error {
	return m.db.Delete(claveRegla(id), pebbledb.Sync)
}

func (m *motor) GuardarNodoID(id string) error {
	return m.db.Set([]byte(claveNodoID), []byte(id), pebbledb.Sync)
}

func (m *motor) ObtenerNodoID() (string, bool, error) {
	valor, ok, err := m.obtener([]byte(claveNodoID))
	if err != nil || !ok {
		return "", ok, err
	}
	return string(valor), true, nil
}

func (m *motor) GuardarTagsNodo(valor []byte) error {
	if valor == nil {
		return m.db.Delete([]byte(claveTagsNodo), pebbledb.Sync)
	}
	return m.db.Set([]byte(claveTagsNodo), valor, pebbledb.Sync)
}

func (m *motor) ObtenerTagsNodo() ([]byte, bool, error) {
	return m.obtener([]byte(claveTagsNodo))
}

func (m *motor) GuardarContador(valor []byte) error {
	return m.db.Set([]byte(claveContador), valor, pebbledb.Sync)
}

func (m *motor) ObtenerContador() ([]byte, bool, error) {
	return m.obtener([]byte(claveContador))
}

func (m *motor) GuardarEstadoMotor(valor []byte) error {
	return m.db.Set([]byte(claveEstadoMotor), valor, pebbledb.Sync)
}

func (m *motor) ObtenerEstadoMotor() ([]byte, bool, error) {
	return m.obtener([]byte(claveEstadoMotor))
}

func (m *motor) GuardarPendiente(serieID int, valor []byte) error {
	return m.db.Set(clavePendiente(serieID), valor, pebbledb.Sync)
}

func (m *motor) ListarPendientes() (almacen.IterPendiente, error) {
	var ids []int
	var vals [][]byte
	err := m.recorrer([]byte(prefijoPend), []byte(cotaPend), func(clave, valor []byte) error {
		id, ok := serieDeClavePendiente(string(clave))
		if !ok {
			return nil
		}
		ids = append(ids, id)
		vals = append(vals, slices.Clone(valor))
		return nil
	})
	if err != nil {
		return nil, err
	}
	return almacen.NuevosPendientes(ids, vals), nil
}

func (m *motor) BorrarPendiente(serieID int) error {
	return m.db.Delete(clavePendiente(serieID), pebbledb.Sync)
}

func (m *motor) Cerrar() error {
	return m.db.Close()
}

func (m *motor) obtener(clave []byte) ([]byte, bool, error) {
	valor, closer, err := m.db.Get(clave)
	if err != nil {
		if errors.Is(err, pebbledb.ErrNotFound) {
			return nil, false, nil
		}
		return nil, false, err
	}
	defer closer.Close()
	return slices.Clone(valor), true, nil
}

// borrarRangosDeSerie borra la ingesta y los bloques de la serie con dos
// DeleteRange, sin listar sus claves (46).
func borrarRangosDeSerie(batch *pebbledb.Batch, serieID int) error {
	desde, hasta := cotaIngesta(serieID)
	if err := batch.DeleteRange(desde, hasta, nil); err != nil {
		return err
	}
	desde, hasta = cotaDatos(serieID)
	return batch.DeleteRange(desde, hasta, nil)
}

func (m *motor) listarPrefijo(desde, hasta, prefijo string) (almacen.IterClave, error) {
	var claves []string
	var vals [][]byte
	err := m.recorrer([]byte(desde), []byte(hasta), func(clave, valor []byte) error {
		nombre, ok := strings.CutPrefix(string(clave), prefijo)
		if !ok || nombre == "" {
			return nil
		}
		claves = append(claves, nombre)
		vals = append(vals, slices.Clone(valor))
		return nil
	})
	if err != nil {
		return nil, err
	}
	return almacen.NuevasClaves(claves, vals), nil
}

// errCorte corta un recorrido cuando ya se juntaron los puntos pedidos.
var errCorte = errStop{}

type errStop struct{}

func (errStop) Error() string { return "corte" }

func (m *motor) recorrer(desde, hasta []byte, fn func(clave, valor []byte) error) error {
	iter, err := m.db.NewIter(&pebbledb.IterOptions{
		LowerBound: desde,
		UpperBound: hasta,
	})
	if err != nil {
		return err
	}
	defer iter.Close()
	for iter.First(); iter.Valid(); iter.Next() {
		if err := fn(iter.Key(), iter.Value()); err != nil {
			if errors.Is(err, errCorte) {
				return nil
			}
			return err
		}
	}
	return iter.Error()
}
