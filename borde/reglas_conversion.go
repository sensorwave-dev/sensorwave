package borde

import (
	"encoding/json"
	"fmt"
	"maps"
	"sort"
	"time"

	"github.com/sensorwave-dev/sensorwave/tipos"
)

// ReglaATipos convierte una regla del motor a su forma serializable, la misma
// que publica el catálogo del nodo en S3 y que viaja en los comandos remotos.
func ReglaATipos(regla *Regla) tipos.Regla {
	r := tipos.Regla{
		ID:          regla.ID,
		Nombre:      regla.Nombre,
		Activa:      regla.Activa,
		Logica:      string(regla.Logica),
		Condiciones: condicionesATipos(regla.Condiciones),
		Acciones:    accionesATipos(regla.Acciones),
	}
	// Los optativos quedan en nil si no se usan, para que no salgan en el JSON.
	if len(regla.Recuperacion) > 0 {
		r.Recuperacion = condicionesATipos(regla.Recuperacion)
		r.LogicaRecuperacion = string(regla.LogicaRecuperacion)
	}
	if len(regla.AccionesRecuperacion) > 0 {
		r.AccionesRecuperacion = accionesATipos(regla.AccionesRecuperacion)
	}
	if len(regla.AccionesSinDatos) > 0 {
		r.AccionesSinDatos = accionesATipos(regla.AccionesSinDatos)
	}
	return r
}

func condicionesATipos(origen []Condicion) []tipos.Condicion {
	condiciones := make([]tipos.Condicion, 0, len(origen))
	for _, c := range origen {
		condiciones = append(condiciones, tipos.Condicion{
			Path:          c.Path,
			VentanaT:      c.VentanaT.String(),
			Agregacion:    string(c.Agregacion),
			Operador:      string(c.Operador),
			Valor:         c.Valor,
			AgregarSeries: c.AgregarSeries,
		})
	}
	return condiciones
}

func accionesATipos(origen []Accion) []tipos.Accion {
	acciones := make([]tipos.Accion, 0, len(origen))
	for _, a := range origen {
		acciones = append(acciones, tipos.Accion{Tipo: a.Tipo, Destino: a.Destino, Parametros: maps.Clone(a.Parametros)})
	}
	return acciones
}

// ReglaDesdeTipos es la inversa de ReglaATipos. La ventana se lee con
// time.ParseDuration; una ventana vacía es cero (la validación la rechaza). Un
// número JSON (json.Number) se convierte a int64 si es entero y a float64 si
// no. La regla no se valida aquí: lo hacen AgregarRegla y ActualizarRegla.
func ReglaDesdeTipos(regla tipos.Regla) (*Regla, error) {
	condiciones, err := condicionesDesdeTipos(regla.Condiciones, "condición")
	if err != nil {
		return nil, err
	}
	recuperacion, err := condicionesDesdeTipos(regla.Recuperacion, "condición de recuperación")
	if err != nil {
		return nil, err
	}
	return &Regla{
		ID:                   regla.ID,
		Nombre:               regla.Nombre,
		Condiciones:          condiciones,
		Acciones:             accionesDesdeTipos(regla.Acciones),
		Logica:               TipoLogica(regla.Logica),
		Activa:               regla.Activa,
		Recuperacion:         recuperacion,
		LogicaRecuperacion:   TipoLogica(regla.LogicaRecuperacion),
		AccionesRecuperacion: accionesDesdeTipos(regla.AccionesRecuperacion),
		AccionesSinDatos:     accionesDesdeTipos(regla.AccionesSinDatos),
	}, nil
}

func condicionesDesdeTipos(origen []tipos.Condicion, nombre string) ([]Condicion, error) {
	var condiciones []Condicion
	for i, c := range origen {
		var ventana time.Duration
		if c.VentanaT != "" {
			d, err := time.ParseDuration(c.VentanaT)
			if err != nil {
				return nil, errorValidacion{fmt.Sprintf("%s %d: ventana inválida %q: %v", nombre, i+1, c.VentanaT, err)}
			}
			ventana = d
		}
		valor := c.Valor
		if numero, ok := valor.(json.Number); ok {
			if entero, err := numero.Int64(); err == nil {
				valor = entero
			} else if real, err := numero.Float64(); err == nil {
				valor = real
			} else {
				return nil, errorValidacion{fmt.Sprintf("%s %d: valor numérico inválido %q", nombre, i+1, numero)}
			}
		}
		condiciones = append(condiciones, Condicion{
			Path:          c.Path,
			VentanaT:      ventana,
			Agregacion:    tipos.TipoAgregacion(c.Agregacion),
			Operador:      TipoOperador(c.Operador),
			Valor:         valor,
			AgregarSeries: c.AgregarSeries,
		})
	}
	return condiciones, nil
}

func accionesDesdeTipos(origen []tipos.Accion) []Accion {
	var acciones []Accion
	for _, a := range origen {
		acciones = append(acciones, Accion{Tipo: a.Tipo, Destino: a.Destino, Parametros: maps.Clone(a.Parametros)})
	}
	return acciones
}

// Catalogo devuelve el catálogo del nodo: series, tags y reglas, ordenadas por
// ID. Es lo que se sube a S3 y lo que el nodo devuelve al despachador después
// de un comando remoto. Actualizado es la hora del nodo al armarlo: el
// despachador la usa para no reemplazar un catálogo por otro más viejo.
func (me *GestorBorde) Catalogo() tipos.Nodo {
	me.cache.mu.RLock()
	series := make(map[string]tipos.Serie, len(me.cache.datos))
	for k, v := range me.cache.datos {
		series[k] = v
	}
	me.cache.mu.RUnlock()

	reglasMap := me.motorReglas.ListarReglas()
	reglas := make([]tipos.Regla, 0, len(reglasMap))
	for _, regla := range reglasMap {
		reglas = append(reglas, ReglaATipos(regla))
	}
	sort.Slice(reglas, func(i, j int) bool { return reglas[i].ID < reglas[j].ID })

	motorHabilitado := me.motorReglas.ObtenerEstado().Habilitado

	return tipos.Nodo{
		ReglasHabilitadas: &motorHabilitado,
		NodoID:            me.nodoID,
		Direccion:         me.direccion,
		Series:            series,
		Tags:              me.ObtenerTags(),
		Reglas:            reglas,
		Actualizado:       time.Now().UnixNano(),
	}
}
