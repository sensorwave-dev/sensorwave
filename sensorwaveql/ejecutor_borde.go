package sensorwaveql

import (
	"context"
	"fmt"
	"net/http"
	"sort"
	"time"

	"github.com/sensorwave-dev/sensorwave/borde"
	"github.com/sensorwave-dev/sensorwave/tipos"
)

// EjecutorBorde ejecuta SensorWaveQL sobre un nodo: ofrece todo el lenguaje
// salvo LIST NODES. Las escrituras de administración pasan por
// GestorBorde.AplicarComando, el mismo camino que los comandos que llegan del
// despachador.
type EjecutorBorde struct {
	gestor *borde.GestorBorde
	reloj  func() time.Time
}

// NuevoEjecutorBorde crea un ejecutor sobre un gestor de borde.
func NuevoEjecutorBorde(gestor *borde.GestorBorde) *EjecutorBorde {
	return &EjecutorBorde{gestor: gestor, reloj: time.Now}
}

// Ejecutar implementa Ejecutor.
func (e *EjecutorBorde) Ejecutar(ctx context.Context, texto string, opciones Opciones) ([]Resultado, error) {
	if opciones.Nodo != "" && opciones.Nodo != e.gestor.ObtenerNodoID() {
		return nil, &Error{Estado: http.StatusBadRequest, Mensaje: fmt.Sprintf("este es el nodo %s, no %s: USE NODE solo tiene sentido en el despachador", e.gestor.ObtenerNodoID(), opciones.Nodo)}
	}
	return ejecutarSentencias(ctx, texto, e.ejecutar, borde.EstadoHTTPError)
}

func (e *EjecutorBorde) aplicar(operacion tipos.OperacionComando, args tipos.ArgumentosComando) (Resultado, error) {
	r, err := e.gestor.AplicarComando(operacion, args)
	if err != nil {
		return Resultado{}, err
	}
	return Resultado{Tipo: ResultadoMensaje, Mensaje: r.Mensaje, Advertencias: r.Advertencias}, nil
}

func (e *EjecutorBorde) ejecutar(ctx context.Context, s Sentencia) (Resultado, error) {
	switch s := s.(type) {
	case *CrearSerie:
		serie := s.Serie
		return e.aplicar(tipos.ComandoCrearSerie, tipos.ArgumentosComando{Serie: &serie})
	case *EliminarSerie:
		return e.aplicar(tipos.ComandoEliminarSerie, tipos.ArgumentosComando{Path: s.Path})
	case *CrearRegla:
		regla := s.Regla
		if s.Modificar {
			return e.aplicar(tipos.ComandoActualizarRegla, tipos.ArgumentosComando{Regla: &regla})
		}
		return e.aplicar(tipos.ComandoCrearRegla, tipos.ArgumentosComando{Regla: &regla})
	case *EliminarRegla:
		return e.aplicar(tipos.ComandoEliminarRegla, tipos.ArgumentosComando{IDRegla: s.ID})
	case *HabilitarRegla:
		return e.aplicar(tipos.ComandoHabilitarRegla, tipos.ArgumentosComando{IDRegla: s.ID, Habilitar: s.Habilitar})
	case *HabilitarMotor:
		return e.aplicar(tipos.ComandoHabilitarMotor, tipos.ArgumentosComando{Habilitar: s.Habilitar})
	case *FijarTags:
		return e.aplicar(tipos.ComandoActualizarTags, tipos.ArgumentosComando{Tags: s.Tags})

	case *Insertar:
		return e.insertar(s)
	case *Seleccionar:
		return e.seleccionar(s)

	case *ListarSeries:
		return e.listarSeries(s)
	case *Describir:
		serie, err := e.gestor.ObtenerSeries(s.Path)
		if err != nil {
			return Resultado{}, errorDe(http.StatusNotFound, s.Posicion(), "serie no encontrada: %s", s.Path)
		}
		return tablaDetalleSerie(serie, ""), nil
	case *ListarReglas:
		return e.listarReglas(), nil
	case *MostrarTags:
		return tablaTags(e.gestor.ObtenerTags()), nil
	case *Estado:
		return e.estado(), nil
	case *ListarNodos:
		return Resultado{}, errorDe(http.StatusBadRequest, s.Posicion(), "LIST NODES solo está disponible en el despachador")
	case *Ayuda:
		return ayuda(s.Tema)
	}
	return Resultado{}, errorDe(http.StatusInternalServerError, s.Posicion(), "sentencia no soportada: %T", s)
}

func (e *EjecutorBorde) insertar(s *Insertar) (Resultado, error) {
	serie, err := e.gestor.ObtenerSeries(s.Path)
	if err != nil {
		return Resultado{}, errorDe(http.StatusNotFound, s.Posicion(), "serie no encontrada: %s", s.Path)
	}
	valor, err := valorParaTipo(serie.TipoDatos, s.Valor)
	if err != nil {
		return Resultado{}, errorDe(http.StatusBadRequest, s.Posicion(), "%v", err)
	}
	ahora := e.reloj()
	tiempo := ahora.UnixNano()
	if s.Tiempo != nil {
		tiempo = s.Tiempo.Resolver(ahora)
	}
	if err := e.gestor.Insertar(s.Path, tiempo, valor); err != nil {
		return Resultado{}, err
	}
	return mensaje("Dato insertado en '%s' @ %s", s.Path, formatearTiempo(tiempo)), nil
}

func (e *EjecutorBorde) seleccionar(s *Seleccionar) (Resultado, error) {
	ahora := e.reloj()
	inicio, fin, err := rangoTiempo(s, ahora)
	if err != nil {
		return Resultado{}, errorDe(http.StatusBadRequest, s.Posicion(), "%v", err)
	}
	desde, hasta := time.Unix(0, inicio), time.Unix(0, fin)

	switch s.Forma {
	case SeleccionPuntos:
		r, err := e.gestor.ConsultarRango(s.Path, desde, hasta)
		if err != nil {
			return Resultado{}, err
		}
		return tablaRango(r, s.Limite), nil
	case SeleccionUltimo:
		var pDesde, pHasta *time.Time
		if len(s.Donde) > 0 {
			pDesde, pHasta = &desde, &hasta
		}
		r, err := e.gestor.ConsultarUltimoPunto(s.Path, pDesde, pHasta)
		if err != nil {
			return Resultado{}, err
		}
		return tablaPunto(r), nil
	default:
		if s.Intervalo > 0 {
			if err := validarIntervalos(s, inicio, fin); err != nil {
				return Resultado{}, errorDe(http.StatusBadRequest, s.Posicion(), "%v", err)
			}
			r, err := e.gestor.ConsultarAgregacionTemporal(s.Path, desde, hasta, s.Agregaciones, s.Intervalo)
			if err != nil {
				return Resultado{}, err
			}
			return tablaAgregacionTemporal(r, s.Nombres, s.Limite), nil
		}
		r, err := e.gestor.ConsultarAgregacion(s.Path, desde, hasta, s.Agregaciones)
		if err != nil {
			return Resultado{}, err
		}
		return tablaAgregacion(r, s.Nombres), nil
	}
}

func (e *EjecutorBorde) listarSeries(s *ListarSeries) (Resultado, error) {
	patron := s.Patron
	if patron == "" {
		patron = "#"
	}
	series, err := e.gestor.ListarSeriesPorPath(patron)
	if err != nil {
		return Resultado{}, err
	}
	if len(s.Tags) > 0 {
		filtradas := series[:0]
		for _, serie := range series {
			if tieneTags(serie.Tags, s.Tags) {
				filtradas = append(filtradas, serie)
			}
		}
		series = filtradas
	}
	sort.Slice(series, func(i, j int) bool { return series[i].Path < series[j].Path })
	return tablaSeries(series, nil), nil
}

func tieneTags(tags, filtro map[string]string) bool {
	for k, v := range filtro {
		if tags[k] != v {
			return false
		}
	}
	return true
}

func (e *EjecutorBorde) listarReglas() Resultado {
	mapa := e.gestor.ListarReglas()
	reglas := make([]tipos.Regla, 0, len(mapa))
	for _, r := range mapa {
		reglas = append(reglas, borde.ReglaATipos(r))
	}
	sort.Slice(reglas, func(i, j int) bool { return reglas[i].ID < reglas[j].ID })
	res := tablaReglas(reglas, nil)
	if !e.gestor.ObtenerEstadoMotorReglas().Habilitado {
		res.Advertencias = append(res.Advertencias, "el motor de reglas está deshabilitado: no se evalúa ninguna regla (ENABLE RULES para habilitarlo)")
	}
	return res
}

func (e *EjecutorBorde) estado() Resultado {
	series, _ := e.gestor.ListarSeriesPorPath("#")
	motor := e.gestor.ObtenerEstadoMotorReglas()
	res := Resultado{Tipo: ResultadoTabla, Columnas: []string{"campo", "valor"}}
	res.Filas = [][]any{
		{"modo", "borde"},
		{"nodo", e.gestor.ObtenerNodoID()},
		{"series", len(series)},
		{"reglas", motor.ReglasTotal},
		{"reglas_activas", motor.ReglasActivas},
		{"motor_reglas", textoHabilitado(motor.Habilitado)},
		{"acciones_en_curso", motor.AccionesEnCurso},
		{"reintentos_pendientes", motor.ReintentosPendientes},
		{"grupos_sin_datos", motor.GruposSinDatos},
		{"acciones_fallidas", motor.AccionesFallidas},
		{"ultimo_error_reglas", motor.UltimoError},
		{"tags", formatearTags(e.gestor.ObtenerTags())},
	}
	almacen := e.gestor.EstadoAlmacen()
	limite := any("sin límite")
	if almacen.Limite > 0 {
		limite = almacen.Limite
	}
	reloj := "sincronizado"
	if !almacen.RelojSincronizado {
		reloj = "sin sincronizar"
	}
	res.Filas = append(res.Filas,
		[]any{"almacen", almacen.Estado},
		[]any{"bytes_locales", almacen.BytesLocales},
		[]any{"limite_local", limite},
		[]any{"bloques_descartados", almacen.BloquesDescartados},
		[]any{"mediciones_rechazadas", almacen.MedicionesFueraDeRango},
		[]any{"rechazadas_por_limite", almacen.MedicionesRechazadasPorLimite},
		[]any{"errores_compactacion", almacen.ErroresCompactacion},
		[]any{"reloj", reloj},
	)
	return res
}

func textoHabilitado(b bool) string {
	if b {
		return "habilitado"
	}
	return "deshabilitado"
}
