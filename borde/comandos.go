package borde

import (
	"fmt"
	"log"
	"net/http"

	"github.com/sensorwave-dev/sensorwave/tipos"
)

// ResultadoComando es lo que devuelve una operación de administración aplicada
// con AplicarComando.
type ResultadoComando struct {
	Mensaje      string
	Advertencias []string
}

// AplicarComando aplica una operación de administración (crear o borrar una
// serie, crear, modificar, borrar o habilitar una regla, encender el motor de
// reglas, cambiar los tags) con los mismos métodos que usa la API REST. Es el
// punto común de SensorWaveQL en el borde y de los comandos que llegan del
// despachador, para que las dos vías apliquen exactamente lo mismo.
//
// Los errores se clasifican con EstadoHTTPError.
func (me *GestorBorde) AplicarComando(operacion tipos.OperacionComando, args tipos.ArgumentosComando) (ResultadoComando, error) {
	switch operacion {
	case tipos.ComandoCrearSerie:
		if args.Serie == nil {
			return ResultadoComando{}, errorValidacion{"crear_serie requiere la serie"}
		}
		serie := CompletarSerie(*args.Serie)
		if serie.Path == "" {
			return ResultadoComando{}, errorValidacion{"la serie requiere un path"}
		}
		if serie.TipoDatos == tipos.Desconocido {
			return ResultadoComando{}, errorValidacion{"la serie requiere un tipo de datos (Boolean, Integer, Real o Text)"}
		}
		// CREATE SERIE sobre una serie existente no la cambia: así el comando
		// se puede repetir sin riesgo.
		if _, err := me.ObtenerSeries(serie.Path); err == nil {
			return ResultadoComando{Mensaje: fmt.Sprintf("La serie '%s' ya existe: no se modificó", serie.Path)}, nil
		}
		if err := me.CrearSerie(serie); err != nil {
			return ResultadoComando{}, err
		}
		return ResultadoComando{Mensaje: fmt.Sprintf("Serie '%s' creada", serie.Path)}, nil

	case tipos.ComandoEliminarSerie:
		if args.Path == "" {
			return ResultadoComando{}, errorValidacion{"eliminar_serie requiere el path"}
		}
		avisos, err := me.eliminarSerieConAvisos(args.Path)
		if err != nil {
			return ResultadoComando{}, err
		}
		return ResultadoComando{Mensaje: fmt.Sprintf("Serie '%s' eliminada", args.Path), Advertencias: avisos}, nil

	case tipos.ComandoCrearRegla, tipos.ComandoActualizarRegla:
		if args.Regla == nil {
			return ResultadoComando{}, errorValidacion{fmt.Sprintf("%s requiere la regla", operacion)}
		}
		regla, err := ReglaDesdeTipos(*args.Regla)
		if err != nil {
			return ResultadoComando{}, err
		}
		if operacion == tipos.ComandoCrearRegla {
			if regla.Nombre == "" {
				regla.Nombre = regla.ID
			}
			if err := me.AgregarRegla(regla); err != nil {
				return ResultadoComando{}, err
			}
			return ResultadoComando{
				Mensaje:      fmt.Sprintf("Regla '%s' creada", regla.ID),
				Advertencias: me.AdvertenciasRegla(regla),
			}, nil
		}
		if err := me.ActualizarDefinicionRegla(regla); err != nil {
			return ResultadoComando{}, err
		}
		return ResultadoComando{
			Mensaje:      fmt.Sprintf("Regla '%s' modificada", regla.ID),
			Advertencias: me.AdvertenciasRegla(regla),
		}, nil

	case tipos.ComandoEliminarRegla:
		if args.IDRegla == "" {
			return ResultadoComando{}, errorValidacion{"eliminar_regla requiere el id de la regla"}
		}
		avisos, err := me.motorReglas.eliminarConAvisos(args.IDRegla)
		if err != nil {
			return ResultadoComando{}, err
		}
		return ResultadoComando{Mensaje: fmt.Sprintf("Regla '%s' eliminada", args.IDRegla), Advertencias: avisos}, nil

	case tipos.ComandoHabilitarRegla:
		if args.IDRegla == "" {
			return ResultadoComando{}, errorValidacion{"habilitar_regla requiere el id de la regla"}
		}
		avisos, err := me.motorReglas.habilitarConAvisos(args.IDRegla, args.Habilitar)
		if err != nil {
			return ResultadoComando{}, err
		}
		estado := "deshabilitada"
		if args.Habilitar {
			estado = "habilitada"
		}
		return ResultadoComando{Mensaje: fmt.Sprintf("Regla '%s' %s", args.IDRegla, estado), Advertencias: avisos}, nil

	case tipos.ComandoHabilitarMotor:
		if err := me.HabilitarMotorReglas(args.Habilitar); err != nil {
			return ResultadoComando{}, err
		}
		if args.Habilitar {
			return ResultadoComando{Mensaje: "Motor de reglas habilitado"}, nil
		}
		return ResultadoComando{Mensaje: "Motor de reglas deshabilitado"}, nil

	case tipos.ComandoActualizarTags:
		tags := args.Tags
		if len(tags) == 0 {
			tags = nil
		}
		if err := me.ActualizarTags(tags); err != nil {
			return ResultadoComando{}, err
		}
		if tags == nil {
			return ResultadoComando{Mensaje: "Tags eliminados"}, nil
		}
		return ResultadoComando{Mensaje: "Tags actualizados"}, nil

	default:
		return ResultadoComando{}, errorValidacion{fmt.Sprintf("operación desconocida: %q", operacion)}
	}
}

// aplicarComandoRemoto atiende un comando que llegó por el plano de control.
// Lo rechaza si el nodo no acepta comandos remotos; si no, lo aplica con
// AplicarComando y, si salió bien, devuelve el catálogo nuevo.
func (me *GestorBorde) aplicarComandoRemoto(solicitud tipos.SolicitudControlComando) (respuesta tipos.RespuestaControlComando) {
	respuesta = tipos.RespuestaControlComando{
		Version:   1,
		IDComando: solicitud.IDComando,
		IDNodo:    me.nodoID,
	}
	defer func() {
		if r := recover(); r != nil {
			log.Printf("[federación] Error interno en el comando %s: %v", solicitud.IDComando, r)
			respuesta.Exito = false
			respuesta.Estado = http.StatusInternalServerError
			respuesta.Mensaje = fmt.Sprintf("error interno: %v", r)
			respuesta.Catalogo = nil
		}
	}()

	if !me.comandosRemotos {
		respuesta.Estado = http.StatusForbidden
		respuesta.Mensaje = fmt.Sprintf("el nodo %s no acepta comandos remotos (borde.Opciones.AceptarComandosRemotos)", me.nodoID)
		return respuesta
	}

	resultado, err := me.AplicarComando(solicitud.Operacion, solicitud.Argumentos)
	if err != nil {
		respuesta.Estado = EstadoHTTPError(err)
		respuesta.Mensaje = err.Error()
		return respuesta
	}
	log.Printf("[federación] Comando remoto %s (%s) aplicado por pedido de %s", solicitud.IDComando, solicitud.Operacion, solicitud.IDDespachador)

	catalogo := me.Catalogo()
	respuesta.Exito = true
	respuesta.Estado = http.StatusOK
	respuesta.Mensaje = resultado.Mensaje
	respuesta.Advertencias = resultado.Advertencias
	respuesta.Catalogo = &catalogo
	return respuesta
}
