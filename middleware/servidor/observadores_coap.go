package servidor

import (
	"bytes"
	"context"

	"github.com/plgd-dev/go-coap/v3/message"
	"github.com/plgd-dev/go-coap/v3/mux"
)

// Registro de observadores CoAP (RFC 7641).
//
// Cada observador tiene su propia cola y su propia goroutine de envío:
//   - una notificación confirmable a un dispositivo que no responde espera su
//     ACK sin frenar a los demás (antes se enviaba a todos en serie con
//     el lock tomado, y un observador muerto frenaba todo hasta 16 s);
//   - el orden de las notificaciones de cada observador se conserva.
//
// Un observador se borra con la baja explícita, cuando se cierra su conexión
// (monitor_coap.go la cierra si el par no responde los ping del servidor
// durante Config.InactividadCoAP), cuando falla un envío (por ejemplo, un CON
// sin ACK en Config.EsperaACKCoAP) o al cerrar el servidor. Con el último
// observador de un filtro se va también su representación.

// tamColaObservador es la cantidad de notificaciones pendientes por
// observador; si se llena (dispositivo lento), se descartan las nuevas.
const tamColaObservador = 256

type envioCoAP struct {
	rep  representacion
	tipo message.Type
}

type observador struct {
	s        *Servidor
	filtro   string
	conexion mux.Conn
	token    []byte
	cola     chan envioCoAP
	fin      chan struct{}
	activo   bool // protegido por s.muCoAP

	dispositivo *autorizado    // nil si el servidor no tiene seguridad
	rep         representacion // con seguridad, lo último que se le cifró; protegido por s.muCoAP
}

// agregarObservador registra una observación. Un registro repetido con la
// misma conexión y el mismo token (re-registro, RFC 7641 §3.3.1) no duplica.
// Devuelve nil si el servidor se está cerrando. Se llama con muCoAP tomado.
func (s *Servidor) agregarObservador(filtro string, conexion mux.Conn, token []byte, d *autorizado) *observador {
	for _, o := range s.observadores[filtro] {
		if o.conexion == conexion && bytes.Equal(o.token, token) {
			o.dispositivo = d
			return o
		}
	}
	o := &observador{
		s:        s,
		filtro:   filtro,
		conexion: conexion,
		token:    append([]byte(nil), token...),
		cola:     make(chan envioCoAP, tamColaObservador),
		fin:      make(chan struct{}),
		activo:   true,

		dispositivo: d,
	}
	if !s.lanzar(o.atender) {
		return nil
	}
	s.observadores[filtro] = append(s.observadores[filtro], o)

	if _, ok := s.conexionesVigiladas[conexion]; !ok {
		s.conexionesVigiladas[conexion] = struct{}{}
		conexion.AddOnClose(func() { s.quitarObservadoresDeConexion(conexion) })
	}
	return o
}

// quitarObservadorLocked borra un observador. Se llama con muCoAP tomado.
func (s *Servidor) quitarObservadorLocked(o *observador) {
	if !o.activo {
		return
	}
	o.activo = false
	close(o.fin)
	lista := s.observadores[o.filtro]
	for i, x := range lista {
		if x == o {
			lista = append(lista[:i], lista[i+1:]...)
			break
		}
	}
	if len(lista) == 0 {
		delete(s.observadores, o.filtro)
		delete(s.representaciones, o.filtro)
	} else {
		s.observadores[o.filtro] = lista
	}
}

func (s *Servidor) quitarObservador(o *observador) {
	s.muCoAP.Lock()
	defer s.muCoAP.Unlock()
	s.quitarObservadorLocked(o)
}

// quitarObservadorPorToken atiende la baja explícita (GET con Observe=1).
func (s *Servidor) quitarObservadorPorToken(filtro string, conexion mux.Conn, token []byte) {
	s.muCoAP.Lock()
	defer s.muCoAP.Unlock()
	for _, o := range s.observadores[filtro] {
		if o.conexion == conexion && bytes.Equal(o.token, token) {
			s.quitarObservadorLocked(o)
			return
		}
	}
}

// quitarObservadoresDeConexion borra todas las observaciones de una conexión
// que se cerró.
func (s *Servidor) quitarObservadoresDeConexion(conexion mux.Conn) {
	s.muCoAP.Lock()
	defer s.muCoAP.Unlock()
	delete(s.conexionesVigiladas, conexion)
	var quitar []*observador
	for _, lista := range s.observadores {
		for _, o := range lista {
			if o.conexion == conexion {
				quitar = append(quitar, o)
			}
		}
	}
	for _, o := range quitar {
		s.quitarObservadorLocked(o)
	}
	if len(quitar) > 0 {
		s.logf(LOG_COAP, "Conexión cerrada (%v): %d observación(es) eliminada(s)", conexion.RemoteAddr(), len(quitar))
	}
}

// encolar agrega una notificación a la cola del observador sin bloquear. Se
// llama con muCoAP tomado.
func (o *observador) encolar(e envioCoAP) {
	if !o.activo {
		return
	}
	select {
	case o.cola <- e:
	default:
		o.s.logf(LOG_COAP, "Error - Cola llena para el observador de %s (%v); notificación descartada",
			o.filtro, o.conexion.RemoteAddr())
	}
}

// atender envía en orden las notificaciones del observador hasta que se lo
// borra. Si un envío falla, el observador se borra.
func (o *observador) atender() {
	s := o.s
	for {
		select {
		case <-o.fin:
			return
		case e := <-o.cola:
			// Con el contexto del servidor: al cerrarlo, un envío que espera
			// un ACK termina enseguida.
			ctx, cancel := context.WithTimeout(s.ctx, s.cfg.EsperaACKCoAP)
			err := s.enviarRepresentacionCtx(ctx, o.conexion, o.token, e.rep, s.valorObs.Add(1), e.tipo)
			cancel()
			if err != nil {
				if s.ctx.Err() == nil {
					s.logf(LOG_COAP, "Error - No se pudo notificar a %v (%s): %v; se elimina el observador",
						o.conexion.RemoteAddr(), o.filtro, err)
				}
				s.quitarObservador(o)
				return
			}
		}
	}
}

// representacionDe devuelve lo último que se cifró para una conexión en un
// filtro. Se llama con muCoAP tomado.
func (s *Servidor) representacionDe(filtro string, conexion mux.Conn) (representacion, bool) {
	for _, o := range s.observadores[filtro] {
		if o.conexion == conexion && o.rep.cuerpo != nil {
			return o.rep, true
		}
	}
	return representacion{}, false
}

func (s *Servidor) desconectarCoAP(afuera map[*autorizado]bool) {
	s.muCoAP.Lock()
	defer s.muCoAP.Unlock()
	for _, lista := range s.observadores {
		for _, o := range append([]*observador(nil), lista...) {
			if afuera[o.dispositivo] {
				s.quitarObservadorLocked(o)
			}
		}
	}
}
