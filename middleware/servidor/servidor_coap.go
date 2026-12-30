package servidor

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"time"

	"github.com/plgd-dev/go-coap/v3/message"
	"github.com/plgd-dev/go-coap/v3/message/codes"
	"github.com/plgd-dev/go-coap/v3/mux"
	"github.com/plgd-dev/go-coap/v3/net/blockwise"
	"github.com/plgd-dev/go-coap/v3/options"
	"github.com/plgd-dev/go-coap/v3/pkg/runner/periodic"
	"github.com/plgd-dev/go-coap/v3/udp"
	udpServer "github.com/plgd-dev/go-coap/v3/udp/server"
	"github.com/sensorwave-dev/sensorwave/middleware"
	"github.com/sensorwave-dev/sensorwave/middleware/internal/seguridad"
)

const LOG_COAP = "COAP"

// TiempoTransferenciaBloques es el plazo para completar una transferencia por
// bloques (RFC 7959). go-coap fija el vencimiento al recibir el primer bloque y
// no lo renueva; con su valor por defecto (3 s), un mensaje de 64 KB (86
// bloques de 1 KB) enviado desde un ESP32 por Wi-Fi no llegaba a completarse y
// el servidor procesaba solo el último bloque. 60 s queda por debajo de
// EXCHANGE_LIFETIME (~247 s, RFC 7252 §4.8.2).
const TiempoTransferenciaBloques = 60 * time.Second

// representacion es el último cuerpo notificado a los observadores de un
// filtro, con su ETag. Hace falta para la transferencia por bloques de las
// notificaciones (RFC 7959 §2.6): una notificación de más de un bloque lleva
// solo el primero y el cliente pide el resto con un GET normal (sin Observe y
// con un token nuevo), que el recurso responde con su representación actual.
type representacion struct {
	cuerpo []byte
	etag   []byte
}

// nuevaRepresentacion serializa el mensaje una sola vez y calcula su ETag
// (8 bytes de SHA-256), para que la notificación y los bloques pedidos
// después por GET sean exactamente los mismos bytes.
func nuevaRepresentacion(mensaje Mensaje) (representacion, error) {
	cuerpo, err := json.Marshal(mensaje)
	if err != nil {
		return representacion{}, fmt.Errorf("error al serializar mensaje: %v", err)
	}
	h := sha256.Sum256(cuerpo)
	return representacion{cuerpo: cuerpo, etag: h[:8]}, nil
}

// routerCoAP arma el router CoAP del servidor; lo comparten todos sus puertos.
func (s *Servidor) routerCoAP() *mux.Router {
	r := mux.NewRouter()
	r.Handle("/sensorwave", mux.HandlerFunc(s.manejadorCoAP))
	r.DefaultHandle(mux.HandlerFunc(func(w mux.ResponseWriter, r *mux.Message) {
		_ = w.SetResponse(codes.NotFound, message.TextPlain, bytes.NewReader([]byte("Ruta no encontrada")))
	}))
	return r
}

// nuevoServidorCoAP crea el servidor go-coap de un puerto. go-coap atiende un
// socket por servidor; todos usan el mismo router y el mismo estado.
func (s *Servidor) nuevoServidorCoAP(r *mux.Router) *udpServer.Server {
	return udp.NewServer(
		options.WithMux(r),
		options.WithBlockwise(true, blockwise.SZX1024, TiempoTransferenciaBloques),
		// Ping iniciado por el servidor y cierre de los pares que no responden
		// (monitor_coap.go); al cerrarse una conexión se borran sus
		// observaciones (observadores_coap.go).
		opcionMonitorCoAP{inactividad: s.cfg.InactividadCoAP},
		// Revisión de inactividad y vencimientos cada 1 s (go-coap usa 4 s), para
		// que los plazos del monitor se cumplan con poco desvío. Se detiene al
		// cerrar el servidor.
		options.WithPeriodicRunner(periodic.New(s.fin, time.Second)))
}

// handleAll maneja todas las solicitudes CoAP, independientemente de la ruta
func (s *Servidor) manejadorCoAP(w mux.ResponseWriter, r *mux.Message) {
	metodo := r.Code()
	topico, err := obtenerTopicoCoAP(r)
	if err != nil {
		s.logf(LOG_COAP, "Error - No se pudo obtener query: %v", err)
		_ = w.SetResponse(codes.BadRequest, message.TextPlain, bytes.NewReader([]byte("Error en query")))
		return
	}
	if topico == "" {
		_ = w.SetResponse(codes.BadRequest, message.TextPlain, bytes.NewReader([]byte("Falta el parámetro 'topico'")))
		return
	}

	permitirWildcards := metodo == codes.GET
	normalizado, err := middleware.NormalizarYValidarTopico(topico, permitirWildcards)
	if err != nil {
		_ = w.SetResponse(codes.BadRequest, message.TextPlain, bytes.NewReader([]byte("Topico invalido")))
		return
	}

	// obtengo si tiene observe
	obs, err := r.Options().Observe()

	if middleware.EsTopicoControl(normalizado) {
		_ = w.SetResponse(codes.Forbidden, message.TextPlain, bytes.NewReader([]byte("Tópico de control no permitido por CoAP")))
		return
	}

	// Responder según el método
	switch {
	// suscribirse
	case metodo == codes.GET && err == nil && obs == 0:
		d, err := s.autenticarCoAP(r, seguridad.TipoSuscribir, topico)
		if err == nil && d != nil && !permitido(normalizado, d.Suscribe) {
			err = errSinPermiso
		}
		if err != nil {
			s.rechazarCoAP(w, "Suscripción", normalizado, err)
			return
		}
		s.manejarSuscripcionCoAP(w, r, normalizado, d)
	// desuscribirse
	case metodo == codes.GET && err == nil && obs != 0:
		if _, err := s.autenticarCoAP(r, seguridad.TipoDesuscribir, topico); err != nil {
			s.rechazarCoAP(w, "Baja", normalizado, err)
			return
		}
		s.eliminarSuscripcionCoAP(w, r, normalizado)
	// leer la representación actual (bloques siguientes de una notificación)
	case metodo == codes.GET:
		s.manejarLecturaCoAP(w, normalizado)
	// publicar
	case metodo == codes.POST:
		// Obtener la carga útil de la solicitud, si hay alguna
		var mensaje Mensaje
		cuerpo, err := r.Message.ReadBody()
		if err != nil {
			s.logf(LOG_COAP, "Error - No se pudo procesar el cuerpo: %v", err)
			return
		}

		err = json.Unmarshal(cuerpo, &mensaje)
		if err != nil {
			s.logf(LOG_COAP, "Error - No se pudo convertir el cuerpo: %v", err)
			_ = w.SetResponse(codes.BadRequest, message.TextPlain, bytes.NewReader([]byte("Cuerpo invalido")))
			return
		}
		if mensaje.Topico == "" {
			_ = w.SetResponse(codes.BadRequest, message.TextPlain, bytes.NewReader([]byte("Falta el parámetro 'topico'")))
			return
		}
		repetido, err := s.admitir(&mensaje)
		if err != nil {
			s.rechazarCoAP(w, "Publicación", normalizado, err)
			return
		}
		mensajeTopico, err := middleware.NormalizarYValidarTopico(mensaje.Topico, false)
		if err != nil {
			_ = w.SetResponse(codes.BadRequest, message.TextPlain, bytes.NewReader([]byte("Topico invalido")))
			return
		}
		if err := validarQoS(mensaje); err != nil {
			_ = w.SetResponse(codes.BadRequest, message.TextPlain, bytes.NewReader([]byte("QoS invalido")))
			return
		}
		if err := validarTamanoPayload(mensaje); err != nil {
			_ = w.SetResponse(codes.RequestEntityTooLarge, message.TextPlain, bytes.NewReader([]byte("Payload demasiado grande")))
			return
		}
		if mensajeTopico != normalizado {
			_ = w.SetResponse(codes.BadRequest, message.TextPlain, bytes.NewReader([]byte("El tópico del query y del cuerpo no coinciden")))
			return
		}
		mensaje.Topico = mensajeTopico
		if repetido {
			mensaje.Original = false // se confirma sin distribuirlo
		}
		s.manejarPublicacionCoAP(w, r, normalizado, mensaje)
	default:
		s.logf(LOG_COAP, "Error - Método no soportado: %v", metodo)
		err := w.SetResponse(codes.MethodNotAllowed, message.TextPlain, bytes.NewReader([]byte("Método no soportado")))
		if err != nil {
			s.logf(LOG_COAP, "Error - No se pudo enviar respuesta: %v", err)
		}
	}
}

// manejarSuscripcionCoAP maneja las solicitudes GET con observe
func (s *Servidor) manejarSuscripcionCoAP(w mux.ResponseWriter, r *mux.Message, topico string, d *autorizado) {

	// agrego observadores
	s.muCoAP.Lock()
	o := s.agregarObservador(topico, w.Conn(), r.Token(), d)
	total := len(s.observadores[topico])
	s.muCoAP.Unlock()
	if o == nil {
		_ = w.SetResponse(codes.ServiceUnavailable, message.TextPlain, bytes.NewReader([]byte("Servidor cerrándose")))
		return
	}
	if d != nil && !s.acceso.vigente(d) {
		s.quitarObservador(o) // lo quitaron mientras se suscribía
		s.rechazarCoAP(w, "Suscripción", topico, errNoAutenticado)
		return
	}
	s.logf(LOG_COAP, "Observador agregado - Tópico: %s, Total observadores: %d", topico, total)

	// enviar respuesta
	err := s.enviarRespuesta(w.Conn(), r.Token(), Mensaje{Interno: true}, s.valorObs.Add(1))
	if err != nil {
		s.logf(LOG_COAP, "Error - No se pudo transmitir respuesta: %v", err)
	}
}

// manejarPublicacionCoAP envía una publicación a los observadores de una ruta
func (s *Servidor) manejarPublicacionCoAP(w mux.ResponseWriter, r *mux.Message, topico string, payload Mensaje) {

	err := w.SetResponse(codes.Created, message.TextPlain, nil)
	if err != nil {
		s.logf(LOG_COAP, "Error - No se pudo enviar respuesta: %v", err)
	}

	// enviar publicaciones a los protocolos
	if payload.Original {
		payload.Original = false
		s.distribuir(LOG_COAP, payload, true, true, true)
	}
}

func (s *Servidor) eliminarSuscripcionCoAP(w mux.ResponseWriter, r *mux.Message, ruta string) {
	err := s.enviarRespuesta(w.Conn(), r.Token(), Mensaje{Interno: true}, -1)
	if err != nil {
		s.logf(LOG_COAP, "Error - No se pudo enviar respuesta: %v", err)
	}
	// quito el observador (y la representación, si era el último del filtro)
	s.quitarObservadorPorToken(ruta, w.Conn(), r.Token())
}

func tipoCoAPPorQoS(qos int) message.Type {
	if qos == 1 {
		return message.Confirmable
	}
	return message.NonConfirmable
}

// manejarLecturaCoAP responde un GET sin Observe con el último cuerpo
// notificado a los observadores del filtro. go-coap lo parte en bloques según
// la opción Block2 del pedido. Lo usan los clientes para obtener los bloques
// siguientes de una notificación grande (RFC 7959 §2.6).
func (s *Servidor) manejarLecturaCoAP(w mux.ResponseWriter, filtro string) {
	s.muCoAP.Lock()
	rep, ok := s.representaciones[filtro]
	if s.acceso != nil {
		// Cada dispositivo pide el resto de su propia versión cifrada. No lleva
		// credencial: el pedido lo arma el transporte, y lo que se devuelve solo
		// lo puede abrir ese dispositivo.
		rep, ok = s.representacionDe(filtro, w.Conn())
	}
	s.muCoAP.Unlock()
	if !ok {
		_ = w.SetResponse(codes.NotFound, message.TextPlain, bytes.NewReader([]byte("Sin representación para el tópico")))
		return
	}
	err := w.SetResponse(codes.Content, message.TextPlain, bytes.NewReader(rep.cuerpo),
		message.Option{ID: message.ETag, Value: rep.etag},
		message.Option{ID: message.MaxAge, Value: s.valorMaxAge()})
	if err != nil {
		s.logf(LOG_COAP, "Error - No se pudo responder la lectura de %s: %v", filtro, err)
	}
}

// valorMaxAge codifica Config.MaxAgeCoAP como opción CoAP (entero sin signo mínimo).
func (s *Servidor) valorMaxAge() []byte {
	v := uint32(s.cfg.MaxAgeCoAP / time.Second)
	var b []byte
	for v > 0 {
		b = append([]byte{byte(v)}, b...)
		v >>= 8
	}
	return b
}

func (s *Servidor) enviarRespuesta(cc mux.Conn, token []byte, mensaje Mensaje, obs int64) error {
	return s.enviarRespuestaConTipo(cc, token, mensaje, obs, message.NonConfirmable)
}

func (s *Servidor) enviarRespuestaConTipo(cc mux.Conn, token []byte, mensaje Mensaje, obs int64, tipo message.Type) error {
	rep, err := nuevaRepresentacion(mensaje)
	if err != nil {
		return err
	}
	return s.enviarRepresentacion(cc, token, rep, obs, tipo)
}

// enviarRepresentacion envía una notificación con un cuerpo ya serializado y
// su ETag. Si el cuerpo supera el tamaño de bloque, go-coap envía solo el
// primero (opción Block2) y el cliente pide el resto por GET.
func (s *Servidor) enviarRepresentacion(cc mux.Conn, token []byte, rep representacion, obs int64, tipo message.Type) error {
	return s.enviarRepresentacionCtx(context.Background(), cc, token, rep, obs, tipo)
}

// enviarRepresentacionCtx es enviarRepresentacion con un contexto: para una
// notificación confirmable, go-coap espera el ACK hasta que el contexto vence
// o se cierra la conexión.
func (s *Servidor) enviarRepresentacionCtx(ctx context.Context, cc mux.Conn, token []byte, rep representacion, obs int64, tipo message.Type) error {
	if cc == nil {
		return fmt.Errorf("conexión CoAP nula")
	}

	// No se usa el contexto de la conexión: en UDP vence enseguida.
	m := cc.AcquireMessage(ctx)
	defer cc.ReleaseMessage(m)
	m.SetCode(codes.Content)
	m.SetType(tipo)
	m.SetToken(token)
	m.SetBody(bytes.NewReader(rep.cuerpo))
	m.SetContentFormat(message.TextPlain)
	// Max-Age (RFC 7641 §4.3.1): le indica al cliente cuándo deja de ser fresca
	// la notificación; un cliente que cumple §3.3.1 se vuelve a registrar si
	// pasa ese tiempo (más 5-15 s) sin notificaciones.
	m.SetOptionUint32(message.MaxAge, uint32(s.cfg.MaxAgeCoAP/time.Second))
	m.SetOptionBytes(message.ETag, rep.etag)
	if obs >= 0 {
		m.SetObserve(uint32(obs))
	}

	// Intentar enviar el mensaje. Si falla, entonces sí hay un problema real.
	if err := cc.WriteMessage(m); err != nil {
		return fmt.Errorf("error al escribir mensaje CoAP: %v", err)
	}

	return nil
}

// rechazarCoAP responde 4.01 si el pedido no está autenticado y 4.03 si no
// tiene permiso.
func (s *Servidor) rechazarCoAP(w mux.ResponseWriter, que, topico string, err error) {
	s.logf(LOG_COAP, "Error - %s rechazada en %s (%v): %v", que, topico, w.Conn().RemoteAddr(), err)
	codigo := codes.Unauthorized
	if errors.Is(err, errSinPermiso) {
		codigo = codes.Forbidden
	}
	_ = w.SetResponse(codigo, message.TextPlain, bytes.NewReader([]byte(err.Error())))
}

// autenticarCoAP verifica la credencial de la consulta: kid=...&sello=...
func (s *Servidor) autenticarCoAP(r *mux.Message, tipo seguridad.Tipo, topico string) (*autorizado, error) {
	kid, err := obtenerParametroCoAP(r, "kid")
	if err != nil {
		return nil, errNoAutenticado
	}
	credencial, err := obtenerParametroCoAP(r, "sello")
	if err != nil {
		return nil, errNoAutenticado
	}
	return s.autenticar(kid, credencial, seguridad.Cabecera{Tipo: tipo, Topico: topico})
}

func obtenerTopicoCoAP(r *mux.Message) (string, error) {
	return obtenerParametroCoAP(r, "topico")
}

func obtenerParametroCoAP(r *mux.Message, nombre string) (string, error) {
	queries, err := r.Options().Queries()
	if err != nil {
		return "", err
	}
	for _, q := range queries {
		partes := strings.SplitN(q, "=", 2)
		if len(partes) == 0 {
			continue
		}
		if partes[0] != nombre {
			continue
		}
		if len(partes) == 2 {
			valor, err := url.QueryUnescape(partes[1])
			if err != nil {
				return "", err
			}
			return valor, nil
		}
		return "", nil
	}
	return "", nil
}
