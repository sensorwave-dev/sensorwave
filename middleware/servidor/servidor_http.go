package servidor

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/sensorwave-dev/sensorwave/middleware"
	"github.com/sensorwave-dev/sensorwave/middleware/internal/qos"
	"github.com/sensorwave-dev/sensorwave/middleware/internal/seguridad"
)

type Cliente struct {
	ID      string
	Canal   chan Mensaje
	cerrado bool
	mu      sync.Mutex

	dispositivo *autorizado // nil si el servidor no tiene seguridad
}

// enviar encola un mensaje para el suscriptor sin bloquear. Toma c.mu y no
// envía si el canal ya se cerró (desconexión o baja), que es lo que antes
// provocaba el pánico "send on closed channel" (falencia 63). Devuelve false
// si no se pudo encolar (cerrado o buffer lleno).
func (c *Cliente) enviar(m Mensaje) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.cerrado {
		return false
	}
	select {
	case c.Canal <- m:
		return true
	default:
		return false
	}
}

// cerrar cierra el canal del suscriptor una sola vez.
func (c *Cliente) cerrar() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.cerrado {
		close(c.Canal)
		c.cerrado = true
	}
}

// Los límites configurables del servidor HTTP (falencia 66) están en Config:
// MaxSuscriptoresHTTP, TamBufferSuscriptorHTTP y TimeoutCabeceraHTTP.

const (
	// maxCuerpoPublicacion: el sobre JSON de un payload de 64 KB (base64)
	// ocupa ~88 KB; se deja margen.
	maxCuerpoPublicacion = 256 << 10
	maxCuerpoAck         = 4 << 10
)

// nuevoIDSuscriptor genera un ID aleatorio de 128 bits en hex. Antes era
// time.Now().UnixNano(): predecible y con colisiones posibles; como el ID es
// lo que autoriza un ACK, cualquiera podía confirmar mensajes de otro
// (falencia 65).
func nuevoIDSuscriptor() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return fmt.Sprintf("%d", time.Now().UnixNano())
	}
	return hex.EncodeToString(b[:])
}

// InflightTracker rastrea mensajes QoS1 pendientes de ACK por suscriptor HTTP
// (egreso servidor -> suscriptor), brindando deduplicación y visibilidad del
// inflight. Clave: (MensajeID, SuscriptorID).
//
// El redelivery lo orquesta enviarHTTPQoS1 con backoff RFC 7252 (constantes en
// middleware/internal/qos). La liberación de entradas ocurre por ACK explícito
// del suscriptor (POST /sensorwave/ack) o al agotar los reintentos; y al
// desconectarse/desuscribirse un cliente vía EliminarSuscriptor.
type InflightTracker struct {
	mu   sync.Mutex
	pend map[string]map[string]struct{}
}

func NewInflightTracker() *InflightTracker {
	return &InflightTracker{pend: make(map[string]map[string]struct{})}
}

// Registrar marca (MensajeID, SuscriptorID) como pendiente. Retorna true si
// era nuevo (hay que iniciar el redelivery) o false si ya estaba pendiente
// (dedup: no retransmitir de nuevo desde cero).
func (t *InflightTracker) Registrar(mensajeID, suscriptorID string) bool {
	t.mu.Lock()
	defer t.mu.Unlock()

	if _, ok := t.pend[mensajeID]; !ok {
		t.pend[mensajeID] = make(map[string]struct{})
	}
	if _, exists := t.pend[mensajeID][suscriptorID]; exists {
		return false
	}
	t.pend[mensajeID][suscriptorID] = struct{}{}
	return true
}

// Existe indica si (MensajeID, SuscriptorID) sigue pendiente de ACK.
func (t *InflightTracker) Existe(mensajeID, suscriptorID string) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if subs, ok := t.pend[mensajeID]; ok {
		_, ok := subs[suscriptorID]
		return ok
	}
	return false
}

// Ack confirma recepción y elimina el inflight para (MensajeID, SuscriptorID).
func (t *InflightTracker) Ack(mensajeID, suscriptorID string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if subs, ok := t.pend[mensajeID]; ok {
		delete(subs, suscriptorID)
		if len(subs) == 0 {
			delete(t.pend, mensajeID)
		}
	}
}

// EliminarSuscriptor borra todos los inflight asociados a un suscriptor
// (p.ej. al desconectarse un cliente HTTP). Retorna la cantidad eliminadas.
func (t *InflightTracker) EliminarSuscriptor(suscriptorID string) int {
	t.mu.Lock()
	defer t.mu.Unlock()
	n := 0
	for mensajeID, subs := range t.pend {
		if _, ok := subs[suscriptorID]; ok {
			delete(subs, suscriptorID)
			n++
			if len(subs) == 0 {
				delete(t.pend, mensajeID)
			}
		}
	}
	return n
}

const LOG_HTTP string = "HTTP"

func (s *Servidor) muxHTTP() *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /sensorwave", s.manejarSuscripcionHTTP)
	mux.HandleFunc("HEAD /sensorwave", metodoNoPermitidoHTTP)
	mux.HandleFunc("POST /sensorwave", s.manejarPublicacionHTTP)
	mux.HandleFunc("DELETE /sensorwave", s.manejarDesuscripcionHTTP)
	mux.HandleFunc("POST /sensorwave/ack", s.manejarAckHTTP)
	return mux
}

func metodoNoPermitidoHTTP(w http.ResponseWriter, _ *http.Request) {
	w.WriteHeader(http.StatusMethodNotAllowed)
}

func (s *Servidor) manejarSuscripcionHTTP(w http.ResponseWriter, r *http.Request) {
	topico := r.URL.Query().Get("topico")
	if topico == "" {
		http.Error(w, "Falta el parámetro 'topico'", http.StatusBadRequest)
		return
	}

	normalizado, err := middleware.NormalizarYValidarTopico(topico, true)
	if err != nil {
		http.Error(w, "Topico invalido", http.StatusBadRequest)
		return
	}
	if middleware.EsTopicoControl(normalizado) {
		http.Error(w, "Tópico de control no permitido por HTTP", http.StatusForbidden)
		return
	}

	kid, credencial := credencialHTTP(r.Header.Get("Authorization"))
	d, err := s.autenticar(kid, credencial, seguridad.Cabecera{Tipo: seguridad.TipoSuscribir, Topico: topico})
	if err == nil && d != nil && !permitido(normalizado, d.Suscribe) {
		err = errSinPermiso
	}
	if err != nil {
		s.rechazarHTTP(w, "Suscripción", normalizado, kid, err)
		return
	}

	clienteID := nuevoIDSuscriptor()
	cliente := &Cliente{
		ID:          clienteID,
		Canal:       make(chan Mensaje, s.cfg.TamBufferSuscriptorHTTP),
		cerrado:     false,
		dispositivo: d,
	}

	// Registrar respetando el máximo de suscripciones (falencia 66)
	s.muHTTP.Lock()
	if len(s.clientesPorID) >= s.cfg.MaxSuscriptoresHTTP {
		s.muHTTP.Unlock()
		http.Error(w, "Demasiadas suscripciones", http.StatusServiceUnavailable)
		return
	}
	if s.clientesPorTopico[normalizado] == nil {
		s.clientesPorTopico[normalizado] = make(map[string]*Cliente)
	}
	s.clientesPorTopico[normalizado][clienteID] = cliente
	s.clientesPorID[clienteID] = cliente
	s.muHTTP.Unlock()
	if d != nil && !s.acceso.vigente(d) {
		cliente.cerrar() // lo quitaron mientras se suscribía
	}

	// Configurar cabeceras SSE antes de escribir el status
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no") // Deshabilitar buffering de proxies como nginx

	// Escribir status 200 explícitamente para iniciar la respuesta
	w.WriteHeader(http.StatusOK)

	defer func() {
		s.muHTTP.Lock()
		if clientes, exists := s.clientesPorTopico[normalizado]; exists {
			delete(clientes, clienteID)
			if len(clientes) == 0 {
				delete(s.clientesPorTopico, normalizado)
			}
		}
		delete(s.clientesPorID, clienteID)
		s.muHTTP.Unlock()

		cliente.cerrar()

		s.inflightHTTP.EliminarSuscriptor(clienteID)

		s.logf(LOG_HTTP, "Cliente desconectado - ID: %s, Tópico: %s", clienteID, normalizado)
	}()

	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "El servidor no soporta streaming", http.StatusInternalServerError)
		return
	}

	// Enviar mensaje inicial con clienteID y hacer flush inmediatamente
	_, err = fmt.Fprintf(w, "data: {\"clienteID\":\"%s\"}\n\n", clienteID)
	if err != nil {
		s.logf(LOG_HTTP, "Error al enviar clienteID - ID: %s, Error: %v", clienteID, err)
		return
	}
	flusher.Flush()

	// Pequeña pausa para asegurar que el paquete TCP se envíe antes de que el cliente lea
	time.Sleep(100 * time.Millisecond)

	s.logf(LOG_HTTP, "ClienteID enviado y flush realizado - ID: %s", clienteID)

	s.logf(LOG_HTTP, "Cliente conectado - ID: %s, Tópico: %s", clienteID, normalizado)

	// Crear ticker de keepalive para mantener la conexión viva (cada 5 segundos)
	// Intervalo muy corto para evitar que routers/firewalls cierren la conexión TCP por inactividad
	// Especialmente importante para clientes WiFi (ESP32) que atraviesan routers
	keepaliveTicker := time.NewTicker(5 * time.Second)
	defer keepaliveTicker.Stop()

	// Loop principal: manejar mensajes del channel y keepalives
	for {
		select {
		case <-s.fin:
			// El servidor se cierra (Cerrar): se corta la suscripción.
			return
		case <-r.Context().Done():
			// El cliente cerró la conexión: se libera enseguida (antes se
			// notaba recién al fallar una escritura del keepalive, 5-10 s).
			s.logf(LOG_HTTP, "Cliente desconectado (contexto) - ID: %s", clienteID)
			return
		case msg, ok := <-cliente.Canal:
			if !ok {
				// Canal cerrado, salir del loop
				s.logf(LOG_HTTP, "Canal cerrado para cliente - ID: %s", clienteID)
				return
			}
			msg, err := s.cifrarPara(d, msg)
			if err != nil {
				s.logf(LOG_HTTP, "Error - No se pudo cifrar el mensaje: %v", err)
				continue
			}
			jsonBytes, err := json.Marshal(msg)
			if err != nil {
				s.logf(LOG_HTTP, "Error - No se pudo serializar mensaje: %v", err)
				continue
			}
			_, err = fmt.Fprintf(w, "data: %s\n\n", string(jsonBytes))
			if err != nil {
				s.logf(LOG_HTTP, "Error al escribir mensaje al cliente - ID: %s, Error: %v", clienteID, err)
				return
			}
			flusher.Flush()

		case <-keepaliveTicker.C:
			// Enviar comentario SSE (válido y no dispara callbacks) para mantener viva la conexión
			_, err := fmt.Fprintf(w, ":keepalive\n\n")
			if err != nil {
				s.logf(LOG_HTTP, "Error al enviar keepalive - ID: %s, Error: %v", clienteID, err)
				return
			}
			flusher.Flush()
		}
	}
}

// rechazarHTTP responde 401 si el pedido no está autenticado y 403 si no tiene
// permiso.
func (s *Servidor) rechazarHTTP(w http.ResponseWriter, que, topico, kid string, err error) {
	s.logf(LOG_HTTP, "Error - %s rechazada en %s (%q): %v", que, topico, kid, err)
	codigo := http.StatusUnauthorized
	if errors.Is(err, errSinPermiso) {
		codigo = http.StatusForbidden
	}
	http.Error(w, err.Error(), codigo)
}

func (s *Servidor) desconectarHTTP(afuera map[*autorizado]bool) {
	s.muHTTP.Lock()
	defer s.muHTTP.Unlock()
	for _, c := range s.clientesPorID {
		if afuera[c.dispositivo] {
			c.cerrar() // la suscripción termina al ver el canal cerrado
		}
	}
}

// Manejar publicaciones de mensajes
func (s *Servidor) manejarPublicacionHTTP(w http.ResponseWriter, r *http.Request) {
	topicoQuery := r.URL.Query().Get("topico")
	if topicoQuery == "" {
		http.Error(w, "Falta el parámetro 'topico'", http.StatusBadRequest)
		return
	}

	topicoQuery, err := middleware.NormalizarYValidarTopico(topicoQuery, false)
	if err != nil {
		http.Error(w, "Topico invalido", http.StatusBadRequest)
		return
	}
	if middleware.EsTopicoControl(topicoQuery) {
		http.Error(w, "Tópico de control no permitido por HTTP", http.StatusForbidden)
		return
	}

	// Leer el cuerpo de la solicitud, con límite de tamaño (falencia 66)
	var mensaje Mensaje
	err = json.NewDecoder(http.MaxBytesReader(w, r.Body, maxCuerpoPublicacion)).Decode(&mensaje)
	var errGrande *http.MaxBytesError
	if errors.As(err, &errGrande) {
		http.Error(w, "Cuerpo demasiado grande", http.StatusRequestEntityTooLarge)
		return
	}
	if err != nil {
		http.Error(w, "Error al procesar el cuerpo de la solicitud: "+err.Error(), http.StatusBadRequest)
		return
	}

	if mensaje.Topico == "" {
		http.Error(w, "Falta el parámetro 'topico'", http.StatusBadRequest)
		return
	}

	kid := mensaje.KID
	repetido, err := s.admitir(&mensaje)
	if err != nil {
		s.rechazarHTTP(w, "Publicación", topicoQuery, kid, err)
		return
	}

	mensajeTopico, err := middleware.NormalizarYValidarTopico(mensaje.Topico, false)
	if err != nil {
		http.Error(w, "Topico invalido", http.StatusBadRequest)
		return
	}
	if err := validarQoS(mensaje); err != nil {
		http.Error(w, "QoS invalido", http.StatusBadRequest)
		return
	}
	if err := validarTamanoPayload(mensaje); err != nil {
		http.Error(w, "Payload demasiado grande", http.StatusRequestEntityTooLarge)
		return
	}
	if mensajeTopico != topicoQuery {
		http.Error(w, "El tópico del query y del cuerpo no coinciden", http.StatusBadRequest)
		return
	}
	mensaje.Topico = mensajeTopico

	// enviar a los protocolos
	if mensaje.Original && !repetido {
		mensaje.Original = false
		s.distribuir(LOG_HTTP, mensaje, true, true, true)
	}
	// Responder al cliente que envió el POST
	if mensaje.QoS == 1 {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]string{
			"ack":       "ok",
			"mensajeId": mensaje.MensajeID,
		})
		return
	}
	w.WriteHeader(http.StatusOK)
}

func (s *Servidor) manejarDesuscripcionHTTP(w http.ResponseWriter, r *http.Request) {
	topico := r.URL.Query().Get("topico")
	clienteID := r.URL.Query().Get("clienteID")

	if topico == "" || clienteID == "" {
		http.Error(w, "Faltan parámetros 'topico' o 'clienteID'", http.StatusBadRequest)
		return
	}

	normalizado, err := middleware.NormalizarYValidarTopico(topico, true)
	if err != nil {
		http.Error(w, "Topico invalido", http.StatusBadRequest)
		return
	}

	kid, credencial := credencialHTTP(r.Header.Get("Authorization"))
	d, err := s.autenticar(kid, credencial, seguridad.Cabecera{
		Tipo: seguridad.TipoDesuscribir, Topico: topico, MensajeID: clienteID})
	if err != nil {
		s.rechazarHTTP(w, "Baja", normalizado, kid, err)
		return
	}

	s.muHTTP.Lock()
	var clienteEncontrado *Cliente
	if clientes, exists := s.clientesPorTopico[normalizado]; exists {
		if cliente, existe := clientes[clienteID]; existe && cliente.dispositivo == d {
			clienteEncontrado = cliente
			delete(clientes, clienteID)
			if len(clientes) == 0 {
				delete(s.clientesPorTopico, normalizado)
			}
		}
	}
	s.muHTTP.Unlock()

	if clienteEncontrado != nil {
		s.muHTTP.Lock()
		delete(s.clientesPorID, clienteID)
		s.muHTTP.Unlock()
		clienteEncontrado.cerrar()

		s.inflightHTTP.EliminarSuscriptor(clienteID)

		s.logf(LOG_HTTP, "Cliente desuscrito - ID: %s, Tópico: %s", clienteID, normalizado)
		w.WriteHeader(http.StatusOK)
	} else {
		http.Error(w, "Cliente no encontrado", http.StatusNotFound)
	}
}

type solicitudAck struct {
	ClienteID string `json:"clienteId"`
	MensajeID string `json:"mensajeId"`
}

func (s *Servidor) manejarAckHTTP(w http.ResponseWriter, r *http.Request) {
	var ack solicitudAck
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxCuerpoAck)).Decode(&ack); err != nil {
		http.Error(w, "Error al procesar el cuerpo de la solicitud", http.StatusBadRequest)
		return
	}
	if ack.ClienteID == "" || ack.MensajeID == "" {
		http.Error(w, "Faltan parámetros 'clienteId' o 'mensajeId'", http.StatusBadRequest)
		return
	}

	s.muHTTP.Lock()
	cliente := s.clientesPorID[ack.ClienteID]
	s.muHTTP.Unlock()
	if cliente == nil {
		http.Error(w, "Cliente no encontrado", http.StatusNotFound)
		return
	}

	s.inflightHTTP.Ack(ack.MensajeID, ack.ClienteID)
	w.WriteHeader(http.StatusOK)
}

func (s *Servidor) enviarHTTPQoS1(LOG string, c *Cliente, msg Mensaje) {
	if msg.MensajeID == "" {
		s.logf(LOG, "Error - QoS 1 sin MensajeID, no se envía")
		return
	}
	// Registrar en el tracker compartido. Si ya estaba pendiente (dedup), no
	// iniciar un nuevo ciclo de redelivery.
	if !s.inflightHTTP.Registrar(msg.MensajeID, c.ID) {
		return
	}

	s.lanzar(func() {
		// Backoff RFC 7252: ACK_TIMEOUT aleatorizado + ×2 por reintento.
		delay := qos.JitterAckTimeout()
		for intento := 0; intento <= qos.MaxRetransmisiones; intento++ {
			if !s.inflightHTTP.Existe(msg.MensajeID, c.ID) {
				return
			}
			if !c.enviar(msg) {
				// Cerrado (el suscriptor se fue) o buffer lleno; el ACK
				// confirmará la recepción si llegó.
				s.logf(LOG, "Error - No se pudo enviar mensaje QoS 1 - MensajeID: %s, Intento: %d, Razón: canal cerrado o lleno", msg.MensajeID, intento)
			}
			if intento == qos.MaxRetransmisiones {
				s.inflightHTTP.Ack(msg.MensajeID, c.ID) // agotado: liberar
				return
			}
			select {
			case <-s.fin:
				s.inflightHTTP.Ack(msg.MensajeID, c.ID)
				return
			case <-time.After(delay):
			}
			delay *= qos.FactorBackoff
		}
	})
}
