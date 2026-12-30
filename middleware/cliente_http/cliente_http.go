package clientehttp

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"math/rand/v2"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sensorwave-dev/sensorwave/middleware"
	"github.com/sensorwave-dev/sensorwave/middleware/internal/errores"
	"github.com/sensorwave-dev/sensorwave/middleware/internal/mensaje"
	"github.com/sensorwave-dev/sensorwave/middleware/internal/qos"
	"github.com/sensorwave-dev/sensorwave/middleware/internal/seguridad"
	"github.com/sensorwave-dev/sensorwave/middleware/internal/sesion"
)

type ClienteHTTP struct {
	baseURL string
	// cliente, con timeout, para POST (publicar, ACK) y DELETE (falencia 71).
	cliente *http.Client
	// clienteSSE, sin timeout total porque el flujo SSE es largo, pero con
	// timeout para recibir las cabeceras.
	clienteSSE *http.Client
	mu         sync.Mutex
	cerrado    bool // Desconectar ya se llamó

	// clienteIDs guarda, por tópico, el ID que asignó el servidor a esa
	// conexión SSE en el handshake (cada suscripción tiene el suyo; antes había
	// uno solo para todas, falencia 70).
	clienteIDs map[string]string

	// stopChans permite detener la goroutine SSE por tópico desde Desuscribir.
	stopChans map[string]chan struct{}

	// OnError es invocado (síncronamente) como aviso cuando la reconexión SSE
	// de un tópico falla FallosAviso veces seguidas; el cliente sigue
	// reintentando. Si es nil, se usa log.Printf.
	OnError func(error)

	// ackFallos cuenta los fallos de envío de ACK (no expuesto en la interfaz).
	ackFallos atomic.Int64

	sesion *sesion.Sesion // nil sin ConSeguridad

	// Tiempos de reconexión, copiados de las variables del paquete al crear
	// el cliente.
	backoffInicial, backoffMaximo, silencioMaximo time.Duration
}

var ruta string = "/sensorwave"

// Parámetros de conexión. Son variables para que las pruebas los acorten.
var (
	// TimeoutHTTP limita cada POST y DELETE (falencia 71).
	TimeoutHTTP = 30 * time.Second
	// SilencioMaximoSSE: si no llega nada (ni el keepalive que el servidor
	// manda cada 5 s) en este tiempo, la conexión SSE se da por muerta y se
	// reconecta. Antes un TCP muerto dejaba la lectura colgada para siempre.
	SilencioMaximoSSE = 20 * time.Second
	// BackoffInicial y BackoffMaximo son la primera espera y el tope de la
	// espera entre reconexiones SSE.
	BackoffInicial = 1 * time.Second
	BackoffMaximo  = 60 * time.Second
)

const (
	// FallosAviso es la cantidad de reconexiones fallidas seguidas tras la
	// cual se avisa por OnError (el cliente sigue reintentando).
	FallosAviso   = 5
	backoffFactor = 2

	// handshakeTimeout es el timeout del handshake SSE (primer mensaje).
	handshakeTimeout = 10 * time.Second
)

// Conectar crea un nuevo cliente HTTP validando host y puerto. Con
// middleware.ConSeguridad, los mensajes viajan cifrados y sellados.
func Conectar(host string, puerto string, opciones ...middleware.ConectarOpcion) (*ClienteHTTP, error) {
	if host == "" || puerto == "" {
		return nil, fmt.Errorf("%w: host y puerto no pueden estar vacíos", errores.ErrConexion)
	}
	segura, err := sesion.Abrir(opciones)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", errores.ErrConexion, err)
	}
	transporteSSE := http.DefaultTransport.(*http.Transport).Clone()
	transporteSSE.ResponseHeaderTimeout = handshakeTimeout
	return &ClienteHTTP{
		sesion:     segura,
		baseURL:    "http://" + host + ":" + puerto,
		cliente:    &http.Client{Timeout: TimeoutHTTP},
		clienteSSE: &http.Client{Transport: transporteSSE},
		clienteIDs: make(map[string]string),
		stopChans:  make(map[string]chan struct{}),

		backoffInicial: BackoffInicial,
		backoffMaximo:  BackoffMaximo,
		silencioMaximo: SilencioMaximoSSE,
	}, nil
}

// Publicar realiza un POST al servidor HTTP.
func (c *ClienteHTTP) Publicar(topico string, payload interface{}, opciones ...middleware.PublicarOpcion) error {
	mensaje, err := mensaje.Construir(topico, payload, opciones...)
	if err != nil {
		return fmt.Errorf("%w: %v", errores.ErrPublicacion, err)
	}

	mensaje, err = c.sesion.Proteger(mensaje)
	if err != nil {
		return fmt.Errorf("%w: %s: %v", errores.ErrPublicacion, topico, err)
	}

	// Serializar el mensaje a JSON. Los reintentos mandan los mismos bytes: el
	// servidor reconoce el número y confirma sin distribuirlo otra vez.
	mensajeBytes, err := json.Marshal(mensaje)
	if err != nil {
		return fmt.Errorf("%w: %v", errores.ErrPublicacion, err)
	}

	urlPub := fmt.Sprintf("%s%s?topico=%s", c.baseURL, ruta, url.QueryEscape(topico))
	if mensaje.QoS == 1 {
		reintentos := 0
		delay := qos.JitterAckTimeout()
		for {
			resp, err := c.cliente.Post(urlPub, "application/json", bytes.NewReader(mensajeBytes))
			if err == nil {
				body, _ := io.ReadAll(resp.Body)
				resp.Body.Close()
				if resp.StatusCode == http.StatusOK {
					var ack struct {
						MensajeID string `json:"mensajeId"`
					}
					if json.Unmarshal(body, &ack) == nil && ack.MensajeID == mensaje.MensajeID {
						return nil
					}
				}
				if rechazado(resp.StatusCode) {
					return fmt.Errorf("%w: %s: %s", errores.ErrPublicacion, topico, strings.TrimSpace(string(body)))
				}
			}
			if reintentos >= qos.MaxRetransmisiones {
				return &errores.ErrorACK{MensajeID: mensaje.MensajeID}
			}
			time.Sleep(delay)
			delay *= qos.FactorBackoff
			reintentos++
		}
	}

	resp, err := c.cliente.Post(urlPub, "application/json", bytes.NewReader(mensajeBytes))
	if err != nil {
		return fmt.Errorf("%w: %s: %v", errores.ErrPublicacion, topico, err)
	}
	defer resp.Body.Close()

	// Verificar el código de respuesta
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("%w: %s: %s", errores.ErrPublicacion, topico, string(body))
	}
	return nil
}

// rechazado indica que el servidor no autoriza el pedido: repetirlo no sirve.
func rechazado(codigo int) bool {
	return codigo == http.StatusUnauthorized || codigo == http.StatusForbidden
}

// autorizar agrega la credencial de un pedido sin mensaje.
func (c *ClienteHTTP) autorizar(req *http.Request, tipo seguridad.Tipo, topico, id string) error {
	if c.sesion == nil {
		return nil
	}
	kid, credencial, err := c.sesion.Credencial(tipo, topico, id)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", middleware.EsquemaSeguridad+" "+kid+" "+credencial)
	return nil
}

// abrirSSE abre la conexión SSE de un tópico y hace el handshake: el primer
// mensaje del servidor trae el clienteID de esa conexión, que se guarda para
// el tópico. Lo usan Suscribir y cada reconexión (antes, al reconectar, ese
// primer mensaje llegaba al callback como un mensaje vacío, falencia 70).
func (c *ClienteHTTP) abrirSSE(topico, urlSub string) (*http.Response, *bufio.Reader, error) {
	req, err := http.NewRequest(http.MethodGet, urlSub, nil)
	if err != nil {
		return nil, nil, err
	}
	if err := c.autorizar(req, seguridad.TipoSuscribir, topico, ""); err != nil {
		return nil, nil, err
	}
	resp, err := c.clienteSSE.Do(req)
	if err != nil {
		return nil, nil, err
	}
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		resp.Body.Close()
		return nil, nil, fmt.Errorf("código %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}

	type primer struct {
		linea string
		err   error
	}
	reader := bufio.NewReader(resp.Body)
	primerCh := make(chan primer, 1)
	go func() {
		linea, err := reader.ReadString('\n')
		primerCh <- primer{linea, err}
	}()

	select {
	case r := <-primerCh:
		if r.err != nil {
			resp.Body.Close()
			return nil, nil, r.err
		}
		if strings.HasPrefix(r.linea, "data: ") {
			datos := strings.TrimSpace(strings.TrimPrefix(r.linea, "data: "))
			var msjClienteID map[string]string
			if json.Unmarshal([]byte(datos), &msjClienteID) == nil {
				if id, ok := msjClienteID["clienteID"]; ok {
					c.mu.Lock()
					c.clienteIDs[topico] = id
					c.mu.Unlock()
				}
			}
		}
		return resp, reader, nil
	case <-time.After(handshakeTimeout):
		resp.Body.Close()
		return nil, nil, fmt.Errorf("timeout de handshake (%v)", handshakeTimeout)
	}
}

// Suscribir realiza el handshake SSE síncrono (primer mensaje con clienteID)
// con un timeout fijo de 10s. Si el handshake falla devuelve ErrSuscripcion.
// Tras el handshake, una goroutine lee el flujo SSE y reconecta sin límite
// hasta Desuscribir (o Desconectar); ver leerSSE.
func (c *ClienteHTTP) Suscribir(topico string, callback middleware.CallbackFunc) error {
	urlSub := fmt.Sprintf("%s%s?topico=%s", c.baseURL, ruta, url.QueryEscape(topico))
	resp, reader, err := c.abrirSSE(topico, urlSub)
	if err != nil {
		return fmt.Errorf("%w: %s: %v", errores.ErrSuscripcion, topico, err)
	}

	// Handshake OK: registrar stop chan y lanzar la goroutine de lectura SSE.
	stop := make(chan struct{})
	c.mu.Lock()
	if anterior, ok := c.stopChans[topico]; ok {
		close(anterior) // re-suscripción al mismo tópico: se reemplaza
	}
	c.stopChans[topico] = stop
	c.mu.Unlock()

	go c.leerSSE(topico, urlSub, resp, reader, callback, stop)
	return nil
}

// leerSSE consume el flujo SSE y reconecta sin límite (falencia 69) hasta que
// se cierre stop:
//   - el contador de fallos se reinicia en cada reconexión exitosa (antes se
//     acumulaba en toda la vida del proceso y a las 5 desconexiones la
//     suscripción moría para siempre);
//   - espera entre intentos con backoff exponencial hasta BackoffMaximo, con
//     jitter;
//   - a los FallosAviso fallos seguidos avisa por OnError y sigue;
//   - si no llega nada en SilencioMaximoSSE, da la conexión por muerta.
func (c *ClienteHTTP) leerSSE(topico, urlSub string, resp *http.Response, reader *bufio.Reader, callback middleware.CallbackFunc, stop chan struct{}) {
	for {
		err := c.consumirSSE(topico, reader, callback, stop)
		resp.Body.Close()
		if err == nil {
			return // stop
		}
		if err == io.EOF {
			log.Printf("Conexión SSE de %s cerrada por el servidor, reconectando...", topico)
		} else {
			log.Printf("Conexión SSE de %s interrumpida (%v), reconectando...", topico, err)
		}

		fallos := 0
		delay := c.backoffInicial
		for {
			if !c.esperarReconexion(stop, delay+time.Duration(rand.Int64N(int64(time.Second)))) {
				return
			}
			nuevoResp, nuevoReader, err := c.abrirSSE(topico, urlSub)
			if err == nil {
				resp, reader = nuevoResp, nuevoReader
				break
			}
			fallos++
			log.Printf("Error SSE (intento %d) en %s: %v", fallos, topico, err)
			if fallos == FallosAviso {
				c.notificarError(fmt.Errorf("%w: %s: %d reconexiones fallidas seguidas; se sigue reintentando",
					errores.ErrSuscripcion, topico, fallos))
			}
			delay *= backoffFactor
			if delay > c.backoffMaximo {
				delay = c.backoffMaximo
			}
		}
	}
}

// consumirSSE procesa líneas hasta que se cierra stop (devuelve nil), la
// conexión falla o pasa SilencioMaximoSSE sin recibir nada.
func (c *ClienteHTTP) consumirSSE(topico string, reader *bufio.Reader, callback middleware.CallbackFunc, stop chan struct{}) error {
	lineas := make(chan string)
	errCh := make(chan error, 1)
	fin := make(chan struct{})
	defer close(fin)
	go func() {
		for {
			linea, err := reader.ReadString('\n')
			if err != nil {
				errCh <- err
				return
			}
			select {
			case lineas <- linea:
			case <-fin:
				return
			}
		}
	}()

	silencio := time.NewTimer(c.silencioMaximo)
	defer silencio.Stop()
	for {
		select {
		case <-stop:
			return nil
		case err := <-errCh:
			return err
		case <-silencio.C:
			return fmt.Errorf("sin datos en %v", c.silencioMaximo)
		case linea := <-lineas:
			if !silencio.Stop() {
				<-silencio.C
			}
			silencio.Reset(c.silencioMaximo)
			c.procesarLinea(topico, linea, callback)
		}
	}
}

// procesarLinea entrega al callback un mensaje "data:" del flujo SSE. Los
// mensajes sin tópico (por ejemplo, un handshake) no se entregan.
func (c *ClienteHTTP) procesarLinea(topico, linea string, callback middleware.CallbackFunc) {
	if !strings.HasPrefix(linea, "data: ") {
		return
	}
	datos := strings.TrimSpace(strings.TrimPrefix(linea, "data: "))
	var msjDatos middleware.Mensaje
	if json.Unmarshal([]byte(datos), &msjDatos) != nil || msjDatos.Topico == "" {
		return
	}
	msjDatos, err := c.sesion.Abrir(msjDatos, topico)
	if err != nil {
		log.Printf("Mensaje descartado en %s: %v", topico, err)
		return // sin ACK: si era legítimo, el servidor lo reenvía
	}
	if msjDatos.QoS == 1 && msjDatos.MensajeID != "" {
		c.enviarAck(topico, msjDatos.MensajeID)
	}
	callback(msjDatos.Topico, msjDatos.Payload)
}

// esperarReconexion duerme delay interrumpible por stop. Retorna false si se
// detuvo durante la espera.
func (c *ClienteHTTP) esperarReconexion(stop chan struct{}, delay time.Duration) bool {
	select {
	case <-stop:
		return false
	case <-time.After(delay):
		return true
	}
}

// notificarError invoca OnError si está configurado, o log.Printf por defecto.
func (c *ClienteHTTP) notificarError(err error) {
	if c.OnError != nil {
		c.OnError(err)
		return
	}
	log.Printf("%v", err)
}

func (c *ClienteHTTP) enviarAck(topico, MensajeID string) {
	c.mu.Lock()
	clienteID := c.clienteIDs[topico]
	c.mu.Unlock()

	if clienteID == "" {
		c.ackFallos.Add(1)
		return
	}

	body, err := json.Marshal(map[string]string{
		"clienteId": clienteID,
		"mensajeId": MensajeID,
	})
	if err != nil {
		c.ackFallos.Add(1)
		return
	}

	urlAck := fmt.Sprintf("%s%s/ack", c.baseURL, ruta)
	resp, err := c.cliente.Post(urlAck, "application/json", bytes.NewReader(body))
	if err != nil {
		c.ackFallos.Add(1)
		return
	}
	defer resp.Body.Close()
}

// FallosACK devuelve el contador atómico de fallos de envío de ACK.
// No forma parte de la interfaz Cliente.
func (c *ClienteHTTP) FallosACK() int64 {
	return c.ackFallos.Load()
}

// Desuscribir detiene la goroutine SSE del tópico (vía stop chan) y envía la
// cancelación al servidor. Es idempotente: retorna nil si el tópico no estaba
// suscrito. Devuelve error sólo si falla la cancelación de red (DELETE).
func (c *ClienteHTTP) Desuscribir(topico string) error {
	c.mu.Lock()
	stop, ok := c.stopChans[topico]
	if !ok {
		c.mu.Unlock()
		return nil
	}
	delete(c.stopChans, topico)
	clienteID := c.clienteIDs[topico]
	delete(c.clienteIDs, topico)
	c.mu.Unlock()

	close(stop)

	if clienteID == "" {
		return nil
	}

	urlUnsub := fmt.Sprintf("%s%s?topico=%s&clienteID=%s", c.baseURL, ruta, url.QueryEscape(topico), url.QueryEscape(clienteID))
	req, err := http.NewRequest("DELETE", urlUnsub, nil)
	if err != nil {
		return fmt.Errorf("%w: %v", errores.ErrDesuscripcion, err)
	}
	if err := c.autorizar(req, seguridad.TipoDesuscribir, topico, clienteID); err != nil {
		return fmt.Errorf("%w: %s: %v", errores.ErrDesuscripcion, topico, err)
	}
	resp, err := c.cliente.Do(req)
	if err != nil {
		return fmt.Errorf("%w: %s: %v", errores.ErrDesuscripcion, topico, err)
	}
	defer resp.Body.Close()

	// 404: el servidor ya la quitó, al ver que se cortó la conexión SSE.
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusNotFound {
		body, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("%w: %s: %s", errores.ErrDesuscripcion, topico, string(body))
	}
	return nil
}

// Desconectar detiene las suscripciones SSE y cierra las conexiones del
// cliente HTTP.
func (c *ClienteHTTP) Desconectar() {
	c.mu.Lock()
	for topico, stop := range c.stopChans {
		close(stop)
		delete(c.stopChans, topico)
	}
	primera := !c.cerrado
	c.cerrado = true
	c.mu.Unlock()
	if primera {
		c.sesion.Cerrar()
	}
	if c.clienteSSE != nil {
		if transporte, ok := c.clienteSSE.Transport.(*http.Transport); ok {
			transporte.CloseIdleConnections()
		}
	}
	if c.cliente != nil {
		if transporte, ok := c.cliente.Transport.(*http.Transport); ok {
			transporte.CloseIdleConnections()
		}
	}
}
