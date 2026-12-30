package cliente_coap

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math/rand/v2"
	"net/url"
	"sync"
	"time"

	"github.com/plgd-dev/go-coap/v3/message"
	"github.com/plgd-dev/go-coap/v3/message/codes"
	"github.com/plgd-dev/go-coap/v3/message/pool"
	"github.com/plgd-dev/go-coap/v3/net/blockwise"
	obs "github.com/plgd-dev/go-coap/v3/net/client"
	"github.com/plgd-dev/go-coap/v3/options"
	"github.com/plgd-dev/go-coap/v3/udp"
	"github.com/plgd-dev/go-coap/v3/udp/client"
	"github.com/sensorwave-dev/sensorwave/middleware"
	"github.com/sensorwave-dev/sensorwave/middleware/internal/errores"
	"github.com/sensorwave-dev/sensorwave/middleware/internal/mensaje"
	"github.com/sensorwave-dev/sensorwave/middleware/internal/seguridad"
	"github.com/sensorwave-dev/sensorwave/middleware/internal/sesion"
)

var ruta string = "/sensorwave"

// TimeoutPublicar limita la espera de la respuesta a una publicación (y a la
// baja de una observación). Antes se usaba context.Background(): con el
// servidor caído, Publicar podía quedar esperando y frenar la acción de una
// regla (y con ella a Insertar).
var TimeoutPublicar = 30 * time.Second

// timeoutPing es la espera de la respuesta al ping con que Conectar verifica
// que haya un servidor (udp.Dial "conecta" aunque no lo haya).
const timeoutPing = 3 * time.Second

// maxAgeDefecto es el Max-Age que se asume si la notificación no lo trae
// (RFC 7252 §5.10.5).
const maxAgeDefecto = 60 * time.Second

// frescura registra, por tópico, cuándo llegó la última notificación y su
// Max-Age, para el re-registro (RFC 7641 §3.3.1).
type frescura struct {
	ultima time.Time
	maxAge time.Duration
	espera time.Duration // aleatoria, de 5 a 15 s
}

func nuevaFrescura(maxAge time.Duration) frescura {
	return frescura{ultima: time.Now(), maxAge: maxAge, espera: 5*time.Second + time.Duration(rand.Int64N(int64(10*time.Second)))}
}

// Intentos de Conectar (variable para que las pruebas lo acorten)
var maxIntentosReconexion = 5

const (
	backoffInicial = 1 * time.Second
	backoffFactor  = 2
)

// tipo del cliente
type ClienteCoAP struct {
	cliente       *client.Conn
	direccion     string
	mu            sync.Mutex
	observaciones map[string]obs.Observation
	// Guardar callbacks para re-observación
	callbacks map[string]middleware.CallbackFunc
	frescuras map[string]frescura
	fin       chan struct{}

	sesion *sesion.Sesion // nil sin ConSeguridad
}

// Conectar se conecta al servidor, con hasta cinco intentos. Con
// middleware.ConSeguridad, los mensajes viajan cifrados y sellados; una clave
// equivocada se nota recién al publicar o suscribir, porque CoAP no tiene un
// paso de conexión.
func Conectar(host string, puerto string, opciones ...middleware.ConectarOpcion) (*ClienteCoAP, error) {
	servidor := host + ":" + puerto
	segura, err := sesion.Abrir(opciones)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", errores.ErrConexion, err)
	}

	c := &ClienteCoAP{
		direccion:     servidor,
		sesion:        segura,
		observaciones: make(map[string]obs.Observation),
		callbacks:     make(map[string]middleware.CallbackFunc),
		frescuras:     make(map[string]frescura),
		fin:           make(chan struct{}),
	}

	delay := backoffInicial
	var ultimoErr error
	for intento := 1; intento <= maxIntentosReconexion; intento++ {
		// Plazo de las transferencias por bloques: el mismo que el servidor
		// (el valor por defecto de go-coap, 3 s, no alcanza para 64 KB).
		// (No hace falta ping propio: el servidor hace ping a los pares en
		// silencio y go-coap los responde; ver servidor/monitor_coap.go.)
		conn, err := udp.Dial(servidor,
			options.WithBlockwise(true, blockwise.SZX1024, 60*time.Second))
		if err == nil {
			// Con UDP, Dial no verifica nada: un ping CoAP confirma que hay un
			// servidor respondiendo (falencia 73).
			ctx, cancel := context.WithTimeout(context.Background(), timeoutPing)
			err = conn.Ping(ctx)
			cancel()
			if err == nil {
				c.cliente = conn
				go c.vigilarObservaciones()
				return c, nil
			}
			_ = conn.Close()
			err = fmt.Errorf("el servidor no responde el ping: %w", err)
		}
		ultimoErr = err
		log.Printf("Error al conectarse (intento %d/%d): %v",
			intento, maxIntentosReconexion, ultimoErr)
		if intento < maxIntentosReconexion {
			log.Printf("Reintentando en %v...", delay)
			time.Sleep(delay)
			delay *= backoffFactor
		}
	}

	segura.Cerrar()
	return nil, fmt.Errorf("%w: no se pudo conectar al servidor CoAP después de %d intentos: %v",
		errores.ErrConexion, maxIntentosReconexion, ultimoErr)
}

// cerrar cliente
func (c *ClienteCoAP) Desconectar() {
	c.mu.Lock()
	defer c.mu.Unlock()

	select {
	case <-c.fin:
	default:
		close(c.fin)
		c.sesion.Cerrar()
	}
	c.cliente.Close()
	c.observaciones = make(map[string]obs.Observation)
	c.frescuras = make(map[string]frescura)
	c.callbacks = make(map[string]middleware.CallbackFunc)
}

// publicar
func (c *ClienteCoAP) Publicar(topico string, payload interface{}, opciones ...middleware.PublicarOpcion) error {
	mensaje, err := mensaje.Construir(topico, payload, opciones...)
	if err != nil {
		return fmt.Errorf("%w: %v", errores.ErrPublicacion, err)
	}

	mensaje, err = c.sesion.Proteger(mensaje)
	if err != nil {
		return fmt.Errorf("%w: %s: %v", errores.ErrPublicacion, topico, err)
	}

	// Serializar el mensaje a JSON
	mensajeBytes, err := json.Marshal(mensaje)
	if err != nil {
		return fmt.Errorf("%w: %v", errores.ErrPublicacion, err)
	}

	// publicar en el recurso, con espera acotada
	ctx, cancel := context.WithTimeout(context.Background(), TimeoutPublicar)
	defer cancel()
	query := message.Option{ID: message.URIQuery, Value: []byte("topico=" + url.QueryEscape(topico))}
	req, err := c.cliente.NewPostRequest(ctx, ruta, message.TextPlain, bytes.NewReader(mensajeBytes), query)
	if err != nil {
		return fmt.Errorf("%w: %s: %v", errores.ErrPublicacion, topico, err)
	}
	if mensaje.QoS == 1 {
		req.SetType(message.Confirmable)
	} else {
		req.SetType(message.NonConfirmable)
	}
	resp, err := c.cliente.Do(req)
	if err != nil {
		return fmt.Errorf("%w: %s: %v", errores.ErrPublicacion, topico, err)
	}
	if codigo := resp.Code(); codigo == codes.Unauthorized || codigo == codes.Forbidden {
		return fmt.Errorf("%w: %s: el servidor la rechazó (%v)", errores.ErrPublicacion, topico, codigo)
	}
	return nil
}

// opciones son las de un registro o una baja: el tópico y, con seguridad, una
// credencial nueva.
func (c *ClienteCoAP) opciones(tipo seguridad.Tipo, topico string) ([]message.Option, error) {
	lista := []message.Option{opcionTopico(topico)}
	if c.sesion == nil {
		return lista, nil
	}
	kid, credencial, err := c.sesion.Credencial(tipo, topico, "")
	if err != nil {
		return nil, err
	}
	return append(lista,
		message.Option{ID: message.URIQuery, Value: []byte("kid=" + kid)},
		message.Option{ID: message.URIQuery, Value: []byte("sello=" + credencial)}), nil
}

// cancelar da de baja una observación.
func (c *ClienteCoAP) cancelar(ctx context.Context, o obs.Observation, topico string) error {
	opciones, err := c.opciones(seguridad.TipoDesuscribir, topico)
	if err != nil {
		return err
	}
	return o.Cancel(ctx, opciones...)
}

// opcionTopico es la query con el tópico, la misma del registro. go-coap no
// la repite al cancelar una observación (solo copia la ruta), así que hay que
// pasarla a Cancel: sin ella el servidor respondía 400 y la observación seguía
// registrada (cada baja fallaba, y con el re-registro se duplicaban las
// notificaciones).
func opcionTopico(topico string) message.Option {
	return message.Option{ID: message.URIQuery, Value: []byte("topico=" + url.QueryEscape(topico))}
}

// observar registra una observación del tópico. Cada mensaje recibido
// (notificación o respuesta al registro) renueva su frescura con el Max-Age
// que traiga.
func (c *ClienteCoAP) observar(topico string, callback middleware.CallbackFunc) (obs.Observation, error) {
	opciones, err := c.opciones(seguridad.TipoSuscribir, topico)
	if err != nil {
		return nil, err
	}
	callbackInterno := func(msg *pool.Message) {
		maxAge := maxAgeDefecto
		if v, err := msg.Options().GetUint32(message.MaxAge); err == nil {
			maxAge = time.Duration(v) * time.Second
		}
		c.mu.Lock()
		if _, ok := c.callbacks[topico]; ok {
			c.frescuras[topico] = nuevaFrescura(maxAge)
		}
		actual := c.callbacks[topico]
		c.mu.Unlock()

		var mensaje middleware.Mensaje
		p, err := msg.ReadBody()
		if err != nil || len(p) == 0 {
			return // notificación sin cuerpo: no se entrega (falencia 73)
		}
		if err := json.Unmarshal(p, &mensaje); err != nil {
			log.Printf("Error al procesar el cuerpo de la solicitud: %v", err)
			return
		}
		// si es un mensaje interno o no trae tópico, no lo procesamos
		if mensaje.Interno || mensaje.Topico == "" {
			return
		}
		mensaje, err = c.sesion.Abrir(mensaje, topico)
		if err != nil {
			log.Printf("CoAP: mensaje descartado en %s: %v", topico, err)
			return
		}
		if c.sesion != nil {
			// Al volver a suscribirse conviven dos observaciones, y el mensaje
			// se acepta por la primera que llegue: va al callback vigente.
			if actual == nil {
				return
			}
			actual(mensaje.Topico, mensaje.Payload)
			return
		}
		callback(mensaje.Topico, mensaje.Payload)
	}
	return c.cliente.Observe(context.Background(), ruta, callbackInterno, opciones...)
}

// suscribir a tópico
func (c *ClienteCoAP) Suscribir(topico string, callback middleware.CallbackFunc) error {
	c.mu.Lock()
	c.callbacks[topico] = callback
	c.frescuras[topico] = nuevaFrescura(maxAgeDefecto)
	c.mu.Unlock()
	observation, err := c.observar(topico, callback)
	if err != nil {
		c.mu.Lock()
		delete(c.callbacks, topico)
		delete(c.frescuras, topico)
		c.mu.Unlock()
		return fmt.Errorf("%w: %s: %v", errores.ErrSuscripcion, topico, err)
	}

	c.mu.Lock()
	c.observaciones[topico] = observation
	c.mu.Unlock()
	return nil
}

// vigilarObservaciones vuelve a registrar las observaciones que pasan
// Max-Age + 5-15 s sin notificaciones (RFC 7641 §3.3.1). Repara la pérdida
// silenciosa de observaciones cuando el servidor se reinicia o las borra tras
// un corte largo: con UDP, el cliente no recibe ningún error. go-coap no
// permite reenviar el registro con el mismo token, así que se abre una
// observación nueva y después se cancela la anterior (como en la Figura 5 del
// RFC); en el cambio puede llegar alguna notificación duplicada.
func (c *ClienteCoAP) vigilarObservaciones() {
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		select {
		case <-c.fin:
			return
		case <-t.C:
		}
		ahora := time.Now()
		var vencidas []string
		c.mu.Lock()
		for topico, f := range c.frescuras {
			if ahora.Sub(f.ultima) >= f.maxAge+f.espera {
				vencidas = append(vencidas, topico)
				c.frescuras[topico] = nuevaFrescura(f.maxAge) // próximo intento tras otro Max-Age
			}
		}
		c.mu.Unlock()
		for _, topico := range vencidas {
			c.reregistrar(topico)
		}
	}
}

func (c *ClienteCoAP) reregistrar(topico string) {
	c.mu.Lock()
	callback, ok := c.callbacks[topico]
	c.mu.Unlock()
	if !ok {
		return
	}
	log.Printf("CoAP: sin notificaciones de %s: se vuelve a registrar", topico)
	nueva, err := c.observar(topico, callback)
	if err != nil {
		log.Printf("CoAP: no se pudo volver a registrar %s: %v", topico, err)
		return
	}
	c.mu.Lock()
	if _, sigue := c.callbacks[topico]; !sigue {
		c.mu.Unlock()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_ = c.cancelar(ctx, nueva, topico)
		cancel()
		return
	}
	vieja := c.observaciones[topico]
	c.observaciones[topico] = nueva
	c.mu.Unlock()
	if vieja != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_ = c.cancelar(ctx, vieja, topico)
		cancel()
	}
}

// se desuscribe a un topico. Idempotente: retorna nil si el tópico no estaba
// observado. Devuelve error sólo si falla la cancelación de red.
func (c *ClienteCoAP) Desuscribir(topico string) error {
	c.mu.Lock()
	observation, ok := c.observaciones[topico]
	if !ok {
		c.mu.Unlock()
		return nil
	}
	delete(c.observaciones, topico)
	delete(c.callbacks, topico)
	delete(c.frescuras, topico)
	c.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), TimeoutPublicar)
	defer cancel()
	if err := c.cancelar(ctx, observation, topico); err != nil {
		return fmt.Errorf("%w: %s: %v", errores.ErrDesuscripcion, topico, err)
	}
	return nil
}
