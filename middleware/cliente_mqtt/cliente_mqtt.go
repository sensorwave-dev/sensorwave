package cliente_mqtt

import (
	"encoding/json"
	"fmt"
	"log"
	"sync"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	"github.com/google/uuid"
	"github.com/sensorwave-dev/sensorwave/middleware"
	"github.com/sensorwave-dev/sensorwave/middleware/internal/errores"
	"github.com/sensorwave-dev/sensorwave/middleware/internal/mensaje"
)

// Constantes de reconexión
const (
	maxIntentosReconexion = 5
	backoffFactor         = 2
)

// backoffInicial es la espera después del primer intento de Conectar.
var backoffInicial = 1 * time.Second

// esperaConexion limita cada intento de conexión, desde que se abre hasta que
// el broker la acepta. El valor de paho es 30 s: con un broker que acepta la
// conexión y no contesta, el cliente seguía esperándolo aunque el broker ya se
// hubiera recuperado (N29).
var esperaConexion = 10 * time.Second

// TimeoutPublicar limita la espera de cada confirmación del broker
// (publicación, suscripción y baja).
var TimeoutPublicar = 10 * time.Second

// maxEsperaReconexion es la espera más larga entre dos intentos de reconexión.
// paho la duplica en cada intento y, sin un máximo propio, llega a 10 minutos:
// después de un corte largo, las órdenes de las reglas esperaban eso (N24).
var maxEsperaReconexion = 60 * time.Second

// maxRecibidos es la cantidad de mensajes que esperan a que terminen los
// callbacks. Con la cola llena se deja de leer de la conexión, sin descartar
// nada, hasta que haya lugar.
const maxRecibidos = 1024

// ClienteMQTT es un cliente del middleware por MQTT.
//
// Los callbacks se ejecutan de a uno y en el orden de llegada, en una gorutina
// propia del cliente: pueden publicar, suscribir y desuscribir. Uno lento
// demora a los siguientes, pero no a las publicaciones.
type ClienteMQTT struct {
	cliente       mqtt.Client
	mu            sync.Mutex
	suscripciones map[string]middleware.CallbackFunc

	recibidos chan recibido
	fin       chan struct{} // se cierra al desconectar
	finOnce   sync.Once
}

// recibido es un mensaje que espera a su callback.
type recibido struct {
	filtro string // la suscripción, que es la clave en suscripciones
	msg    mqtt.Message
}

// encolar devuelve el manejador de paho para un filtro. paho lo llama desde la
// gorutina que lee la conexión: si ejecutara ahí el callback, uno que publica
// con QoS 1 esperaría una confirmación que nadie lee (falencia N25).
//
// paho confirma el mensaje al encolarlo. No se pierde ninguna garantía: la
// sesión es limpia, y el broker tampoco reenvía lo no confirmado si el proceso
// se corta.
func (c *ClienteMQTT) encolar(filtro string) mqtt.MessageHandler {
	return func(_ mqtt.Client, msg mqtt.Message) {
		select {
		case c.recibidos <- recibido{filtro, msg}:
		case <-c.fin:
		}
	}
}

// entregar ejecuta los callbacks hasta que el cliente se desconecta.
func (c *ClienteMQTT) entregar() {
	for {
		select {
		case <-c.fin:
			return
		case r := <-c.recibidos:
			c.entregarUno(r)
		}
	}
}

func (c *ClienteMQTT) entregarUno(r recibido) {
	select {
	case <-c.fin: // con las dos opciones listas, select elige al azar
		return
	default:
	}
	c.mu.Lock()
	callback := c.suscripciones[r.filtro]
	c.mu.Unlock()
	if callback == nil {
		return // se desuscribió mientras el mensaje esperaba
	}
	var mensaje middleware.Mensaje
	if err := json.Unmarshal(r.msg.Payload(), &mensaje); err != nil {
		log.Printf("Error al procesar el cuerpo de la solicitud: %v", err)
		return
	}
	callback(r.msg.Topic(), mensaje.Payload)
}

// conectar cliente con backoff exponencial
func Conectar(host string, puerto string) (*ClienteMQTT, error) {
	c := &ClienteMQTT{
		suscripciones: make(map[string]middleware.CallbackFunc),
		recibidos:     make(chan recibido, maxRecibidos),
		fin:           make(chan struct{}),
	}

	// Configuración del cliente MQTT
	servidor := "tcp://" + host + ":" + puerto
	opts := mqtt.NewClientOptions()
	opts.AddBroker(servidor)
	opts.SetClientID("sensorwave_" + uuid.New().String())

	// Reconexión automática con re-suscripción
	opts.SetAutoReconnect(true)
	opts.SetMaxReconnectInterval(maxEsperaReconexion)
	opts.SetConnectTimeout(esperaConexion)
	// Solo MQTT 3.1.1. Sin fijarlo, paho repite cada primer intento fallido con
	// MQTT 3.1, y la espera se duplica.
	opts.SetProtocolVersion(4)
	opts.SetResumeSubs(true)
	// Al (re)conectar se vuelven a mandar las suscripciones registradas: con
	// sesión limpia, ni el broker ni paho las conservan (SetResumeSubs solo
	// reenvía las pendientes) y, tras un reinicio del broker, el cliente
	// dejaba de recibir sin enterarse (falencia 116). No se espera el SUBACK
	// dentro del handler para no bloquear a paho.
	opts.SetOnConnectHandler(func(client mqtt.Client) {
		log.Printf("Cliente MQTT conectado al broker %s", servidor)
		c.mu.Lock()
		filtros := make([]string, 0, len(c.suscripciones))
		for filtro := range c.suscripciones {
			filtros = append(filtros, filtro)
		}
		c.mu.Unlock()
		for _, filtro := range filtros {
			token := client.Subscribe(filtro, 1, c.encolar(filtro))
			go func(filtro string, token mqtt.Token) {
				if token.WaitTimeout(TimeoutPublicar) && token.Error() != nil {
					log.Printf("MQTT: no se pudo volver a suscribir a %s: %v", filtro, token.Error())
				}
			}(filtro, token)
		}
	})
	opts.SetConnectionLostHandler(func(client mqtt.Client, err error) {
		log.Printf("Conexión MQTT perdida: %v (reconexión automática activada)", err)
	})

	// Crear el cliente MQTT
	c.cliente = mqtt.NewClient(opts)

	// Intentar conexión con backoff exponencial
	delay := backoffInicial
	var ultimoErr error
	for intento := 1; intento <= maxIntentosReconexion; intento++ {
		token := c.cliente.Connect()
		// paho termina solo, en esperaConexion como máximo: hay que esperarlo,
		// porque rechaza un intento nuevo si hay otro en curso (N30). El
		// segundo de más es para no competir con ese límite.
		if espera := esperaConexion + time.Second; !token.WaitTimeout(espera) {
			ultimoErr = fmt.Errorf("sin respuesta del broker en %v", espera)
		} else if token.Error() == nil {
			go c.entregar()
			return c, nil
		} else {
			ultimoErr = token.Error()
		}
		log.Printf("Error al conectar al broker MQTT (intento %d/%d): %v",
			intento, maxIntentosReconexion, ultimoErr)
		if intento < maxIntentosReconexion {
			log.Printf("Reintentando en %v...", delay)
			time.Sleep(delay)
			delay *= backoffFactor
		}
	}

	// Que no quede un intento que se conecte después, sin nadie que lo use.
	c.cliente.Disconnect(0)
	return nil, fmt.Errorf("%w: no se pudo conectar al broker MQTT después de %d intentos: %v",
		errores.ErrConexion, maxIntentosReconexion, ultimoErr)
}

// Desconectar cierra la conexión. Los mensajes que esperaban a su callback se
// descartan; si hay uno en curso, no lo espera.
func (c *ClienteMQTT) Desconectar() {
	c.finOnce.Do(func() { close(c.fin) })
	// Desconectar el cliente
	c.cliente.Disconnect(250)
}

// publicar
func (c *ClienteMQTT) Publicar(topico string, payload interface{}, opciones ...middleware.PublicarOpcion) error {
	mensaje, err := mensaje.Construir(topico, payload, opciones...)
	if err != nil {
		return fmt.Errorf("%w: %v", errores.ErrPublicacion, err)
	}

	// Sin conexión se falla enseguida. Mientras reconecta, paho da por enviado
	// un mensaje QoS 0 que descarta, y guarda uno QoS 1 para mandarlo al
	// volver: una orden de riego podía perderse en silencio o llegar tarde.
	if !c.cliente.IsConnectionOpen() {
		return fmt.Errorf("%w: %s: sin conexión con el broker", errores.ErrPublicacion, topico)
	}

	// Serializar el mensaje a JSON
	mensajeBytes, err := json.Marshal(mensaje)
	if err != nil {
		return fmt.Errorf("%w: %v", errores.ErrPublicacion, err)
	}

	// Publicar un mensaje en el tópico canonizado (mensaje.Topico ya está
	// canonizado por mensaje.Construir; lo usamos como TopicName del PUBLISH
	// para que el ruteo server-side y el router local de los suscriptores
	// paho usen exactamente la misma forma canónica).
	// Espera acotada (falencia 72): con el broker caído, Wait() podía quedar
	// esperando indefinidamente y frenar la acción de una regla.
	token := c.cliente.Publish(mensaje.Topico, byte(mensaje.QoS), false, mensajeBytes)
	if !token.WaitTimeout(TimeoutPublicar) {
		return fmt.Errorf("%w: %s: sin confirmación en %v", errores.ErrPublicacion, topico, TimeoutPublicar)
	}
	if token.Error() != nil {
		return fmt.Errorf("%w: %s: %v", errores.ErrPublicacion, topico, token.Error())
	}
	return nil
}

// suscribir a tópico
func (c *ClienteMQTT) Suscribir(topico string, callback middleware.CallbackFunc) error {
	// Canonizar el filtro de suscripción (admite wildcards). El broker
	// también canoniza, pero paho hace client-side routing comparando el
	// filtro pasado a Subscribe contra el TopicName crudo del PUBLISH
	// entrante; si no canonizamos acá, un suscriptor a /test no matchearía
	// un PUBLISH con TopicName "test" en su handler específico (sólo
	// matchearía el default handler).
	canon, err := middleware.NormalizarYValidarTopico(topico, true)
	if err != nil {
		return fmt.Errorf("%w: %s: %v", errores.ErrSuscripcion, topico, err)
	}
	// Rechazar tópicos del plano de control: el cliente MQTT externo no
	// debe suscribirse a swctl/... (defensa en profundidad junto al hook
	// OnSubscribe del servidor).
	if middleware.EsTopicoControl(canon) {
		return fmt.Errorf("%w: %s: tópico de control no permitido", errores.ErrSuscripcion, topico)
	}

	// Guardar callback para re-suscripción
	c.mu.Lock()
	c.suscripciones[canon] = callback
	c.mu.Unlock()

	token := c.cliente.Subscribe(canon, 1, c.encolar(canon))
	if !token.WaitTimeout(TimeoutPublicar) || token.Error() != nil {
		// Revertir el registro si la suscripción falló
		c.mu.Lock()
		delete(c.suscripciones, canon)
		c.mu.Unlock()
		return fmt.Errorf("%w: %s: %v", errores.ErrSuscripcion, topico, errorToken(token, TimeoutPublicar))
	}
	return nil
}

// errorToken devuelve el error de un token o, si no terminó, uno de timeout.
func errorToken(token mqtt.Token, espera time.Duration) error {
	if err := token.Error(); err != nil {
		return err
	}
	return fmt.Errorf("sin confirmación en %v", espera)
}

// desuscribir a tópico. Idempotente: retorna nil si el tópico no estaba suscrito.
// Devuelve error sólo si falla la cancelación de red (Unsubscribe).
// Canoniza el tópico para que coincida con la clave con la que Suscribir lo
// registró, permitiendo desuscribir /test habiéndose suscrito a test o
// viceversa.
func (c *ClienteMQTT) Desuscribir(topico string) error {
	canon, err := middleware.NormalizarYValidarTopico(topico, true)
	if err != nil {
		return fmt.Errorf("%w: %s: %v", errores.ErrDesuscripcion, topico, err)
	}

	// Eliminar de suscripciones (idempotente: nil si no existe)
	c.mu.Lock()
	_, ok := c.suscripciones[canon]
	if !ok {
		c.mu.Unlock()
		return nil
	}
	delete(c.suscripciones, canon)
	c.mu.Unlock()

	// Desuscribirse de un tópico
	token := c.cliente.Unsubscribe(canon)
	if !token.WaitTimeout(TimeoutPublicar) || token.Error() != nil {
		return fmt.Errorf("%w: %s: %v", errores.ErrDesuscripcion, topico, errorToken(token, TimeoutPublicar))
	}
	return nil
}
