package borde

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"maps"
	"strings"
	"sync"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	"github.com/google/uuid"
	"github.com/sensorwave-dev/sensorwave/tipos"
)

const (
	ttlConsultasCanceladas = 2 * time.Minute

	// maxEsperaReconexionBroker limita el backoff de paho (10 minutos por defecto).
	maxEsperaReconexionBroker = time.Minute

	// esperaActivarFederacion es lo que espera ActivarFederacionMQTT por la
	// conexión, y cada intento de suscripción por su acuse.
	esperaActivarFederacion = 10 * time.Second
)

// esperaReintentoBroker separa los intentos de la primera conexión. Es variable
// para que los tests no esperen.
var esperaReintentoBroker = 30 * time.Second

// esperaConexionBroker limita cada intento de conexión, desde que se abre hasta
// que el broker la acepta. El valor de paho es 30 s: con un broker que acepta
// la conexión y no contesta, el nodo seguía esperándolo aunque el broker ya se
// hubiera recuperado (N29). Es variable para que los tests no esperen.
var esperaConexionBroker = 10 * time.Second

// ============================================================================
// FEDERACION MQTT (BORDE)
// ============================================================================

// federacionMQTT gestiona la conexión MQTT del borde para recibir consultas
// de la nube vía el plano de control swctl/#.
type federacionMQTT struct {
	cliente    mqtt.Client
	gestor     *GestorBorde
	finalizado chan struct{}
	wg         sync.WaitGroup

	conectada       chan struct{} // Se cierra en la primera suscripción
	primeraConexion sync.Once

	// Consultas canceladas por el despachador (con TTL: la cancelación puede
	// llegar antes que la solicitud) y las que se están respondiendo.
	canceladasMu sync.Mutex
	canceladas   map[string]time.Time          // idConsulta -> timestamp
	enCurso      map[string]context.CancelFunc // idConsulta -> cortar

	// Comandos ya recibidos, hasta su vencimiento: QoS 1 puede entregar dos
	// veces el mismo comando, y el segundo no se vuelve a ejecutar.
	comandosMu sync.Mutex
	comandos   map[string]*comandoRecibido // idComando -> registro
}

// comandoRecibido guarda la respuesta de un comando para reenviarla si llega
// un duplicado. respuesta es nil mientras el comando se ejecuta.
type comandoRecibido struct {
	vence     int64
	respuesta []byte
}

// iniciarFederacionMQTT arranca el worker de federación MQTT del borde. No
// espera la conexión: paho la intenta y la reintenta en segundo plano, para que
// el nodo arranque y siga trabajando sin Internet. El canal conectada se cierra
// cuando el nodo queda suscripto por primera vez.
func (me *GestorBorde) iniciarFederacionMQTT(broker string) (*federacionMQTT, error) {
	f := &federacionMQTT{
		gestor:     me,
		finalizado: make(chan struct{}),
		conectada:  make(chan struct{}),
		canceladas: make(map[string]time.Time),
		enCurso:    make(map[string]context.CancelFunc),
		comandos:   make(map[string]*comandoRecibido),
	}

	opciones := mqtt.NewClientOptions().
		AddBroker(broker).
		SetClientID("sw-borde-" + me.nodoID + "-" + uuid.New().String()).
		SetAutoReconnect(true).
		SetMaxReconnectInterval(maxEsperaReconexionBroker).
		SetConnectTimeout(esperaConexionBroker).
		SetProtocolVersion(4). // solo 3.1.1: paho repetiría cada intento con 3.1
		SetResumeSubs(true).
		SetConnectRetry(true).
		SetConnectRetryInterval(esperaReintentoBroker).
		SetCleanSession(false).
		SetOnConnectHandler(f.suscribir).
		SetConnectionLostHandler(func(_ mqtt.Client, err error) {
			log.Printf("Federación MQTT: se perdió la conexión con %s (se reintenta): %v", broker, err)
		})
	if len(opciones.Servers) == 0 {
		return nil, fmt.Errorf("dirección de broker MQTT inválida: %q", broker)
	}

	f.cliente = mqtt.NewClient(opciones)
	me.avisador.Store(f)
	f.cliente.Connect()

	f.wg.Add(1)
	go f.limpiarCancelaciones()

	log.Printf("Federación MQTT: conectando el nodo %s a %s en segundo plano", me.nodoID, broker)
	return f, nil
}

// suscribir pide las consultas y los comandos dirigidos a este nodo. Corre en
// cada conexión: si el broker se reinició, puede haber perdido la sesión
// anterior.
func (f *federacionMQTT) suscribir(cliente mqtt.Client) {
	topico := fmt.Sprintf("swctl/nodos/%s/consulta/#", f.gestor.nodoID)
	topicos := map[string]byte{
		topico: 1,
		fmt.Sprintf("swctl/nodos/%s/comando/+", f.gestor.nodoID): 1,
	}
	for {
		token := cliente.SubscribeMultiple(topicos, f.manejarMensaje)
		if token.WaitTimeout(esperaActivarFederacion) && token.Error() == nil {
			f.primeraConexion.Do(func() { close(f.conectada) })
			f.avisarCatalogo() // pudo cambiar mientras no había conexión
			log.Printf("Federación MQTT activa para el nodo %s", f.gestor.nodoID)
			return
		}
		log.Printf("Federación MQTT: no se pudo suscribir a %s: %v", topico, token.Error())

		select {
		case <-f.finalizado:
			return
		case <-time.After(time.Second):
		}
		if !cliente.IsConnectionOpen() {
			return // la próxima conexión vuelve a suscribir
		}
	}
}

// avisarCatalogo les dice a los despachadores que hay un catálogo nuevo en S3.
// No espera al broker. Sin conexión no hace nada: al conectar se avisa el
// vigente, y además el despachador relee S3 cada tanto.
func (f *federacionMQTT) avisarCatalogo() {
	etag := f.gestor.etagCatalogo.Load()
	if etag == nil || !f.cliente.IsConnectionOpen() {
		return
	}
	datos, err := json.Marshal(tipos.AvisoCatalogo{IDNodo: f.gestor.nodoID, ETag: *etag})
	if err != nil {
		return
	}
	// Publish puede demorar si la conexión se está cayendo. QoS 0: así paho no
	// guarda avisos viejos para después.
	go f.cliente.Publish(tipos.ConstruirTopicoCatalogoNodo(f.gestor.nodoID), 0, false, datos)
}

// cerrar detiene la federación MQTT de forma ordenada.
func (f *federacionMQTT) cerrar() {
	f.gestor.avisador.CompareAndSwap(f, nil)
	close(f.finalizado)
	f.wg.Wait()
	if f.cliente != nil && f.cliente.IsConnected() {
		f.cliente.Disconnect(250)
	}
	log.Println("Federación MQTT cerrada")
}

// manejarMensaje despacha mensajes del plano de control según el tópico.
// Acusa el mensaje al entrar: con el orden por defecto de Paho el PUBACK de
// una solicitud QoS 1 no sale hasta que este callback termina, y publicar la
// respuesta esperando el acuse desde aquí deja la consulta bloqueada.
func (f *federacionMQTT) manejarMensaje(_ mqtt.Client, msg mqtt.Message) {
	msg.Ack()

	partes := splitTopic(msg.Topic())
	if len(partes) < 5 || partes[0] != "swctl" || partes[1] != "nodos" || partes[2] != f.gestor.nodoID {
		return
	}

	// Formato: swctl/nodos/{nodoID}/comando/{id}
	if len(partes) == 5 && partes[3] == "comando" {
		payload := bytes.Clone(msg.Payload())
		go f.manejarComando(payload, partes[4])
		return
	}

	// Formato: swctl/nodos/{nodoID}/consulta/{solicitud|cancelar}/{id}
	if len(partes) != 6 || partes[3] != "consulta" {
		return
	}

	switch partes[4] {
	case "solicitud":
		payload := bytes.Clone(msg.Payload())
		go f.manejarConsulta(payload, partes[5])
	case "cancelar":
		f.manejarCancelacion(partes[5])
	}
}

// limpiarCancelaciones elimina entradas de cancelación vencidas.
func (f *federacionMQTT) limpiarCancelaciones() {
	defer f.wg.Done()
	ticker := time.NewTicker(1 * time.Hour)
	defer ticker.Stop()

	for {
		select {
		case <-f.finalizado:
			return
		case <-ticker.C:
			limite := time.Now().Add(-ttlConsultasCanceladas)
			f.canceladasMu.Lock()
			maps.DeleteFunc(f.canceladas, func(_ string, ts time.Time) bool {
				return ts.Before(limite)
			})
			f.canceladasMu.Unlock()
			f.olvidarComandosVencidos(time.Now())
		}
	}
}

// ============================================================================
// COMANDOS
// ============================================================================

// manejarComando atiende un comando de administración del despachador.
//   - Un comando vencido no se ejecuta ni se responde: el despachador ya
//     informó «estado desconocido». Puede llegar tarde porque la sesión MQTT
//     del nodo es persistente y el broker lo guarda mientras el nodo está
//     desconectado.
//   - Un id ya recibido no se vuelve a ejecutar; si ya tiene respuesta, se
//     reenvía.
func (f *federacionMQTT) manejarComando(payload []byte, idComando string) {
	var solicitud tipos.SolicitudControlComando
	dec := json.NewDecoder(bytes.NewReader(payload))
	dec.UseNumber() // los valores de las reglas conservan si son enteros
	if err := dec.Decode(&solicitud); err != nil {
		log.Printf("[federación] Comando %s ilegible: %v", idComando, err)
		return
	}
	if solicitud.IDDespachador == "" || idComando == "" {
		log.Printf("[federación] Comando %s sin id_despachador: no se ejecuta", idComando)
		return
	}
	if solicitud.IDComando == "" {
		solicitud.IDComando = idComando
	}
	if solicitud.IDComando != idComando {
		log.Printf("[federación] Comando %s con id distinto al del tópico (%s): no se ejecuta", idComando, solicitud.IDComando)
		return
	}

	ahora := time.Now()
	if solicitud.VenceUnixNano == 0 || ahora.UnixNano() > solicitud.VenceUnixNano {
		log.Printf("[federación] Comando %s (%s) vencido: se descarta sin ejecutar", idComando, solicitud.Operacion)
		return
	}

	f.comandosMu.Lock()
	registro, repetido := f.comandos[idComando]
	if !repetido {
		registro = &comandoRecibido{vence: solicitud.VenceUnixNano}
		f.comandos[idComando] = registro
	}
	anterior := registro.respuesta
	f.comandosMu.Unlock()

	topico := tipos.ConstruirTopicoComandoRespuesta(solicitud.IDDespachador, idComando)
	if repetido {
		if anterior != nil {
			f.cliente.Publish(topico, 1, false, anterior)
		}
		return
	}

	respuesta := f.gestor.aplicarComandoRemoto(solicitud)
	datos, err := json.Marshal(respuesta)
	if err != nil {
		datos, _ = json.Marshal(tipos.RespuestaControlComando{
			IDComando: idComando, IDNodo: f.gestor.nodoID,
			Estado: 500, Mensaje: fmt.Sprintf("error al serializar la respuesta: %v", err),
		})
	}

	f.comandosMu.Lock()
	registro.respuesta = datos
	f.comandosMu.Unlock()

	if token := f.cliente.Publish(topico, 1, false, datos); token.Wait() && token.Error() != nil {
		log.Printf("[federación] No se pudo publicar la respuesta del comando %s: %v", idComando, token.Error())
	}
}

// olvidarComandosVencidos borra los registros de comandos vencidos: un
// duplicado que llegue después también está vencido y se descarta.
func (f *federacionMQTT) olvidarComandosVencidos(ahora time.Time) {
	f.comandosMu.Lock()
	defer f.comandosMu.Unlock()
	maps.DeleteFunc(f.comandos, func(_ string, c *comandoRecibido) bool {
		return c.vence < ahora.UnixNano()
	})
}

func splitTopic(t string) []string {
	for len(t) > 0 && t[0] == '/' {
		t = t[1:]
	}
	for len(t) > 0 && t[len(t)-1] == '/' {
		t = t[:len(t)-1]
	}
	return strings.Split(t, "/")
}
