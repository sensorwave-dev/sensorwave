package borde

import (
	"bytes"
	"encoding/json"
	"errors"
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

	// Consultas canceladas por el despachador (MVP con TTL)
	canceladasMu sync.Mutex
	canceladas   map[string]time.Time // idConsulta -> timestamp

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

// cerrar detiene la federación MQTT de forma ordenada.
func (f *federacionMQTT) cerrar() {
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

// ============================================================================
// CONSULTAS
// ============================================================================

func (f *federacionMQTT) manejarCancelacion(idConsulta string) {
	if idConsulta == "" {
		return
	}
	f.canceladasMu.Lock()
	f.canceladas[idConsulta] = time.Now()
	f.canceladasMu.Unlock()
}

func (f *federacionMQTT) consultaCancelada(idConsulta string) bool {
	f.canceladasMu.Lock()
	defer f.canceladasMu.Unlock()
	_, ok := f.canceladas[idConsulta]
	return ok
}

func (f *federacionMQTT) manejarConsulta(payload []byte, idConsulta string) {
	// Corre en su propia goroutine: un pánico (por ejemplo, un bloque corrupto
	// en un camino sin validar) tiraba abajo el nodo completo (falencia 41).
	// Se convierte en una respuesta de error para el despachador.
	var idDespachador string
	defer func() {
		if r := recover(); r != nil {
			log.Printf("[federación] Error interno en la consulta %s: %v", idConsulta, r)
			f.publicarErrorConsulta(idDespachador, idConsulta, "consulta_error", fmt.Sprintf("error interno: %v", r))
		}
	}()

	if f.consultaCancelada(idConsulta) {
		return
	}

	var solicitud tipos.SolicitudControlConsulta
	if err := json.Unmarshal(payload, &solicitud); err != nil {
		f.publicarErrorConsulta("", idConsulta, "parse_error", err.Error())
		return
	}
	idDespachador = solicitud.IDDespachador
	if idDespachador == "" {
		f.publicarErrorConsulta("", idConsulta, "reply_to_faltante", "id_despachador es requerido")
		return
	}

	resultado, err := f.ejecutarConsulta(solicitud)
	if err != nil {
		if f.consultaCancelada(idConsulta) {
			return
		}
		f.publicarErrorConsulta(idDespachador, idConsulta, codigoErrorConsulta(err), err.Error())
		return
	}

	if f.consultaCancelada(idConsulta) {
		return
	}

	parteJSON, err := serializarResultadoControl(resultado)
	if err != nil {
		f.publicarErrorConsulta(idDespachador, idConsulta, "serializacion_error", err.Error())
		return
	}

	parte := tipos.RespuestaControlConsultaParte{
		Version:       1,
		IDConsulta:    idConsulta,
		IDNodo:        f.gestor.nodoID,
		IndiceParte:   0,
		EsUltimaParte: true,
		Resultado:     parteJSON,
	}
	parteBytes, _ := json.Marshal(parte)

	topicoParte := tipos.ConstruirTopicoConsultaParte(idDespachador, idConsulta, 0)
	token := f.cliente.Publish(topicoParte, 1, false, parteBytes)
	if token.Wait() && token.Error() != nil {
		f.publicarErrorConsulta(idDespachador, idConsulta, "publicacion_error", token.Error().Error())
	}
}

func (f *federacionMQTT) ejecutarConsulta(solicitud tipos.SolicitudControlConsulta) (any, error) {
	args := solicitud.Argumentos
	switch solicitud.TipoConsulta {
	case tipos.ConsultaRango:
		tiempoInicio := time.Unix(0, args.TiempoInicio)
		tiempoFin := time.Unix(0, args.TiempoFin)
		return f.gestor.ConsultarRango(args.Serie, tiempoInicio, tiempoFin)
	case tipos.ConsultaUltimo:
		var tInicio, tFin *time.Time
		if args.TiempoInicioPtr != nil {
			t := time.Unix(0, *args.TiempoInicioPtr)
			tInicio = &t
		}
		if args.TiempoFinPtr != nil {
			t := time.Unix(0, *args.TiempoFinPtr)
			tFin = &t
		}
		return f.gestor.ConsultarUltimoPunto(args.Serie, tInicio, tFin)
	case tipos.ConsultaAgregacion:
		tiempoInicio := time.Unix(0, args.TiempoInicio)
		tiempoFin := time.Unix(0, args.TiempoFin)
		return f.gestor.ConsultarAgregacion(args.Serie, tiempoInicio, tiempoFin, args.Agregaciones)
	case tipos.ConsultaAgregacionTemporal:
		tiempoInicio := time.Unix(0, args.TiempoInicio)
		tiempoFin := time.Unix(0, args.TiempoFin)
		intervalo := time.Duration(args.Intervalo)
		return f.gestor.ConsultarAgregacionTemporal(args.Serie, tiempoInicio, tiempoFin, args.Agregaciones, intervalo)
	default:
		return nil, fmt.Errorf("tipo de consulta no soportado: %s", solicitud.TipoConsulta)
	}
}

// codigoErrorConsulta distingue «sin datos» y «serie no encontrada» de una
// falla del nodo: el despachador no marca el nodo como no disponible por
// ellos (38).
func codigoErrorConsulta(err error) string {
	switch {
	case errors.Is(err, errSinDatos):
		return tipos.CodigoConsultaSinDatos
	case errors.Is(err, errSerieNoEncontrada):
		return tipos.CodigoConsultaSerieNoEncontrada
	}
	return "consulta_error"
}

func (f *federacionMQTT) publicarErrorConsulta(idDespachador, idConsulta, codigo, mensaje string) {
	errResp := tipos.RespuestaControlConsultaError{
		Version:    1,
		IDConsulta: idConsulta,
		IDNodo:     f.gestor.nodoID,
		Codigo:     codigo,
		Mensaje:    mensaje,
	}
	payload, _ := json.Marshal(errResp)
	if idDespachador == "" {
		log.Printf("Error de consulta %s sin id_despachador (%s: %s); no se publica respuesta", idConsulta, codigo, mensaje)
		return
	}
	topico := tipos.ConstruirTopicoConsultaError(idDespachador, idConsulta)
	f.cliente.Publish(topico, 1, false, payload)
}

// serializarResultadoControl codifica el resultado a JSON, convirtiendo NaN a null
// en agregaciones (JSON estándar no admite NaN).
func serializarResultadoControl(resultado any) ([]byte, error) {
	switch r := resultado.(type) {
	case tipos.ResultadoAgregacion:
		type out struct {
			Series             []string               `json:"Series"`
			Agregaciones       []tipos.TipoAgregacion `json:"Agregaciones"`
			Valores            [][]tipos.FloatNulo    `json:"Valores"`
			NodosNoDisponibles []string               `json:"NodosNoDisponibles,omitempty"`
		}
		o := out{Series: r.Series, Agregaciones: r.Agregaciones, NodosNoDisponibles: r.NodosNoDisponibles}
		o.Valores = make([][]tipos.FloatNulo, len(r.Valores))
		for i := range r.Valores {
			o.Valores[i] = make([]tipos.FloatNulo, len(r.Valores[i]))
			for j := range r.Valores[i] {
				o.Valores[i][j] = tipos.FloatNulo(r.Valores[i][j])
			}
		}
		return json.Marshal(o)
	case tipos.ResultadoAgregacionTemporal:
		type out struct {
			Series             []string               `json:"Series"`
			Tiempos            []int64                `json:"Tiempos"`
			Agregaciones       []tipos.TipoAgregacion `json:"Agregaciones"`
			Valores            [][][]tipos.FloatNulo  `json:"Valores"`
			NodosNoDisponibles []string               `json:"NodosNoDisponibles,omitempty"`
		}
		o := out{Series: r.Series, Tiempos: r.Tiempos, Agregaciones: r.Agregaciones, NodosNoDisponibles: r.NodosNoDisponibles}
		o.Valores = make([][][]tipos.FloatNulo, len(r.Valores))
		for i := range r.Valores {
			o.Valores[i] = make([][]tipos.FloatNulo, len(r.Valores[i]))
			for j := range r.Valores[i] {
				o.Valores[i][j] = make([]tipos.FloatNulo, len(r.Valores[i][j]))
				for k := range r.Valores[i][j] {
					o.Valores[i][j][k] = tipos.FloatNulo(r.Valores[i][j][k])
				}
			}
		}
		return json.Marshal(o)
	default:
		return json.Marshal(resultado)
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
			Version: 1, IDComando: idComando, IDNodo: f.gestor.nodoID,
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
