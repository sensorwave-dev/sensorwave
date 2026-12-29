package despachador

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"strings"
	"sync"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	"github.com/google/uuid"
	"github.com/sensorwave-dev/sensorwave/tipos"
)

// maxEsperaReconexion es la espera más larga entre dos intentos de reconexión
// con el broker. Sin fijarla, paho llega a 10 minutos (N24).
const maxEsperaReconexion = 60 * time.Second

// clienteBordeMQTT implementa clienteBorde usando MQTT federado (swctl/#)
type clienteBordeMQTT struct {
	cliente       mqtt.Client
	idDespachador string
	consultas     map[string]*consultaPendiente
	comandos      map[string]chan tipos.RespuestaControlComando
	mu            sync.Mutex
}

// consultaPendiente guarda los mensajes de un nodo hasta que los lee quien hizo
// la consulta: el callback de MQTT no puede esperar.
type consultaPendiente struct {
	mu       sync.Mutex
	mensajes []mensajeConsulta
	aviso    chan struct{} // de un lugar: hay mensajes nuevos
}

type mensajeConsulta struct {
	esError bool
	payload []byte
}

func nuevaConsultaPendiente() *consultaPendiente {
	return &consultaPendiente{aviso: make(chan struct{}, 1)}
}

func (c *consultaPendiente) agregar(m mensajeConsulta) {
	c.mu.Lock()
	c.mensajes = append(c.mensajes, m)
	c.mu.Unlock()
	select {
	case c.aviso <- struct{}{}:
	default:
	}
}

func (c *consultaPendiente) sacar() []mensajeConsulta {
	c.mu.Lock()
	defer c.mu.Unlock()
	mensajes := c.mensajes
	c.mensajes = nil
	return mensajes
}

func generarIDDespachador() string {
	if v := os.Getenv("SENSORWAVE_DESPACHADOR_ID"); v != "" {
		return v
	}
	if v := os.Getenv("POD_NAME"); v != "" {
		return v
	}
	return "desp-" + uuid.New().String()
}

// nuevoClienteBordeMQTT crea un cliente MQTT para comunicación federada con bordes
func nuevoClienteBordeMQTT(broker string) (*clienteBordeMQTT, error) {
	idDespachador := generarIDDespachador()
	opciones := mqtt.NewClientOptions().
		AddBroker(broker).
		SetClientID("sw-despachador-" + idDespachador).
		SetAutoReconnect(true).
		SetMaxReconnectInterval(maxEsperaReconexion).
		SetResumeSubs(true).
		SetConnectRetry(false).
		SetConnectTimeout(5 * time.Second)

	cliente := mqtt.NewClient(opciones)
	if token := cliente.Connect(); token.Wait() && token.Error() != nil {
		return nil, fmt.Errorf("error conectando al broker MQTT: %w", token.Error())
	}

	cb := &clienteBordeMQTT{
		cliente:       cliente,
		idDespachador: idDespachador,
		consultas:     make(map[string]*consultaPendiente),
		comandos:      make(map[string]chan tipos.RespuestaControlComando),
	}

	filtros := map[string]byte{
		tipos.ConstruirTopicoRespuestasDespachador(idDespachador): 1,
		tipos.ConstruirTopicoComandosDespachador(idDespachador):   1,
	}
	token := cliente.SubscribeMultiple(filtros, cb.manejarRespuesta)
	if token.Wait() && token.Error() != nil {
		return nil, fmt.Errorf("error suscribiéndose a respuestas: %w", token.Error())
	}

	log.Printf("Cliente borde MQTT federado conectado a %s (id_despachador=%s)", broker, idDespachador)
	return cb, nil
}

func (cb *clienteBordeMQTT) cerrar() {
	if cb.cliente != nil && cb.cliente.IsConnected() {
		cb.cliente.Disconnect(250)
	}
}

func (cb *clienteBordeMQTT) manejarRespuesta(_ mqtt.Client, msg mqtt.Message) {
	partesTopico := splitTopic(msg.Topic())
	// swctl/despachadores/{idDesp}/consultas/{idConsulta}/parte|error/...
	// swctl/despachadores/{idDesp}/comandos/{idComando}/respuesta
	if len(partesTopico) < 6 ||
		partesTopico[0] != "swctl" ||
		partesTopico[1] != "despachadores" ||
		partesTopico[2] != cb.idDespachador {
		return
	}
	if partesTopico[3] == "comandos" {
		if len(partesTopico) == 6 && partesTopico[5] == "respuesta" {
			cb.recibirRespuestaComando(partesTopico[4], msg.Payload())
		}
		return
	}
	if partesTopico[3] != "consultas" {
		return
	}
	idConsulta := partesTopico[4]

	cb.mu.Lock()
	consulta, ok := cb.consultas[idConsulta]
	cb.mu.Unlock()
	if !ok {
		return
	}

	switch {
	case len(partesTopico) == 7 && partesTopico[5] == "parte":
		consulta.agregar(mensajeConsulta{payload: bytes.Clone(msg.Payload())})
	case len(partesTopico) == 6 && partesTopico[5] == "error":
		consulta.agregar(mensajeConsulta{payload: bytes.Clone(msg.Payload()), esError: true})
	}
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

// ConsultarSeries implementa clienteBorde. Entrega los trozos en el orden en que
// el nodo los mandó, sin repetidos ni huecos: si falta una parte, las que siguen
// esperan y no se entregan. Avisa al nodo que abandone si no termina bien.
func (cb *clienteBordeMQTT) ConsultarSeries(ctx context.Context, nodoID string, espera time.Duration, tipo tipos.TipoConsulta, args tipos.ConsultaArgs, recibir func([]tipos.TrozoSerie) error) (err error) {
	idConsulta := uuid.New().String()
	payload, err := json.Marshal(tipos.SolicitudControlConsulta{
		IDConsulta:     idConsulta,
		IDNodo:         nodoID,
		IDDespachador:  cb.idDespachador,
		TipoConsulta:   tipo,
		TiempoEsperaMs: int(espera / time.Millisecond),
		Argumentos:     args,
	})
	if err != nil {
		return fmt.Errorf("error serializando solicitud: %w", err)
	}

	consulta := nuevaConsultaPendiente()
	cb.mu.Lock()
	cb.consultas[idConsulta] = consulta
	cb.mu.Unlock()
	defer func() {
		cb.mu.Lock()
		delete(cb.consultas, idConsulta)
		cb.mu.Unlock()
	}()

	total := time.NewTimer(tipos.PlazoTotalConsulta(espera))
	defer total.Stop()
	silencio := time.NewTimer(espera)
	defer silencio.Stop()

	respondioError := false
	defer func() {
		if err != nil && !respondioError {
			cb.publicarCancelacion(nodoID, idConsulta)
		}
	}()

	envio := cb.cliente.Publish(tipos.ConstruirTopicoConsultaSolicitud(nodoID, idConsulta), 1, false, payload)
	enviado := envio.Done()
	siguiente := 0
	adelantadas := make(map[int]tipos.RespuestaControlConsultaParte)
	for {
		select {
		case <-enviado:
			if envio.Error() != nil {
				return fmt.Errorf("error publicando solicitud: %w", envio.Error())
			}
			enviado = nil
			continue
		case <-ctx.Done():
			return fmt.Errorf("consulta cancelada hacia borde %s: %w", nodoID, context.Cause(ctx))
		case <-total.C:
			return fmt.Errorf("el borde %s no terminó de responder en %v", nodoID, tipos.PlazoTotalConsulta(espera))
		case <-silencio.C:
			return fmt.Errorf("timeout esperando respuesta del borde %s (partes recibidas: %d)", nodoID, siguiente)
		case <-consulta.aviso:
		}
		silencio.Reset(espera)

		for _, mensaje := range consulta.sacar() {
			if mensaje.esError {
				var r tipos.RespuestaControlConsultaError
				if err := json.Unmarshal(mensaje.payload, &r); err != nil {
					return fmt.Errorf("error ilegible del borde %s: %w", nodoID, err)
				}
				respondioError = true
				return fmt.Errorf("error del borde %s: %s: %s", nodoID, r.Codigo, r.Mensaje)
			}
			var parte tipos.RespuestaControlConsultaParte
			if err := json.Unmarshal(mensaje.payload, &parte); err != nil {
				return fmt.Errorf("parte ilegible del borde %s: %w", nodoID, err)
			}
			if parte.IndiceParte >= siguiente { // Las anteriores son repetidas
				adelantadas[parte.IndiceParte] = parte
			}
			for {
				parte, ok := adelantadas[siguiente]
				if !ok {
					break
				}
				delete(adelantadas, siguiente)
				siguiente++
				if err := recibir(parte.Series); err != nil {
					return err
				}
				if parte.EsUltimaParte {
					return nil
				}
			}
		}
	}
}

// publicarCancelacion avisa al borde (best-effort) que abandone la consulta. No
// espera el acuse: sin conexión con el broker tardaría hasta reconectar.
func (cb *clienteBordeMQTT) publicarCancelacion(nodoID, idConsulta string) {
	cb.cliente.Publish(tipos.ConstruirTopicoConsultaCancelar(nodoID, idConsulta), 1, false, []byte{})
}

// ============================================================================
// COMANDOS
// ============================================================================

// errSinRespuestaComando indica que el nodo no respondió el comando a tiempo:
// no se sabe si lo aplicó.
var errSinRespuestaComando = errors.New("el nodo no respondió a tiempo")

func (cb *clienteBordeMQTT) recibirRespuestaComando(idComando string, payload []byte) {
	var respuesta tipos.RespuestaControlComando
	if err := json.Unmarshal(payload, &respuesta); err != nil {
		log.Printf("aviso: respuesta ilegible al comando %s: %v", idComando, err)
		return
	}
	cb.mu.Lock()
	canal, ok := cb.comandos[idComando]
	cb.mu.Unlock()
	if !ok {
		return // llegó tarde o es un duplicado
	}
	select {
	case canal <- respuesta:
	default:
	}
}

// EjecutarComando envía un comando a un nodo y espera su respuesta hasta el
// vencimiento del comando. No publica una cancelación: si el plazo vence o el
// contexto se cancela, el resultado queda desconocido y lo informa el error.
func (cb *clienteBordeMQTT) EjecutarComando(ctx context.Context, solicitud tipos.SolicitudControlComando) (*tipos.RespuestaControlComando, error) {
	if solicitud.IDComando == "" {
		solicitud.IDComando = uuid.New().String()
	}
	solicitud.IDDespachador = cb.idDespachador

	canal := make(chan tipos.RespuestaControlComando, 1)
	cb.mu.Lock()
	cb.comandos[solicitud.IDComando] = canal
	cb.mu.Unlock()
	defer func() {
		cb.mu.Lock()
		delete(cb.comandos, solicitud.IDComando)
		cb.mu.Unlock()
	}()

	payload, err := json.Marshal(solicitud)
	if err != nil {
		return nil, fmt.Errorf("error serializando el comando: %w", err)
	}
	topico := tipos.ConstruirTopicoComandoSolicitud(solicitud.IDNodo, solicitud.IDComando)
	if token := cb.cliente.Publish(topico, 1, false, payload); token.Wait() && token.Error() != nil {
		// Con QoS 1, un error puede ser la pérdida del acuse: no se sabe si
		// el broker lo recibió.
		return nil, fmt.Errorf("%w: error publicando el comando: %v", errSinRespuestaComando, token.Error())
	}

	espera := time.NewTimer(time.Until(time.Unix(0, solicitud.VenceUnixNano)))
	defer espera.Stop()
	select {
	case respuesta := <-canal:
		return &respuesta, nil
	case <-espera.C:
		return nil, errSinRespuestaComando
	case <-ctx.Done():
		return nil, fmt.Errorf("%w: %v", errSinRespuestaComando, ctx.Err())
	}
}
