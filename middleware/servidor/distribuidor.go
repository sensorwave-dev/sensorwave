package servidor

import (
	"encoding/json"

	"github.com/sensorwave-dev/sensorwave/middleware"
)

// distribuir reenvía un mensaje entrante a los protocolos indicados. Cada
// reenvío es una tarea del servidor (Cerrar espera que termine); si el
// servidor se está cerrando, el mensaje no se reenvía.
//
// No hay ciclos: el mensaje entra una sola vez y solo se entrega a los
// suscriptores. Lo que entra por MQTT no se reenvía a MQTT (el broker ya lo
// entrega), y la publicación a MQTT de lo que entra por HTTP o CoAP se hace
// con el cliente inline, que el hook ignora.
func (s *Servidor) distribuir(LOG string, m Mensaje, aCoAP, aHTTP, aMQTT bool) {
	if aCoAP && !s.lanzar(func() { s.enviarCoAP(LOG, m) }) {
		return
	}
	if aHTTP && !s.lanzar(func() { s.enviarHTTP(LOG, m) }) {
		return
	}
	if aMQTT {
		s.lanzar(func() { s.enviarMQTT(LOG, m) })
	}
}

func (s *Servidor) enviarCoAP(LOG string, payload Mensaje) {
	if middleware.EsTopicoControl(payload.Topico) {
		return
	}

	if err := validarQoS(payload); err != nil {
		s.logf(LOG, "Error - QoS inválido para CoAP: %v", err)
		return
	}

	publicacion, err := middleware.NormalizarYValidarTopico(payload.Topico, false)
	if err != nil {
		s.logf(LOG, "Error - Tópico inválido para CoAP: %v", payload.Topico)
		return
	}

	// Se serializa una sola vez: la notificación y los bloques que los
	// clientes pidan después por GET deben ser los mismos bytes.
	rep, err := nuevaRepresentacion(payload)
	if err != nil {
		s.logf(LOG, "Error - %v", err)
		return
	}

	// Se encola en cada observador que coincide; el envío lo hace la goroutine
	// de cada uno (observadores_coap.go), así un dispositivo que no responde no
	// frena a los demás. Encolar no bloquea, así que el lock dura poco.
	tipo := tipoCoAPPorQoS(payload.QoS)
	s.muCoAP.Lock()
	for patron, lista := range s.observadores {
		if !coincidePatron(publicacion, patron) {
			continue
		}
		s.representaciones[patron] = rep
		for _, o := range lista {
			o.encolar(envioCoAP{rep: rep, tipo: tipo})
		}
	}
	s.muCoAP.Unlock()
}

func (s *Servidor) enviarHTTP(LOG string, payload Mensaje) {
	if middleware.EsTopicoControl(payload.Topico) {
		return
	}

	if err := validarQoS(payload); err != nil {
		s.logf(LOG, "Error - QoS inválido para HTTP: %v", err)
		return
	}

	publicacion, err := middleware.NormalizarYValidarTopico(payload.Topico, false)
	if err != nil {
		s.logf(LOG, "Error - Tópico inválido para HTTP: %v", payload.Topico)
		return
	}

	// Enviar el mensaje a todos los clientes suscritos al tópico
	s.muHTTP.Lock()
	for patron, clientes := range s.clientesPorTopico {
		if !coincidePatron(publicacion, patron) {
			continue
		}
		for _, cliente := range clientes {
			if payload.QoS == 1 {
				s.enviarHTTPQoS1(LOG, cliente, payload)
				continue
			}
			// Envío no bloqueante con el lock del suscriptor (falencia 63)
			if !cliente.enviar(payload) {
				s.logf(LOG, "Error - No se pudo enviar mensaje - ClienteID: %s, Tópico: %s, Razón: canal cerrado o lleno", cliente.ID, payload.Topico)
			}
		}
	}
	s.muHTTP.Unlock()
}

func (s *Servidor) enviarMQTT(LOG string, payload Mensaje) {
	if s.broker == nil {
		return // MQTT no configurado
	}
	mensajeBytes, err := json.Marshal(payload)
	if err != nil {
		s.logf(LOG, "Error - No se pudo serializar mensaje: %v", err)
		return
	}
	// Publicación in-process al broker embebido. Llega directo a los
	// suscriptores MQTT sin roundtrip TCP. El hook OnPublish detecta el
	// cliente inline y omite el fanout (sin bucle/rebotado).
	if err := s.broker.Publish(payload.Topico, mensajeBytes, false, byte(payload.QoS)); err != nil {
		s.logf(LOG, "Error - No se pudo publicar mensaje: %v", err)
		return
	}
}
