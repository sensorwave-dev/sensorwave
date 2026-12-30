package servidor

import (
	"net"
	"sync"
	"time"

	mochi "github.com/mochi-mqtt/server/v2"
	"github.com/mochi-mqtt/server/v2/packets"
)

// mochi guarda los clientes y las suscripciones por ClientID. En la v2.7.9, si
// un dispositivo vuelve mientras se termina de limpiar su conexión anterior,
// esa limpieza borra la nueva: el dispositivo sigue conectado, pero no recibe
// nada (N14, https://github.com/mochi-mqtt/server/issues/562). Para evitarlo,
// una conexión nueva espera a que la anterior con el mismo ClientID termine del
// todo: nunca conviven.

const (
	// graciaSesionMQTT es lo que se espera que la conexión anterior reciba el
	// DISCONNECT. Si nadie la lee y su búfer está lleno, ese envío no termina.
	graciaSesionMQTT = time.Second
	// esperaSesionMQTT es lo máximo que espera una conexión nueva antes de que
	// se la corte. Debería alcanzar siempre: la anterior ya está cortada.
	esperaSesionMQTT = 10 * time.Second
)

// conexionMQTT es una conexión aceptada por tcpNoDelayListener.
type conexionMQTT struct {
	net.Conn
	// fin se cierra cuando mochi terminó de atenderla, limpieza incluida.
	fin chan struct{}
	// alTerminar, si no es nil, se llama antes de cerrar fin. Se asigna en
	// OnSessionEstablish, que corre en la misma goroutine que la atiende.
	alTerminar func()
	// idPedido e idInterno son los números de la suscripción o baja en curso
	// (OnPacketRead). Los usa solo la goroutine que atiende la conexión.
	idPedido, idInterno uint16
}

// sesionMQTT es un cliente con su conexión.
type sesionMQTT struct {
	cliente  *mochi.Client
	conexion *conexionMQTT
}

// sesionesMQTT registra la última conexión de cada ClientID, de todos los
// puertos MQTT.
type sesionesMQTT struct {
	espera time.Duration // esperaSesionMQTT, salvo en los tests

	mu    sync.Mutex
	porID map[string]sesionMQTT
}

func nuevasSesionesMQTT() *sesionesMQTT {
	return &sesionesMQTT{espera: esperaSesionMQTT, porID: make(map[string]sesionMQTT)}
}

// ocupar registra una sesión como la última de su ClientID, hasta que termine
// o la reemplace otra, y devuelve la anterior si todavía no terminó. Si llegan
// varias a la vez, cada una recibe a la previa y queda la última.
func (r *sesionesMQTT) ocupar(nueva sesionMQTT) (anterior sesionMQTT, hay bool) {
	id := nueva.cliente.ID
	nueva.conexion.alTerminar = func() {
		r.mu.Lock()
		defer r.mu.Unlock()
		if r.porID[id].conexion == nueva.conexion {
			delete(r.porID, id)
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	anterior, hay = r.porID[id]
	r.porID[id] = nueva
	return anterior, hay
}

// OnSessionEstablish corta la conexión anterior con el mismo ClientID y espera
// que termine, antes de que mochi establezca la nueva sesión. Corre después de
// autenticar: OnConnect permitiría desconectar a un dispositivo con solo
// conocer su ClientID.
func (h *hookMQTT) OnSessionEstablish(cl *mochi.Client, _ packets.Packet) {
	conexion, ok := cl.Net.Conn.(*conexionMQTT)
	if !ok {
		return
	}
	anterior, hay := h.s.sesionesMQTT.ocupar(sesionMQTT{cl, conexion})
	if !hay {
		return
	}

	cortar := time.AfterFunc(graciaSesionMQTT, func() { _ = anterior.conexion.Close() })
	defer cortar.Stop()
	_ = h.s.broker.DisconnectClient(anterior.cliente, packets.ErrSessionTakenOver)

	vencimiento := time.NewTimer(h.s.sesionesMQTT.espera)
	defer vencimiento.Stop()
	select {
	case <-anterior.conexion.fin:
	case <-vencimiento.C:
		// Es preferible que reintente a que quede conectado sin recibir. La
		// conexión se corta, pero no termina hasta que termine la anterior:
		// así el reintento, que espera a esta, tampoco la saltea.
		h.s.logf(LOG_MQTT, "Error - La conexión anterior de %s no terminó: se rechaza la nueva", cl.ID)
		cl.Stop(packets.ErrServerBusy)
		<-anterior.conexion.fin
	}
}

// OnPacketRead evita que mochi rechace una suscripción o ignore una baja (N38).
// Los números de paquete del cliente y los del broker son independientes (MQTT
// 3.1.1, §2.3.1), pero la v2.7.9 los compara entre sí: si el dispositivo se
// suscribe con el 5 mientras no confirmó el mensaje 5 del broker, lo da por
// repetido. Se le pasa otro número, y prepararRespuesta repone el del cliente.
func (h *hookMQTT) OnPacketRead(cl *mochi.Client, pk packets.Packet) (packets.Packet, error) {
	if pk.FixedHeader.Type != packets.Subscribe && pk.FixedHeader.Type != packets.Unsubscribe {
		return pk, nil
	}
	conexion, ok := cl.Net.Conn.(*conexionMQTT)
	if !ok || pk.PacketID == 0 {
		return pk, nil
	}
	// El broker numera desde 1: los últimos son los que más tarda en usar.
	for id := uint16(65535); id > 0; id-- {
		if _, enUso := cl.State.Inflight.Get(id); !enUso {
			conexion.idPedido, conexion.idInterno = pk.PacketID, id
			pk.PacketID = id
			break
		}
	}
	return pk, nil
}

func prepararRespuesta(cl *mochi.Client, pk packets.Packet) packets.Packet {
	if conexion, ok := cl.Net.Conn.(*conexionMQTT); ok && conexion.idInterno != 0 && pk.PacketID == conexion.idInterno {
		pk.PacketID, conexion.idInterno = conexion.idPedido, 0
	}
	return pk
}
