package servidor

import (
	"log/slog"
	"net"
	"sync"
	"time"

	"github.com/mochi-mqtt/server/v2/listeners"
)

// plazoConnectMQTT es lo que puede tardar una conexión nueva en enviar el
// CONNECT. mochi no pone ninguno: una conexión muda quedaría abierta para
// siempre (N13). Después del CONNECT, mochi lo reemplaza por el del keepalive.
const plazoConnectMQTT = 10 * time.Second

// tcpNoDelayListener es un listener TCP que desactiva el algoritmo de Nagle
// (TCP_NODELAY=true) en cada conexión aceptada. Esto reduce la latencia de
// paquetes pequeños (eco PUBLISH QoS0) que el broker envía al suscriptor.
//
// También lleva la cuenta de sus conexiones, para poder cerrarlas todas sin
// depender de mochi (ver Close).
type tcpNoDelayListener struct {
	id           string
	address      string
	listen       net.Listener
	log          *slog.Logger
	plazoConnect time.Duration

	mu         sync.Mutex
	cerrado    bool
	conexiones map[*conexionMQTT]struct{}
	atendiendo sync.WaitGroup // una por conexión
}

// newTCPNoDelay crea un listener TCP con Nagle desactivado.
func newTCPNoDelay(id, address string) *tcpNoDelayListener {
	return &tcpNoDelayListener{
		id:           id,
		address:      address,
		plazoConnect: plazoConnectMQTT,
		conexiones:   make(map[*conexionMQTT]struct{}),
	}
}

func (l *tcpNoDelayListener) ID() string       { return l.id }
func (l *tcpNoDelayListener) Address() string  { return l.address }
func (l *tcpNoDelayListener) Protocol() string { return listeners.TypeTCP }

func (l *tcpNoDelayListener) Init(log *slog.Logger) error {
	l.log = log
	var err error
	l.listen, err = net.Listen("tcp", l.address)
	return err
}

func (l *tcpNoDelayListener) Serve(establish listeners.EstablishFn) {
	for {
		conn, err := l.listen.Accept()
		if err != nil {
			return
		}
		c := &conexionMQTT{Conn: conn, fin: make(chan struct{})}
		if !l.registrar(c) {
			_ = conn.Close()
			return
		}
		// Desactivar Nagle en cada conexión aceptada.
		if tcpConn, ok := conn.(*net.TCPConn); ok {
			_ = tcpConn.SetNoDelay(true)
		}
		_ = conn.SetDeadline(time.Now().Add(l.plazoConnect))
		go func() {
			defer l.quitar(c)
			if err := establish(l.id, c); err != nil {
				l.log.Warn("", "error", err)
			}
		}()
	}
}

// registrar anota una conexión nueva; devuelve false si ya se está cerrando.
func (l *tcpNoDelayListener) registrar(c *conexionMQTT) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.cerrado {
		return false
	}
	l.conexiones[c] = struct{}{}
	l.atendiendo.Add(1)
	return true
}

// quitar se llama cuando mochi terminó de atender una conexión.
func (l *tcpNoDelayListener) quitar(c *conexionMQTT) {
	l.mu.Lock()
	delete(l.conexiones, c)
	l.mu.Unlock()
	if c.alTerminar != nil {
		c.alTerminar()
	}
	close(c.fin)
	l.atendiendo.Done()
}

// Close cierra el puerto, corta todas las conexiones y espera que se terminen
// de atender.
//
// No usa la función que recibe de mochi para desconectar a los clientes
// (closeListenerClients): en la v2.7.9 se bloquea para siempre si un cliente se
// desconecta a la vez (https://github.com/mochi-mqtt/server/issues/488), no
// alcanza a las conexiones que todavía no completaron el CONNECT y espera sin
// límite a un cliente que dejó de leer. Cortar la conexión resuelve los tres
// casos; a cambio, un cliente MQTT 5 no recibe el DISCONNECT con el motivo. En
// MQTT 3.1.1 el servidor no envía ese paquete.
func (l *tcpNoDelayListener) Close(listeners.CloseFn) {
	l.mu.Lock()
	l.cerrado = true
	if l.listen != nil {
		_ = l.listen.Close()
	}
	for c := range l.conexiones {
		_ = c.Close()
	}
	l.mu.Unlock()
	l.atendiendo.Wait() // sin el mutex: quitar lo necesita
}
