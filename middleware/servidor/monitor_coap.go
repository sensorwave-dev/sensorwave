package servidor

import (
	"sync"
	"time"

	udpClient "github.com/plgd-dev/go-coap/v3/udp/client"
	udpServer "github.com/plgd-dev/go-coap/v3/udp/server"
)

// Monitor de actividad de cada par CoAP, con ping iniciado por el servidor
// (RFC 7252 §4.3: un mensaje vacío CON que todo extremo CoAP responde con RST).
//
//   - Si pasa Config.InactividadCoAP/4 sin recibir nada de un par, el servidor le
//     manda un ping, y repite con ese intervalo mientras siga en silencio.
//     Cualquier mensaje recibido (incluida la respuesta al ping) cuenta como
//     actividad: un dispositivo vivo, aunque solo reciba y no haga ping ni
//     re-registro (por ejemplo, un cliente de terceros), nunca pierde sus
//     observaciones.
//   - Si pasa Config.InactividadCoAP sin recibir nada (4 ping sin respuesta), se
//     cierra la conexión y se borran sus observaciones (observadores_coap.go).
//
// No se usa options.WithKeepAlive de go-coap porque cuenta un reintento en
// cada revisión periódica del servidor (cada 4 s), no por intervalo: un
// dispositivo se cerraba a los ~46 s en lugar de 120 s, y un ping perdido se
// reintentaba a los 4 s.
type monitorCoAP struct {
	inactividad     time.Duration
	mu              sync.Mutex
	ultimaActividad time.Time
	ultimoPing      time.Time
	cancelarPing    func()
}

func (m *monitorCoAP) Notify() {
	m.mu.Lock()
	m.ultimaActividad = time.Now()
	m.mu.Unlock()
}

func (m *monitorCoAP) CheckInactivity(now time.Time, cc *udpClient.Conn) {
	intervalo := m.inactividad / 4
	m.mu.Lock()
	silencio := now.Sub(m.ultimaActividad)
	if silencio >= m.inactividad {
		cancelar := m.cancelarPing
		m.cancelarPing = nil
		m.mu.Unlock()
		if cancelar != nil {
			cancelar()
		}
		_ = cc.Close()
		return
	}
	if silencio < intervalo || now.Sub(m.ultimoPing) < intervalo {
		m.mu.Unlock()
		return
	}
	m.ultimoPing = now
	anterior := m.cancelarPing
	m.cancelarPing = nil
	m.mu.Unlock()
	if anterior != nil {
		anterior()
	}
	cancelar, err := cc.AsyncPing(m.Notify)
	if err != nil {
		return
	}
	m.mu.Lock()
	m.cancelarPing = cancelar
	m.mu.Unlock()
}

// opcionMonitorCoAP instala monitorCoAP en cada conexión del servidor UDP.
type opcionMonitorCoAP struct {
	inactividad time.Duration
}

func (o opcionMonitorCoAP) UDPServerApply(cfg *udpServer.Config) {
	cfg.CreateInactivityMonitor = func() udpClient.InactivityMonitor {
		return &monitorCoAP{inactividad: o.inactividad, ultimaActividad: time.Now()}
	}
}
