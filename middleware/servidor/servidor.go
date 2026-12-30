package servidor

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	mochi "github.com/mochi-mqtt/server/v2"
	"github.com/plgd-dev/go-coap/v3/mux"
	coapNet "github.com/plgd-dev/go-coap/v3/net"
	udpServer "github.com/plgd-dev/go-coap/v3/udp/server"
)

// Servidor es una instancia del middleware: el broker MQTT embebido, el
// servidor HTTP (SSE) y el servidor CoAP, con su propio estado (suscriptores,
// observaciones, mensajes pendientes) y su propia configuración.
//
// Antes todo era estado global del paquete (falencia 68): un solo middleware
// por proceso, sin forma de detenerlo, con errores de arranque que terminaban
// el proceso (log.Fatalf) y una carrera al arrancar los protocolos en
// goroutines separadas (el reenvío a MQTT leía el broker mientras se creaba).
//
// Uso:
//
//	s, err := servidor.Nuevo(servidor.Config{
//		MQTT: []servidor.Escucha{{Direccion: ":1883"}},
//		HTTP: []servidor.Escucha{{Direccion: ":8080"}},
//		CoAP: []servidor.Escucha{{Direccion: ":5683"}},
//	})
//	if err != nil { ... }
//	if err := s.Iniciar(); err != nil { ... }
//	defer s.Cerrar(context.Background())
//
// Un protocolo puede escuchar en varios puertos (por ejemplo, uno sin cifrar
// y otro con TLS más adelante): todos comparten el mismo estado, así que un
// mensaje que entra por un puerto llega a los suscriptores de todos.
type Servidor struct {
	cfg Config
	log *log.Logger

	// Ciclo de vida (protegido por vida)
	vida        sync.Mutex
	iniciado    bool
	cerrado     bool
	direcciones map[Protocolo][]net.Addr

	// fin se cierra en Cerrar: corta las SSE, los reenvíos QoS 1 pendientes
	// y la revisión periódica de CoAP. ctx se cancela al mismo tiempo (envíos
	// CoAP que esperan un ACK).
	fin      chan struct{}
	ctx      context.Context
	cancelar context.CancelFunc

	// acceso son los dispositivos autorizados (acceso.go); nil si no se
	// configuraron. muAcceso ordena los cambios de la lista.
	acceso   *acceso
	muAcceso sync.Mutex

	// Tareas en segundo plano (reenvíos, observadores, bucles de servicio):
	// Cerrar espera que terminen.
	muTareas  sync.Mutex
	sinTareas bool
	tareas    sync.WaitGroup

	// MQTT: broker es nil si no hay puertos MQTT.
	broker       *mochi.Server
	sesionesMQTT *sesionesMQTT // última conexión de cada ClientID

	// HTTP
	muHTTP            sync.Mutex
	clientesPorTopico map[string]map[string]*Cliente
	clientesPorID     map[string]*Cliente
	inflightHTTP      *InflightTracker // QoS 1 pendientes de ACK por suscriptor
	servidoresHTTP    []*http.Server
	escuchasHTTP      []net.Listener

	// CoAP (observadores_coap.go)
	muCoAP              sync.Mutex
	observadores        map[string][]*observador  // observaciones por filtro
	representaciones    map[string]representacion // último cuerpo notificado por filtro
	conexionesVigiladas map[mux.Conn]struct{}     // conexiones con aviso de cierre
	valorObs            atomic.Int64              // número de secuencia Observe
	servidoresCoAP      []*udpServer.Server
	socketsCoAP         []*coapNet.UDPConn
}

// Escucha es un puerto en el que atiende un protocolo.
type Escucha struct {
	// Direccion es host:puerto, por ejemplo ":1883" o "127.0.0.1:5683".
	// Con el puerto 0 el sistema elige uno libre; Direcciones devuelve el
	// elegido (útil en tests).
	Direccion string
}

// Protocolo identifica un protocolo del middleware en Direcciones.
type Protocolo int

const (
	ProtocoloMQTT Protocolo = iota
	ProtocoloHTTP
	ProtocoloCoAP
)

func (p Protocolo) String() string {
	switch p {
	case ProtocoloMQTT:
		return "MQTT"
	case ProtocoloHTTP:
		return "HTTP"
	case ProtocoloCoAP:
		return "CoAP"
	}
	return fmt.Sprintf("Protocolo(%d)", int(p))
}

// Valores por defecto de Config.
const (
	InactividadCoAPDefecto         = 120 * time.Second
	MaxAgeCoAPDefecto              = 60 * time.Second
	EsperaACKCoAPDefecto           = 45 * time.Second
	MaxSuscriptoresHTTPDefecto     = 1000
	TamBufferSuscriptorHTTPDefecto = 256
	TimeoutCabeceraHTTPDefecto     = 10 * time.Second
)

// Config es la configuración de un Servidor. Los valores cero toman los
// valores por defecto; se fija en Nuevo y no se puede cambiar después.
type Config struct {
	// Puertos de cada protocolo; un protocolo sin puertos queda apagado.
	MQTT []Escucha
	HTTP []Escucha
	CoAP []Escucha

	// Dispositivos son los que pueden conectarse, con su clave y sus permisos.
	// Con esta lista se rechaza todo lo demás, en todos los puertos; vacía pero
	// no nil, se rechaza a todos. Sin ella (nil) el servidor acepta a cualquiera
	// y nada viaja cifrado. Se cambia en marcha con FijarDispositivos.
	Dispositivos []Dispositivo
	// ArchivoContadores guarda los números de los mensajes cifrados, para que un
	// mensaje grabado no sirva después de un reinicio. Es obligatorio con
	// Dispositivos. Conviene una ruta completa y configurable: si cambia, es
	// como perder el archivo.
	ArchivoContadores string

	// InactividadCoAP es el tiempo sin recibir nada de un dispositivo CoAP
	// tras el cual se cierra su conexión y se borran sus observaciones. Pasado
	// un cuarto de ese tiempo en silencio, el servidor le manda un ping CoAP
	// (y repite); un dispositivo vivo lo responde aunque no haga nada más
	// (monitor_coap.go). Por defecto, 120 s.
	InactividadCoAP time.Duration
	// MaxAgeCoAP se envía como Max-Age en las notificaciones (RFC 7641
	// §4.3.1). Los clientes de SensorWave se vuelven a registrar si pasan
	// Max-Age + 5-15 s sin notificaciones (§3.3.1). Mínimo 1 s; por defecto,
	// 60 s.
	MaxAgeCoAP time.Duration
	// EsperaACKCoAP es lo máximo que se espera el ACK de una notificación
	// confirmable (cubre las 4 retransmisiones de go-coap: 2+4+8+16 s). Por
	// defecto, 45 s.
	EsperaACKCoAP time.Duration

	// MaxSuscriptoresHTTP es la cantidad máxima de suscripciones SSE
	// simultáneas; por encima se responde 503. Por defecto, 1000.
	MaxSuscriptoresHTTP int
	// TamBufferSuscriptorHTTP es la cantidad de mensajes pendientes por
	// suscriptor SSE; si se llena (suscriptor lento) se descartan los nuevos.
	// Por defecto, 256.
	TamBufferSuscriptorHTTP int
	// TimeoutCabeceraHTTP limita la lectura de las cabeceras HTTP
	// (Slowloris). El cuerpo y la respuesta no tienen timeout por el flujo
	// SSE. Por defecto, 10 s.
	TimeoutCabeceraHTTP time.Duration

	// Log recibe los mensajes del servidor; nil usa log.Default().
	Log *log.Logger
}

var (
	// ErrYaIniciado: Iniciar se llamó más de una vez.
	ErrYaIniciado = errors.New("el servidor ya fue iniciado")
	// ErrCerrado: el servidor ya se cerró; hay que crear otro con Nuevo.
	ErrCerrado = errors.New("el servidor está cerrado")
)

// validar completa los valores por defecto y rechaza los inválidos.
func (c Config) validar() (Config, error) {
	if len(c.MQTT)+len(c.HTTP)+len(c.CoAP) == 0 {
		return c, errors.New("config: no hay ningún puerto configurado")
	}
	for _, g := range []struct {
		p Protocolo
		e []Escucha
	}{{ProtocoloMQTT, c.MQTT}, {ProtocoloHTTP, c.HTTP}, {ProtocoloCoAP, c.CoAP}} {
		for i, e := range g.e {
			if e.Direccion == "" {
				return c, fmt.Errorf("config: la escucha %s %d no tiene dirección", g.p, i)
			}
		}
	}
	duracion := func(nombre string, v *time.Duration, defecto time.Duration) error {
		if *v < 0 {
			return fmt.Errorf("config: %s negativo (%v)", nombre, *v)
		}
		if *v == 0 {
			*v = defecto
		}
		return nil
	}
	entero := func(nombre string, v *int, defecto int) error {
		if *v < 0 {
			return fmt.Errorf("config: %s negativo (%d)", nombre, *v)
		}
		if *v == 0 {
			*v = defecto
		}
		return nil
	}
	if err := errors.Join(
		duracion("InactividadCoAP", &c.InactividadCoAP, InactividadCoAPDefecto),
		duracion("MaxAgeCoAP", &c.MaxAgeCoAP, MaxAgeCoAPDefecto),
		duracion("EsperaACKCoAP", &c.EsperaACKCoAP, EsperaACKCoAPDefecto),
		entero("MaxSuscriptoresHTTP", &c.MaxSuscriptoresHTTP, MaxSuscriptoresHTTPDefecto),
		entero("TamBufferSuscriptorHTTP", &c.TamBufferSuscriptorHTTP, TamBufferSuscriptorHTTPDefecto),
		duracion("TimeoutCabeceraHTTP", &c.TimeoutCabeceraHTTP, TimeoutCabeceraHTTPDefecto),
	); err != nil {
		return c, err
	}
	if c.Dispositivos != nil && c.ArchivoContadores == "" {
		return c, errors.New("config: falta ArchivoContadores, que es obligatorio con Dispositivos")
	}
	if c.Dispositivos == nil && c.ArchivoContadores != "" {
		return c, errors.New("config: hay ArchivoContadores pero Dispositivos es nil; para rechazar a todos, use una lista vacía")
	}
	// Max-Age viaja en segundos enteros (RFC 7252 §5.10.5)
	if c.MaxAgeCoAP < time.Second {
		return c, fmt.Errorf("config: MaxAgeCoAP debe ser de al menos 1 s (%v)", c.MaxAgeCoAP)
	}
	if c.Log == nil {
		c.Log = log.Default()
	}
	return c, nil
}

// Nuevo valida la configuración y crea el servidor, sin abrir puertos.
func Nuevo(cfg Config) (*Servidor, error) {
	cfg, err := cfg.validar()
	if err != nil {
		return nil, err
	}
	ctx, cancelar := context.WithCancel(context.Background())
	s := &Servidor{
		cfg:                 cfg,
		log:                 cfg.Log,
		direcciones:         make(map[Protocolo][]net.Addr),
		fin:                 make(chan struct{}),
		ctx:                 ctx,
		cancelar:            cancelar,
		sesionesMQTT:        nuevasSesionesMQTT(),
		clientesPorTopico:   make(map[string]map[string]*Cliente),
		clientesPorID:       make(map[string]*Cliente),
		inflightHTTP:        NewInflightTracker(),
		observadores:        make(map[string][]*observador),
		representaciones:    make(map[string]representacion),
		conexionesVigiladas: make(map[mux.Conn]struct{}),
	}
	if err := s.crearAcceso(); err != nil {
		cancelar()
		return nil, err
	}
	if len(cfg.MQTT) > 0 {
		// El broker se crea acá (no en Iniciar): el reenvío a MQTT nunca lo
		// encuentra sin crear.
		s.broker = mochi.New(&mochi.Options{
			InlineClient: true, // habilita Publish en proceso para el reenvío
		})
		// Hook de SensorWave: autenticación y permisos (mochi rechaza todo si
		// ningún hook lo acepta), reenvío a HTTP/CoAP y control del PUBACK.
		if err := s.broker.AddHook(&hookMQTT{s: s}, nil); err != nil {
			cancelar()
			_ = s.cerrarAcceso()
			return nil, fmt.Errorf("MQTT: hook de publicación: %w", err)
		}
	}
	return s, nil
}

// Iniciar abre todos los puertos configurados y empieza a atender. Vuelve
// cuando todos aceptan conexiones. Si alguno no se puede abrir (por ejemplo,
// un puerto ocupado), cierra los que ya abrió y devuelve el error; el
// servidor queda cerrado.
func (s *Servidor) Iniciar() error {
	s.vida.Lock()
	if s.cerrado {
		s.vida.Unlock()
		return ErrCerrado
	}
	if s.iniciado {
		s.vida.Unlock()
		return ErrYaIniciado
	}
	s.iniciado = true
	err := s.abrir()
	s.vida.Unlock()
	if err != nil {
		_ = s.Cerrar(context.Background())
		return err
	}
	return nil
}

// abrir abre los puertos y lanza los bucles de servicio. Se llama con vida
// tomado.
func (s *Servidor) abrir() error {
	// 1. Abrir todos los puertos antes de atender: si uno falla, no quedó
	// ningún protocolo a medias recibiendo mensajes.
	for _, e := range s.cfg.HTTP {
		l, err := net.Listen("tcp", e.Direccion)
		if err != nil {
			return fmt.Errorf("HTTP %s: %w", e.Direccion, err)
		}
		s.escuchasHTTP = append(s.escuchasHTTP, l)
		s.direcciones[ProtocoloHTTP] = append(s.direcciones[ProtocoloHTTP], l.Addr())
	}
	for _, e := range s.cfg.CoAP {
		l, err := coapNet.NewListenUDP("udp", e.Direccion)
		if err != nil {
			return fmt.Errorf("CoAP %s: %w", e.Direccion, err)
		}
		s.socketsCoAP = append(s.socketsCoAP, l)
		s.direcciones[ProtocoloCoAP] = append(s.direcciones[ProtocoloCoAP], l.LocalAddr())
	}
	for i, e := range s.cfg.MQTT {
		// Todos los puertos MQTT son listeners del mismo broker.
		tcp := newTCPNoDelay(fmt.Sprintf("sensorwave-tcp-%d", i), e.Direccion)
		if err := s.broker.AddListener(tcp); err != nil {
			return fmt.Errorf("MQTT %s: %w", e.Direccion, err)
		}
		s.direcciones[ProtocoloMQTT] = append(s.direcciones[ProtocoloMQTT], tcp.listen.Addr())
	}

	// 2. Atender
	mux := s.muxHTTP()
	for _, l := range s.escuchasHTTP {
		srv := &http.Server{
			Handler:           mux,
			ReadHeaderTimeout: s.cfg.TimeoutCabeceraHTTP, // contra Slowloris (falencia 66)
			// Sin timeout de lectura del cuerpo, de escritura ni de inactividad:
			// el flujo SSE es indefinido.
		}
		s.servidoresHTTP = append(s.servidoresHTTP, srv)
		l := l
		s.lanzar(func() { _ = srv.Serve(l) })
		s.logf(LOG_HTTP, "Servidor iniciado - Dirección: %v", l.Addr())
	}
	router := s.routerCoAP()
	for _, l := range s.socketsCoAP {
		srv := s.nuevoServidorCoAP(router)
		s.servidoresCoAP = append(s.servidoresCoAP, srv)
		l := l
		s.lanzar(func() {
			if err := srv.Serve(l); err != nil && s.ctx.Err() == nil {
				s.logf(LOG_COAP, "Error - El servidor terminó: %v", err)
			}
		})
		s.logf(LOG_COAP, "Servidor iniciado - Dirección: %v", l.LocalAddr())
	}
	if s.broker != nil {
		// No bloquea: lanza los listeners y el bucle de eventos de mochi.
		if err := s.broker.Serve(); err != nil {
			return fmt.Errorf("MQTT: %w", err)
		}
		for _, a := range s.direcciones[ProtocoloMQTT] {
			s.logf(LOG_MQTT, "Servidor iniciado - Broker embebido en %v", a)
		}
	}
	return nil
}

// Direcciones devuelve las direcciones en las que atiende un protocolo, en el
// orden de la configuración (con el puerto real si se pidió el 0). Vacío si
// el servidor no se inició o el protocolo no está configurado.
func (s *Servidor) Direcciones(p Protocolo) []net.Addr {
	s.vida.Lock()
	defer s.vida.Unlock()
	return append([]net.Addr(nil), s.direcciones[p]...)
}

// Cerrar detiene el servidor: deja de aceptar conexiones, corta las
// suscripciones SSE, borra las observaciones CoAP, desconecta a los clientes
// MQTT y espera que terminen las tareas en segundo plano, como mucho hasta
// que venza ctx. Se puede llamar más de una vez.
func (s *Servidor) Cerrar(ctx context.Context) error {
	s.vida.Lock()
	defer s.vida.Unlock()
	if s.cerrado {
		return nil
	}
	s.cerrado = true

	s.muTareas.Lock()
	s.sinTareas = true
	s.muTareas.Unlock()
	close(s.fin) // las SSE y los reenvíos QoS 1 terminan
	s.cancelar() // los envíos CoAP que esperan un ACK terminan

	var errs []error
	// HTTP: con las SSE cortadas, Shutdown espera el resto de los pedidos.
	for _, srv := range s.servidoresHTTP {
		if err := srv.Shutdown(ctx); err != nil {
			errs = append(errs, fmt.Errorf("HTTP: %w", err))
		}
	}
	for _, l := range s.escuchasHTTP {
		_ = l.Close() // por si no se llegó a atender
	}
	// CoAP: Stop cierra las conexiones; al cerrarse se borran sus
	// observaciones. Se borran también las que quedaran.
	for _, srv := range s.servidoresCoAP {
		srv.Stop()
	}
	for _, l := range s.socketsCoAP {
		_ = l.Close()
	}
	s.muCoAP.Lock()
	for _, lista := range s.observadores {
		for _, o := range append([]*observador(nil), lista...) {
			s.quitarObservadorLocked(o)
		}
	}
	s.muCoAP.Unlock()
	// MQTT y tareas en segundo plano. El cierre del broker no recibe un
	// contexto: se espera aparte para respetar el plazo de ctx.
	hecho := make(chan error, 1)
	go func() {
		var err error
		if s.broker != nil {
			// Cierra los listeners y corta las conexiones
			// (tcpNoDelayListener.Close).
			if err = s.broker.Close(); err != nil {
				err = fmt.Errorf("MQTT: %w", err)
			}
		}
		s.tareas.Wait()
		// Al final: hasta acá se pueden enviar y recibir mensajes.
		hecho <- errors.Join(err, s.cerrarAcceso())
	}()
	select {
	case err := <-hecho:
		errs = append(errs, err) // errors.Join descarta los nil
	case <-ctx.Done():
		errs = append(errs, fmt.Errorf("tareas pendientes al cerrar: %w", ctx.Err()))
	}
	return errors.Join(errs...)
}

// lanzar ejecuta f en una goroutine que Cerrar espera. Devuelve false (y no
// la ejecuta) si el servidor se está cerrando.
func (s *Servidor) lanzar(f func()) bool {
	s.muTareas.Lock()
	defer s.muTareas.Unlock()
	if s.sinTareas {
		return false
	}
	s.tareas.Add(1)
	go func() {
		defer s.tareas.Done()
		f()
	}()
	return true
}

// logf escribe un mensaje con el prefijo del protocolo.
func (s *Servidor) logf(protocolo, formato string, args ...any) {
	s.log.Printf("["+protocolo+"] "+formato, args...)
}
