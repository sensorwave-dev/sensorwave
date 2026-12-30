package servidor

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"

	"github.com/sensorwave-dev/sensorwave/middleware"
	"github.com/sensorwave-dev/sensorwave/middleware/internal/contador"
	"github.com/sensorwave-dev/sensorwave/middleware/internal/seguridad"
)

// Seguridad entre los dispositivos y el servidor (falencias 64 y 86). El
// formato está en docs/formato-seguridad.md.
//
// Con Config.Dispositivos se niega por defecto: todo pedido tiene que llevar el
// sello de un dispositivo de la lista y estar entre sus permisos. El servidor
// abre cada mensaje y lo vuelve a cifrar para cada suscriptor.

// Dispositivo es quien puede conectarse al servidor, y qué puede hacer.
type Dispositivo struct {
	// ID identifica al dispositivo: hasta 64 letras, números, '-', '_' o '.'.
	// Viaja a la vista.
	ID string
	// Clave son 32 bytes al azar, distintos para cada dispositivo. No sirve una
	// contraseña escrita a mano: se podría adivinar a partir de un mensaje
	// grabado.
	Clave []byte
	// Publica son los tópicos en los que puede publicar. Admite comodines.
	Publica []string
	// Suscribe son los tópicos a los que se puede suscribir. Admite comodines.
	// Una suscripción con comodines se acepta si entra completa en uno de ellos.
	Suscribe []string
}

var (
	errNoAutenticado = errors.New("no autenticado")
	errSinPermiso    = errors.New("sin permiso")
	errNoConfigurado = errors.New("el mensaje está cifrado y el servidor no tiene dispositivos configurados")
	// ErrSinSeguridad: el servidor se creó sin Dispositivos. La seguridad no se
	// puede encender con el servidor en marcha.
	ErrSinSeguridad = errors.New("el servidor se creó sin Dispositivos")
)

// acceso son los dispositivos autorizados; nil si el servidor acepta a
// cualquiera.
type acceso struct {
	archivo *contador.Archivo
	lista   atomic.Pointer[map[string]*autorizado]
}

// autorizado es un dispositivo de la lista vigente. No cambia: al cambiar la
// lista, uno modificado se reemplaza por otro.
type autorizado struct {
	Dispositivo
	claves *seguridad.Claves
	cuenta *contador.Cuenta
}

// crearAcceso abre el archivo de números y carga los dispositivos.
func (s *Servidor) crearAcceso() error {
	if s.cfg.Dispositivos == nil {
		s.log.Print("Aviso - El servidor acepta a cualquiera y nada viaja cifrado (Config.Dispositivos no está configurado)")
		return nil
	}
	archivo, err := contador.Abrir(s.cfg.ArchivoContadores, s.log.Printf)
	if err != nil {
		return fmt.Errorf("config: %w", err)
	}
	a := &acceso{archivo: archivo}
	lista, err := a.preparar(s.cfg.Dispositivos)
	if err != nil {
		_ = archivo.Cerrar()
		return fmt.Errorf("config: %w", err)
	}
	a.lista.Store(&lista)
	s.acceso = a
	return nil
}

func (s *Servidor) cerrarAcceso() error {
	if s.acceso == nil {
		return nil
	}
	return s.acceso.archivo.Cerrar()
}

func normalizarPermisos(campo string, filtros []string) ([]string, error) {
	var salida []string
	for _, f := range filtros {
		canon, err := middleware.NormalizarYValidarTopico(f, true)
		if err != nil || middleware.EsNombreReservado(canon) {
			return nil, fmt.Errorf("%s: permiso inválido %q", campo, f)
		}
		salida = append(salida, canon)
	}
	return salida, nil
}

// preparar valida una lista completa y deriva las claves.
func (a *acceso) preparar(dispositivos []Dispositivo) (map[string]*autorizado, error) {
	lista := make(map[string]*autorizado, len(dispositivos))
	porClave := make(map[string]string, len(dispositivos))
	for i, d := range dispositivos {
		claves, err := seguridad.Derivar(d.ID, d.Clave)
		if err != nil {
			return nil, fmt.Errorf("dispositivo %d (%q): %w", i, d.ID, err)
		}
		if _, repetido := lista[d.ID]; repetido {
			return nil, fmt.Errorf("dispositivo %q: ID repetido", d.ID)
		}
		if otro, repetida := porClave[string(d.Clave)]; repetida {
			return nil, fmt.Errorf("dispositivo %q: tiene la misma clave que %q", d.ID, otro)
		}
		porClave[string(d.Clave)] = d.ID
		if d.Publica, err = normalizarPermisos("Publica", d.Publica); err == nil {
			d.Suscribe, err = normalizarPermisos("Suscribe", d.Suscribe)
		}
		if err != nil {
			return nil, fmt.Errorf("dispositivo %q: %w", d.ID, err)
		}
		d.Clave = slices.Clone(d.Clave)
		lista[d.ID] = &autorizado{Dispositivo: d, claves: claves}
	}
	for _, d := range lista {
		d.cuenta = a.archivo.Cuenta(d.claves.Huella())
	}
	return lista, nil
}

func (d *autorizado) igual(otro *autorizado) bool {
	return d.claves.Huella() == otro.claves.Huella() &&
		slices.Equal(d.Publica, otro.Publica) && slices.Equal(d.Suscribe, otro.Suscribe)
}

func (a *acceso) buscar(kid string) *autorizado { return (*a.lista.Load())[kid] }

// vigente indica si d sigue en la lista, sin cambios.
func (a *acceso) vigente(d *autorizado) bool { return a.buscar(d.ID) == d }

func permitido(topico string, permisos []string) bool {
	for _, p := range permisos {
		if middleware.FiltroContenido(topico, p) {
			return true
		}
	}
	return false
}

// FijarDispositivos reemplaza la lista de dispositivos sin reiniciar. Los que
// se quitan o cambian se desconectan; los demás no se enteran. Si la lista
// tiene un error, queda la anterior.
func (s *Servidor) FijarDispositivos(dispositivos []Dispositivo) error {
	if s.acceso == nil {
		return ErrSinSeguridad
	}
	s.muAcceso.Lock()
	defer s.muAcceso.Unlock()
	nueva, err := s.acceso.preparar(dispositivos)
	if err != nil {
		return err
	}
	anterior := *s.acceso.lista.Load()
	afuera := make(map[*autorizado]bool)
	for id, d := range anterior {
		if n, sigue := nueva[id]; sigue && n.igual(d) {
			nueva[id] = d
		} else {
			afuera[d] = true
		}
	}
	s.acceso.lista.Store(&nueva)
	if len(afuera) > 0 {
		s.desconectarMQTT(afuera)
		s.desconectarHTTP(afuera)
		s.desconectarCoAP(afuera)
	}
	return nil
}

// autenticar verifica la credencial de un pedido sin mensaje (conectar,
// suscribir o desuscribir).
func (s *Servidor) autenticar(kid, credencial string, cab seguridad.Cabecera) (*autorizado, error) {
	if s.acceso == nil {
		if kid != "" || credencial != "" {
			return nil, errNoConfigurado
		}
		return nil, nil
	}
	d := s.acceso.buscar(kid)
	if d == nil {
		return nil, errNoAutenticado
	}
	numero, err := d.claves.AbrirCredencial(cab, credencial)
	if err != nil {
		return nil, errNoAutenticado
	}
	if d.cuenta.Recibir(numero) != seguridad.Nuevo {
		return nil, fmt.Errorf("%w: credencial ya usada", errNoAutenticado)
	}
	return d, nil
}

// admitir verifica un mensaje publicado y le deja el contenido abierto.
// repetido es un reenvío de algo ya recibido: se confirma, sin distribuirlo.
func (s *Servidor) admitir(m *Mensaje) (repetido bool, err error) {
	if s.acceso == nil {
		if m.KID != "" {
			return false, errNoConfigurado
		}
		return false, nil
	}
	d := s.acceso.buscar(m.KID)
	if d == nil {
		return false, errNoAutenticado
	}
	numero, contenido, err := d.claves.Abrir(seguridad.Ida, cabeceraDe(*m), m.Payload)
	if err != nil {
		return false, errNoAutenticado
	}
	topico, err := middleware.NormalizarYValidarTopico(m.Topico, false)
	if err != nil || !permitido(topico, d.Publica) {
		return false, errSinPermiso
	}
	m.Payload, m.KID = contenido, ""
	switch d.cuenta.Recibir(numero) {
	case seguridad.Viejo:
		return false, fmt.Errorf("%w: número anterior a los recibidos", errNoAutenticado)
	case seguridad.Repetido:
		return true, nil
	}
	return false, nil
}

func cabeceraDe(m Mensaje) seguridad.Cabecera {
	return seguridad.Cabecera{Tipo: seguridad.TipoMensaje, Topico: m.Topico, QoS: m.QoS,
		Interno: m.Interno, Original: m.Original, MensajeID: m.MensajeID}
}

// cifrarPara devuelve el mensaje cifrado para un suscriptor. d es nil si el
// servidor no tiene seguridad: el mensaje sale como está.
func (s *Servidor) cifrarPara(d *autorizado, m Mensaje) (Mensaje, error) {
	if s.acceso == nil {
		return m, nil
	}
	if d == nil {
		return Mensaje{}, errNoAutenticado
	}
	numero, err := d.cuenta.Siguiente()
	if err != nil {
		return Mensaje{}, err
	}
	m.Payload, err = d.claves.Cifrar(seguridad.Vuelta, cabeceraDe(m), numero, m.Payload)
	if err != nil {
		return Mensaje{}, err
	}
	m.KID = d.ID
	return m, nil
}

// credencialMQTT separa usuario y clave de un CONNECT.
func credencialMQTT(usuario, clave []byte) (kid, credencial string, ok bool) {
	credencial, ok = strings.CutPrefix(string(clave), middleware.EsquemaSeguridad+" ")
	return string(usuario), credencial, ok
}

// credencialHTTP lee "Authorization: SensorWave <kid> <credencial>".
func credencialHTTP(encabezado string) (kid, credencial string) {
	resto, ok := strings.CutPrefix(encabezado, middleware.EsquemaSeguridad+" ")
	if !ok {
		return "", ""
	}
	kid, credencial, _ = strings.Cut(resto, " ")
	return kid, credencial
}
