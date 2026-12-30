// Package sesion es la parte de la seguridad que comparten los tres clientes:
// proteger lo que se envía y verificar lo que se recibe.
package sesion

import (
	"errors"
	"fmt"
	"log"

	"github.com/sensorwave-dev/sensorwave/middleware"
	"github.com/sensorwave-dev/sensorwave/middleware/internal/contador"
	"github.com/sensorwave-dev/sensorwave/middleware/internal/seguridad"
)

var (
	errSinSello  = errors.New("no está sellado por el servidor")
	errRepetido  = errors.New("repetido")
	errCifrado   = errors.New("está cifrado y el cliente no tiene seguridad (falta ConSeguridad)")
	errOtroLugar = errors.New("no corresponde a la suscripción")
)

// Sesion protege los mensajes de un dispositivo. Una Sesion nil es un cliente
// sin seguridad: los mensajes pasan sin cambios.
type Sesion struct {
	claves  *seguridad.Claves
	archivo *contador.Archivo
	cuenta  *contador.Cuenta
}

// Abrir arma la sesión según las opciones de Conectar; nil si no hay seguridad.
func Abrir(opciones []middleware.ConectarOpcion) (*Sesion, error) {
	var o middleware.OpcionesConexion
	for _, op := range opciones {
		op(&o)
	}
	if o.Seguridad == nil {
		return nil, nil
	}
	claves, err := seguridad.Derivar(o.Seguridad.ID, o.Seguridad.Clave)
	if err != nil {
		return nil, fmt.Errorf("seguridad: %w", err)
	}
	archivo, err := contador.Abrir(o.Seguridad.ArchivoContadores, log.Printf)
	if err != nil {
		return nil, fmt.Errorf("seguridad: %w", err)
	}
	return &Sesion{claves: claves, archivo: archivo, cuenta: archivo.Cuenta(claves.Huella())}, nil
}

// Cerrar libera el archivo de números. Se llama una sola vez.
func (s *Sesion) Cerrar() {
	if s == nil {
		return
	}
	if err := s.archivo.Cerrar(); err != nil {
		log.Printf("seguridad: %v", err)
	}
}

func cabecera(m middleware.Mensaje) seguridad.Cabecera {
	return seguridad.Cabecera{Tipo: seguridad.TipoMensaje, Topico: m.Topico, QoS: m.QoS,
		Interno: m.Interno, Original: m.Original, MensajeID: m.MensajeID}
}

// Proteger cifra y sella un mensaje antes de enviarlo.
func (s *Sesion) Proteger(m middleware.Mensaje) (middleware.Mensaje, error) {
	if s == nil {
		return m, nil
	}
	numero, err := s.cuenta.Siguiente()
	if err != nil {
		return m, err
	}
	m.Payload, err = s.claves.Cifrar(seguridad.Ida, cabecera(m), numero, m.Payload)
	m.KID = s.claves.KID()
	return m, err
}

// Credencial autentica un pedido sin mensaje. Hay que pedir una por intento:
// sirve una sola vez.
func (s *Sesion) Credencial(tipo seguridad.Tipo, topico, id string) (kid, credencial string, err error) {
	numero, err := s.cuenta.Siguiente()
	if err != nil {
		return "", "", err
	}
	credencial, err = s.claves.Credencial(seguridad.Cabecera{Tipo: tipo, Topico: topico, MensajeID: id}, numero)
	return s.claves.KID(), credencial, err
}

// Abrir verifica un mensaje recibido por la suscripción a filtro y devuelve su
// contenido. Con error, el mensaje se descarta.
func (s *Sesion) Abrir(m middleware.Mensaje, filtro string) (middleware.Mensaje, error) {
	if s == nil {
		if m.KID != "" {
			return m, errCifrado
		}
		return m, nil
	}
	if m.KID != s.claves.KID() {
		return m, errSinSello
	}
	numero, contenido, err := s.claves.Abrir(seguridad.Vuelta, cabecera(m), m.Payload)
	if err != nil {
		return m, err
	}
	// Lo que indica el transporte no está sellado: alguien en la red podría
	// entregar un mensaje por otra suscripción.
	canon, err := middleware.NormalizarYValidarTopico(filtro, true)
	if err != nil || !middleware.CoincideFiltro(m.Topico, canon) {
		return m, errOtroLugar
	}
	if s.cuenta.Recibir(numero) != seguridad.Nuevo {
		return m, errRepetido
	}
	m.Payload, m.KID = contenido, ""
	return m, nil
}
