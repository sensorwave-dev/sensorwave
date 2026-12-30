// Package seguridad cifra y sella los mensajes entre un dispositivo y el
// middleware. El formato está en docs/formato-seguridad.md y es el mismo en los
// tres protocolos y en los tres lenguajes; testdata/vectores.json permite
// comprobar otra implementación.
//
// Es seguridad de objeto salto a salto, con aislamiento por dispositivo e
// inspirada en OSCORE (RFC 8613): el servidor abre cada mensaje y lo vuelve a
// cifrar para cada suscriptor con la clave de ese suscriptor.
//
//	bloque = número (8) | azar (4) | contenido cifrado (N) | sello (16)
package seguridad

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/hkdf"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
)

const (
	// LargoClave es el largo de la clave de un dispositivo.
	LargoClave = 32
	// Agregado es lo que ocupa el bloque además del contenido.
	Agregado = largoNumero + largoAzar + largoSello

	largoNumero = 8
	largoAzar   = 4
	largoSello  = 16
	largoKID    = 64
)

// Tipo dice para qué se hizo un bloque. Va en el sello: el pedido de una
// suscripción no sirve, por ejemplo, para dar de baja otra.
type Tipo string

const (
	TipoMensaje     Tipo = "mensaje"
	TipoConectar    Tipo = "conectar"    // MQTT: MensajeID es el ClientID
	TipoSuscribir   Tipo = "suscribir"   // HTTP y CoAP
	TipoDesuscribir Tipo = "desuscribir" // HTTP (MensajeID es el clienteID) y CoAP
)

// Sentido separa las claves de cada dirección: un mensaje de sensor1 no se le
// puede devolver como si fuera del servidor.
type Sentido int

const (
	Ida    Sentido = iota // del dispositivo al servidor
	Vuelta                // del servidor al dispositivo
)

// Cabecera es lo que viaja a la vista y queda cubierto por el sello, además del
// número y del contenido.
type Cabecera struct {
	Tipo      Tipo
	Topico    string
	QoS       int
	Interno   bool
	Original  bool
	MensajeID string
}

var (
	// ErrSello: el bloque no lo hizo quien tiene la clave, o alguien lo cambió.
	ErrSello = errors.New("sello inválido")
	// ErrClave: la clave no tiene LargoClave bytes.
	ErrClave = fmt.Errorf("la clave debe tener %d bytes al azar", LargoClave)
	// ErrID: el identificador de dispositivo está mal escrito.
	ErrID = fmt.Errorf("el ID debe tener entre 1 y %d letras, números, '-', '_' o '.'", largoKID)
)

// ValidarID controla el identificador de un dispositivo. Los caracteres
// permitidos viajan sin cambios en un usuario MQTT, un encabezado HTTP y una
// consulta CoAP.
func ValidarID(kid string) error {
	if kid == "" || len(kid) > largoKID {
		return ErrID
	}
	for _, c := range []byte(kid) {
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9', c == '-', c == '_', c == '.':
		default:
			return ErrID
		}
	}
	return nil
}

// Claves son las claves derivadas de la de un dispositivo.
type Claves struct {
	kid     string
	huella  string
	bloques [2]cipher.Block // por sentido
	sellos  [2][]byte
}

// Derivar calcula las cuatro claves de un dispositivo: cifrar y sellar, de ida
// y de vuelta. HKDF-SHA256, sin sal, con el uso y el kid en info.
func Derivar(kid string, clave []byte) (*Claves, error) {
	if err := ValidarID(kid); err != nil {
		return nil, err
	}
	if len(clave) != LargoClave {
		return nil, ErrClave
	}
	c := &Claves{kid: kid}
	derivar := func(uso string, largo int) ([]byte, error) {
		return hkdf.Key(sha256.New, clave, nil, "sensorwave/"+uso+"/"+kid, largo)
	}
	for sentido, nombre := range [2]string{Ida: "ida", Vuelta: "vuelta"} {
		cifrar, err := derivar("cifrar/"+nombre, 16)
		if err != nil {
			return nil, err
		}
		if c.bloques[sentido], err = aes.NewCipher(cifrar); err != nil {
			return nil, err
		}
		if c.sellos[sentido], err = derivar("sellar/"+nombre, 32); err != nil {
			return nil, err
		}
	}
	huella, err := derivar("huella", 16)
	if err != nil {
		return nil, err
	}
	c.huella = fmt.Sprintf("%x", huella)
	return c, nil
}

// KID es el identificador del dispositivo.
func (c *Claves) KID() string { return c.kid }

// Huella identifica la clave en el archivo de números sin revelarla: una clave
// nueva empieza una cuenta nueva.
func (c *Claves) Huella() string { return c.huella }

// Cifrar cifra el contenido y lo sella junto con la cabecera. El número no se
// puede repetir con la misma clave y el mismo sentido (ver contador).
func (c *Claves) Cifrar(s Sentido, cab Cabecera, numero uint64, contenido []byte) ([]byte, error) {
	var azar [largoAzar]byte
	if _, err := rand.Read(azar[:]); err != nil {
		return nil, err
	}
	return c.cifrarConAzar(s, cab, numero, azar, contenido)
}

func (c *Claves) cifrarConAzar(s Sentido, cab Cabecera, numero uint64, azar [largoAzar]byte, contenido []byte) ([]byte, error) {
	if cab.QoS < 0 || cab.QoS > 1 {
		return nil, fmt.Errorf("qos inválido: %d", cab.QoS)
	}
	fin := largoNumero + largoAzar + len(contenido)
	bloque := make([]byte, fin, fin+sha256.Size)
	binary.BigEndian.PutUint64(bloque, numero)
	copy(bloque[largoNumero:], azar[:])
	c.ctr(s, bloque).XORKeyStream(bloque[largoNumero+largoAzar:], contenido)
	return append(bloque, c.sello(s, cab, bloque)...), nil
}

// Abrir verifica el sello y recién después descifra. No controla si el número
// ya se recibió (ver contador).
func (c *Claves) Abrir(s Sentido, cab Cabecera, bloque []byte) (numero uint64, contenido []byte, err error) {
	if len(bloque) < Agregado || cab.QoS < 0 || cab.QoS > 1 {
		return 0, nil, ErrSello
	}
	fin := len(bloque) - largoSello
	if !hmac.Equal(bloque[fin:], c.sello(s, cab, bloque[:fin])) {
		return 0, nil, ErrSello
	}
	contenido = make([]byte, fin-largoNumero-largoAzar)
	c.ctr(s, bloque).XORKeyStream(contenido, bloque[largoNumero+largoAzar:fin])
	return binary.BigEndian.Uint64(bloque), contenido, nil
}

// ctr arma AES-CTR con el bloque inicial: número (8) | azar (4) | 0 (4). Los
// últimos cuatro bytes cuentan los bloques del mensaje.
func (c *Claves) ctr(s Sentido, bloque []byte) cipher.Stream {
	var inicial [aes.BlockSize]byte
	copy(inicial[:], bloque[:largoNumero+largoAzar])
	return cipher.NewCTR(c.bloques[s], inicial[:])
}

// sello es HMAC-SHA256 recortado a 16 bytes. Cada campo va precedido por su
// largo (4 bytes, big-endian): sin eso, "casa/1" + "0" y "casa/" + "10" darían
// lo mismo.
func (c *Claves) sello(s Sentido, cab Cabecera, cifrado []byte) []byte {
	h := hmac.New(sha256.New, c.sellos[s])
	campo := func(b []byte) {
		var largo [4]byte
		binary.BigEndian.PutUint32(largo[:], uint32(len(b)))
		h.Write(largo[:])
		h.Write(b)
	}
	campo([]byte(cab.Tipo))
	campo([]byte(c.kid))
	campo([]byte(cab.Topico))
	campo([]byte{byte(cab.QoS)})
	campo([]byte{binario(cab.Interno)})
	campo([]byte{binario(cab.Original)})
	campo([]byte(cab.MensajeID))
	campo(cifrado)
	return h.Sum(nil)[:largoSello]
}

func binario(v bool) byte {
	if v {
		return 1
	}
	return 0
}

// Credencial es un bloque sin contenido, en texto: autentica un pedido que no
// lleva mensaje (conectar, suscribir, desuscribir). Sirve una sola vez.
func (c *Claves) Credencial(cab Cabecera, numero uint64) (string, error) {
	bloque, err := c.Cifrar(Ida, cab, numero, nil)
	if err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(bloque), nil
}

// AbrirCredencial verifica una credencial y devuelve su número.
func (c *Claves) AbrirCredencial(cab Cabecera, credencial string) (uint64, error) {
	bloque, err := base64.RawURLEncoding.Strict().DecodeString(credencial)
	if err != nil || len(bloque) != Agregado {
		return 0, ErrSello
	}
	numero, _, err := c.Abrir(Ida, cab, bloque)
	return numero, err
}
