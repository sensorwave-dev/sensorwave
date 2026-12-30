package middleware

// CallbackFunc recibe cada mensaje de una suscripción.
//
// Desde el callback se puede usar el cliente: publicar (también con QoS 1),
// suscribir, desuscribir y desconectar. Un callback lento demora los mensajes
// siguientes: un riego de varios minutos va en una gorutina aparte.
type CallbackFunc func(topico string, payload []byte)

// Cliente es la interfaz común para todos los clientes de protocolo.
// Los métodos que pueden fallar devuelven error categorizado
// (ver middleware/internal/errores).
type Cliente interface {
	Desconectar()
	Publicar(topico string, mensaje interface{}, opciones ...PublicarOpcion) error
	Suscribir(topico string, manejador CallbackFunc) error
	Desuscribir(topico string) error
}

// PublicarOpcion es una función que modifica un mensaje antes de enviarlo
type PublicarOpcion func(*Mensaje) error

// ConQoS crea una opción para especificar el QoS del mensaje (0 o 1)
func ConQoS(qos int) PublicarOpcion {
	return func(m *Mensaje) error {
		m.QoS = qos
		return nil
	}
}

// Mensaje representa un mensaje en el sistema
type Mensaje struct {
	Original  bool   `json:"original"`
	Topico    string `json:"topico"`
	Payload   []byte `json:"payload"`
	Interno   bool   `json:"interno"`
	QoS       int    `json:"qos,omitempty"`
	MensajeID string `json:"mensajeId,omitempty"`
	// KID es el dispositivo con cuya clave está cifrado Payload; vacío si no
	// está cifrado. Lo completan los clientes y el servidor.
	KID string `json:"kid,omitempty"`
}

// EsquemaSeguridad precede a la credencial en la clave de MQTT y en el
// encabezado Authorization de HTTP.
const EsquemaSeguridad = "SensorWave"

// ConectarOpcion configura la conexión de un cliente.
type ConectarOpcion func(*OpcionesConexion)

// OpcionesConexion son las opciones reunidas por Conectar.
type OpcionesConexion struct {
	Seguridad *Seguridad // nil: sin seguridad
}

// Seguridad identifica a un dispositivo ante el servidor.
type Seguridad struct {
	ID                string
	Clave             []byte
	ArchivoContadores string
}

// ConSeguridad hace que el cliente cifre y selle todo lo que envía, y que
// descarte lo que reciba sin el sello del servidor. El servidor tiene que tener
// el mismo id y la misma clave en Config.Dispositivos.
//
// La clave son 32 bytes al azar, distintos para cada dispositivo. No sirve una
// contraseña escrita a mano: se podría adivinar a partir de un mensaje grabado.
//
// archivoContadores guarda los números de los mensajes, para que no se repitan
// después de un reinicio. Conviene una ruta completa y configurable: si cambia,
// es como perder el archivo. Pueden compartirlo varias conexiones del mismo
// programa, pero no dos programas a la vez.
//
// El tópico, quién habla y cuándo quedan a la vista, y las confirmaciones no se
// protegen: para una orden crítica, espere que el dispositivo publique su
// estado.
func ConSeguridad(id string, clave []byte, archivoContadores string) ConectarOpcion {
	return func(o *OpcionesConexion) {
		o.Seguridad = &Seguridad{ID: id, Clave: clave, ArchivoContadores: archivoContadores}
	}
}
