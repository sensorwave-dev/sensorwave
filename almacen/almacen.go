// Package almacen define el contrato del almacenamiento local del borde.
// Una implementación guarda los puntos de ingesta, los bloques comprimidos
// y los catálogos. El borde sigue eligiendo la compresión.
package almacen

// Punto es una medición todavía no compactada.
// Datos es el gob de la medición.
type Punto struct {
	SerieID int
	Tiempo  int64
	Datos   []byte
}

// Bloque es un tramo de tiempo ya comprimido.
// Datos es el blob que produjo el compresor.
//
// Un bloque se identifica por serie, inicio, fin y Seq. Seq es un número del
// nodo que crece con cada bloque cerrado: dos bloques nunca comparten
// identificación aunque cubran el mismo tramo, y si un tiempo está en varios
// bloques (un dato atrasado o reenviado), vale el de mayor Seq (N20).
type Bloque struct {
	SerieID int
	Inicio  int64
	Fin     int64
	Seq     int64
	Datos   []byte
}

// InfoBloque describe un bloque sin sus datos: su identificación y cuántos
// bytes ocupa comprimido. Sirve para elegir bloques sin cargarlos en memoria.
type InfoBloque struct {
	Inicio int64
	Fin    int64
	Seq    int64
	Tamaño int64
}

// Almacen es el almacenamiento local de un nodo.
// Quien lo implementa cubre ingesta, bloques y catálogos en un solo abrir.
//
// Durabilidad. Cuando un método que escribe devuelve nil, el cambio ya está en
// el disco y sobrevive a un corte de luz. La única excepción es AgregarPunto
// con forzar=false. Un corte de luz nunca daña lo ya guardado ni deja a medias
// una operación: CerrarBloque y BorrarSerie se ven enteras o no se ven.
//
// Para agregar un motor: implementar esta interfaz en almacen/<motor>, sumarlo
// a abrirMotor (borde/borde.go) y a los motores de contrato_test.go. Esos
// tests no simulan un corte de luz, porque cada motor necesita su propia forma
// de hacerlo: hay que probarlo aparte.
type Almacen interface {
	// AgregarPunto guarda una medición, visible enseguida para las lecturas.
	// Con forzar=true vuelve cuando está en el disco. Con forzar=false puede
	// volver antes: un corte de luz puede perderla hasta el próximo
	// Sincronizar o la próxima escritura forzada (44). Un motor que no
	// distinga los dos casos tiene que forzar siempre. Insertar lo usa, y si con ese
	// punto se llega a TamañoBloque el coordinador sigue con
	// PuntosIngestaAntiguos y CerrarBloque. Si ya había un punto de ingesta
	// con ese tiempo, lo reemplaza y devuelve nuevo=false: el borde no lo
	// cuenta dos veces (45).
	AgregarPunto(p Punto, forzar bool) (nuevo bool, err error)

	// Sincronizar vuelve cuando todo lo escrito antes de llamarlo está en el
	// disco, de todas las series. El borde lo llama cada
	// IntervaloSincronizacion y al cerrar.
	Sincronizar() error

	// PuntosIngestaAntiguos devuelve los n puntos de menor tiempo de la serie.
	// No los borra. Equivale a leer los más antiguos de la ingesta.
	PuntosIngestaAntiguos(serieID, n int) ([]Punto, error)

	// PuntosEnRango devuelve los puntos de ingesta con tiempo en [desde, hasta].
	// Lo usan ConsultarRango y las consultas que parten de ahí.
	PuntosEnRango(serieID int, desde, hasta int64) ([]Punto, error)

	// UltimoPunto devuelve la medición de ingesta con mayor tiempo.
	// ConsultarUltimoPunto sin rango lo usa.
	UltimoPunto(serieID int) (Punto, bool, error)

	// CerrarBloque publica el bloque y borra de la ingesta los tiempos
	// indicados, o no cambia nada. Ignora bloque.Seq: asigna la siguiente
	// secuencia del nodo, la guarda en la misma operación y la devuelve. tiempos son los que devolvió
	// PuntosIngestaAntiguos y el borde conservó en memoria: no se vuelven
	// a leer. En SQLite la transacción hace INSERT del bloque y
	// DELETE FROM ingesta WHERE serie_id = ? AND tiempo IN (esos tiempos).
	// No es un DELETE por rango ni un segundo SELECT de los N más antiguos.
	// Si Datos está vacío, solo borra esos tiempos, no escribe bloque y
	// devuelve 0.
	CerrarBloque(bloque Bloque, tiempos []int64) (seq int64, err error)

	// BloquesEnRango recorre bloques que solapan [desde, hasta], con sus
	// datos. Es para las consultas por rango; para elegir un bloque sin
	// cargar los demás, InfoBloques y ObtenerBloque.
	BloquesEnRango(serieID int, desde, hasta int64) (IterBloques, error)

	// InfoBloques lista los bloques de la serie con su tamaño, sin devolver
	// los datos.
	InfoBloques(serieID int) ([]InfoBloque, error)

	// ObtenerBloque devuelve los datos de un bloque por su identificación
	// exacta.
	ObtenerBloque(serieID int, inicio, fin, seq int64) ([]byte, bool, error)

	// BorrarBloque elimina un bloque cerrado. EjecutarCicloS3 lo usa
	// después de subir ese bloque.
	BorrarBloque(serieID int, inicio, fin, seq int64) error

	// BorrarDatosDeSerie elimina los puntos y los bloques de la serie.
	BorrarDatosDeSerie(serieID int) error

	// GuardarSerie persiste la ficha. CrearSerie lo usa.
	// ObtenerSeries y los listados públicos leen la caché que Crear llena.
	GuardarSerie(path string, valor []byte) error
	ObtenerSerie(path string) ([]byte, bool, error)
	ListarSeries() (IterClave, error)

	// BorrarSerie saca la ficha, los puntos y los bloques en un solo paso.
	BorrarSerie(path string, serieID int) error

	// GuardarRegla persiste una regla. AgregarRegla, ActualizarRegla y
	// HabilitarRegla lo usan. ListarReglas de Almacen lo usa Crear.
	GuardarRegla(id string, valor []byte) error
	ObtenerRegla(id string) ([]byte, bool, error)
	ListarReglas() (IterClave, error)
	BorrarRegla(id string) error

	// El identificador del nodo. ObtenerNodoID público lee la memoria
	// que Crear cargó con estos métodos.
	GuardarNodoID(id string) error
	ObtenerNodoID() (string, bool, error)

	// Tags del nodo. GuardarTagsNodo(nil) los borra.
	GuardarTagsNodo(valor []byte) error
	ObtenerTagsNodo() ([]byte, bool, error)

	// Contador del nodo: el último SerieId asignado, no un conteo por serie.
	GuardarContador(valor []byte) error
	ObtenerContador() ([]byte, bool, error)

	// Si el motor de reglas está habilitado (1) o no (0). Sin valor guardado,
	// el borde lo considera habilitado.
	GuardarEstadoMotor(valor []byte) error
	ObtenerEstadoMotor() ([]byte, bool, error)

	// Eliminaciones pendientes de subir. EliminarSerie guarda; EjecutarCicloS3
	// lista, reescribe y borra.
	GuardarPendiente(serieID int, valor []byte) error
	ListarPendientes() (IterPendiente, error)
	BorrarPendiente(serieID int) error

	Cerrar() error
}

// IterBloques recorre bloques. Bloque solo vale hasta el siguiente movimiento.
type IterBloques interface {
	Siguiente() bool
	Bloque() Bloque
	Error() error
	Close() error
}

// IterClave recorre fichas identificadas por un nombre.
// Clave y Valor solo valen hasta el siguiente movimiento.
type IterClave interface {
	Siguiente() bool
	Clave() string
	Valor() []byte
	Error() error
	Close() error
}

// IterPendiente recorre eliminaciones pendientes.
// Valor solo vale hasta el siguiente movimiento.
type IterPendiente interface {
	Siguiente() bool
	SerieID() int
	Valor() []byte
	Error() error
	Close() error
}
