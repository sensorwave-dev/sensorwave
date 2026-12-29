package tipos

import (
	"fmt"
	"time"
)

const (
	// Tópicos de consulta (nube -> borde)
	TopicoConsultaSolicitud = "swctl/nodos/%s/consulta/solicitud/%s"
	TopicoConsultaCancelar  = "swctl/nodos/%s/consulta/cancelar/%s"

	// Tópicos de respuesta (borde -> despachador específico)
	// Permiten N réplicas de despachador sin compartir respuestas.
	TopicoConsultaParte = "swctl/despachadores/%s/consultas/%s/parte/%d"
	TopicoConsultaError = "swctl/despachadores/%s/consultas/%s/error"
)

// ============================================================================
// SOLICITUD DE CONSULTA
// ============================================================================

type TipoConsulta string

const (
	ConsultaRango              TipoConsulta = "rango"
	ConsultaUltimo             TipoConsulta = "ultimo"
	ConsultaAgregacion         TipoConsulta = "agregacion"
	ConsultaAgregacionTemporal TipoConsulta = "agregacion_temporal"
)

// SolicitudControlConsulta representa una solicitud de consulta federada
type SolicitudControlConsulta struct {
	IDConsulta     string       `json:"id_consulta"`
	IDNodo         string       `json:"id_nodo"`
	IDDespachador  string       `json:"id_despachador"` // réplica que debe recibir la respuesta
	TipoConsulta   TipoConsulta `json:"tipo_consulta"`
	TiempoEsperaMs int          `json:"tiempo_espera_ms"` // máximo que la réplica espera sin recibir una parte
	Argumentos     ConsultaArgs `json:"argumentos"`
}

// ConsultaArgs contiene los argumentos de una consulta. Series son los paths
// exactos que se le piden al nodo: el patrón lo resuelve el despachador.
type ConsultaArgs struct {
	Series       []string         `json:"series"`
	TiempoInicio int64            `json:"tiempo_inicio,omitempty"`
	TiempoFin    int64            `json:"tiempo_fin,omitempty"`
	Agregaciones []TipoAgregacion `json:"agregaciones,omitempty"`
	Intervalo    int64            `json:"intervalo,omitempty"`
	// Para consulta de último punto
	TiempoInicioPtr *int64 `json:"tiempo_inicio_ptr,omitempty"`
	TiempoFinPtr    *int64 `json:"tiempo_fin_ptr,omitempty"`
}

// PlazoTotalConsulta es lo máximo que dura una consulta a un nodo aunque siga
// mandando partes. espera es lo máximo sin recibir ninguna.
func PlazoTotalConsulta(espera time.Duration) time.Duration {
	return max(30*time.Second, espera)
}

// ============================================================================
// RESPUESTAS DE CONSULTA
// ============================================================================

// RespuestaControlConsultaParte es una parte de la respuesta de un nodo. Las
// partes van numeradas desde 0. Una parte sin series es una señal de vida: el
// nodo sigue trabajando.
type RespuestaControlConsultaParte struct {
	IDConsulta    string       `json:"id_consulta"`
	IDNodo        string       `json:"id_nodo"`
	IndiceParte   int          `json:"indice_parte"`
	EsUltimaParte bool         `json:"es_ultima_parte"`
	Series        []TrozoSerie `json:"series,omitempty"`
}

// TrozoSerie son filas de una serie, que puede ocupar varias partes. Rango y
// último tienen una columna; las agregaciones, una por función pedida. En la
// agregación temporal, Tiempos es el inicio de cada intervalo con datos.
type TrozoSerie struct {
	Serie    string  `json:"serie"`
	Tiempos  []int64 `json:"tiempos,omitempty"`
	Valores  [][]any `json:"valores,omitempty"`  // [columna][fila]; nil = sin valor (también NaN e infinito)
	Completa bool    `json:"completa,omitempty"` // Es el último trozo de la serie
	Error    string  `json:"error,omitempty"`    // El nodo no pudo leerla
}

// RespuestaControlConsultaError indica que la consulta falló
type RespuestaControlConsultaError struct {
	IDConsulta string `json:"id_consulta"`
	IDNodo     string `json:"id_nodo"`
	Codigo     string `json:"codigo"`
	Mensaje    string `json:"mensaje"`
}

// ============================================================================
// HELPERS DE TÓPICOS
// ============================================================================

// ConstruirTopicoConsultaSolicitud devuelve el tópico de solicitud de consulta
func ConstruirTopicoConsultaSolicitud(idNodo, idConsulta string) string {
	return fmt.Sprintf(TopicoConsultaSolicitud, idNodo, idConsulta)
}

// ConstruirTopicoConsultaCancelar devuelve el tópico de cancelación de consulta
func ConstruirTopicoConsultaCancelar(idNodo, idConsulta string) string {
	return fmt.Sprintf(TopicoConsultaCancelar, idNodo, idConsulta)
}

// ConstruirTopicoRespuestasDespachador devuelve el filtro de suscripción de una réplica
func ConstruirTopicoRespuestasDespachador(idDespachador string) string {
	return fmt.Sprintf("swctl/despachadores/%s/consultas/#", idDespachador)
}

// ConstruirTopicoConsultaParte devuelve el tópico de parte de respuesta
func ConstruirTopicoConsultaParte(idDespachador, idConsulta string, indice int) string {
	return fmt.Sprintf(TopicoConsultaParte, idDespachador, idConsulta, indice)
}

// ConstruirTopicoConsultaError devuelve el tópico de error de consulta
func ConstruirTopicoConsultaError(idDespachador, idConsulta string) string {
	return fmt.Sprintf(TopicoConsultaError, idDespachador, idConsulta)
}

// ============================================================================
// COMANDOS DE ADMINISTRACIÓN (nube -> un borde)
// ============================================================================
//
// Un comando cambia el estado de un nodo (series, reglas, tags). A diferencia
// de las consultas, el despachador no lo cancela: una vez enviado, el nodo lo
// aplica completo o lo rechaza. El nodo descarta un comando vencido (la sesión
// MQTT es persistente y puede entregarlo tarde) y ejecuta una sola vez cada
// id_comando, aunque QoS 1 lo entregue dos veces.

const (
	TopicoComandoSolicitud = "swctl/nodos/%s/comando/%s"
	TopicoComandoRespuesta = "swctl/despachadores/%s/comandos/%s/respuesta"
)

// OperacionComando identifica la operación de un comando remoto. No hay una
// operación para insertar datos: los datos nacen en el borde.
type OperacionComando string

const (
	ComandoCrearSerie      OperacionComando = "crear_serie"
	ComandoEliminarSerie   OperacionComando = "eliminar_serie"
	ComandoCrearRegla      OperacionComando = "crear_regla"
	ComandoActualizarRegla OperacionComando = "actualizar_regla"
	ComandoEliminarRegla   OperacionComando = "eliminar_regla"
	ComandoHabilitarRegla  OperacionComando = "habilitar_regla"
	ComandoHabilitarMotor  OperacionComando = "habilitar_motor"
	ComandoActualizarTags  OperacionComando = "actualizar_tags"
)

// SolicitudControlComando es un comando de administración para un nodo.
type SolicitudControlComando struct {
	IDComando     string            `json:"id_comando"`
	IDNodo        string            `json:"id_nodo"`
	IDDespachador string            `json:"id_despachador"` // réplica que recibe la respuesta
	Operacion     OperacionComando  `json:"operacion"`
	VenceUnixNano int64             `json:"vence_unix_nano"` // después de este instante el nodo no lo ejecuta
	Argumentos    ArgumentosComando `json:"argumentos"`
}

// ArgumentosComando lleva el argumento de cada operación:
//   - crear_serie: Serie
//   - eliminar_serie: Path
//   - crear_regla, actualizar_regla: Regla (actualizar_regla conserva si la
//     regla está activa; eso se cambia con habilitar_regla)
//   - eliminar_regla: IDRegla
//   - habilitar_regla: IDRegla y Habilitar
//   - habilitar_motor: Habilitar
//   - actualizar_tags: Tags (nil o vacío borra los tags)
type ArgumentosComando struct {
	Serie     *Serie            `json:"serie,omitempty"`
	Path      string            `json:"path,omitempty"`
	Regla     *Regla            `json:"regla,omitempty"`
	IDRegla   string            `json:"id_regla,omitempty"`
	Habilitar bool              `json:"habilitar,omitempty"`
	Tags      map[string]string `json:"tags,omitempty"`
}

// RespuestaControlComando es la respuesta del nodo. Estado sigue los códigos
// HTTP (200, 400, 403, 404, 409, 500) para que el despachador responda lo
// mismo que respondería el nodo por su propia API. Si el comando se aplicó,
// Catalogo trae el catálogo del nodo después del cambio.
type RespuestaControlComando struct {
	IDComando    string   `json:"id_comando"`
	IDNodo       string   `json:"id_nodo"`
	Exito        bool     `json:"exito"`
	Estado       int      `json:"estado"`
	Mensaje      string   `json:"mensaje"`
	Advertencias []string `json:"advertencias,omitempty"`
	Catalogo     *Nodo    `json:"catalogo,omitempty"`
}

// ConstruirTopicoComandoSolicitud devuelve el tópico de un comando para un nodo
func ConstruirTopicoComandoSolicitud(idNodo, idComando string) string {
	return fmt.Sprintf(TopicoComandoSolicitud, idNodo, idComando)
}

// ConstruirTopicoComandoRespuesta devuelve el tópico de la respuesta a un comando
func ConstruirTopicoComandoRespuesta(idDespachador, idComando string) string {
	return fmt.Sprintf(TopicoComandoRespuesta, idDespachador, idComando)
}

// ConstruirTopicoComandosDespachador devuelve el filtro de suscripción de una
// réplica para las respuestas a sus comandos
func ConstruirTopicoComandosDespachador(idDespachador string) string {
	return fmt.Sprintf("swctl/despachadores/%s/comandos/#", idDespachador)
}

// ============================================================================
// AVISO DE CATÁLOGO
// ============================================================================

// TopicoCatalogoNodo es donde un nodo avisa que subió un catálogo nuevo a S3.
const TopicoCatalogoNodo = "swctl/nodos/%s/catalogo"

// AvisoCatalogo dice que cambió el catálogo de un nodo (nodos/{id}.json en S3).
// No lo contiene: el despachador lo lee de S3.
type AvisoCatalogo struct {
	IDNodo string `json:"id_nodo"`
	ETag   string `json:"etag"` // El que devolvió S3 al subirlo; vacío si no lo informó
}

// ConstruirTopicoCatalogoNodo construye el tópico del aviso de un nodo. Con "+"
// es el filtro para recibir los de todos.
func ConstruirTopicoCatalogoNodo(idNodo string) string {
	return fmt.Sprintf(TopicoCatalogoNodo, idNodo)
}
