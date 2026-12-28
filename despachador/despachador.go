package despachador

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/sensorwave-dev/sensorwave/compresor"
	"github.com/sensorwave-dev/sensorwave/tipos"
)

type GestorDespachador struct {
	nodos        map[string]*tipos.Nodo
	mu           sync.RWMutex
	s3           tipos.ClienteS3
	config       tipos.ConfiguracionS3
	finalizado   chan struct{}
	clienteBorde clienteBorde
	timeoutBorde time.Duration
	cierre       sync.Once

	maxPuntos int             // Máximo de puntos por consulta; 0 = sin límite
	lugares   chan struct{}   // Operaciones de consulta contra S3 a la vez; nil = sin límite
	contexto  context.Context // Se cancela al cerrar
	cancelar  context.CancelFunc

	// Lectura del catálogo de los nodos (nodos/*.json en S3).
	muCatalogo     sync.Mutex               // Una lectura a la vez; no frena las consultas
	catalogos      map[string]catalogoLeido // Lo último leído, por clave; con muCatalogo
	deComando      map[string]bool          // Nodos cuyo catálogo llegó con un comando y no de S3; con mu
	limiteCatalogo time.Duration            // Tiempo máximo de cada operación; 0 = limiteCatalogoS3
}

// limiteCatalogoS3 es el tiempo máximo de cada operación al leer el catálogo,
// el mismo que usa el borde con S3.
const limiteCatalogoS3 = 60 * time.Second

// catalogoLeido recuerda qué versión de un archivo nodos/<id>.json se leyó.
type catalogoLeido struct {
	etag   string // Identifica el contenido; vacío si S3 no lo informa
	nodoID string
}

// contextoGestor es el contexto de las tareas propias del despachador, que
// terminan con Cerrar.
func (m *GestorDespachador) contextoGestor() context.Context {
	if m.contexto == nil {
		return context.Background()
	}
	return m.contexto
}

// timeoutBordeEfectivo retorna el timeout configurado o 5s por defecto.
func (m *GestorDespachador) timeoutBordeEfectivo() time.Duration {
	if m.timeoutBorde > 0 {
		return m.timeoutBorde
	}
	return 5 * time.Second
}

// Opciones configura la creación de un GestorDespachador.
// El despachador SIEMPRE requiere S3 para coordinar nodos.
type Opciones struct {
	ConfigS3     tipos.ConfiguracionS3 // Siempre requerido
	BrokerMQTT   string                // Broker MQTT para federación con bordes (ej: tcp://broker:1883)
	TimeoutBorde time.Duration         // Timeout para consultas a bordes federados (0 = default 5s)

	// MaxPuntosConsulta es el máximo de puntos que una consulta global puede
	// leer, sumando todas sus series, S3 y los nodos. También cuenta para las
	// agregaciones, que cargan los puntos para calcularse. Al superarlo, la
	// consulta falla con ErrConsultaDemasiadoGrande. Cero usa 250.000; un
	// valor negativo lo desactiva. Es por consulta: varias a la vez suman.
	MaxPuntosConsulta int

	// MaxDescargas es el máximo de operaciones de consulta contra S3
	// (listados y descargas de bloques) a la vez en este despachador. Cada
	// consulta usa como mucho 16. Cero usa 64; un valor negativo lo desactiva.
	MaxDescargas int
}

// opcionesInternas extiende Opciones con campos para testing.
// No se exporta para evitar uso en producción.
type opcionesInternas struct {
	Opciones
	clienteS3    tipos.ClienteS3 // Para inyección en tests
	clienteBorde clienteBorde    // Para inyección en tests
}

// clienteBorde define la interfaz para comunicación con nodos borde.
// Es privada para evitar que usuarios externos inyecten implementaciones.
type clienteBorde interface {
	// ConsultarRango consulta mediciones en un rango de tiempo (formato tabular)
	ConsultarRango(ctx context.Context, nodoID string, direccion string, req tipos.SolicitudConsultaRango) (*tipos.RespuestaConsultaRango, error)

	// ConsultarUltimoPunto consulta el último punto de una o más series
	ConsultarUltimoPunto(ctx context.Context, nodoID string, direccion string, req tipos.SolicitudConsultaPunto) (*tipos.RespuestaConsultaPunto, error)

	// ConsultarAgregacion consulta múltiples agregaciones (promedio, min, max, etc.)
	ConsultarAgregacion(ctx context.Context, nodoID string, direccion string, req tipos.SolicitudConsultaAgregacion) (*tipos.RespuestaConsultaAgregacion, error)

	// ConsultarAgregacionTemporal consulta múltiples agregaciones agrupadas por intervalos (downsampling)
	ConsultarAgregacionTemporal(ctx context.Context, nodoID string, direccion string, req tipos.SolicitudConsultaAgregacionTemporal) (*tipos.RespuestaConsultaAgregacionTemporal, error)
}

// Crear inicializa y retorna un nuevo GestorDespachador.
// El despachador SIEMPRE requiere una configuración de S3 válida para coordinar nodos.
func Crear(opts Opciones) (*GestorDespachador, error) {
	return crearConOpciones(opcionesInternas{Opciones: opts})
}

// crearConOpciones es la función interna que permite inyectar dependencias para testing.
// No se exporta para evitar uso en producción.
func crearConOpciones(opts opcionesInternas) (*GestorDespachador, error) {
	cfg := opts.ConfigS3

	// Usar cliente S3 inyectado o crear uno nuevo
	var s3Client tipos.ClienteS3
	if opts.clienteS3 != nil {
		s3Client = opts.clienteS3
	} else {
		// Crear cliente S3 usando la función centralizada
		var err error
		s3Client, err = tipos.CrearClienteS3(cfg)
		if err != nil {
			return nil, err
		}
	}

	// Verificar que el bucket existe, si no, intentar crearlo
	ctx := context.TODO()
	_, err := s3Client.HeadBucket(ctx, &s3.HeadBucketInput{
		Bucket: aws.String(cfg.Bucket),
	})
	if err != nil && !tipos.BucketNoExiste(err) {
		return nil, fmt.Errorf("error al verificar bucket: %w", err)
	}
	if err != nil {
		log.Printf("El bucket %s no existe, intentando crearlo...", cfg.Bucket)
		_, err = s3Client.CreateBucket(ctx, &s3.CreateBucketInput{
			Bucket: aws.String(cfg.Bucket),
		})
		if err != nil {
			return nil, fmt.Errorf("error al crear bucket: %w", err)
		}
		log.Printf("Bucket %s creado exitosamente", cfg.Bucket)
	}

	// Usar cliente Borde inyectado o crear uno MQTT federado
	var bordeClient clienteBorde
	if opts.clienteBorde != nil {
		bordeClient = opts.clienteBorde
	} else if opts.BrokerMQTT != "" {
		var err error
		bordeClient, err = nuevoClienteBordeMQTT(opts.BrokerMQTT)
		if err != nil {
			return nil, fmt.Errorf("error creando cliente borde MQTT: %w", err)
		}
	} else {
		return nil, fmt.Errorf("se requiere BrokerMQTT para comunicación federada con bordes")
	}

	// Crear GestorDespachador
	contexto, cancelar := context.WithCancel(context.Background())
	gestor := &GestorDespachador{
		contexto:     contexto,
		cancelar:     cancelar,
		maxPuntos:    valorOpcion(opts.MaxPuntosConsulta, maxPuntosConsultaPorDefecto),
		lugares:      nuevosLugares(valorOpcion(opts.MaxDescargas, maxDescargasPorDefecto)),
		s3:           s3Client,
		config:       cfg,
		nodos:        make(map[string]*tipos.Nodo),
		finalizado:   make(chan struct{}),
		clienteBorde: bordeClient,
		timeoutBorde: opts.TimeoutBorde,
	}

	// Cargar nodos iniciales desde S3
	if err := gestor.cargarNodosDesdeS3(); err != nil {
		log.Printf("Advertencia: no se pudieron cargar nodos iniciales: %v", err)
	}

	// Iniciar gorutina que sincroniza periódicamente los nodos
	go gestor.monitorearNodos()

	log.Printf("Conectado a S3 en %s (bucket: %s)", cfg.Endpoint, cfg.Bucket)
	log.Printf("Despachador iniciado")
	return gestor, nil
}

// Cerrar limpia los recursos del GestorDespachador
func (m *GestorDespachador) Cerrar() error {
	m.cierre.Do(func() {
		log.Printf("Cerrando despachador...")
		close(m.finalizado)
		if m.cancelar != nil {
			m.cancelar()
		}
		if mqtt, ok := m.clienteBorde.(*clienteBordeMQTT); ok {
			mqtt.cerrar()
		}
		log.Printf("Despachador cerrado exitosamente")
	})
	return nil
}

// ListarNodos retorna una lista de nodos registrados
func (m *GestorDespachador) ListarNodos() []tipos.Nodo {
	m.mu.RLock()
	defer m.mu.RUnlock()

	// Crear una copia de los nodos para retornar
	nodosLista := make([]tipos.Nodo, 0, len(m.nodos))
	for _, nodo := range m.nodos {
		nodosLista = append(nodosLista, *nodo)
	}
	return nodosLista
}

// SerieInfo contiene información de una serie incluyendo el nodo al que pertenece
type SerieInfo struct {
	tipos.Serie
	NodoID string
}

// ListarSeries retorna todas las series de todos los nodos que coinciden con el patrón.
// Si patron es vacío, se usa "#" (todas las series de usuario; las del sistema,
// swctl/..., se listan con "swctl/#").
// Usa comodines MQTT (ej: "sensor/#", "+/temp"). Un patrón inválido (por
// ejemplo con '*') no devuelve series; HandlerListarSeries informa el error.
func (m *GestorDespachador) ListarSeries(patron string) []SerieInfo {
	m.mu.RLock()
	defer m.mu.RUnlock()

	if patron == "" {
		patron = "#"
	}
	if tipos.ValidarPatron(patron) != nil {
		return nil
	}

	var series []SerieInfo
	for _, nodo := range m.nodos {
		for path, serie := range nodo.Series {
			if tipos.CoincidePath(path, patron) {
				series = append(series, SerieInfo{
					Serie:  serie,
					NodoID: nodo.NodoID,
				})
			}
		}
	}

	// Ordenar por path y, si se repite, por nodo
	sort.Slice(series, func(i, j int) bool {
		if series[i].Path != series[j].Path {
			return series[i].Path < series[j].Path
		}
		return series[i].NodoID < series[j].NodoID
	})

	return series
}

// nodosOrdenados devuelve los nodos por ID, para que una búsqueda por nombre
// dé siempre lo mismo si el nombre se repite. Requiere m.mu tomado.
func (m *GestorDespachador) nodosOrdenados() []*tipos.Nodo {
	nodos := make([]*tipos.Nodo, 0, len(m.nodos))
	for _, nodo := range m.nodos {
		nodos = append(nodos, nodo)
	}
	sort.Slice(nodos, func(i, j int) bool { return nodos[i].NodoID < nodos[j].NodoID })
	return nodos
}

// ObtenerSerie retorna la información de una serie específica.
// Retorna nil si la serie no existe. Si varios nodos tienen el mismo path,
// devuelve la del primero por ID; ListarSeries(path) las devuelve todas.
func (m *GestorDespachador) ObtenerSerie(path string) *SerieInfo {
	m.mu.RLock()
	defer m.mu.RUnlock()

	for _, nodo := range m.nodosOrdenados() {
		if serie, existe := nodo.Series[path]; existe {
			return &SerieInfo{
				Serie:  serie,
				NodoID: nodo.NodoID,
			}
		}
	}
	return nil
}

// ObtenerEstadisticas retorna estadísticas generales del despachador
type EstadisticasDespachador struct {
	NumNodos  int
	NumSeries int
	NumReglas int
}

func (m *GestorDespachador) ObtenerEstadisticas() EstadisticasDespachador {
	m.mu.RLock()
	defer m.mu.RUnlock()

	numSeries := 0
	numReglas := 0
	for _, nodo := range m.nodos {
		numSeries += len(nodo.Series)
		numReglas += len(nodo.Reglas)
	}

	return EstadisticasDespachador{
		NumNodos:  len(m.nodos),
		NumSeries: numSeries,
		NumReglas: numReglas,
	}
}

// ReglaInfo contiene información de una regla incluyendo el nodo al que pertenece
type ReglaInfo struct {
	tipos.Regla
	NodoID string
}

// ListarReglas retorna todas las reglas de todos los nodos
// Filtros opcionales: nodoID (string vacío = todos), soloActivas (bool)
func (m *GestorDespachador) ListarReglas(nodoID string, soloActivas bool) []ReglaInfo {
	m.mu.RLock()
	defer m.mu.RUnlock()

	var reglas []ReglaInfo

	for _, nodo := range m.nodos {
		// Filtrar por nodo si se especificó
		if nodoID != "" && nodo.NodoID != nodoID {
			continue
		}

		for _, regla := range nodo.Reglas {
			// Filtrar por activas si se especificó
			if soloActivas && !regla.Activa {
				continue
			}

			reglas = append(reglas, ReglaInfo{
				Regla:  regla,
				NodoID: nodo.NodoID,
			})
		}
	}

	return reglas
}

// ObtenerRegla busca una regla por su ID en todos los nodos
// Retorna la regla, el nodoID, y un bool indicando si se encontró. Si varios
// nodos tienen una regla con ese ID, devuelve la del primero por ID de nodo.
func (m *GestorDespachador) ObtenerRegla(id string) (*tipos.Regla, string, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	for _, nodo := range m.nodosOrdenados() {
		for i := range nodo.Reglas {
			if nodo.Reglas[i].ID == id {
				return &nodo.Reglas[i], nodo.NodoID, true
			}
		}
	}

	return nil, "", false
}

// ListarReglasPorNodo retorna todas las reglas de un nodo específico
func (m *GestorDespachador) ListarReglasPorNodo(nodoID string) []tipos.Regla {
	m.mu.RLock()
	defer m.mu.RUnlock()

	nodo, existe := m.nodos[nodoID]
	if !existe {
		return nil
	}

	// Retornar copia para evitar modificaciones externas
	reglas := make([]tipos.Regla, len(nodo.Reglas))
	copy(reglas, nodo.Reglas)

	return reglas
}

// monitorearNodos verifica periódicamente el estado de los nodos
func (m *GestorDespachador) monitorearNodos() {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-m.finalizado:
			return
		case <-ticker.C:
			if err := m.cargarNodosDesdeS3(); err != nil {
				log.Printf("Error al cargar nodos desde S3: %v", err)
			}
		}
	}
}

// cargarNodosDesdeS3 actualiza el catálogo con los archivos nodos/*.json de S3.
// Descarga solo los que cambiaron desde la última lectura, según el ETag del
// listado (62), y toma m.mu recién para reemplazar el catálogo: las consultas no
// esperan a S3 (N21). Si un archivo no se puede leer, se conserva lo último que
// se leyó de ese nodo y se reintenta en la próxima vuelta.
func (m *GestorDespachador) cargarNodosDesdeS3() error {
	m.muCatalogo.Lock()
	defer m.muCatalogo.Unlock()

	archivos, err := m.listarCatalogos()
	if err != nil {
		return fmt.Errorf("error listando nodos desde S3: %w", err)
	}

	leidos := make(map[string]catalogoLeido, len(archivos))
	descargados := make(map[string]*tipos.Nodo)
	sinRespuesta := false
	for _, archivo := range archivos {
		anterior, conocido := m.catalogos[archivo.clave]
		if conocido {
			leidos[archivo.clave] = anterior
			if archivo.etag != "" && archivo.etag == anterior.etag {
				continue
			}
		}
		if sinRespuesta {
			continue // Cada descarga esperaría el límite completo
		}
		nodo, err := m.descargarCatalogo(archivo.clave)
		if err != nil {
			log.Printf("Error leyendo nodo %s: %v", archivo.clave, err)
			sinRespuesta = errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled)
			continue
		}
		// El ETag es el del listado: si el archivo cambió después, a lo sumo
		// se descarga otra vez en la próxima vuelta.
		leidos[archivo.clave] = catalogoLeido{etag: archivo.etag, nodoID: nodo.NodoID}
		descargados[nodo.NodoID] = nodo
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	nodos := make(map[string]*tipos.Nodo, len(leidos))
	deComando := make(map[string]bool)
	for _, leido := range leidos {
		actual, existe := m.nodos[leido.nodoID]
		nuevo := descargados[leido.nodoID]
		// Entre dos catálogos de S3 vale el último, sin mirar la hora del nodo,
		// que puede estar atrasada. El que llegó con un comando puede ser más
		// nuevo que el que el nodo subió hasta ahora.
		if nuevo != nil && (!existe || !m.deComando[leido.nodoID] || actual.Actualizado <= nuevo.Actualizado) {
			nodos[leido.nodoID] = nuevo
			continue
		}
		if existe {
			nodos[leido.nodoID] = actual
			if m.deComando[leido.nodoID] {
				deComando[leido.nodoID] = true
			}
		}
	}
	if len(descargados) > 0 || len(nodos) != len(m.nodos) {
		log.Printf("Cargados %d nodos desde S3 (%d descargados)", len(nodos), len(descargados))
	}
	m.nodos, m.deComando, m.catalogos = nodos, deComando, leidos
	return nil
}

// archivoCatalogo es un archivo nodos/<id>.json del listado.
type archivoCatalogo struct{ clave, etag string }

func (m *GestorDespachador) listarCatalogos() ([]archivoCatalogo, error) {
	ctx, cancelar := m.contextoCatalogo()
	defer cancelar()
	input := &s3.ListObjectsV2Input{
		Bucket: aws.String(m.config.Bucket),
		Prefix: aws.String("nodos/"),
	}
	var archivos []archivoCatalogo
	for {
		result, err := m.s3.ListObjectsV2(ctx, input)
		if err != nil {
			return nil, err
		}
		for _, obj := range result.Contents {
			if obj.Key != nil {
				archivos = append(archivos, archivoCatalogo{clave: *obj.Key, etag: aws.ToString(obj.ETag)})
			}
		}
		if result.IsTruncated == nil || !*result.IsTruncated {
			return archivos, nil
		}
		input.ContinuationToken = result.NextContinuationToken
	}
}

func (m *GestorDespachador) descargarCatalogo(clave string) (*tipos.Nodo, error) {
	ctx, cancelar := m.contextoCatalogo()
	defer cancelar()
	salida, err := m.s3.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(m.config.Bucket),
		Key:    aws.String(clave),
	})
	if err != nil {
		return nil, err
	}
	defer salida.Body.Close()
	datos, err := io.ReadAll(salida.Body)
	if err != nil {
		return nil, err
	}
	var nodo tipos.Nodo
	if err := json.Unmarshal(datos, &nodo); err != nil {
		return nil, fmt.Errorf("catálogo dañado: %w", err)
	}
	if nodo.NodoID == "" {
		return nil, errors.New("catálogo dañado: falta el ID del nodo")
	}
	return &nodo, nil
}

// contextoCatalogo es el contexto de una operación al leer el catálogo: con
// límite de tiempo, y cancelado al cerrar el despachador.
func (m *GestorDespachador) contextoCatalogo() (context.Context, context.CancelFunc) {
	limite := m.limiteCatalogo
	if limite == 0 {
		limite = limiteCatalogoS3
	}
	return context.WithTimeout(m.contextoGestor(), limite)
}

// ============================================================================
// CONSULTAS (S3 + Borde)
// ============================================================================

// ============================================================================
// HELPERS REUTILIZABLES
// ============================================================================

// consultarPuntoBorde consulta el último punto al borde con timeout
// Los tiempos son opcionales (nil = sin filtro temporal)
// Retorna el resultado columnar y error si hubo problemas
func (m *GestorDespachador) consultarPuntoBorde(ctx context.Context, nodo tipos.Nodo, nombreSerie string, tiempoInicio, tiempoFin *time.Time, timeout time.Duration) (tipos.ResultadoConsultaPunto, error) {
	solicitud := tipos.SolicitudConsultaPunto{
		Serie: nombreSerie,
	}

	// Convertir tiempos opcionales a *int64
	if tiempoInicio != nil {
		t := tiempoInicio.UnixNano()
		solicitud.TiempoInicio = &t
	}
	if tiempoFin != nil {
		t := tiempoFin.UnixNano()
		solicitud.TiempoFin = &t
	}

	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	respuesta, err := m.clienteBorde.ConsultarUltimoPunto(ctx, nodo.NodoID, nodo.Direccion, solicitud)
	if err != nil {
		return tipos.ResultadoConsultaPunto{}, err
	}

	if respuesta.Error != "" {
		return tipos.ResultadoConsultaPunto{}, fmt.Errorf("error del borde: %s", respuesta.Error)
	}

	return respuesta.Resultado, nil
}

// descargarYDescomprimirBloque descarga un bloque de S3 y lo descomprime. El
// lugar se ocupa hasta descomprimir: acota también la memoria y la CPU. Si S3
// respondió pero el bloque no sirve, el error es errBloqueIlegible.
func (m *GestorDespachador) descargarYDescomprimirBloque(ctx context.Context, clave string, serie tipos.Serie) (mediciones []tipos.Medicion, err error) {
	err = m.conLugar(ctx, func() error {
		getOutput, err := m.s3.GetObject(ctx, &s3.GetObjectInput{
			Bucket: aws.String(m.config.Bucket),
			Key:    aws.String(clave),
		})
		if err != nil {
			var noExiste *s3types.NoSuchKey
			if errors.As(err, &noExiste) {
				return fmt.Errorf("%w: %s ya no existe", errBloqueIlegible, clave)
			}
			return fmt.Errorf("error descargando bloque %s: %w", clave, err)
		}

		datosComprimidos, err := io.ReadAll(getOutput.Body)
		getOutput.Body.Close()
		if err != nil {
			return fmt.Errorf("error leyendo bloque %s: %w", clave, err)
		}

		mediciones, err = compresor.DescomprimirBloqueSerie(
			datosComprimidos,
			serie.TipoDatos,
			serie.CompresionBytes,
			serie.CompresionBloque,
		)
		if err != nil {
			return fmt.Errorf("%w: error descomprimiendo bloque %s: %w", errBloqueIlegible, clave, err)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return mediciones, nil
}

// bloqueS3 es un bloque de S3, con los datos que lleva en su nombre.
type bloqueS3 struct {
	clave string
	fin   int64
	seq   int64
}

// bloquesPorFin ordena las claves del bloque más reciente al más viejo; si dos
// tienen el mismo fin, primero el de mayor secuencia (N20).
func bloquesPorFin(claves []string) []bloqueS3 {
	bloques := make([]bloqueS3, 0, len(claves))
	for _, clave := range claves {
		_, _, fin, seq, err := tipos.ParsearClaveS3Datos(clave)
		if err != nil {
			continue
		}
		bloques = append(bloques, bloqueS3{clave: clave, fin: fin, seq: seq})
	}
	sort.Slice(bloques, func(i, j int) bool {
		if bloques[i].fin != bloques[j].fin {
			return bloques[i].fin > bloques[j].fin
		}
		return bloques[i].seq > bloques[j].seq
	})
	return bloques
}

// listarBloquesEnRango lista los bloques de S3 que intersectan con el rango
// de tiempo dado, ordenados por secuencia: si un tiempo está en varios
// bloques, el que se combina último, y por lo tanto gana, es el escrito último
// (N20). No recorre los que terminan antes del rango: el nombre empieza por el
// final del bloque y el listado arranca en inicio (57).
func (m *GestorDespachador) listarBloquesEnRango(ctx context.Context, nodoID string, serieID int, inicio, fin int64) ([]string, error) {
	// Prefijo para buscar bloques: <nodoID>/<serieID>_
	prefijo := tipos.GenerarPrefijoS3Serie(nodoID, serieID)

	input := &s3.ListObjectsV2Input{
		Bucket: aws.String(m.config.Bucket),
		Prefix: aws.String(prefijo),
	}
	if inicio > 0 {
		input.StartAfter = aws.String(fmt.Sprintf("%s%020d", prefijo, inicio))
	}

	var encontrados []bloqueS3
	for {
		var result *s3.ListObjectsV2Output
		err := m.conLugar(ctx, func() (err error) {
			result, err = m.s3.ListObjectsV2(ctx, input)
			return err
		})
		if err != nil {
			return nil, fmt.Errorf("error listando bloques desde S3: %w", err)
		}

		for _, obj := range result.Contents {
			if obj.Key == nil {
				continue
			}
			clave := *obj.Key
			_, bloqueInicio, bloqueFin, seq, err := tipos.ParsearClaveS3Datos(clave)
			if err != nil {
				continue
			}
			if bloqueInicio <= fin && bloqueFin >= inicio {
				encontrados = append(encontrados, bloqueS3{clave: clave, fin: bloqueFin, seq: seq})
			}
		}
		if result.IsTruncated == nil || !*result.IsTruncated {
			break
		}
		input.ContinuationToken = result.NextContinuationToken
	}

	sort.Slice(encontrados, func(i, j int) bool { return encontrados[i].seq < encontrados[j].seq })
	bloquesEnRango := make([]string, len(encontrados))
	for i, b := range encontrados {
		bloquesEnRango[i] = b.clave
	}
	return bloquesEnRango, nil
}

// consultarDatosS3 descarga y descomprime los bloques de S3 en el rango. Lo
// que no se pudo leer vuelve como *errorLecturaS3 junto con lo que sí (59). Si
// la consulta se canceló o superó el máximo de puntos, devuelve esa causa.
func (m *GestorDespachador) consultarDatosS3(ctx context.Context, nodo tipos.Nodo, serie tipos.Serie, inicio, fin int64) ([]tipos.Medicion, error) {
	// Listar bloques en el rango
	bloques, err := m.listarBloquesEnRango(ctx, nodo.NodoID, serie.SerieId, inicio, fin)
	if ctx.Err() != nil {
		return nil, context.Cause(ctx)
	}
	if err != nil {
		return nil, &errorLecturaS3{causas: []error{err}, sinRespuesta: true}
	}

	if len(bloques) == 0 {
		return []tipos.Medicion{}, nil
	}

	// Cada descarga deja su resultado en la posición de su bloque: se
	// combinan en el orden de secuencia, no en el que terminan (N20).
	resultados := make([][]tipos.Medicion, len(bloques))
	errores := make([]error, len(bloques))
	indices := make(chan int, len(bloques))
	for i := range bloques {
		indices <- i
	}
	close(indices)

	var wg sync.WaitGroup
	for range min(maxDescargasPorConsulta, len(bloques)) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range indices {
				if ctx.Err() != nil {
					return
				}
				mediciones, err := m.bloqueProtegido(ctx, bloques[i], serie)
				if err != nil {
					errores[i] = err
					continue
				}
				enRango := mediciones[:0]
				for _, med := range mediciones {
					if med.Tiempo >= inicio && med.Tiempo <= fin {
						enRango = append(enRango, med)
					}
				}
				if contarPuntos(ctx, len(enRango)) != nil {
					return
				}
				resultados[i] = enRango
			}
		}()
	}
	wg.Wait()
	if ctx.Err() != nil {
		return nil, context.Cause(ctx)
	}

	var todasMediciones []tipos.Medicion
	fallos := &errorLecturaS3{sinRespuesta: true}
	for i, mediciones := range resultados {
		if errores[i] != nil {
			fallos.causas = append(fallos.causas, errores[i])
		}
		if errores[i] == nil || errors.Is(errores[i], errBloqueIlegible) {
			fallos.sinRespuesta = false
		}
		todasMediciones = append(todasMediciones, mediciones...)
	}
	if len(fallos.causas) > 0 {
		return todasMediciones, fallos
	}
	return todasMediciones, nil
}

// tramosUltimo son los plazos hacia atrás en los que se busca el último punto
// cuando el nodo no dio ninguno. Solo influyen en la cantidad de pedidos a S3.
var tramosUltimo = []time.Duration{24 * time.Hour, 10 * 24 * time.Hour, 100 * 24 * time.Hour}

// ultimoPuntoS3 busca en S3 el último punto de una serie dentro del rango, más
// nuevo que desde (el del borde; nil si no hay). Lista solo los bloques que
// terminan desde ese punto o, si no hay, retrocede por tramos (57). Lee los
// bloques del más reciente al más viejo y se detiene en cuanto los que faltan
// no pueden tener un punto más nuevo: normalmente, uno. Si el más reciente está
// dañado sigue con el anterior y lo informa como *errorLecturaS3 (59).
func (m *GestorDespachador) ultimoPuntoS3(ctx context.Context, nodo tipos.Nodo, serie tipos.Serie, inicio, fin int64, desde *tipos.Medicion) (*tipos.Medicion, error) {
	var limites []int64
	if desde != nil {
		limites = append(limites, max(inicio, desde.Tiempo))
	} else {
		for _, tramo := range tramosUltimo {
			if limite := fin - int64(tramo); limite > inicio {
				limites = append(limites, limite)
			}
		}
		limites = append(limites, inicio)
	}

	fallos := &errorLecturaS3{}
	ultimo := desde
	hallado := false
	anterior := int64(math.MaxInt64) // Los que terminan desde acá ya se vieron
buscar:
	for _, limite := range limites {
		claves, err := m.listarBloquesEnRango(ctx, nodo.NodoID, serie.SerieId, limite, fin)
		if err != nil {
			fallos.causas = append(fallos.causas, err)
			fallos.sinRespuesta = true
			break
		}
		for _, bloque := range bloquesPorFin(claves) {
			if bloque.fin >= anterior {
				continue
			}
			if ultimo != nil && bloque.fin <= ultimo.Tiempo {
				break
			}
			mediciones, err := m.bloqueProtegido(ctx, bloque.clave, serie)
			if err != nil {
				fallos.causas = append(fallos.causas, err)
				if !errors.Is(err, errBloqueIlegible) {
					fallos.sinRespuesta = true
					break buscar
				}
				continue
			}
			for i := range mediciones {
				med := &mediciones[i]
				if med.Tiempo >= inicio && med.Tiempo <= fin && (ultimo == nil || med.Tiempo > ultimo.Tiempo) {
					ultimo = med
					hallado = true
				}
			}
		}
		// Los bloques sin listar terminan antes de limite.
		if ultimo != nil && ultimo.Tiempo >= limite {
			break
		}
		anterior = limite
	}
	if !hallado {
		ultimo = nil
	}
	if len(fallos.causas) > 0 {
		return ultimo, fallos
	}
	return ultimo, nil
}

// consultarBordeConTimeout consulta datos al borde con un timeout específico.
// Propaga errores de timeout/conexión para que el despachador marque el nodo
// como no disponible. Si ctx se cancela, el cliente MQTT publica cancelación.
func (m *GestorDespachador) consultarBordeConTimeout(ctx context.Context, nodo tipos.Nodo, serie string, inicio, fin int64, timeout time.Duration) (tipos.ResultadoConsultaRango, error) {
	solicitud := tipos.SolicitudConsultaRango{
		Serie:        serie,
		TiempoInicio: inicio,
		TiempoFin:    fin,
	}

	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	respuesta, err := m.clienteBorde.ConsultarRango(ctx, nodo.NodoID, nodo.Direccion, solicitud)
	if err != nil {
		// Timeout o error de conexión: propagar el error para que el despachador
		// marque el nodo como no disponible y reporte la condición al cliente.
		if !esRespuestaNormalDelBorde(err) && !errors.Is(err, context.Canceled) {
			log.Printf("Error consultando borde %s (serie: %s): %v", nodo.NodoID, serie, err)
		}
		return tipos.ResultadoConsultaRango{}, err
	}

	if respuesta.Error != "" {
		return tipos.ResultadoConsultaRango{}, fmt.Errorf("error del borde: %s", respuesta.Error)
	}

	return respuesta.Resultado, nil
}

// combinarResultadosTabular combina datos de S3 (mediciones) y borde (tabular) en formato tabular.
// Los datos del borde tienen prioridad en caso de duplicados de timestamp.
// Sin ningún dato no devuelve la columna, igual que el borde (32).
func (m *GestorDespachador) combinarResultadosTabular(datosS3 []tipos.Medicion, datosBorde tipos.ResultadoConsultaRango, seriePath string) tipos.ResultadoConsultaRango {
	// Mapa para almacenar valores: timestamp -> valor
	valoresPorTiempo := make(map[int64]interface{})
	timestampsUnicos := make(map[int64]struct{})

	// Primero agregar datos de S3
	for _, m := range datosS3 {
		valoresPorTiempo[m.Tiempo] = m.Valor
		timestampsUnicos[m.Tiempo] = struct{}{}
	}

	// Luego agregar datos del borde (tienen prioridad)
	// El borde puede tener múltiples series, buscamos la que coincide con seriePath
	indiceColumna := -1
	for i, s := range datosBorde.Series {
		if s == seriePath {
			indiceColumna = i
			break
		}
	}

	if indiceColumna >= 0 {
		for filaIdx, tiempo := range datosBorde.Tiempos {
			if filaIdx < len(datosBorde.Valores) && indiceColumna < len(datosBorde.Valores[filaIdx]) {
				valor := datosBorde.Valores[filaIdx][indiceColumna]
				if valor != nil {
					valoresPorTiempo[tiempo] = valor
					timestampsUnicos[tiempo] = struct{}{}
				}
			}
		}
	}

	if len(timestampsUnicos) == 0 {
		return tipos.ResultadoConsultaRango{}
	}

	// Construir resultado tabular para esta serie única
	tiemposOrdenados := make([]int64, 0, len(timestampsUnicos))
	for t := range timestampsUnicos {
		tiemposOrdenados = append(tiemposOrdenados, t)
	}
	sort.Slice(tiemposOrdenados, func(i, j int) bool {
		return tiemposOrdenados[i] < tiemposOrdenados[j]
	})

	// Crear matriz de valores (una sola columna para esta serie)
	valores := make([][]interface{}, len(tiemposOrdenados))
	for i, tiempo := range tiemposOrdenados {
		valores[i] = []interface{}{valoresPorTiempo[tiempo]}
	}

	return tipos.ResultadoConsultaRango{
		Series:  []string{seriePath},
		Tiempos: tiemposOrdenados,
		Valores: valores,
	}
}

// columna identifica una serie en un resultado global. El path solo no alcanza:
// dos nodos pueden tener el mismo (30).
type columna struct{ path, nodoID string }

// combinarResultadosTabulares combina múltiples resultados tabulares en uno solo.
// Cada columna es una serie de un nodo (Series y Nodos), ordenadas por path y por
// nodo; los timestamps se unifican y ordenan ascendente.
// Falla si la tabla (filas × series) supera el máximo (61).
func (m *GestorDespachador) combinarResultadosTabulares(resultados []tipos.ResultadoConsultaRango) (tipos.ResultadoConsultaRango, error) {
	// Recolectar todos los datos: columna -> timestamp -> valor
	datos := make(map[columna]map[int64]any)
	timestampsUnicos := make(map[int64]struct{})

	for _, res := range resultados {
		for colIdx, path := range res.Series {
			clave := columna{path: path}
			if colIdx < len(res.Nodos) {
				clave.nodoID = res.Nodos[colIdx]
			}
			if datos[clave] == nil {
				datos[clave] = make(map[int64]any)
			}
			for filaIdx, tiempo := range res.Tiempos {
				if filaIdx < len(res.Valores) && colIdx < len(res.Valores[filaIdx]) {
					if valor := res.Valores[filaIdx][colIdx]; valor != nil {
						datos[clave][tiempo] = valor
						timestampsUnicos[tiempo] = struct{}{}
					}
				}
			}
		}
	}

	if err := m.validarCeldas(len(timestampsUnicos), len(datos)); err != nil {
		return tipos.ResultadoConsultaRango{}, err
	}

	columnas := make([]columna, 0, len(datos))
	for clave := range datos {
		columnas = append(columnas, clave)
	}
	sort.Slice(columnas, func(i, j int) bool {
		if columnas[i].path != columnas[j].path {
			return columnas[i].path < columnas[j].path
		}
		return columnas[i].nodoID < columnas[j].nodoID
	})

	tiempos := make([]int64, 0, len(timestampsUnicos))
	for t := range timestampsUnicos {
		tiempos = append(tiempos, t)
	}
	sort.Slice(tiempos, func(i, j int) bool { return tiempos[i] < tiempos[j] })

	// Sin datos quedan listas vacías, no nil: en JSON van como [].
	resultado := tipos.ResultadoConsultaRango{
		Series:  make([]string, len(columnas)),
		Nodos:   make([]string, len(columnas)),
		Tiempos: tiempos,
		Valores: make([][]any, len(tiempos)),
	}
	for i := range tiempos {
		resultado.Valores[i] = make([]any, len(columnas))
	}
	for j, clave := range columnas {
		resultado.Series[j], resultado.Nodos[j] = clave.path, clave.nodoID
		for i, tiempo := range tiempos {
			resultado.Valores[i][j] = datos[clave][tiempo] // nil si falta
		}
	}
	return resultado, nil
}

// ConsultarRango consulta datos combinando S3 (histórico) y borde (reciente).
// Esta función funciona incluso si el borde está offline (corte de luz/internet).
// Soporta comodines MQTT en el path de la serie (ej: +/temp, sensor_01/#).
// Retorna resultado en formato tabular, con una columna por serie y nodo: si dos
// nodos tienen el mismo path, Series lo repite y Nodos los distingue. Las series
// sin datos en el rango no aparecen, igual que en el borde.
// Consulta todos los nodos; ConNodo(ctx, nodo) la limita a uno.
// Si ctx se cancela (p. ej. cliente HTTP aborta), se cortan las descargas de S3
// y se propaga la cancelación MQTT al borde.
// Si parte de los datos de S3 no se pudo leer, el resultado es parcial y
// SeriesIncompletas dice de qué series; falla solo si S3 no respondió para
// ninguna.
func (m *GestorDespachador) ConsultarRango(ctx context.Context, nombreSerie string, tiempoInicio, tiempoFin time.Time) (tipos.ResultadoConsultaRango, error) {
	// Buscar todas las series que coincidan (path exacto o wildcard)
	seriesEncontradas, err := m.buscarSeriesPorPath(nombreSerie, nodoDe(ctx))
	if err != nil {
		return tipos.ResultadoConsultaRango{}, err
	}

	inicio := tiempoInicio.UnixNano()
	fin := tiempoFin.UnixNano()

	// Canal para recoger resultados de todas las consultas
	type resultadoSerie struct {
		resultado tipos.ResultadoConsultaRango
		errS3     error
		errBorde  error
		nombre    string
		nodoID    string
	}
	resultados := make(chan resultadoSerie, len(seriesEncontradas))

	ctx, terminar := m.iniciarConsulta(ctx)
	defer terminar()

	// Consultar cada serie en paralelo (S3 + borde)
	for _, sn := range seriesEncontradas {
		go func(sn serieConNodo) {
			var datosS3 []tipos.Medicion
			var datosBorde tipos.ResultadoConsultaRango
			var errS3, errBorde error

			crono := tiemposDe(ctx)
			inicioR2 := time.Now()
			datosS3, errS3 = m.consultarDatosS3(ctx, sn.nodo, sn.serie, inicio, fin)
			crono.sumarR2(time.Since(inicioR2))
			if ctx.Err() != nil {
				return // Cancelada o demasiado grande: quien recoge ya lo sabe.
			}

			inicioMQTT := time.Now()
			datosBorde, errBorde = m.consultarBordeConTimeout(ctx, sn.nodo, sn.path, inicio, fin, m.timeoutBordeEfectivo())
			crono.sumarMQTT(time.Since(inicioMQTT))
			if contarPuntos(ctx, len(datosBorde.Tiempos)) != nil {
				return
			}

			inicioUnion := time.Now()
			combinado := m.combinarResultadosTabular(datosS3, datosBorde, sn.path)
			if len(combinado.Series) > 0 {
				combinado.Nodos = []string{sn.nodo.NodoID}
			}
			crono.sumarUnion(time.Since(inicioUnion))

			resultados <- resultadoSerie{
				resultado: combinado,
				errS3:     errS3,
				errBorde:  errBorde,
				nombre:    sn.nombre,
				nodoID:    sn.nodo.NodoID,
			}
		}(sn)
	}

	// Recoger todos los resultados
	var todosResultados []tipos.ResultadoConsultaRango
	var errS3 error // Primer error de una serie para la que S3 no respondió
	sinRespuesta := 0
	incompletas := make(map[string]struct{})
	nodosNoDisponibles := make(map[string]struct{}) // Usar mapa para evitar duplicados

	for range seriesEncontradas {
		var res resultadoSerie
		select {
		case res = <-resultados:
		case <-ctx.Done():
			return tipos.ResultadoConsultaRango{}, context.Cause(ctx)
		}
		// Con las dos cosas listas, select elige al azar.
		if ctx.Err() != nil {
			return tipos.ResultadoConsultaRango{}, context.Cause(ctx)
		}

		// Lo que no se pudo leer de S3 deja la serie incompleta (59).
		if res.errS3 != nil {
			log.Printf("Advertencia: datos incompletos de S3 para la serie %s: %v", res.nombre, res.errS3)
			incompletas[res.nombre] = struct{}{}
			if sinRespuestaS3(res.errS3) {
				sinRespuesta++
				if errS3 == nil {
					errS3 = fmt.Errorf("error consultando S3: %s: %w", res.nombre, res.errS3)
				}
			}
		}

		// Los errores de borde marcan el nodo como no disponible, salvo
		// «sin datos» y «serie no encontrada», que son respuestas (38).
		if res.errBorde != nil && !esRespuestaNormalDelBorde(res.errBorde) {
			log.Printf("Advertencia: error consultando borde para serie %s: %v", res.nombre, res.errBorde)
			nodosNoDisponibles[res.nodoID] = struct{}{}
		}

		// Agregar resultado si tiene datos
		if len(res.resultado.Series) > 0 {
			todosResultados = append(todosResultados, res.resultado)
		}
	}

	if sinRespuesta == len(seriesEncontradas) {
		return tipos.ResultadoConsultaRango{}, errS3
	}

	inicioUnion := time.Now()
	resultado, err := m.combinarResultadosTabulares(todosResultados)
	if err != nil {
		return tipos.ResultadoConsultaRango{}, err
	}

	resultado.NodosNoDisponibles = clavesOrdenadas(nodosNoDisponibles)
	resultado.SeriesIncompletas = clavesOrdenadas(incompletas)
	tiemposDe(ctx).sumarUnion(time.Since(inicioUnion))

	return resultado, nil
}

// clavesOrdenadas devuelve las claves en orden, o nil si no hay.
func clavesOrdenadas(conjunto map[string]struct{}) []string {
	if len(conjunto) == 0 {
		return nil
	}
	claves := make([]string, 0, len(conjunto))
	for clave := range conjunto {
		claves = append(claves, clave)
	}
	sort.Strings(claves)
	return claves
}

// errorSinDatos es el error de una consulta sin ningún dato. Si hubo datos que
// no se pudieron leer, lo dice: no es lo mismo que no tenerlos (59).
func errorSinDatos(incompletas []string, formato string, args ...any) error {
	if len(incompletas) > 0 {
		return fmt.Errorf("no se pudieron leer los datos de S3 de %s", strings.Join(incompletas, ", "))
	}
	return fmt.Errorf(formato, args...)
}

// ConsultarUltimoPunto busca el último punto de cada serie combinando S3 y borde.
// Soporta comodines MQTT en el path de la serie (ej: +/temp, sensor_01/#).
// Los tiempos son opcionales:
//   - Si ambos son nil: retorna el último punto absoluto de cada serie
//   - Si se especifican: retorna el último punto dentro del rango temporal
//
// Retorna el último punto de CADA serie en formato columnar; Nodos dice de qué
// nodo es cada una. Consulta todos los nodos; ConNodo(ctx, nodo) la limita a uno.
// Las series sin datos son excluidas del resultado.
// Si parte de los datos de S3 no se pudo leer, SeriesIncompletas dice de qué
// series: puede haber un punto más nuevo que el informado.
func (m *GestorDespachador) ConsultarUltimoPunto(ctx context.Context, nombreSerie string, tiempoInicio, tiempoFin *time.Time) (tipos.ResultadoConsultaPunto, error) {
	// Buscar todas las series que coincidan (path exacto o wildcard)
	seriesEncontradas, err := m.buscarSeriesPorPath(nombreSerie, nodoDe(ctx))
	if err != nil {
		return tipos.ResultadoConsultaPunto{}, err
	}

	// Convertir tiempos para S3
	var inicioNano, finNano int64
	if tiempoInicio != nil && tiempoFin != nil {
		inicioNano = tiempoInicio.UnixNano()
		finNano = tiempoFin.UnixNano()
	} else {
		inicioNano = 0
		finNano = time.Now().UnixNano()
	}

	// Canal para recoger resultados de todas las consultas
	type resultadoSerie struct {
		path       string
		nombre     string
		tiempo     int64
		valor      interface{}
		ok         bool
		nodoID     string
		bordeError bool  // Indica si hubo error al consultar el borde
		errS3      error // Lo que no se pudo leer de S3
	}
	resultados := make(chan resultadoSerie, len(seriesEncontradas))

	ctx, terminar := m.iniciarConsulta(ctx)
	defer terminar()

	// Consultar cada serie en paralelo
	for _, sn := range seriesEncontradas {
		go func(sn serieConNodo) {
			var tiempo int64
			var valor interface{}
			encontrado := false
			bordeError := false

			crono := tiemposDe(ctx)
			inicioMQTT := time.Now()
			resBorde, err := m.consultarPuntoBorde(ctx, sn.nodo, sn.path, tiempoInicio, tiempoFin, m.timeoutBordeEfectivo())
			crono.sumarMQTT(time.Since(inicioMQTT))
			inicioR2 := time.Now()
			if ctx.Err() != nil {
				return // Cancelada: quien recoge ya lo sabe.
			}
			if err != nil && !esRespuestaNormalDelBorde(err) {
				bordeError = true
				log.Printf("Advertencia: error consultando borde para serie %s: %v", sn.path, err)
			} else if err == nil && len(resBorde.Series) > 0 {
				// El borde retorna formato columnar, buscar nuestra serie
				for i, s := range resBorde.Series {
					if s == sn.path {
						tiempo = resBorde.Tiempos[i]
						valor = resBorde.Valores[i]
						encontrado = true
						break
					}
				}
			}

			var errS3 error
			if m.s3 != nil {
				var delBorde, deS3 *tipos.Medicion
				if encontrado {
					delBorde = &tipos.Medicion{Tiempo: tiempo, Valor: valor}
				}
				deS3, errS3 = m.ultimoPuntoS3(ctx, sn.nodo, sn.serie, inicioNano, finNano, delBorde)
				if deS3 != nil {
					tiempo, valor, encontrado = deS3.Tiempo, deS3.Valor, true
				}
			}

			crono.sumarR2(time.Since(inicioR2))
			resultados <- resultadoSerie{
				path:       sn.path,
				nombre:     sn.nombre,
				tiempo:     tiempo,
				valor:      valor,
				ok:         encontrado,
				nodoID:     sn.nodo.NodoID,
				bordeError: bordeError,
				errS3:      errS3,
			}
		}(sn)
	}

	// Recolectar resultados
	type puntoSerie struct {
		path   string
		nodoID string
		tiempo int64
		valor  interface{}
	}
	var puntos []puntoSerie
	nodosNoDisponibles := make(map[string]struct{})
	incompletas := make(map[string]struct{})

	for range seriesEncontradas {
		var res resultadoSerie
		select {
		case res = <-resultados:
		case <-ctx.Done():
			return tipos.ResultadoConsultaPunto{}, context.Cause(ctx)
		}
		if ctx.Err() != nil {
			return tipos.ResultadoConsultaPunto{}, context.Cause(ctx)
		}
		if res.errS3 != nil {
			log.Printf("Advertencia: datos incompletos de S3 para la serie %s: %v", res.nombre, res.errS3)
			incompletas[res.nombre] = struct{}{}
		}
		if res.bordeError {
			nodosNoDisponibles[res.nodoID] = struct{}{}
		}
		if res.ok {
			puntos = append(puntos, puntoSerie{
				path:   res.path,
				nodoID: res.nodoID,
				tiempo: res.tiempo,
				valor:  res.valor,
			})
		}
	}

	if len(puntos) == 0 {
		return tipos.ResultadoConsultaPunto{}, errorSinDatos(clavesOrdenadas(incompletas), "no se encontraron datos para la serie %s", nombreSerie)
	}

	inicioUnion := time.Now()
	// Ordenar por path y, si se repite, por nodo
	sort.Slice(puntos, func(i, j int) bool {
		if puntos[i].path != puntos[j].path {
			return puntos[i].path < puntos[j].path
		}
		return puntos[i].nodoID < puntos[j].nodoID
	})

	// Construir resultado columnar
	resultado := tipos.ResultadoConsultaPunto{
		Series:  make([]string, len(puntos)),
		Nodos:   make([]string, len(puntos)),
		Tiempos: make([]int64, len(puntos)),
		Valores: make([]interface{}, len(puntos)),
	}

	for i, p := range puntos {
		resultado.Series[i] = p.path
		resultado.Nodos[i] = p.nodoID
		resultado.Tiempos[i] = p.tiempo
		resultado.Valores[i] = p.valor
	}

	// Agregar nodos no disponibles al resultado
	resultado.NodosNoDisponibles = clavesOrdenadas(nodosNoDisponibles)
	resultado.SeriesIncompletas = clavesOrdenadas(incompletas)
	tiemposDe(ctx).sumarUnion(time.Since(inicioUnion))

	return resultado, nil
}

// ============================================================================
// CONSULTAS DE AGREGACIÓN
// ============================================================================

// calcularAgregacionSimple calcula una agregación sobre un slice de valores float64.
// Función helper interna para calcular agregaciones sobre datos combinados.
func calcularAgregacionSimple(valores []float64, agregacion tipos.TipoAgregacion) (float64, error) {
	if len(valores) == 0 {
		return 0, fmt.Errorf("no hay valores para agregar")
	}

	switch agregacion {
	case tipos.AgregacionPromedio:
		suma := 0.0
		for _, v := range valores {
			suma += v
		}
		return suma / float64(len(valores)), nil

	case tipos.AgregacionMaximo:
		maximo := valores[0]
		for _, v := range valores[1:] {
			if v > maximo {
				maximo = v
			}
		}
		return maximo, nil

	case tipos.AgregacionMinimo:
		minimo := valores[0]
		for _, v := range valores[1:] {
			if v < minimo {
				minimo = v
			}
		}
		return minimo, nil

	case tipos.AgregacionSuma:
		suma := 0.0
		for _, v := range valores {
			suma += v
		}
		return suma, nil

	case tipos.AgregacionConteo:
		return float64(len(valores)), nil

	default:
		return 0, fmt.Errorf("tipo de agregación no soportado: %s", agregacion)
	}
}

// ============================================================================
// HELPERS PARA BÚSQUEDA DE SERIES
// ============================================================================

// serieConNodo asocia una serie con su nodo para consultas paralelas
type serieConNodo struct {
	nodo  tipos.Nodo
	serie tipos.Serie
	path  string // Path original de la serie
	// Path, con el nodo si otra serie de la consulta tiene el mismo: se usa en
	// los avisos.
	nombre string
}

// NombreConNodo distingue las series que tienen el mismo path en varios nodos:
// "sensor1/humedad [norte]".
func NombreConNodo(path, nodoID string) string {
	return path + " [" + nodoID + "]"
}

// buscarSeriesPorPath busca series que coincidan con el path dado.
// Funciona tanto para paths exactos como para patrones con wildcards.
// Dos nodos pueden tener el mismo path, también con un path exacto: se devuelven
// todas las series que coinciden, ordenadas por path y por nodo (30).
// Con nodoID, busca solo en ese nodo; "" es en todos.
func (m *GestorDespachador) buscarSeriesPorPath(path, nodoID string) ([]serieConNodo, error) {
	if err := tipos.ValidarPatron(path); err != nil {
		return nil, err
	}

	m.mu.RLock()
	defer m.mu.RUnlock()

	nodos := m.nodos
	if nodoID != "" {
		nodos = make(map[string]*tipos.Nodo)
		if nodo, existe := m.nodos[nodoID]; existe {
			nodos[nodoID] = nodo
		}
	}

	var resultados []serieConNodo

	// Si es wildcard, buscar por patrón
	if tipos.EsPatronWildcard(path) {
		for _, nodo := range nodos {
			for seriePath, serie := range nodo.Series {
				if tipos.CoincidePath(seriePath, path) {
					resultados = append(resultados, serieConNodo{
						nodo:  *nodo,
						serie: serie,
						path:  seriePath,
					})
				}
			}
		}
	} else {
		// Path exacto: buscar directamente
		for _, nodo := range nodos {
			if serie, existe := nodo.Series[path]; existe {
				resultados = append(resultados, serieConNodo{
					nodo:  *nodo,
					serie: serie,
					path:  path,
				})
			}
		}
	}

	if len(resultados) == 0 {
		if nodoID != "" {
			return nil, fmt.Errorf("serie '%s' %w en el nodo %s", path, ErrSerieNoEncontrada, nodoID)
		}
		return nil, fmt.Errorf("serie '%s' %w", path, ErrSerieNoEncontrada)
	}

	sort.Slice(resultados, func(i, j int) bool {
		if resultados[i].path != resultados[j].path {
			return resultados[i].path < resultados[j].path
		}
		return resultados[i].nodo.NodoID < resultados[j].nodo.NodoID
	})
	for i := range resultados {
		r := &resultados[i]
		r.nombre = r.path
		if (i > 0 && resultados[i-1].path == r.path) || (i+1 < len(resultados) && resultados[i+1].path == r.path) {
			r.nombre = NombreConNodo(r.path, r.nodo.NodoID)
		}
	}
	return resultados, nil
}

// ConsultarAgregacion calcula múltiples agregaciones combinando datos de S3 y borde.
// Soporta tipos de agregación: promedio, maximo, minimo, suma, count.
// Soporta comodines MQTT en el path de la serie (ej: +/temp, sensor_01/#).
// Retorna una matriz donde Valores[agregacion][serie] contiene el valor agregado.
func (m *GestorDespachador) ConsultarAgregacion(
	ctx context.Context,
	nombreSerie string,
	tiempoInicio, tiempoFin time.Time,
	agregaciones []tipos.TipoAgregacion,
) (tipos.ResultadoAgregacion, error) {
	if len(agregaciones) == 0 {
		return tipos.ResultadoAgregacion{}, fmt.Errorf("debe especificar al menos una agregación")
	}

	// Usar ConsultarRango para obtener datos combinados
	resultado, err := m.ConsultarRango(ctx, nombreSerie, tiempoInicio, tiempoFin)
	if err != nil {
		return tipos.ResultadoAgregacion{}, err
	}
	inicioCalculo := time.Now()

	if len(resultado.Series) == 0 || len(resultado.Tiempos) == 0 {
		return tipos.ResultadoAgregacion{}, errorSinDatos(resultado.SeriesIncompletas, "no se encontraron datos para %s en el rango especificado", nombreSerie)
	}

	// Extraer valores por columna (serie) una sola vez
	// cantidades cuenta los puntos de cualquier tipo: count no necesita convertirlos.
	valoresPorSerie := make([][]float64, len(resultado.Series))
	cantidades := make([]int, len(resultado.Series))
	for colIdx := range resultado.Series {
		var valoresColumna []float64
		for filaIdx := range resultado.Tiempos {
			if v := resultado.Valores[filaIdx][colIdx]; v != nil {
				cantidades[colIdx]++
				switch val := v.(type) {
				case float64:
					valoresColumna = append(valoresColumna, val)
				case int64:
					valoresColumna = append(valoresColumna, float64(val))
				}
			}
		}
		valoresPorSerie[colIdx] = valoresColumna
	}

	// Calcular todas las agregaciones: Valores[agregacion][serie]
	numAgregaciones := len(agregaciones)
	numSeries := len(resultado.Series)
	valores := make([][]float64, numAgregaciones)

	for agIdx, agregacion := range agregaciones {
		valores[agIdx] = make([]float64, numSeries)
		for serieIdx, valoresColumna := range valoresPorSerie {
			if agregacion == tipos.AgregacionConteo && cantidades[serieIdx] > 0 {
				valores[agIdx][serieIdx] = float64(cantidades[serieIdx])
				continue
			}
			if len(valoresColumna) == 0 {
				valores[agIdx][serieIdx] = math.NaN()
				continue
			}
			valor, err := calcularAgregacionSimple(valoresColumna, agregacion)
			if err != nil {
				valores[agIdx][serieIdx] = math.NaN()
			} else {
				valores[agIdx][serieIdx] = valor
			}
		}
	}

	tiemposDe(ctx).sumarUnion(time.Since(inicioCalculo))
	return tipos.ResultadoAgregacion{
		Series:             resultado.Series, // Ya ordenadas por ConsultarRango
		Nodos:              resultado.Nodos,
		Agregaciones:       agregaciones,
		Valores:            valores, // [agregacion][serie]
		NodosNoDisponibles: resultado.NodosNoDisponibles,
		SeriesIncompletas:  resultado.SeriesIncompletas,
	}, nil
}

// ConsultarAgregacionTemporal calcula múltiples agregaciones agrupadas por intervalos de tiempo (downsampling).
// Combina datos de S3 y borde, luego agrupa por intervalos del tamaño especificado.
// Soporta comodines MQTT en el path de la serie (ej: +/temp, sensor_01/#).
// Retorna una matriz donde Valores[agregacion][bucket][serie] contiene el valor agregado.
// Los valores faltantes (bucket sin datos para una serie) se representan como math.NaN().
func (m *GestorDespachador) ConsultarAgregacionTemporal(
	ctx context.Context,
	nombreSerie string,
	tiempoInicio, tiempoFin time.Time,
	agregaciones []tipos.TipoAgregacion,
	intervalo time.Duration,
) (tipos.ResultadoAgregacionTemporal, error) {
	if len(agregaciones) == 0 {
		return tipos.ResultadoAgregacionTemporal{}, fmt.Errorf("debe especificar al menos una agregación")
	}

	if intervalo <= 0 {
		return tipos.ResultadoAgregacionTemporal{}, fmt.Errorf("intervalo debe ser mayor a cero")
	}
	if err := tipos.ValidarIntervalos(tiempoInicio.UnixNano(), tiempoFin.UnixNano(), intervalo.Nanoseconds()); err != nil {
		return tipos.ResultadoAgregacionTemporal{}, errorTamaño{err.Error()}
	}

	// Usar ConsultarRango para obtener datos combinados
	resultado, err := m.ConsultarRango(ctx, nombreSerie, tiempoInicio, tiempoFin)
	if err != nil {
		return tipos.ResultadoAgregacionTemporal{}, err
	}
	inicioCalculo := time.Now()

	if len(resultado.Series) == 0 || len(resultado.Tiempos) == 0 {
		return tipos.ResultadoAgregacionTemporal{}, errorSinDatos(resultado.SeriesIncompletas, "no se encontraron datos para la serie %s en el rango especificado", nombreSerie)
	}

	// Generar intervalos temporales
	intervalos := tipos.GenerarIntervalos(tiempoInicio.UnixNano(), tiempoFin.UnixNano(), intervalo.Nanoseconds())
	numIntervalos := len(intervalos)
	numSeries := len(resultado.Series)
	numAgregaciones := len(agregaciones)
	if err := m.validarCeldas(numIntervalos, numSeries, numAgregaciones); err != nil {
		return tipos.ResultadoAgregacionTemporal{}, err
	}

	// Inicializar acumuladores para cada [intervalo][serie]
	// cantidades cuenta los puntos de cualquier tipo: count no necesita convertirlos.
	acumuladores := make([][][]float64, numIntervalos)
	cantidades := make([][]int, numIntervalos)
	for b := 0; b < numIntervalos; b++ {
		acumuladores[b] = make([][]float64, numSeries)
		cantidades[b] = make([]int, numSeries)
		for s := 0; s < numSeries; s++ {
			acumuladores[b][s] = make([]float64, 0)
		}
	}

	// Distribuir valores en acumuladores
	intervaloNano := intervalo.Nanoseconds()
	tiempoInicioNano := tiempoInicio.UnixNano()

	for filaIdx, tiempo := range resultado.Tiempos {
		indiceIntervalo := calcularIndiceIntervalo(tiempo, tiempoInicioNano, intervaloNano, numIntervalos)
		if indiceIntervalo < 0 || indiceIntervalo >= numIntervalos {
			continue
		}

		for colIdx := 0; colIdx < numSeries; colIdx++ {
			valor := resultado.Valores[filaIdx][colIdx]
			if valor == nil {
				continue
			}

			cantidades[indiceIntervalo][colIdx]++
			var valorFloat float64
			switch v := valor.(type) {
			case float64:
				valorFloat = v
			case int64:
				valorFloat = float64(v)
			default:
				continue
			}
			acumuladores[indiceIntervalo][colIdx] = append(acumuladores[indiceIntervalo][colIdx], valorFloat)
		}
	}

	// Calcular todas las agregaciones: Valores[agregacion][intervalo][serie]
	valores := make([][][]float64, numAgregaciones)
	for agIdx, agregacion := range agregaciones {
		valores[agIdx] = make([][]float64, numIntervalos)
		for b := 0; b < numIntervalos; b++ {
			valores[agIdx][b] = make([]float64, numSeries)
			for s := 0; s < numSeries; s++ {
				if agregacion == tipos.AgregacionConteo && cantidades[b][s] > 0 {
					valores[agIdx][b][s] = float64(cantidades[b][s])
				} else if len(acumuladores[b][s]) == 0 {
					valores[agIdx][b][s] = math.NaN()
				} else {
					valorAgregado, err := calcularAgregacionSimple(acumuladores[b][s], agregacion)
					if err != nil {
						valores[agIdx][b][s] = math.NaN()
					} else {
						valores[agIdx][b][s] = valorAgregado
					}
				}
			}
		}
	}

	tiemposDe(ctx).sumarUnion(time.Since(inicioCalculo))
	return tipos.ResultadoAgregacionTemporal{
		Series:             resultado.Series, // Ya ordenadas por ConsultarRango
		Nodos:              resultado.Nodos,
		Tiempos:            intervalos,
		Agregaciones:       agregaciones,
		Valores:            valores, // [agregacion][intervalo][serie]
		NodosNoDisponibles: resultado.NodosNoDisponibles,
		SeriesIncompletas:  resultado.SeriesIncompletas,
	}, nil
}

// calcularIndiceIntervalo calcula el índice del intervalo para un timestamp dado
func calcularIndiceIntervalo(tiempo, tiempoInicio, intervalo int64, numIntervalos int) int {
	if tiempo < tiempoInicio {
		return -1
	}
	idx := int((tiempo - tiempoInicio) / intervalo)
	if idx >= numIntervalos {
		return numIntervalos - 1 // Último intervalo captura valores hasta tiempoFin
	}
	return idx
}

// bloqueProtegido descarga y descomprime un bloque en un worker. Un pánico se
// convierte en el error de ese bloque: antes, un objeto manipulado en el
// bucket compartido tiraba abajo todos los despachadores que lo leyeran
// (falencia 41).
func (m *GestorDespachador) bloqueProtegido(ctx context.Context, clave string, serie tipos.Serie) (mediciones []tipos.Medicion, err error) {
	defer func() {
		if r := recover(); r != nil {
			mediciones = nil
			err = fmt.Errorf("%w: error interno con el bloque %s: %v", errBloqueIlegible, clave, r)
		}
	}()
	return m.descargarYDescomprimirBloque(ctx, clave, serie)
}
