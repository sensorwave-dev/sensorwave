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
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/sensorwave-dev/sensorwave/compresor"
	"github.com/sensorwave-dev/sensorwave/internal/agregacion"
	"github.com/sensorwave-dev/sensorwave/internal/opciones"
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

	maxPuntos int             // Máximo de puntos por consulta; 0 = sin límite, solo en tests
	lugares   chan struct{}   // Operaciones de consulta contra S3 a la vez; nil = sin límite, solo en tests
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

// timeoutBordePorDefecto es el TimeoutBorde sin especificar.
const timeoutBordePorDefecto = 5 * time.Second

// timeoutBordeEfectivo retorna el timeout configurado o el por defecto. Es lo
// máximo sin novedades de un nodo: mientras mande partes, la consulta sigue.
func (m *GestorDespachador) timeoutBordeEfectivo() time.Duration {
	if m.timeoutBorde > 0 {
		return m.timeoutBorde
	}
	return timeoutBordePorDefecto
}

// Opciones configura la creación de un GestorDespachador.
// El despachador SIEMPRE requiere S3 para coordinar nodos.
//
// Toda opción numérica sigue una regla: sin especificar (cero) usa su valor por
// defecto, y un negativo es un error al crear. Quien no quiera un límite escribe
// un valor grande.
type Opciones struct {
	ConfigS3     tipos.ConfiguracionS3 // Siempre requerido
	BrokerMQTT   string                // Broker MQTT para federación con bordes (ej: tcp://broker:1883)
	TimeoutBorde time.Duration         // Máximo sin recibir nada de un nodo en una consulta (por defecto, 5 s)

	// MaxPuntosConsulta es el máximo de puntos que una consulta global puede
	// leer, sumando todas sus series, S3 y los nodos. También cuenta para las
	// agregaciones, salvo los puntos que un nodo agrega por su cuenta. Al
	// superarlo, la consulta falla con ErrConsultaDemasiadoGrande. Por defecto,
	// 250.000. Es por consulta: varias a la vez suman.
	MaxPuntosConsulta int

	// MaxDescargas es el máximo de operaciones de consulta contra S3
	// (listados y descargas de bloques) a la vez en este despachador. Cada
	// consulta usa como mucho 16. Por defecto, 64.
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
	// ConsultarSeries pide las series de args a un nodo y entrega la respuesta a
	// medida que llega, en orden. Un error indica que el nodo no terminó de
	// responder; lo entregado hasta ahí es válido. espera es lo máximo sin
	// recibir nada. Si recibir devuelve un error, corta la consulta.
	ConsultarSeries(ctx context.Context, nodoID string, espera time.Duration, tipo tipos.TipoConsulta, args tipos.ConsultaArgs, recibir func([]tipos.TrozoSerie) error) error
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

	maxPuntos, err := opciones.Valor("MaxPuntosConsulta", opts.MaxPuntosConsulta, maxPuntosConsultaPorDefecto)
	if err != nil {
		return nil, err
	}
	maxDescargas, err := opciones.Valor("MaxDescargas", opts.MaxDescargas, maxDescargasPorDefecto)
	if err != nil {
		return nil, err
	}
	timeoutBorde, err := opciones.Valor("TimeoutBorde", opts.TimeoutBorde, timeoutBordePorDefecto)
	if err != nil {
		return nil, err
	}

	// Usar cliente S3 inyectado o crear uno nuevo
	var s3Client tipos.ClienteS3
	if opts.clienteS3 != nil {
		s3Client = opts.clienteS3
	} else {
		// Crear cliente S3 usando la función centralizada
		s3Client, err = tipos.CrearClienteS3(cfg)
		if err != nil {
			return nil, err
		}
	}

	// Verificar que el bucket existe, si no, intentar crearlo
	ctx := context.TODO()
	_, err = s3Client.HeadBucket(ctx, &s3.HeadBucketInput{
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
		maxPuntos:    maxPuntos,
		lugares:      nuevosLugares(maxDescargas),
		s3:           s3Client,
		config:       cfg,
		nodos:        make(map[string]*tipos.Nodo),
		finalizado:   make(chan struct{}),
		clienteBorde: bordeClient,
		timeoutBorde: timeoutBorde,
	}

	// Cargar nodos iniciales desde S3
	if err := gestor.cargarNodosDesdeS3(); err != nil {
		log.Printf("Advertencia: no se pudieron cargar nodos iniciales: %v", err)
	}

	// Iniciar gorutina que sincroniza periódicamente los nodos
	go gestor.monitorearNodos()
	if cb, ok := bordeClient.(*clienteBordeMQTT); ok {
		go gestor.atenderAvisos(cb.avisos)
	}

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
		nodo, _, err := m.descargarCatalogo(archivo.clave)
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
		if nuevo != nil && m.reemplaza(nuevo) {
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
				archivos = append(archivos, archivoCatalogo{clave: *obj.Key, etag: normalizarETag(aws.ToString(obj.ETag))})
			}
		}
		if result.IsTruncated == nil || !*result.IsTruncated {
			return archivos, nil
		}
		input.ContinuationToken = result.NextContinuationToken
	}
}

// descargarCatalogo lee un catálogo y devuelve también el ETag de lo leído.
func (m *GestorDespachador) descargarCatalogo(clave string) (nodo *tipos.Nodo, etag string, err error) {
	ctx, cancelar := m.contextoCatalogo()
	defer cancelar()
	salida, err := m.s3.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(m.config.Bucket),
		Key:    aws.String(clave),
	})
	if err != nil {
		return nil, "", err
	}
	defer salida.Body.Close()
	datos, err := io.ReadAll(salida.Body)
	if err != nil {
		return nil, "", err
	}
	if err := json.Unmarshal(datos, &nodo); err != nil {
		return nil, "", fmt.Errorf("catálogo dañado: %w", err)
	}
	if nodo == nil || nodo.NodoID == "" {
		return nil, "", errors.New("catálogo dañado: falta el ID del nodo")
	}
	return nodo, normalizarETag(aws.ToString(salida.ETag)), nil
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
// (N20).
func (m *GestorDespachador) listarBloquesEnRango(ctx context.Context, nodoID string, serieID int, inicio, fin int64) ([]string, error) {
	var encontrados []bloqueS3
	err := m.recorrerBloques(ctx, nodoID, serieID, inicio, fin, func(b bloqueS3) bool {
		encontrados = append(encontrados, b)
		return true
	})
	if err != nil {
		return nil, err
	}
	sort.Slice(encontrados, func(i, j int) bool { return encontrados[i].seq < encontrados[j].seq })
	bloquesEnRango := make([]string, len(encontrados))
	for i, b := range encontrados {
		bloquesEnRango[i] = b.clave
	}
	return bloquesEnRango, nil
}

// hayBloquesEnRango indica si S3 tiene algún bloque de la serie en el rango.
func (m *GestorDespachador) hayBloquesEnRango(ctx context.Context, nodoID string, serieID int, inicio, fin int64) (hay bool, err error) {
	err = m.recorrerBloques(ctx, nodoID, serieID, inicio, fin, func(bloqueS3) bool {
		hay = true
		return false
	})
	return hay, err
}

// recorrerBloques llama a ver con cada bloque de S3 que intersecta con el rango,
// hasta que devuelva false. No recorre los que terminan antes del rango: el
// nombre empieza por el final del bloque y el listado arranca en inicio (57).
func (m *GestorDespachador) recorrerBloques(ctx context.Context, nodoID string, serieID int, inicio, fin int64, ver func(bloqueS3) bool) error {
	// Prefijo para buscar bloques: <nodoID>/<serieID>_
	prefijo := tipos.GenerarPrefijoS3Serie(nodoID, serieID)

	input := &s3.ListObjectsV2Input{
		Bucket: aws.String(m.config.Bucket),
		Prefix: aws.String(prefijo),
	}
	if inicio > 0 {
		input.StartAfter = aws.String(fmt.Sprintf("%s%020d", prefijo, inicio))
	}

	for {
		var result *s3.ListObjectsV2Output
		err := m.conLugar(ctx, func() (err error) {
			result, err = m.s3.ListObjectsV2(ctx, input)
			return err
		})
		if err != nil {
			return fmt.Errorf("error listando bloques desde S3: %w", err)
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
			if bloqueInicio <= fin && bloqueFin >= inicio && !ver(bloqueS3{clave: clave, fin: bloqueFin, seq: seq}) {
				return nil
			}
		}
		if result.IsTruncated == nil || !*result.IsTruncated {
			return nil
		}
		input.ContinuationToken = result.NextContinuationToken
	}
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
// Si un nodo no terminó de responder o parte de los datos de S3 no se pudo leer,
// el resultado es parcial: SeriesIncompletas dice a qué series les pueden faltar
// datos, y NodosNoDisponibles, qué nodos no respondieron. Falla solo si S3 no
// respondió para ninguna.
func (m *GestorDespachador) ConsultarRango(ctx context.Context, nombreSerie string, tiempoInicio, tiempoFin time.Time) (tipos.ResultadoConsultaRango, error) {
	// Buscar todas las series que coincidan (path exacto o wildcard)
	seriesEncontradas, err := m.buscarSeriesPorPath(nombreSerie, nodoDe(ctx))
	if err != nil {
		return tipos.ResultadoConsultaRango{}, err
	}

	ctx, terminar := m.iniciarConsulta(ctx)
	defer terminar()

	leidas, faltas, err := m.leerPuntos(ctx, seriesEncontradas, tiempoInicio.UnixNano(), tiempoFin.UnixNano())
	if err != nil {
		return tipos.ResultadoConsultaRango{}, err
	}
	if err := faltas.errorS3(len(seriesEncontradas)); err != nil {
		return tipos.ResultadoConsultaRango{}, err
	}

	inicioUnion := time.Now()
	resultados := make([]tipos.ResultadoConsultaRango, 0, len(leidas))
	for i, mediciones := range leidas {
		if len(mediciones) == 0 {
			continue
		}
		sn := seriesEncontradas[i]
		una := tipos.ResultadoConsultaRango{
			Series:  []string{sn.path},
			Nodos:   []string{sn.nodo.NodoID},
			Tiempos: make([]int64, len(mediciones)),
			Valores: make([][]any, len(mediciones)),
		}
		for j, med := range mediciones {
			una.Tiempos[j], una.Valores[j] = med.Tiempo, []any{med.Valor}
		}
		resultados = append(resultados, una)
	}
	resultado, err := m.combinarResultadosTabulares(resultados)
	if err != nil {
		return tipos.ResultadoConsultaRango{}, err
	}

	resultado.NodosNoDisponibles = clavesOrdenadas(faltas.nodos)
	resultado.SeriesIncompletas = clavesOrdenadas(faltas.series)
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

// ConsultarUltimoPunto busca el último punto de cada serie combinando S3 y borde.
// Soporta comodines MQTT en el path de la serie (ej: +/temp, sensor_01/#).
// Los tiempos son opcionales:
//   - Si ambos son nil: retorna el último punto absoluto de cada serie
//   - Si se especifican: retorna el último punto dentro del rango temporal
//
// Retorna el último punto de CADA serie en formato columnar; Nodos dice de qué
// nodo es cada una. Consulta todos los nodos; ConNodo(ctx, nodo) la limita a uno.
// Las series sin datos son excluidas del resultado.
// Si un nodo no respondió o parte de los datos de S3 no se pudo leer,
// SeriesIncompletas dice de qué series puede haber un punto más nuevo que el
// informado.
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

	args := tipos.ConsultaArgs{}
	if tiempoInicio != nil {
		nanos := tiempoInicio.UnixNano()
		args.TiempoInicioPtr = &nanos
	}
	if tiempoFin != nil {
		nanos := tiempoFin.UnixNano()
		args.TiempoFinPtr = &nanos
	}

	ctx, terminar := m.iniciarConsulta(ctx)
	defer terminar()

	// El nodo primero: su punto acota lo que se busca en S3.
	ultimos := make([]*tipos.Medicion, len(seriesEncontradas))
	faltas := nuevasFaltas()
	err = m.porNodo(ctx, seriesEncontradas, tipos.ConsultaUltimo, args, func(i int, sn serieConNodo, r respuestaSerie) {
		if mediciones := r.mediciones(); len(mediciones) > 0 {
			ultimos[i] = &mediciones[len(mediciones)-1]
		}
		var errS3 error
		if m.s3 != nil {
			inicioR2 := time.Now()
			var deS3 *tipos.Medicion
			deS3, errS3 = m.ultimoPuntoS3(ctx, sn.nodo, sn.serie, inicioNano, finNano, ultimos[i])
			if deS3 != nil {
				ultimos[i] = deS3
			}
			tiemposDe(ctx).sumarR2(time.Since(inicioR2))
		}
		if ctx.Err() == nil {
			faltas.anotar(sn, r.err, errS3)
		}
	})
	if err != nil {
		return tipos.ResultadoConsultaPunto{}, err
	}

	type puntoSerie struct {
		path   string
		nodoID string
		tiempo int64
		valor  interface{}
	}
	var puntos []puntoSerie
	for i, sn := range seriesEncontradas {
		if u := ultimos[i]; u != nil {
			puntos = append(puntos, puntoSerie{path: sn.path, nodoID: sn.nodo.NodoID, tiempo: u.Tiempo, valor: u.Valor})
		}
	}

	if len(puntos) == 0 {
		return tipos.ResultadoConsultaPunto{}, faltas.errorSinDatos("no se encontraron datos para la serie %s", nombreSerie)
	}

	inicioUnion := time.Now()
	// Ya están ordenados por path y nodo (buscarSeriesPorPath)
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

	resultado.NodosNoDisponibles = clavesOrdenadas(faltas.nodos)
	resultado.SeriesIncompletas = clavesOrdenadas(faltas.series)
	tiemposDe(ctx).sumarUnion(time.Since(inicioUnion))

	return resultado, nil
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

	calculadas, faltas, err := m.agregar(ctx, nombreSerie, tipos.ConsultaAgregacion, tipos.ConsultaArgs{
		TiempoInicio: tiempoInicio.UnixNano(),
		TiempoFin:    tiempoFin.UnixNano(),
		Agregaciones: agregaciones,
	})
	if err != nil {
		return tipos.ResultadoAgregacion{}, err
	}
	if len(calculadas) == 0 {
		return tipos.ResultadoAgregacion{}, faltas.errorSinDatos("no se encontraron datos para %s en el rango especificado", nombreSerie)
	}

	resultado := tipos.ResultadoAgregacion{
		Agregaciones:       agregaciones,
		Valores:            make([][]float64, len(agregaciones)), // [agregacion][serie]
		NodosNoDisponibles: clavesOrdenadas(faltas.nodos),
		SeriesIncompletas:  clavesOrdenadas(faltas.series),
	}
	for _, c := range calculadas {
		resultado.Series = append(resultado.Series, c.path)
		resultado.Nodos = append(resultado.Nodos, c.nodo.NodoID)
		for a := range agregaciones {
			resultado.Valores[a] = append(resultado.Valores[a], c.columnas[a][0])
		}
	}
	return resultado, nil
}

// ConsultarAgregacionTemporal calcula múltiples agregaciones agrupadas por intervalos de tiempo (downsampling).
// Combina datos de S3 y borde, y agrupa por intervalos del tamaño especificado.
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

	args := tipos.ConsultaArgs{
		TiempoInicio: tiempoInicio.UnixNano(),
		TiempoFin:    tiempoFin.UnixNano(),
		Agregaciones: agregaciones,
		Intervalo:    intervalo.Nanoseconds(),
	}
	calculadas, faltas, err := m.agregar(ctx, nombreSerie, tipos.ConsultaAgregacionTemporal, args)
	if err != nil {
		return tipos.ResultadoAgregacionTemporal{}, err
	}
	if len(calculadas) == 0 {
		return tipos.ResultadoAgregacionTemporal{}, faltas.errorSinDatos("no se encontraron datos para la serie %s en el rango especificado", nombreSerie)
	}

	intervalos := tipos.GenerarIntervalos(args.TiempoInicio, args.TiempoFin, args.Intervalo)
	if err := m.validarCeldas(len(intervalos), len(calculadas), len(agregaciones)); err != nil {
		return tipos.ResultadoAgregacionTemporal{}, err
	}
	resultado := tipos.ResultadoAgregacionTemporal{
		Tiempos:            intervalos,
		Agregaciones:       agregaciones,
		Valores:            agregacion.MatrizTemporal(len(agregaciones), len(intervalos), len(calculadas)), // [agregacion][intervalo][serie]
		NodosNoDisponibles: clavesOrdenadas(faltas.nodos),
		SeriesIncompletas:  clavesOrdenadas(faltas.series),
	}
	for s, c := range calculadas {
		resultado.Series = append(resultado.Series, c.path)
		resultado.Nodos = append(resultado.Nodos, c.nodo.NodoID)
		for i, tiempo := range c.tiempos {
			indice := agregacion.Indice(tiempo, intervalos, args.Intervalo)
			if indice < 0 {
				continue
			}
			for a := range agregaciones {
				resultado.Valores[a][indice][s] = c.columnas[a][i]
			}
		}
	}
	return resultado, nil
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
