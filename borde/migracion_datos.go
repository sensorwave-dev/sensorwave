package borde

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
	"github.com/sensorwave-dev/sensorwave/almacen"
	"github.com/sensorwave-dev/sensorwave/tipos"
)

const (
	// limiteOperacionS3 es el tiempo máximo de cada operación. Es amplio por los
	// enlaces rurales lentos: solo el ciclo de S3 espera.
	limiteOperacionS3 = 60 * time.Second

	// esperaAvisoS3 junta en una subida los cambios de catálogo seguidos.
	esperaAvisoS3 = time.Second
)

// configurarS3 crea el cliente de este nodo. No usa la red: el bucket lo
// verifica el ciclo de S3 (asegurarBucket), para que el arranque no dependa de
// la nube.
func (me *GestorBorde) configurarS3(cfg tipos.ConfiguracionS3) error {
	cliente, err := tipos.CrearClienteS3(cfg)
	if err != nil {
		return err
	}
	me.clienteS3 = cliente
	me.configS3 = cfg
	log.Printf("S3 configurado (endpoint: %s, bucket: %s)", cfg.Endpoint, cfg.Bucket)
	return nil
}

// contextoS3 devuelve el contexto de una operación de S3: con límite de tiempo
// y cancelado al cerrar el nodo.
func (me *GestorBorde) contextoS3() (context.Context, context.CancelFunc) {
	return context.WithTimeout(me.contexto, me.limiteS3)
}

// s3SinRespuesta distingue un problema de conexión (o un plazo vencido) de un
// error que contestó S3. En el primer caso no tiene sentido seguir con los
// demás objetos: cada uno esperaría el límite completo.
func s3SinRespuesta(err error) bool {
	var respuesta smithy.APIError
	return err != nil && !errors.As(err, &respuesta)
}

// asegurarBucket verifica el bucket y lo crea si falta. Repite en cada vuelta
// hasta lograrlo. Devuelve false si S3 no responde. Si responde con otro error
// (por ejemplo, la credencial no permite HeadBucket) lo informa y sigue: las
// subidas pueden funcionar igual.
func (me *GestorBorde) asegurarBucket() bool {
	if me.bucketListo {
		return true
	}
	bucket := aws.String(me.configS3.Bucket)

	ctx, cancelar := me.contextoS3()
	defer cancelar()
	_, err := me.clienteS3.HeadBucket(ctx, &s3.HeadBucketInput{Bucket: bucket})
	if tipos.BucketNoExiste(err) {
		log.Printf("El bucket %s no existe, intentando crearlo...", me.configS3.Bucket)
		ctxCrear, cancelarCrear := me.contextoS3()
		defer cancelarCrear()
		_, err = me.clienteS3.CreateBucket(ctxCrear, &s3.CreateBucketInput{Bucket: bucket})
	}
	if err != nil {
		log.Printf("Advertencia: no se pudo verificar el bucket %s: %v", me.configS3.Bucket, err)
		return !s3SinRespuesta(err)
	}
	me.bucketListo = true
	log.Printf("Conexión a S3 verificada (bucket: %s)", me.configS3.Bucket)
	return true
}

// migrarPorTiempoAlmacenamiento sube a S3 y borra del nodo los bloques vencidos.
// Un bloque vence cuando su último punto es más viejo que la mayor entre el
// TiempoAlmacenamiento de su serie y la ventana más larga de las reglas. Las
// series con TiempoAlmacenamiento 0 son solo locales: nunca suben.
func (me *GestorBorde) migrarPorTiempoAlmacenamiento() error {
	// Verificar que S3 esté configurado
	if me.clienteS3 == nil {
		return fmt.Errorf("S3 no está configurado")
	}

	ahora := time.Now().UnixNano()
	contadorMigrados := 0
	contadorEliminados := 0

	// Obtener todas las series del cache
	me.cache.mu.RLock()
	seriesConTiempo := make([]tipos.Serie, 0)
	for _, serie := range me.cache.datos {
		if serie.TiempoAlmacenamiento > 0 {
			seriesConTiempo = append(seriesConTiempo, serie)
		}
	}
	me.cache.mu.RUnlock()

	if len(seriesConTiempo) == 0 {
		log.Printf("No hay series con tiempo de almacenamiento configurado")
		return nil
	}

	log.Printf("Iniciando migración por tiempo de almacenamiento para %d series", len(seriesConTiempo))

	// Un bloque no vence antes que la ventana más larga de las reglas: las
	// reglas solo leen datos locales (N19).
	ventana := int64(me.ventanaMaximaReglas())

	// Procesar cada serie con tiempo de almacenamiento configurado
	for _, serie := range seriesConTiempo {
		tiempoLimite := ahora - max(serie.TiempoAlmacenamiento, ventana)

		// Se eligen los vencidos sin cargar sus datos, y cada uno se lee
		// justo antes de subirlo: un bloque por vez en memoria (43).
		infos, err := me.db.InfoBloques(serie.SerieId)
		if err != nil {
			log.Printf("Error listando bloques de la serie %s: %v", serie.Path, err)
			continue
		}

		var aMigrar []almacen.InfoBloque
		for _, info := range infos {
			if info.Fin < tiempoLimite {
				aMigrar = append(aMigrar, info)
			}
		}

		for _, bloque := range aMigrar {
			// Una migración larga no demora los cambios de catálogo.
			me.atenderAvisoEnMigracion()
			if !me.serieVigente(serie.Path, serie.SerieId) {
				break // se eliminó mientras tanto: no volver a subir sus datos
			}

			datos, ok, err := me.db.ObtenerBloque(serie.SerieId, bloque.Inicio, bloque.Fin, bloque.Seq)
			if err != nil || !ok {
				if err != nil {
					log.Printf("Error leyendo un bloque de %s: %v", serie.Path, err)
				}
				continue
			}

			nombreArchivo := tipos.GenerarClaveS3Datos(me.nodoID, serie.SerieId, bloque.Inicio, bloque.Fin, bloque.Seq)

			err = me.subirBloqueS3(nombreArchivo, datos)
			if err != nil {
				log.Printf("Error subiendo bloque a S3 (serie %d, %d-%d): %v", serie.SerieId, bloque.Inicio, bloque.Fin, err)
				if s3SinRespuesta(err) {
					log.Printf("S3 no responde: la migración sigue en la próxima vuelta (%d bloques migrados en esta)", contadorMigrados)
					return nil
				}
				continue
			}
			contadorMigrados++

			err = me.db.BorrarBloque(serie.SerieId, bloque.Inicio, bloque.Fin, bloque.Seq)
			if err != nil {
				log.Printf("Error eliminando bloque migrado: %v", err)
				continue
			}
			contadorEliminados++
		}

		if len(aMigrar) > 0 {
			log.Printf("Serie '%s': %d bloques migrados a S3", serie.Path, len(aMigrar))
		}
	}

	log.Printf("Migración por tiempo completada: %d bloques migrados, %d eliminados localmente",
		contadorMigrados, contadorEliminados)
	return nil
}

func (me *GestorBorde) subirBloqueS3(clave string, datos []byte) error {
	ctx, cancelar := me.contextoS3()
	defer cancelar()
	_, err := me.clienteS3.PutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(me.configS3.Bucket),
		Key:    aws.String(clave),
		Body:   bytes.NewReader(datos),
	})
	return err
}

// serieVigente informa si la serie sigue existiendo con ese mismo ID.
func (me *GestorBorde) serieVigente(path string, serieId int) bool {
	me.cache.mu.RLock()
	defer me.cache.mu.RUnlock()
	serie, existe := me.cache.datos[path]
	return existe && serie.SerieId == serieId
}

// iniciarCicloS3 arranca la tarea que habla con S3, cuando Crear dejó un
// cliente. Atiende los avisos de cambios de catálogo y de borrados apenas
// llegan. La primera vuelta y cada IntervaloS3 vuelven a subir el catálogo, por
// si una subida falló o el nodo se apagó antes de hacerla, y además migran los
// bloques vencidos. Se detiene al cerrar el gestor.
func (me *GestorBorde) iniciarCicloS3() {
	me.fondo.Add(1)
	go func() {
		defer me.fondo.Done()
		me.ejecutarCicloS3()

		ticker := time.NewTicker(me.local.intervaloS3)
		defer ticker.Stop()

		for {
			select {
			case <-me.finalizado:
				log.Printf("Deteniendo ciclo de S3")
				return
			case <-ticker.C:
				me.ejecutarCicloS3()
			case <-me.avisoS3:
				select {
				case <-me.finalizado:
				case <-time.After(me.esperaAviso):
					me.atenderAvisoS3()
				}
			}
		}
	}()

	log.Printf("Ciclo de S3 iniciado (intervalo: %v)", me.local.intervaloS3)
}

// EjecutarCicloS3 corre una vuelta del ciclo: registro del nodo, borrados
// pendientes y migración de bloques vencidos.
func (me *GestorBorde) EjecutarCicloS3() {
	me.ejecutarCicloS3()
}

// ejecutarCicloS3 sube el catálogo, procesa los borrados pendientes y migra.
// Si S3 no responde, deja el resto para la próxima vuelta.
func (me *GestorBorde) ejecutarCicloS3() {
	me.muCicloS3.Lock()
	defer me.muCicloS3.Unlock()

	if me.clienteS3 == nil || me.cerrando() {
		return
	}
	if !me.asegurarBucket() || !me.sincronizarCatalogo() {
		return
	}
	if err := me.migrarPorTiempoAlmacenamiento(); err != nil {
		log.Printf("Error en migración automática: %v", err)
	}
}

// atenderAvisoS3 sube el catálogo y procesa los borrados, sin migrar.
func (me *GestorBorde) atenderAvisoS3() {
	me.muCicloS3.Lock()
	defer me.muCicloS3.Unlock()

	if me.clienteS3 == nil || me.cerrando() {
		return
	}
	if me.asegurarBucket() {
		me.sincronizarCatalogo()
	}
}

// atenderAvisoEnMigracion atiende un aviso entre dos bloques, sin repetir la
// subida más seguido que esperaAviso.
func (me *GestorBorde) atenderAvisoEnMigracion() {
	if time.Since(me.ultimaSubida) < me.esperaAviso {
		return
	}
	select {
	case <-me.avisoS3:
		me.sincronizarCatalogo()
	default:
	}
}

// sincronizarCatalogo sube el catálogo y procesa los borrados pendientes.
// Devuelve false si S3 no responde.
func (me *GestorBorde) sincronizarCatalogo() bool {
	// El estado se lee después de descartar el aviso: si hay un cambio nuevo,
	// entra en esta subida o deja otro aviso.
	select {
	case <-me.avisoS3:
	default:
	}
	err := me.registrarEnS3()
	me.ultimaSubida = time.Now()
	if err != nil {
		log.Printf("Advertencia: error registrando nodo en S3: %v", err)
		if s3SinRespuesta(err) {
			return false
		}
	}
	if err := me.procesarEliminacionesPendientes(); err != nil {
		log.Printf("Error procesando eliminaciones pendientes de S3: %v", err)
	}
	return true
}

func (me *GestorBorde) cerrando() bool {
	select {
	case <-me.finalizado:
		return true
	default:
		return false
	}
}

// ============================================================================
// ELIMINACIÓN DE SERIES EN S3 (OFFLINE-FIRST)
// ============================================================================

// EliminacionPendiente representa una serie pendiente de eliminar de S3
type EliminacionPendiente struct {
	SerieId     int    // ID de la serie eliminada
	Path        string // Path original (para logging)
	MarcaTiempo int64  // Cuándo se solicitó la eliminación (UnixNano)
	Intentos    int    // Cantidad de intentos fallidos
}

// generarClaveEliminacionPendiente genera la clave para almacenar una eliminación pendiente
func generarClaveEliminacionPendiente(serieId int) []byte {
	return []byte(fmt.Sprintf("pendientes/eliminar/%010d", serieId))
}

// guardarEliminacionPendiente guarda una eliminación pendiente en PebbleDB
func (me *GestorBorde) guardarEliminacionPendiente(serieId int, path string) error {
	pendiente := EliminacionPendiente{
		SerieId:     serieId,
		Path:        path,
		MarcaTiempo: time.Now().UnixNano(),
		Intentos:    0,
	}

	datos, err := tipos.SerializarGob(pendiente)
	if err != nil {
		return fmt.Errorf("error serializando eliminación pendiente: %v", err)
	}

	err = me.db.GuardarPendiente(serieId, datos)
	if err != nil {
		return fmt.Errorf("error guardando eliminación pendiente: %v", err)
	}

	log.Printf("Eliminación pendiente registrada para serie %s (ID: %d)", path, serieId)
	return nil
}

// cargarEliminacionesPendientes carga todas las eliminaciones pendientes de PebbleDB
func (me *GestorBorde) cargarEliminacionesPendientes() ([]EliminacionPendiente, error) {
	var pendientes []EliminacionPendiente

	iter, err := me.db.ListarPendientes()
	if err != nil {
		return nil, fmt.Errorf("error creando iterador para pendientes: %v", err)
	}
	defer iter.Close()

	for iter.Siguiente() {
		var pendiente EliminacionPendiente
		if err := tipos.DeserializarGob(iter.Valor(), &pendiente); err != nil {
			log.Printf("Advertencia: error deserializando pendiente %d: %v", iter.SerieID(), err)
			continue
		}
		pendientes = append(pendientes, pendiente)
	}

	if err := iter.Error(); err != nil {
		return nil, fmt.Errorf("error iterando pendientes: %v", err)
	}

	return pendientes, nil
}

// actualizarEliminacionPendiente actualiza el contador de intentos de una eliminación pendiente
func (me *GestorBorde) actualizarEliminacionPendiente(pendiente EliminacionPendiente) error {
	datos, err := tipos.SerializarGob(pendiente)
	if err != nil {
		return fmt.Errorf("error serializando eliminación pendiente: %v", err)
	}

	return me.db.GuardarPendiente(pendiente.SerieId, datos)
}

// eliminarPendienteCompletado elimina una eliminación pendiente de PebbleDB (cuando se completó)
func (me *GestorBorde) eliminarPendienteCompletado(serieId int) error {
	return me.db.BorrarPendiente(serieId)
}

// eliminarSerieDeS3 elimina todos los objetos de una serie en S3
// Retorna el número de objetos eliminados y un error si falla
func (me *GestorBorde) eliminarSerieDeS3(serieId int) (int, error) {
	if me.clienteS3 == nil {
		return 0, fmt.Errorf("S3 no está configurado")
	}

	prefijo := tipos.GenerarPrefijoS3Serie(me.nodoID, serieId)
	objetosEliminados := 0

	entrada := &s3.ListObjectsV2Input{
		Bucket: aws.String(me.configS3.Bucket),
		Prefix: aws.String(prefijo),
	}
	for {
		pagina, err := me.listarObjetosS3(entrada)
		if err != nil {
			return objetosEliminados, fmt.Errorf("error listando objetos en S3: %w", err)
		}
		for _, objeto := range pagina.Contents {
			if err := me.borrarObjetoS3(objeto.Key); err != nil {
				return objetosEliminados, fmt.Errorf("error eliminando objeto %s: %w", aws.ToString(objeto.Key), err)
			}
			objetosEliminados++
		}
		if !aws.ToBool(pagina.IsTruncated) {
			return objetosEliminados, nil
		}
		entrada.ContinuationToken = pagina.NextContinuationToken
	}
}

func (me *GestorBorde) listarObjetosS3(entrada *s3.ListObjectsV2Input) (*s3.ListObjectsV2Output, error) {
	ctx, cancelar := me.contextoS3()
	defer cancelar()
	return me.clienteS3.ListObjectsV2(ctx, entrada)
}

func (me *GestorBorde) borrarObjetoS3(clave *string) error {
	ctx, cancelar := me.contextoS3()
	defer cancelar()
	_, err := me.clienteS3.DeleteObject(ctx, &s3.DeleteObjectInput{
		Bucket: aws.String(me.configS3.Bucket),
		Key:    clave,
	})
	return err
}

// procesarEliminacionesPendientes procesa todas las eliminaciones pendientes de S3.
// El catálogo lo sube quien llama (sincronizarCatalogo).
func (me *GestorBorde) procesarEliminacionesPendientes() error {
	if me.clienteS3 == nil || me.cerrando() {
		return nil
	}

	pendientes, err := me.cargarEliminacionesPendientes()
	if err != nil {
		return fmt.Errorf("error cargando pendientes: %v", err)
	}

	if len(pendientes) == 0 {
		return nil // Nada que procesar
	}

	log.Printf("Procesando %d eliminaciones pendientes de S3", len(pendientes))

	exitosos := 0
	fallidos := 0

	for _, pendiente := range pendientes {
		// EliminarSerie guarda el pendiente antes de borrar localmente. Si la
		// serie todavía existe, esa eliminación no terminó: no tocar sus datos.
		if me.serieVigente(pendiente.Path, pendiente.SerieId) {
			continue
		}

		// Intentar eliminar de S3
		objetosEliminados, err := me.eliminarSerieDeS3(pendiente.SerieId)

		if err != nil {
			// Falló: incrementar intentos y actualizar
			pendiente.Intentos++
			if updateErr := me.actualizarEliminacionPendiente(pendiente); updateErr != nil {
				log.Printf("Error actualizando pendiente: %v", updateErr)
			}
			log.Printf("Intento %d fallido para eliminar serie %s (ID: %d) de S3: %v",
				pendiente.Intentos, pendiente.Path, pendiente.SerieId, err)
			fallidos++
			if s3SinRespuesta(err) {
				break // los demás se reintentan en la próxima vuelta
			}
		} else {
			// Éxito: eliminar de la cola de pendientes
			if err := me.eliminarPendienteCompletado(pendiente.SerieId); err != nil {
				log.Printf("Error eliminando pendiente completado: %v", err)
			}
			log.Printf("Serie %s (ID: %d) eliminada de S3: %d objetos eliminados",
				pendiente.Path, pendiente.SerieId, objetosEliminados)
			exitosos++
		}
	}

	log.Printf("Eliminaciones pendientes procesadas: %d exitosas, %d fallidas", exitosos, fallidos)
	return nil
}
