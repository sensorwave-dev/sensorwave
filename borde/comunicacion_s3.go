package borde

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// informarCatalogoS3 avisa al ciclo de S3 que cambió el catálogo o que hay
// borrados pendientes. No espera a la red ni puede bloquear: se llama con locks
// tomados (crearSerie) y desde Insertar (series de las reglas). Varios avisos
// seguidos se juntan en una sola subida de nodos/{id}.json.
func (me *GestorBorde) informarCatalogoS3() {
	if me.clienteS3 == nil {
		return
	}
	select {
	case me.avisoS3 <- struct{}{}:
	default: // ya hay un aviso: esa subida incluirá este cambio
	}
}

// registrarEnS3 sube el nodo, sus series y sus reglas a S3. Solo la usa el
// ciclo de S3, de a una vuelta: así una subida vieja no pisa a una nueva.
func (me *GestorBorde) registrarEnS3() error {
	// Verificar que S3 esté configurado
	if me.clienteS3 == nil {
		return fmt.Errorf("S3 no está configurado")
	}

	registro := me.Catalogo()
	series, reglas := registro.Series, registro.Reglas

	// Serializar a JSON
	registroJSON, err := json.Marshal(registro)
	if err != nil {
		return fmt.Errorf("error al serializar registro de nodo: %v", err)
	}

	// Subir a S3 como objeto
	// Formato de la clave: nodos/<nodoID>.json
	nombreArchivo := fmt.Sprintf("nodos/%s.json", me.nodoID)

	ctx, cancelar := me.contextoS3()
	defer cancelar()
	salida, err := me.clienteS3.PutObject(ctx, &s3.PutObjectInput{
		Bucket:      aws.String(me.configS3.Bucket),
		Key:         aws.String(nombreArchivo),
		Body:        bytes.NewReader(registroJSON),
		ContentType: aws.String("application/json"),
	})
	if err != nil {
		return fmt.Errorf("error al registrar nodo en S3: %w", err)
	}

	// El aviso va después de subir: antes, el despachador leería el anterior.
	etag := ""
	if salida != nil {
		etag = aws.ToString(salida.ETag)
	}
	me.etagCatalogo.Store(&etag)
	if f := me.avisador.Load(); f != nil {
		f.avisarCatalogo()
	}

	log.Printf("Nodo %s registrado exitosamente en S3 con %d series y %d reglas", me.nodoID, len(series), len(reglas))
	return nil
}
