package compresor

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"

	"github.com/sensorwave-dev/sensorwave/tipos"
)

// CompresorBloque define la interfaz para compresores de bloques (nivel 2).
//
// Descomprimir recibe el tamaño máximo de la salida: un bloque corrupto o
// manipulado puede producir varios GiB y agotar la memoria del proceso, que no
// se puede atrapar con recover (falencia 40). DescomprimirBloqueSerie calcula
// ese máximo según el tipo de datos de la serie.
//
// La salida de Comprimir lleva una suma de verificación en los cinco casos, y
// Descomprimir la comprueba (42).
type CompresorBloque interface {
	Comprimir(datos []byte) ([]byte, error)
	Descomprimir(datos []byte, max int) ([]byte, error)
}

// obtenerCompresorBloque factory para crear compresores de bloques
func ObtenerCompresorBloque(tipo tipos.TipoCompresionBloque) CompresorBloque {
	switch tipo {
	case tipos.LZ4:
		return &CompresorLZ4{}
	case tipos.ZSTD:
		return &CompresorZSTD{}
	case tipos.Snappy:
		return &CompresorSnappy{}
	case tipos.Gzip:
		return &CompresorGzip{}
	case tipos.SinCompresionBloque:
		return &CompresorBloqueNinguno{}
	default:
		return &CompresorBloqueNinguno{}
	}
}

// CompresorBloqueNinguno no comprime: guarda los datos y, al final, su CRC32C
// en 4 bytes. Los otros compresores ya traen una suma en su formato; sin esta,
// un bit dañado podía dar otros valores sin error (42).
type CompresorBloqueNinguno struct{}

const largoSuma = 4

var tablaSuma = crc32.MakeTable(crc32.Castagnoli)

func (c *CompresorBloqueNinguno) Comprimir(datos []byte) ([]byte, error) {
	if len(datos) == 0 {
		return []byte{}, nil
	}
	salida := make([]byte, 0, len(datos)+largoSuma)
	salida = append(salida, datos...)
	return binary.BigEndian.AppendUint32(salida, crc32.Checksum(datos, tablaSuma)), nil
}

func (c *CompresorBloqueNinguno) Descomprimir(datos []byte, max int) ([]byte, error) {
	if len(datos) == 0 {
		return []byte{}, nil
	}
	n := len(datos) - largoSuma
	if n < 0 {
		return nil, corrupto("bloque de %d bytes, sin lugar para la suma de verificación", len(datos))
	}
	if n > max {
		return nil, errBloqueGrande(n, max)
	}
	if suma := crc32.Checksum(datos[:n], tablaSuma); suma != binary.BigEndian.Uint32(datos[n:]) {
		return nil, corrupto("la suma de verificación no coincide")
	}
	return datos[:n:n], nil
}

// leerAcotado lee r completo, con error si supera max bytes.
func leerAcotado(r io.Reader, max int) ([]byte, error) {
	datos, err := io.ReadAll(io.LimitReader(r, int64(max)+1))
	if err != nil {
		return nil, err
	}
	if len(datos) > max {
		return nil, errBloqueGrande(len(datos), max)
	}
	return datos, nil
}

func errBloqueGrande(n, max int) error {
	return fmt.Errorf("%w: el bloque descomprimido supera %d bytes (%d o más)", ErrBloqueCorrupto, max, n)
}
