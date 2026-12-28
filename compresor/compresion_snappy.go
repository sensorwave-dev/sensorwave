package compresor

import (
	"bytes"
	"fmt"

	"github.com/klauspost/compress/snappy"
)

// CompresorSnappy implementa compresión Snappy, en su formato de flujo: cada
// trozo lleva un CRC32C, que la biblioteca comprueba al leer. El formato de
// bloque (snappy.Encode) no lleva suma: un bit dañado podía dar otros valores
// sin error (42).
type CompresorSnappy struct{}

// Comprimir comprime los datos usando Snappy
func (c *CompresorSnappy) Comprimir(datos []byte) ([]byte, error) {
	if len(datos) == 0 {
		return []byte{}, nil
	}

	var comprimido bytes.Buffer
	writer := snappy.NewBufferedWriter(&comprimido)
	if _, err := writer.Write(datos); err != nil {
		return []byte{}, fmt.Errorf("error al escribir datos Snappy: %v", err)
	}
	if err := writer.Close(); err != nil {
		return []byte{}, fmt.Errorf("error al cerrar writer Snappy: %v", err)
	}
	return comprimido.Bytes(), nil
}

// Descomprimir descomprime los datos usando Snappy
func (c *CompresorSnappy) Descomprimir(datos []byte, max int) ([]byte, error) {
	if len(datos) == 0 {
		return []byte{}, nil
	}

	// Lectura acotada: un bloque manipulado puede expandirse a varios GiB
	descomprimido, err := leerAcotado(snappy.NewReader(bytes.NewReader(datos)), max)
	if err != nil {
		return []byte{}, fmt.Errorf("error al descomprimir con Snappy: %w", err)
	}
	return descomprimido, nil
}
