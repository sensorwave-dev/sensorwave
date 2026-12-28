package compresor

import (
	"bytes"
	"fmt"

	"github.com/klauspost/compress/zstd"
)

// CompresorZSTD implementa compresión Zstd
type CompresorZSTD struct{}

// Comprimir comprime los datos usando el algoritmo Zstd.
func (c *CompresorZSTD) Comprimir(datos []byte) ([]byte, error) {
	// Si no hay datos, retornar vacío
	if len(datos) == 0 {
		return []byte{}, nil
	}

	// Crear un nuevo encoder Zstd
	encoder, err := zstd.NewWriter(nil)
	if err != nil {
		return []byte{}, fmt.Errorf("error al crear encoder con Zstd: %v", err)
	}
	defer encoder.Close()

	// Comprimir los datos
	comprimido := encoder.EncodeAll(datos, make([]byte, 0, len(datos)))

	// Retornar datos comprimidos
	return comprimido, nil
}

// Descomprimir descomprime los datos usando el algoritmo Zstd.
func (c *CompresorZSTD) Descomprimir(datos []byte, max int) ([]byte, error) {

	// Si no hay datos, retornar vacío
	if len(datos) == 0 {
		return []byte{}, nil
	}

	// Lectura por flujo y acotada: DecodeAll reservaba lo que el bloque dijera
	decoder, err := zstd.NewReader(bytes.NewReader(datos), zstd.WithDecoderConcurrency(1))
	if err != nil {
		return []byte{}, fmt.Errorf("error creando decoder Zstd: %v", err)
	}
	defer decoder.Close()

	descomprimido, err := leerAcotado(decoder, max)
	if err != nil {
		return []byte{}, fmt.Errorf("error al descomprimir con Zstd: %w", err)
	}
	return descomprimido, nil
}
