/*
## Algoritmo de Compresión Bits - Para enteros en rangos pequeños

Objetivo: Comprimir enteros que se encuentran en un rango limitado usando
el mínimo número de bits necesarios.

Entrada: Array de valores enteros [v₀, v₁, v₂, ..., vₙ]

Salida: Datos comprimidos con formato:
• count: número de valores (4 bytes uint32)
• min: valor mínimo (8 bytes int64)
• max: valor máximo (8 bytes int64)
• bits_per_value: bits necesarios por valor (1 byte uint8, rango 0-64)
• packed_data: valores empaquetados en bits

Algoritmo:

1. Calcular rango:
 • min ← valor mínimo del array
 • max ← valor máximo del array
 • distancia ← uint64(max) - uint64(min)

2. Calcular bits necesarios:
 • Si distancia == 0: bits = 0 (todos los valores son iguales)
 • Sino: bits = bits.Len64(distancia)
 • Máximo 64 bits

3. Empaquetar valores:
 • Para cada valor v:
   • normalized ← uint64(v) - uint64(min)
   • Escribir normalized usando bits_per_value bits

4. Formato final:
 • [count: 4 bytes][min: 8 bytes][max: 8 bytes][bits_per_value: 1 byte][packed_data]

Complejidad: O(n) tiempo, O(1) espacio adicional

Casos óptimos:
• Valores en rango 0-255: 8 bits por valor
• Valores en rango 0-15: 4 bits por valor
• Valores todos iguales: 0 bits por valor (solo header)
*/

package compresor

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math/bits"
	"slices"

	"github.com/sensorwave-dev/sensorwave/tipos"
)

// CompresorBitsGenerico implementa compresión por bits para enteros
// NOTA: Aunque el constraint Numeric permite int64 y float64, este compresor
// solo tiene sentido para valores enteros (int64) ya que optimiza rangos discretos.
// El sistema normaliza todos los enteros a int64 antes de la compresión.
type CompresorBitsGenerico[T Numeric] struct{}

// Comprimir comprime valores enteros usando el mínimo de bits necesarios
func (c *CompresorBitsGenerico[T]) Comprimir(valores []T) ([]byte, error) {
	if len(valores) == 0 {
		return []byte{}, nil
	}

	// Convertir a int64 para cálculos
	valoresInt := make([]int64, len(valores))
	for i, v := range valores {
		valoresInt[i] = aInt64(v)
	}

	minimo := slices.Min(valoresInt)
	maximo := slices.Max(valoresInt)

	distancia := uint64(maximo) - uint64(minimo)
	var bitsNecesarios uint8
	if distancia == 0 {
		bitsNecesarios = 0
	} else {
		bitsNecesarios = uint8(bits.Len64(distancia))
	}

	// Serializar header
	var buffer bytes.Buffer
	// Escribir cantidad de valores (4 bytes)
	binary.Write(&buffer, binary.LittleEndian, uint32(len(valores)))
	binary.Write(&buffer, binary.LittleEndian, minimo)
	binary.Write(&buffer, binary.LittleEndian, maximo)
	buffer.WriteByte(bitsNecesarios)

	// Si todos los valores son iguales, no necesitamos datos
	if bitsNecesarios == 0 {
		return buffer.Bytes(), nil
	}

	// Empaquetar valores
	writer := nuevoEscritorBits()
	for _, v := range valoresInt {
		normalized := uint64(v) - uint64(minimo)
		writer.escribirBits(normalized, int(bitsNecesarios))
	}

	// Agregar datos empaquetados
	buffer.Write(writer.obtenerBytes())

	return buffer.Bytes(), nil
}

// Descomprimir descomprime valores empaquetados en bits
func (c *CompresorBitsGenerico[T]) Descomprimir(datos []byte) ([]T, error) {
	if len(datos) == 0 {
		return []T{}, nil
	}

	reader := bytes.NewReader(datos)

	// Leer header
	var cantidad uint32
	var minimo, maximo int64
	var bitsNecesarios uint8

	if err := binary.Read(reader, binary.LittleEndian, &cantidad); err != nil {
		return nil, fmt.Errorf("error leyendo cantidad: %v", err)
	}
	if err := binary.Read(reader, binary.LittleEndian, &minimo); err != nil {
		return nil, fmt.Errorf("error leyendo minimo: %v", err)
	}
	if err := binary.Read(reader, binary.LittleEndian, &maximo); err != nil {
		return nil, fmt.Errorf("error leyendo maximo: %v", err)
	}
	if err := binary.Read(reader, binary.LittleEndian, &bitsNecesarios); err != nil {
		return nil, fmt.Errorf("error leyendo bits_per_value: %v", err)
	}

	// Validar la cabecera antes de reservar memoria (falencia 40): un bloque
	// corrupto podía declarar hasta 4·10⁹ valores y agotar la memoria.
	if cantidad > tipos.MaxTamañoBloque {
		return nil, corrupto("el bloque declara %d valores (máximo %d)", cantidad, tipos.MaxTamañoBloque)
	}
	if bitsNecesarios > 64 {
		return nil, corrupto("%d bits por valor (máximo 64)", bitsNecesarios)
	}
	if uint64(cantidad)*uint64(bitsNecesarios) > uint64(reader.Len())*8 {
		return nil, corrupto("faltan datos para %d valores de %d bits", cantidad, bitsNecesarios)
	}

	// Si bits es 0, todos los valores son iguales al minimo
	if bitsNecesarios == 0 {
		resultado := make([]T, cantidad)
		for i := uint32(0); i < cantidad; i++ {
			resultado[i] = desdeInt64[T](minimo)
		}
		return resultado, nil
	}

	// Leer datos empaquetados
	packedData := make([]byte, reader.Len())
	reader.Read(packedData)

	lector := nuevoLectorBits(packedData)
	resultado := make([]T, 0, cantidad)

	// Leer exactamente cantidad valores
	for i := uint32(0); i < cantidad; i++ {
		normalized, err := lector.leerBits(int(bitsNecesarios))
		if err != nil {
			return nil, fmt.Errorf("error leyendo valor %d: %v", i, err)
		}

		valor := int64(normalized + uint64(minimo))
		resultado = append(resultado, desdeInt64[T](valor))
	}

	return resultado, nil
}
