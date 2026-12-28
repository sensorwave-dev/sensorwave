package compresor

import (
	"fmt"
	"math"
	"math/bits"

	"github.com/sensorwave-dev/sensorwave/tipos"
)

// CompresorXor implementa compresión XOR (Gorilla) para valores float64
// IMPORTANTE: Este compresor NO es genérico y solo soporta float64.
// El algoritmo XOR/Gorilla está específicamente diseñado para aprovechar
// la representación binaria IEEE 754 de números de punto flotante.
//
// NORMALIZACIÓN: El sistema convierte automáticamente float32 a float64
// antes de la compresión. Ver compresor/compresion_utils.go:ConvertirAFloat64Array()
type CompresorXor struct{}

// escritorBits maneja la escritura de bits individuales
type escritorBits struct {
	bytes    []byte
	cantidad int // número de bits escritos en el byte actual
}

// nuevoEscritorBits crea un nuevo escritorBits
func nuevoEscritorBits() *escritorBits {
	return &escritorBits{
		bytes:    make([]byte, 0),
		cantidad: 0,
	}
}

// escribirBit escribe un solo bit
func (bw *escritorBits) escribirBit(bit bool) {
	if bw.cantidad == 0 {
		bw.bytes = append(bw.bytes, 0)
	}

	if bit {
		bw.bytes[len(bw.bytes)-1] |= 1 << (7 - bw.cantidad)
	}

	bw.cantidad++
	if bw.cantidad == 8 {
		bw.cantidad = 0
	}
}

// escribirBits escribe múltiples bits, del más significativo al menos.
func (bw *escritorBits) escribirBits(value uint64, numBits int) {
	for i := numBits - 1; i >= 0; i-- {
		bw.escribirBit(value&(uint64(1)<<i) != 0)
	}
}

// mascaraBits devuelve los n bits bajos en 1. Con n >= 64, todos los bits.
func mascaraBits(n int) uint64 {
	if n >= 64 {
		return ^uint64(0)
	}
	return (uint64(1) << n) - 1
}

// obtenerBytes obtiene los bytes escritos
func (bw *escritorBits) obtenerBytes() []byte {
	return bw.bytes
}

// Comprimir comprime una serie de valores float64 usando el algoritmo Xor
func (c *CompresorXor) Comprimir(valores []float64) ([]byte, error) {
	// si el largo es cero retorno arreglo vacio
	if len(valores) == 0 {
		return []byte{}, nil
	}

	writer := nuevoEscritorBits()

	// Escribir el número de valores (32 bits)
	writer.escribirBits(uint64(len(valores)), 32)

	// (1) The first value is stored uncompressed using 64 bits.
	primerValor := math.Float64bits(valores[0])
	writer.escribirBits(primerValor, 64)

	// Variables para mantener el estado de la compresión
	valorAnterior := primerValor
	leadingZerosAnterior := 0
	trailingZerosAnterior := 0

	// Procesar el resto de los valores
	for i := 1; i < len(valores); i++ {
		valorActual := math.Float64bits(valores[i])
		xor := valorActual ^ valorAnterior

		// (2) If the XOR result is zero (i.e., the value is identical to the previous record),
		// store '0' in 1 bit.
		if xor == 0 {
			writer.escribirBit(false)
			continue
		}

		// (3) If the XOR result is non-zero, compute the number of leading
		// and trailing zeros, then store '1' in 1 bit
		writer.escribirBit(true)

		leadingZeros := bits.LeadingZeros64(xor)
		trailingZeros := bits.TrailingZeros64(xor)
		// El campo de ceros de adelante tiene 5 bits: 0 a 31.
		if leadingZeros > 31 {
			leadingZeros = 31
		}
		bitsSignificativos := 64 - leadingZeros - trailingZeros

		// (a) If the meaningful bits fit within the length of the previously stored meaningful bits,
		// store '0' in 1 bit, followed by meaningful bits, using the same encoding as the previous value.
		if leadingZeros >= leadingZerosAnterior &&
			trailingZeros >= trailingZerosAnterior &&
			leadingZerosAnterior != 0 { // Asegurarse de que no es el primer XOR no-cero

			writer.escribirBit(false)

			// Extraer los bits significativos usando el rango anterior
			bitsSignificativosAnterior := 64 - leadingZerosAnterior - trailingZerosAnterior
			valorSignificativo := (xor >> trailingZerosAnterior) & mascaraBits(bitsSignificativosAnterior)
			writer.escribirBits(valorSignificativo, bitsSignificativosAnterior)
		} else {
			// (b) Otherwise, store '1' in 1 bit. Store the number of leading zeros in the next 5 bits,
			// the length of meaningful bits in the next 6 bits, and the meaningful bits.
			writer.escribirBit(true)

			// Almacenar leading zeros (5 bits, permite valores 0-31)
			writer.escribirBits(uint64(leadingZeros), 5)

			// 6 bits guardan 0..63. El largo real es uno más, así 64 entra en el campo.
			writer.escribirBits(uint64(bitsSignificativos-1), 6)

			valorSignificativo := (xor >> trailingZeros) & mascaraBits(bitsSignificativos)
			writer.escribirBits(valorSignificativo, bitsSignificativos)

			// Actualizar los valores anteriores
			leadingZerosAnterior = leadingZeros
			trailingZerosAnterior = trailingZeros
		}

		valorAnterior = valorActual
	}

	return writer.obtenerBytes(), nil
}

// lectorBits maneja la lectura de bits individuales
type lectorBits struct {
	bytes []byte
	pos   int // posición actual en bits
}

// nuevoLectorBits crea un nuevo lectorBits
func nuevoLectorBits(data []byte) *lectorBits {
	return &lectorBits{
		bytes: data,
		pos:   0,
	}
}

// leerBit lee un solo bit
func (br *lectorBits) leerBit() (bool, error) {
	if br.pos/8 >= len(br.bytes) {
		return false, fmt.Errorf("fin de datos alcanzado")
	}

	byteIdx := br.pos / 8
	bitIdx := 7 - (br.pos % 8)
	bit := (br.bytes[byteIdx] & (1 << bitIdx)) != 0
	br.pos++

	return bit, nil
}

// leerBits lee múltiples bits
func (br *lectorBits) leerBits(numBits int) (uint64, error) {
	var result uint64
	for i := 0; i < numBits; i++ {
		bit, err := br.leerBit()
		if err != nil {
			return 0, err
		}
		result <<= 1
		if bit {
			result |= 1
		}
	}
	return result, nil
}

// Descomprimir descomprime una serie de valores float64 usando el algoritmo Xor
func (c *CompresorXor) Descomprimir(datos []byte) ([]float64, error) {
	if len(datos) == 0 {
		return []float64{}, nil
	}

	reader := nuevoLectorBits(datos)
	valores := make([]float64, 0)

	// Leer el número de valores (32 bits)
	numValores, err := reader.leerBits(32)
	if err != nil {
		return nil, fmt.Errorf("error leyendo número de valores: %v", err)
	}

	if numValores == 0 {
		return []float64{}, nil
	}
	if numValores > tipos.MaxTamañoBloque {
		return nil, corrupto("el bloque declara %d valores (máximo %d)", numValores, tipos.MaxTamañoBloque)
	}

	// Leer el primer valor (64 bits sin comprimir)
	primerValor, err := reader.leerBits(64)
	if err != nil {
		return nil, fmt.Errorf("error leyendo primer valor: %v", err)
	}
	valores = append(valores, math.Float64frombits(primerValor))

	valorAnterior := primerValor
	leadingZerosAnterior := 0
	trailingZerosAnterior := 0

	// Leer el resto de los valores hasta alcanzar numValores
	for len(valores) < int(numValores) {
		bit, err := reader.leerBit()
		if err != nil {
			return nil, fmt.Errorf("error leyendo bit de control: %v", err)
		}

		if !bit {
			// El valor es idéntico al anterior
			valores = append(valores, math.Float64frombits(valorAnterior))
			continue
		}

		// Leer siguiente bit para determinar si usa encoding anterior
		bit, err = reader.leerBit()
		if err != nil {
			return nil, fmt.Errorf("error leyendo bit de encoding: %v", err)
		}

		var xor uint64

		if !bit {
			// Usar encoding anterior
			bitsSignificativos := 64 - leadingZerosAnterior - trailingZerosAnterior
			valorSignificativo, err := reader.leerBits(bitsSignificativos)
			if err != nil {
				return nil, fmt.Errorf("error leyendo bits significativos: %v", err)
			}
			xor = valorSignificativo << trailingZerosAnterior
		} else {
			// Nuevo encoding
			leadingZeros, err := reader.leerBits(5)
			if err != nil {
				return nil, fmt.Errorf("error leyendo leading zeros: %v", err)
			}

			bitsSignificativos, err := reader.leerBits(6)
			if err != nil {
				return nil, fmt.Errorf("error leyendo meaningful bits: %v", err)
			}
			bitsSignificativos++
			// Con datos corruptos la suma puede pasar de 64 y el
			// desplazamiento quedaba negativo: pánico (falencia 41).
			if int(leadingZeros)+int(bitsSignificativos) > 64 {
				return nil, corrupto("%d ceros iniciales y %d bits significativos", leadingZeros, bitsSignificativos)
			}

			valorSignificativo, err := reader.leerBits(int(bitsSignificativos))
			if err != nil {
				return nil, fmt.Errorf("error leyendo valor significativo: %v", err)
			}

			trailingZeros := 64 - int(leadingZeros) - int(bitsSignificativos)
			xor = valorSignificativo << trailingZeros

			leadingZerosAnterior = int(leadingZeros)
			trailingZerosAnterior = trailingZeros
		}

		valorActual := valorAnterior ^ xor
		valores = append(valores, math.Float64frombits(valorActual))
		valorAnterior = valorActual
	}

	return valores, nil
}
