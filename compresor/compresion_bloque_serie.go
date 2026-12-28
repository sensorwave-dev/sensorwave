package compresor

import (
	"errors"
	"fmt"

	"github.com/sensorwave-dev/sensorwave/tipos"
)

// ErrBloqueCorrupto indica que un bloque no se pudo descomprimir porque sus
// datos son inválidos (corrupción en Pebble o en S3, o un objeto manipulado).
var ErrBloqueCorrupto = errors.New("bloque corrupto")

// corrupto arma un error que envuelve ErrBloqueCorrupto.
func corrupto(formato string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrBloqueCorrupto, fmt.Sprintf(formato, args...))
}

// comoCorrupto agrega ErrBloqueCorrupto a un error de lectura que todavía no lo
// envuelve, por ejemplo una suma que no coincide en LZ4, ZSTD, Snappy o Gzip.
func comoCorrupto(paso string, err error) error {
	if errors.Is(err, ErrBloqueCorrupto) {
		return fmt.Errorf("%s: %w", paso, err)
	}
	return fmt.Errorf("%w: %s: %w", ErrBloqueCorrupto, paso, err)
}

// Tamaño máximo de un bloque descomprimido (nivel 2), según el tipo de datos.
// Se calculan a partir del peor bloque válido (tipos.MaxTamañoBloque puntos),
// así que ningún bloque legítimo se rechaza:
//   - numéricos y booleanos: tiempos (≤ 9 B por punto + 16) y valores (≤ 9 B
//     por punto) suman ~200 KB; se deja un margen amplio;
//   - texto: hasta 65.535 B por valor (más 2 de longitud), ~656 MB; el límite
//     solo frena bloques manipulados de varios GiB.
const (
	maxBloqueNumerico = 4 << 20
	maxBloqueTexto    = 1 << 30
)

func maxBloqueDescomprimido(tipoDatos tipos.TipoDatos) int {
	if tipoDatos == tipos.Text {
		return maxBloqueTexto
	}
	return maxBloqueNumerico
}

// DescomprimirBloqueSerie descomprime un bloque de datos de serie temporal.
// Esta función es usada tanto por el borde como por el despachador para lectura de datos.
//
// Parámetros:
//   - datosComprimidos: bloque de datos comprimido
//   - tipoDatos: tipo de datos de la serie (Boolean, Integer, Real, Text)
//   - compresionBytes: algoritmo de compresión de valores (DeltaDelta, Xor, RLE, etc.)
//   - compresionBloque: algoritmo de compresión de bloque (LZ4, ZSTD, Snappy, Gzip, SinCompresionBloque)
//
// Retorna:
//   - []tipos.Medicion: slice de mediciones descomprimidas
//   - error: error si falla la descompresión; envuelve ErrBloqueCorrupto si
//     los datos son inválidos
//
// Un bloque corrupto nunca aborta el proceso (falencias 40 y 41): cada
// descompresor valida longitudes y cantidades antes de reservar memoria, y un
// pánico que quedara se convierte en error.
func DescomprimirBloqueSerie(datosComprimidos []byte, tipoDatos tipos.TipoDatos,
	compresionBytes tipos.TipoCompresion, compresionBloque tipos.TipoCompresionBloque) (mediciones []tipos.Medicion, err error) {

	defer func() {
		if r := recover(); r != nil {
			mediciones = nil
			err = corrupto("pánico al descomprimir: %v", r)
		}
	}()

	// NIVEL 2: Descompresión de bloque
	compresorBloque := ObtenerCompresorBloque(compresionBloque)
	bloqueDescomprimido, err := compresorBloque.Descomprimir(datosComprimidos, maxBloqueDescomprimido(tipoDatos))
	if err != nil {
		return nil, comoCorrupto("error en descompresión de bloque", err)
	}

	// NIVEL 1: Separar datos de tiempos y valores
	tiemposComprimidos, valoresComprimidos, err := SepararDatos(bloqueDescomprimido)
	if err != nil {
		return nil, comoCorrupto("error al separar datos", err)
	}

	// Descomprimir tiempos usando DeltaDelta (siempre)
	tiempos, err := DescompresionDeltaDeltaTiempo(tiemposComprimidos)
	if err != nil {
		return nil, comoCorrupto("error al descomprimir tiempos", err)
	}

	// Descomprimir valores según el tipo de datos de la serie
	switch tipoDatos {
	case tipos.Integer:
		mediciones, err = descomprimirValoresInteger(tiempos, valoresComprimidos, compresionBytes)
	case tipos.Real:
		mediciones, err = descomprimirValoresReal(tiempos, valoresComprimidos, compresionBytes)
	case tipos.Boolean:
		mediciones, err = descomprimirValoresBoolean(tiempos, valoresComprimidos, compresionBytes)
	case tipos.Text:
		mediciones, err = descomprimirValoresText(tiempos, valoresComprimidos, compresionBytes)
	default:
		return nil, fmt.Errorf("tipo de datos no soportado: %v", tipoDatos)
	}

	if err != nil {
		return nil, err
	}
	return mediciones, nil
}

// emparejar arma las mediciones. Antes se indexaba valores[i] por cada
// tiempo sin comparar las longitudes: un bloque con menos valores que tiempos
// provocaba un pánico (falencia 41).
func emparejar[T any](tiempos []int64, valores []T) ([]tipos.Medicion, error) {
	if len(tiempos) != len(valores) {
		return nil, corrupto("%d tiempos y %d valores", len(tiempos), len(valores))
	}
	mediciones := make([]tipos.Medicion, len(tiempos))
	for i := range tiempos {
		mediciones[i] = tipos.Medicion{Tiempo: tiempos[i], Valor: valores[i]}
	}
	return mediciones, nil
}

// descomprimirValoresInteger descomprime valores de tipo Integer
func descomprimirValoresInteger(tiempos []int64, valoresComprimidos []byte, compresionBytes tipos.TipoCompresion) ([]tipos.Medicion, error) {
	var valores []int64
	var err error

	switch compresionBytes {
	case tipos.DeltaDelta:
		comp := &CompresorDeltaDeltaGenerico[int64]{}
		valores, err = comp.Descomprimir(valoresComprimidos)
	case tipos.RLE:
		comp := &CompresorRLEGenerico[int64]{}
		valores, err = comp.Descomprimir(valoresComprimidos)
	case tipos.Bits:
		comp := &CompresorBitsGenerico[int64]{}
		valores, err = comp.Descomprimir(valoresComprimidos)
	case tipos.SinCompresionBytes:
		comp := &CompresorNingunoGenerico[int64]{}
		valores, err = comp.Descomprimir(valoresComprimidos)
	default:
		return nil, fmt.Errorf("compresión no soportada para tipo Integer: %v", compresionBytes)
	}

	if err != nil {
		return nil, comoCorrupto(fmt.Sprintf("error al descomprimir valores enteros (%s)", compresionBytes), err)
	}

	return emparejar(tiempos, valores)
}

// descomprimirValoresReal descomprime valores de tipo Real (float64)
func descomprimirValoresReal(tiempos []int64, valoresComprimidos []byte, compresionBytes tipos.TipoCompresion) ([]tipos.Medicion, error) {
	var valores []float64
	var err error

	switch compresionBytes {
	case tipos.DeltaDelta:
		comp := &CompresorDeltaDeltaGenerico[float64]{}
		valores, err = comp.Descomprimir(valoresComprimidos)
	case tipos.Xor:
		comp := &CompresorXor{}
		valores, err = comp.Descomprimir(valoresComprimidos)
	case tipos.RLE:
		comp := &CompresorRLEGenerico[float64]{}
		valores, err = comp.Descomprimir(valoresComprimidos)
	case tipos.SinCompresionBytes:
		comp := &CompresorNingunoGenerico[float64]{}
		valores, err = comp.Descomprimir(valoresComprimidos)
	default:
		return nil, fmt.Errorf("compresión no soportada para tipo Real: %v", compresionBytes)
	}

	if err != nil {
		return nil, comoCorrupto(fmt.Sprintf("error al descomprimir valores reales (%s)", compresionBytes), err)
	}

	return emparejar(tiempos, valores)
}

// descomprimirValoresBoolean descomprime valores de tipo Boolean
func descomprimirValoresBoolean(tiempos []int64, valoresComprimidos []byte, compresionBytes tipos.TipoCompresion) ([]tipos.Medicion, error) {
	var valores []bool
	var err error

	switch compresionBytes {
	case tipos.RLE:
		comp := &CompresorRLEGenerico[bool]{}
		valores, err = comp.Descomprimir(valoresComprimidos)
	case tipos.SinCompresionBytes:
		comp := &CompresorNingunoGenerico[bool]{}
		valores, err = comp.Descomprimir(valoresComprimidos)
	default:
		return nil, fmt.Errorf("compresión no soportada para tipo Boolean: %v", compresionBytes)
	}

	if err != nil {
		return nil, comoCorrupto(fmt.Sprintf("error al descomprimir valores booleanos (%s)", compresionBytes), err)
	}

	return emparejar(tiempos, valores)
}

// descomprimirValoresText descomprime valores de tipo Text (string)
func descomprimirValoresText(tiempos []int64, valoresComprimidos []byte, compresionBytes tipos.TipoCompresion) ([]tipos.Medicion, error) {
	var valores []string
	var err error

	switch compresionBytes {
	case tipos.Diccionario:
		comp := &CompresorDiccionario{}
		valores, err = comp.Descomprimir(valoresComprimidos)
	case tipos.RLE:
		comp := &CompresorRLEGenerico[string]{}
		valores, err = comp.Descomprimir(valoresComprimidos)
	case tipos.SinCompresionBytes:
		comp := &CompresorNingunoGenerico[string]{}
		valores, err = comp.Descomprimir(valoresComprimidos)
	default:
		return nil, fmt.Errorf("compresión no soportada para tipo Text: %v", compresionBytes)
	}

	if err != nil {
		return nil, comoCorrupto(fmt.Sprintf("error al descomprimir valores texto (%s)", compresionBytes), err)
	}

	return emparejar(tiempos, valores)
}
