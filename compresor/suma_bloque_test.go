package compresor

import (
	"errors"
	"reflect"
	"testing"

	"github.com/klauspost/compress/snappy"

	"github.com/sensorwave-dev/sensorwave/tipos"
)

var compresionesDeBloque = []tipos.TipoCompresionBloque{
	tipos.SinCompresionBloque, tipos.LZ4, tipos.ZSTD, tipos.Snappy, tipos.Gzip,
}

// bloqueDeTemperaturas arma un bloque como el borde: tiempos y valores
// comprimidos, y después la compresión de bloque.
func bloqueDeTemperaturas(t testing.TB, bloque tipos.TipoCompresionBloque) []byte {
	t.Helper()
	datos, err := ObtenerCompresorBloque(bloque).Comprimir(temperaturasSinBloque(t))
	if err != nil {
		t.Fatal(err)
	}
	return datos
}

func temperaturasSinBloque(t testing.TB) []byte {
	t.Helper()
	const n = 48
	tiempos := make([]tipos.Medicion, n)
	valores := make([]float64, n)
	for i := range tiempos {
		tiempos[i].Tiempo = 1_700_000_000_000_000_000 + int64(i)*3_600_000_000_000
		valores[i] = 24.5 + float64(i%7)*0.1
	}
	v, err := (&CompresorXor{}).Comprimir(valores)
	if err != nil {
		t.Fatal(err)
	}
	return CombinarDatos(CompresionDeltaDeltaTiempo(tiempos), v)
}

// Un bloque con cualquier bit cambiado da error o los mismos datos (un bit sin
// uso de la cabecera), nunca otros valores (42).
func TestBloque_UnBitDañadoNuncaDaOtrosValores(t *testing.T) {
	for _, bloque := range compresionesDeBloque {
		t.Run(string(bloque), func(t *testing.T) {
			sano := bloqueDeTemperaturas(t, bloque)
			esperado, err := DescomprimirBloqueSerie(sano, tipos.Real, tipos.Xor, bloque)
			if err != nil {
				t.Fatal(err)
			}
			falsos, iguales := 0, 0
			for i := range sano {
				for bit := 0; bit < 8; bit++ {
					roto := append([]byte(nil), sano...)
					roto[i] ^= 1 << bit
					leido, err := DescomprimirBloqueSerie(roto, tipos.Real, tipos.Xor, bloque)
					switch {
					case err != nil:
						if !errors.Is(err, ErrBloqueCorrupto) {
							t.Fatalf("byte %d bit %d: el error no envuelve ErrBloqueCorrupto: %v", i, bit, err)
						}
					case reflect.DeepEqual(leido, esperado):
						iguales++
					default:
						falsos++
					}
				}
			}
			t.Logf("%d bytes: %d bits dan otros valores sin error, %d no cambian nada", len(sano), falsos, iguales)
			if falsos > 0 {
				t.Errorf("%d bits dañados devolvieron valores falsos sin error", falsos)
			}
		})
	}
}

// Un bloque cortado da error o los mismos datos: LZ4 acepta que falte solo su
// cierre (los últimos 8 bytes), con los valores completos.
func TestBloque_CortadoNuncaDaOtrosValores(t *testing.T) {
	for _, bloque := range compresionesDeBloque {
		t.Run(string(bloque), func(t *testing.T) {
			sano := bloqueDeTemperaturas(t, bloque)
			esperado, err := DescomprimirBloqueSerie(sano, tipos.Real, tipos.Xor, bloque)
			if err != nil {
				t.Fatal(err)
			}
			for n := range sano {
				leido, err := DescomprimirBloqueSerie(sano[:n], tipos.Real, tipos.Xor, bloque)
				if errors.Is(err, ErrBloqueCorrupto) {
					continue
				}
				if err != nil || bloque != tipos.LZ4 || len(sano)-n > 8 || !reflect.DeepEqual(leido, esperado) {
					t.Fatalf("cortado en %d de %d bytes: %d mediciones, error %v", n, len(sano), len(leido), err)
				}
			}
		})
	}
}

// Los bloques Snappy y sin compresión anteriores a la 42 no tienen suma: dan
// error, no datos sin comprobar.
func TestBloque_FormatoAnteriorDaError(t *testing.T) {
	crudo := temperaturasSinBloque(t)
	for bloque, datos := range map[tipos.TipoCompresionBloque][]byte{
		tipos.SinCompresionBloque: crudo,
		tipos.Snappy:              snappy.Encode(nil, crudo),
	} {
		if _, err := DescomprimirBloqueSerie(datos, tipos.Real, tipos.Xor, bloque); !errors.Is(err, ErrBloqueCorrupto) {
			t.Errorf("%s: error %v", bloque, err)
		}
	}
}

// Más de 64 KiB: el formato de flujo de Snappy lo parte en varios trozos.
func TestBloque_GrandeIdaYVuelta(t *testing.T) {
	datos := make([]byte, 300_000)
	for i := range datos {
		datos[i] = byte(i * i >> 5)
	}
	for _, bloque := range compresionesDeBloque {
		c := ObtenerCompresorBloque(bloque)
		comprimido, err := c.Comprimir(datos)
		if err != nil {
			t.Fatal(err)
		}
		vuelta, err := c.Descomprimir(comprimido, len(datos))
		if err != nil || !reflect.DeepEqual(vuelta, datos) {
			t.Errorf("%s: no volvió igual (%v)", bloque, err)
		}
		if _, err := c.Descomprimir(comprimido, len(datos)-1); !errors.Is(err, ErrBloqueCorrupto) {
			t.Errorf("%s: aceptó más que el máximo: %v", bloque, err)
		}
	}
}

func BenchmarkBloque(b *testing.B) {
	crudo := temperaturasSinBloque(b)
	for _, bloque := range compresionesDeBloque {
		c := ObtenerCompresorBloque(bloque)
		comprimido, _ := c.Comprimir(crudo)
		b.Run("comprimir/"+string(bloque), func(b *testing.B) {
			b.ReportAllocs()
			b.ReportMetric(float64(len(comprimido)), "bytes")
			for range b.N {
				c.Comprimir(crudo)
			}
		})
		b.Run("leer/"+string(bloque), func(b *testing.B) {
			b.ReportAllocs()
			for range b.N {
				c.Descomprimir(comprimido, maxBloqueNumerico)
			}
		})
	}
}
