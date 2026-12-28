package compresor

import (
	"bytes"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/sensorwave-dev/sensorwave/tipos"
)

// Fuzzing de los descompresores (falencias 40 y 41): con datos arbitrarios no
// deben entrar en pánico ni reservar memoria sin límite, y nunca devuelven más
// de tipos.MaxTamañoBloque valores. Los objetivos de valores llaman a cada
// descompresor directamente (sin el recover de DescomprimirBloqueSerie), para
// que un pánico real se detecte.
//
//	go test -run=^$ -fuzz=^FuzzBits$ -fuzztime=2m ./compresor/

// combinaciones válidas de tipo y compresión de valores (las de borde.go).
var combinaciones = []struct {
	tipo tipos.TipoDatos
	comp tipos.TipoCompresion
}{
	{tipos.Integer, tipos.DeltaDelta}, {tipos.Integer, tipos.RLE}, {tipos.Integer, tipos.Bits}, {tipos.Integer, tipos.SinCompresionBytes},
	{tipos.Real, tipos.DeltaDelta}, {tipos.Real, tipos.Xor}, {tipos.Real, tipos.RLE}, {tipos.Real, tipos.SinCompresionBytes},
	{tipos.Boolean, tipos.RLE}, {tipos.Boolean, tipos.SinCompresionBytes},
	{tipos.Text, tipos.Diccionario}, {tipos.Text, tipos.RLE}, {tipos.Text, tipos.SinCompresionBytes},
}

var compresionesBloque = []tipos.TipoCompresionBloque{
	tipos.SinCompresionBloque, tipos.LZ4, tipos.ZSTD, tipos.Snappy, tipos.Gzip,
}

// medicionesDePrueba genera n mediciones del tipo indicado.
func medicionesDePrueba(tipo tipos.TipoDatos, n int, largoTexto int) []tipos.Medicion {
	m := make([]tipos.Medicion, n)
	for i := range m {
		m[i].Tiempo = 1_700_000_000_000_000_000 + int64(i)*1_000_000_000 + int64(i%7)
		switch tipo {
		case tipos.Integer:
			m[i].Valor = int64(i%50 - 20)
		case tipos.Real:
			m[i].Valor = 20.5 + float64(i%13)*0.25
		case tipos.Boolean:
			m[i].Valor = i%3 == 0
		case tipos.Text:
			m[i].Valor = fmt.Sprintf("estado-%d-", i%5) + strings.Repeat("x", largoTexto)
		}
	}
	return m
}

// armarBloque comprime mediciones igual que borde.comprimirBloque.
func armarBloque(t testing.TB, tipo tipos.TipoDatos, comp tipos.TipoCompresion, bloque tipos.TipoCompresionBloque, m []tipos.Medicion) []byte {
	t.Helper()
	tiempos := CompresionDeltaDeltaTiempo(m)
	valores := ExtraerValores(m)
	var datos []byte
	var err error
	switch tipo {
	case tipos.Integer:
		v, _ := ConvertirAInt64Array(valores)
		switch comp {
		case tipos.DeltaDelta:
			datos, err = (&CompresorDeltaDeltaGenerico[int64]{}).Comprimir(v)
		case tipos.RLE:
			datos, err = (&CompresorRLEGenerico[int64]{}).Comprimir(v)
		case tipos.Bits:
			datos, err = (&CompresorBitsGenerico[int64]{}).Comprimir(v)
		case tipos.SinCompresionBytes:
			datos, err = (&CompresorNingunoGenerico[int64]{}).Comprimir(v)
		}
	case tipos.Real:
		v, _ := ConvertirAFloat64Array(valores)
		switch comp {
		case tipos.DeltaDelta:
			datos, err = (&CompresorDeltaDeltaGenerico[float64]{}).Comprimir(v)
		case tipos.Xor:
			datos, err = (&CompresorXor{}).Comprimir(v)
		case tipos.RLE:
			datos, err = (&CompresorRLEGenerico[float64]{}).Comprimir(v)
		case tipos.SinCompresionBytes:
			datos, err = (&CompresorNingunoGenerico[float64]{}).Comprimir(v)
		}
	case tipos.Boolean:
		v, _ := ConvertirABoolArray(valores)
		switch comp {
		case tipos.RLE:
			datos, err = (&CompresorRLEGenerico[bool]{}).Comprimir(v)
		case tipos.SinCompresionBytes:
			datos, err = (&CompresorNingunoGenerico[bool]{}).Comprimir(v)
		}
	case tipos.Text:
		v, _ := ConvertirAStringArray(valores)
		switch comp {
		case tipos.Diccionario:
			datos, err = (&CompresorDiccionario{}).Comprimir(v)
		case tipos.RLE:
			datos, err = (&CompresorRLEGenerico[string]{}).Comprimir(v)
		case tipos.SinCompresionBytes:
			datos, err = (&CompresorNingunoGenerico[string]{}).Comprimir(v)
		}
	}
	if err != nil {
		t.Fatalf("comprimir %s/%s: %v", tipo, comp, err)
	}
	salida, err := ObtenerCompresorBloque(bloque).Comprimir(CombinarDatos(tiempos, datos))
	if err != nil {
		t.Fatalf("comprimir bloque %s: %v", bloque, err)
	}
	return salida
}

// valoresComprimidos devuelve solo el nivel 1 de valores (semillas de los
// objetivos por descompresor).
func valoresComprimidos(t testing.TB, tipo tipos.TipoDatos, comp tipos.TipoCompresion, n int) []byte {
	t.Helper()
	bloque := armarBloque(t, tipo, comp, tipos.SinCompresionBloque, medicionesDePrueba(tipo, n, 3))
	_, v, err := SepararDatos(bloque)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func agregarSemillas(f *testing.F, tipo tipos.TipoDatos, comp tipos.TipoCompresion) {
	f.Add([]byte{})
	for _, n := range []int{1, 2, 3, 17, 200} {
		f.Add(valoresComprimidos(f, tipo, comp, n))
	}
}

func verificarCantidad[T any](t *testing.T, v []T, err error) {
	t.Helper()
	if err == nil && len(v) > tipos.MaxTamañoBloque {
		t.Fatalf("%d valores, más que el máximo %d", len(v), tipos.MaxTamañoBloque)
	}
}

func FuzzBits(f *testing.F) {
	agregarSemillas(f, tipos.Integer, tipos.Bits)
	f.Fuzz(func(t *testing.T, d []byte) {
		v, err := (&CompresorBitsGenerico[int64]{}).Descomprimir(d)
		verificarCantidad(t, v, err)
	})
}

func FuzzDeltaDeltaEntero(f *testing.F) {
	agregarSemillas(f, tipos.Integer, tipos.DeltaDelta)
	f.Fuzz(func(t *testing.T, d []byte) {
		v, err := (&CompresorDeltaDeltaGenerico[int64]{}).Descomprimir(d)
		verificarCantidad(t, v, err)
	})
}

func FuzzDeltaDeltaReal(f *testing.F) {
	agregarSemillas(f, tipos.Real, tipos.DeltaDelta)
	f.Fuzz(func(t *testing.T, d []byte) {
		v, err := (&CompresorDeltaDeltaGenerico[float64]{}).Descomprimir(d)
		verificarCantidad(t, v, err)
	})
}

func FuzzXor(f *testing.F) {
	agregarSemillas(f, tipos.Real, tipos.Xor)
	f.Fuzz(func(t *testing.T, d []byte) {
		v, err := (&CompresorXor{}).Descomprimir(d)
		verificarCantidad(t, v, err)
	})
}

func FuzzRLE(f *testing.F) {
	for i, c := range []tipos.TipoDatos{tipos.Integer, tipos.Real, tipos.Boolean, tipos.Text} {
		for _, n := range []int{1, 17, 200} {
			f.Add(byte(i), valoresComprimidos(f, c, tipos.RLE, n))
		}
	}
	f.Fuzz(func(t *testing.T, tipo byte, d []byte) {
		switch tipo % 4 {
		case 0:
			v, err := (&CompresorRLEGenerico[int64]{}).Descomprimir(d)
			verificarCantidad(t, v, err)
		case 1:
			v, err := (&CompresorRLEGenerico[float64]{}).Descomprimir(d)
			verificarCantidad(t, v, err)
		case 2:
			v, err := (&CompresorRLEGenerico[bool]{}).Descomprimir(d)
			verificarCantidad(t, v, err)
		case 3:
			v, err := (&CompresorRLEGenerico[string]{}).Descomprimir(d)
			verificarCantidad(t, v, err)
		}
	})
}

func FuzzSinCompresion(f *testing.F) {
	for i, c := range []tipos.TipoDatos{tipos.Integer, tipos.Real, tipos.Boolean, tipos.Text} {
		for _, n := range []int{1, 17, 200} {
			f.Add(byte(i), valoresComprimidos(f, c, tipos.SinCompresionBytes, n))
		}
	}
	f.Fuzz(func(t *testing.T, tipo byte, d []byte) {
		switch tipo % 4 {
		case 0:
			v, err := (&CompresorNingunoGenerico[int64]{}).Descomprimir(d)
			verificarCantidad(t, v, err)
		case 1:
			v, err := (&CompresorNingunoGenerico[float64]{}).Descomprimir(d)
			verificarCantidad(t, v, err)
		case 2:
			v, err := (&CompresorNingunoGenerico[bool]{}).Descomprimir(d)
			verificarCantidad(t, v, err)
		case 3:
			v, err := (&CompresorNingunoGenerico[string]{}).Descomprimir(d)
			verificarCantidad(t, v, err)
		}
	})
}

func FuzzDiccionario(f *testing.F) {
	agregarSemillas(f, tipos.Text, tipos.Diccionario)
	f.Fuzz(func(t *testing.T, d []byte) {
		v, err := (&CompresorDiccionario{}).Descomprimir(d)
		verificarCantidad(t, v, err)
	})
}

func FuzzTiempo(f *testing.F) {
	f.Add([]byte{})
	for _, n := range []int{1, 2, 3, 200} {
		f.Add(CompresionDeltaDeltaTiempo(medicionesDePrueba(tipos.Integer, n, 0)))
	}
	f.Fuzz(func(t *testing.T, d []byte) {
		v, err := DescompresionDeltaDeltaTiempo(d)
		verificarCantidad(t, v, err)
	})
}

func FuzzCompresorBloque(f *testing.F) {
	for i, b := range compresionesBloque {
		for _, n := range []int{1, 200} {
			f.Add(byte(i), armarBloque(f, tipos.Real, tipos.Xor, b, medicionesDePrueba(tipos.Real, n, 0)))
		}
	}
	const max = 1 << 20
	f.Fuzz(func(t *testing.T, sel byte, d []byte) {
		b := compresionesBloque[int(sel)%len(compresionesBloque)]
		salida, err := ObtenerCompresorBloque(b).Descomprimir(d, max)
		if err == nil && len(salida) > max {
			t.Fatalf("%s devolvió %d bytes, más que el máximo %d", b, len(salida), max)
		}
	})
}

// FuzzDescomprimirBloqueSerie ejercita el camino completo que usan el borde y
// el despachador. Acá el recover está activo: el objetivo verifica que nunca
// llegue un pánico al llamador y que el resultado sea consistente.
func FuzzDescomprimirBloqueSerie(f *testing.F) {
	for i, c := range combinaciones {
		for j, b := range compresionesBloque {
			semilla := armarBloque(f, c.tipo, c.comp, b, medicionesDePrueba(c.tipo, 50, 3))
			if b == tipos.SinCompresionBloque {
				semilla = semilla[:len(semilla)-largoSuma]
			}
			f.Add(byte(i), byte(j), semilla)
		}
	}
	f.Fuzz(func(t *testing.T, sc, sb byte, d []byte) {
		c := combinaciones[int(sc)%len(combinaciones)]
		b := compresionesBloque[int(sb)%len(compresionesBloque)]
		if b == tipos.SinCompresionBloque {
			// Con la suma recalculada: si no, frenaría casi todo antes de
			// llegar a los descompresores internos.
			d, _ = (&CompresorBloqueNinguno{}).Comprimir(d)
		}
		m, err := DescomprimirBloqueSerie(d, c.tipo, c.comp, b)
		if err == nil && len(m) > tipos.MaxTamañoBloque {
			t.Fatalf("%d mediciones, más que el máximo", len(m))
		}
	})
}

// TestBloquesValidosMaximos: los límites no rechazan bloques legítimos. Un
// bloque con tipos.MaxTamañoBloque puntos se descomprime igual en todas las
// combinaciones de tipo y compresión.
func TestBloquesValidosMaximos(t *testing.T) {
	for _, c := range combinaciones {
		for _, b := range compresionesBloque {
			t.Run(fmt.Sprintf("%s/%s/%s", c.tipo, c.comp, b), func(t *testing.T) {
				m := medicionesDePrueba(c.tipo, tipos.MaxTamañoBloque, 40)
				bloque := armarBloque(t, c.tipo, c.comp, b, m)
				got, err := DescomprimirBloqueSerie(bloque, c.tipo, c.comp, b)
				if err != nil {
					t.Fatal(err)
				}
				if len(got) != len(m) {
					t.Fatalf("%d mediciones, se esperaban %d", len(got), len(m))
				}
				for i := range m {
					if got[i].Tiempo != m[i].Tiempo || got[i].Valor != m[i].Valor {
						t.Fatalf("medición %d: %+v, se esperaba %+v", i, got[i], m[i])
					}
				}
			})
		}
	}
}

// TestBloqueDeTextoGrande: un bloque de texto de varios MB (por encima del
// límite numérico) se acepta.
func TestBloqueDeTextoGrande(t *testing.T) {
	m := medicionesDePrueba(tipos.Text, 200, 60_000) // ~12 MB
	bloque := armarBloque(t, tipos.Text, tipos.SinCompresionBytes, tipos.ZSTD, m)
	got, err := DescomprimirBloqueSerie(bloque, tipos.Text, tipos.SinCompresionBytes, tipos.ZSTD)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != len(m) {
		t.Fatalf("%d mediciones, se esperaban %d", len(got), len(m))
	}
}

// TestCompresorBloque_Limite: cada compresor de bloque rechaza una salida
// mayor que el máximo, sin reservarla.
func TestCompresorBloque_Limite(t *testing.T) {
	datos := bytes.Repeat([]byte("sensorwave"), 10_000) // 100 KB, muy compresible
	for _, b := range compresionesBloque {
		t.Run(string(b), func(t *testing.T) {
			c := ObtenerCompresorBloque(b)
			comp, err := c.Comprimir(datos)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := c.Descomprimir(comp, len(datos)); err != nil {
				t.Fatalf("con el máximo justo: %v", err)
			}
			_, err = c.Descomprimir(comp, len(datos)-1)
			if !errors.Is(err, ErrBloqueCorrupto) {
				t.Fatalf("con el máximo menor: %v, se esperaba ErrBloqueCorrupto", err)
			}
		})
	}
}

// TestDescomprimir_Regresiones: entradas que antes agotaban la memoria (40) o
// provocaban un pánico (41) ahora devuelven ErrBloqueCorrupto.
func TestDescomprimir_Regresiones(t *testing.T) {
	// Bits: cabecera que declara 4·10⁹ valores de 0 bits (antes, make de 32 GB)
	bitsEnorme := []byte{0xff, 0xff, 0xff, 0xff, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0}
	if _, err := (&CompresorBitsGenerico[int64]{}).Descomprimir(bitsEnorme); !errors.Is(err, ErrBloqueCorrupto) {
		t.Errorf("Bits con 4·10⁹ valores: %v", err)
	}
	// Xor: 31 ceros iniciales y 64 bits significativos (desplazamiento negativo)
	xor := []byte{0, 0, 0, 2, // numValores = 2
		0, 0, 0, 0, 0, 0, 0, 0, // primer valor
		0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}
	if _, err := (&CompresorXor{}).Descomprimir(xor); !errors.Is(err, ErrBloqueCorrupto) {
		t.Errorf("Xor con desplazamiento negativo: %v", err)
	}
	// Snappy: un trozo que declara ~4 GiB, solo y dentro del formato de flujo
	declara4GiB := []byte{0xff, 0xff, 0xff, 0xff, 0x0f}
	if _, err := DescomprimirBloqueSerie(declara4GiB, tipos.Integer, tipos.Bits, tipos.Snappy); !errors.Is(err, ErrBloqueCorrupto) {
		t.Errorf("Snappy de 4 GiB, sin cabecera: %v", err)
	}
	snappyEnorme := append([]byte("\xff\x06\x00\x00sNaPpY\x00\x09\x00\x00\x01\x02\x03\x04"), declara4GiB...)
	if _, err := DescomprimirBloqueSerie(snappyEnorme, tipos.Integer, tipos.Bits, tipos.Snappy); !errors.Is(err, ErrBloqueCorrupto) {
		t.Errorf("Snappy de 4 GiB: %v", err)
	}
	// Bloque con más tiempos que valores (antes, índice fuera de rango)
	for _, c := range combinaciones {
		m := medicionesDePrueba(c.tipo, 20, 3)
		completo := armarBloque(t, c.tipo, c.comp, tipos.SinCompresionBloque, m)
		tiempos, _, err := SepararDatos(completo)
		if err != nil {
			t.Fatal(err)
		}
		menos := armarBloque(t, c.tipo, c.comp, tipos.SinCompresionBloque, m[:5])
		_, valores, _ := SepararDatos(menos)
		bloque, _ := (&CompresorBloqueNinguno{}).Comprimir(CombinarDatos(tiempos, valores))
		if _, err := DescomprimirBloqueSerie(bloque, c.tipo, c.comp, tipos.SinCompresionBloque); !errors.Is(err, ErrBloqueCorrupto) {
			t.Errorf("%s/%s con 20 tiempos y 5 valores: %v", c.tipo, c.comp, err)
		}
	}
}
