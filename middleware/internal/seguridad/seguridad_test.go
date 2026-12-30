package seguridad

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"crypto/hkdf"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math/rand/v2"
	"os"
	"strings"
	"testing"
)

type cabeceraJSON struct {
	Tipo, Topico, MensajeID string
	QoS                     int
	Interno, Original       bool
}

func (c cabeceraJSON) cabecera() Cabecera {
	return Cabecera{Tipo: Tipo(c.Tipo), Topico: c.Topico, QoS: c.QoS, Interno: c.Interno, Original: c.Original, MensajeID: c.MensajeID}
}

type casoJSON struct {
	Nombre, Motivo, Clave, Kid, Sentido, Azar, Contenido, Bloque, Texto string
	Cabecera                                                            cabeceraJSON
	Numero                                                              uint64
}

func hx(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func (c casoJSON) claves(t *testing.T) (*Claves, Sentido) {
	t.Helper()
	k, err := Derivar(c.Kid, hx(t, c.Clave))
	if err != nil {
		t.Fatal(err)
	}
	if c.Sentido == "vuelta" {
		return k, Vuelta
	}
	return k, Ida
}

// Los vectores los genera testdata/generar_vectores.py, otra implementación.
func TestVectores(t *testing.T) {
	datos, err := os.ReadFile("testdata/vectores.json")
	if err != nil {
		t.Fatal(err)
	}
	var v struct {
		Validos      []casoJSON `json:"casos_validos"`
		Invalidos    []casoJSON `json:"casos_invalidos"`
		Credenciales []casoJSON
		Secuencias   []struct {
			Nombre     string
			Ultimo     uint64
			Numeros    []uint64
			Resultados []string
		}
	}
	if err := json.Unmarshal(datos, &v); err != nil {
		t.Fatal(err)
	}
	if len(v.Validos) == 0 || len(v.Invalidos) == 0 || len(v.Secuencias) == 0 || len(v.Credenciales) == 0 {
		t.Fatal("faltan casos")
	}
	for _, c := range v.Validos {
		k, s := c.claves(t)
		b, err := k.cifrarConAzar(s, c.Cabecera.cabecera(), c.Numero, [4]byte(hx(t, c.Azar)), hx(t, c.Contenido))
		if err != nil || hex.EncodeToString(b) != c.Bloque {
			t.Errorf("%s: el bloque no coincide (%v)", c.Nombre, err)
		}
		n, contenido, err := k.Abrir(s, c.Cabecera.cabecera(), hx(t, c.Bloque))
		if err != nil || n != c.Numero || hex.EncodeToString(contenido) != c.Contenido {
			t.Errorf("%s: no abre: %v", c.Nombre, err)
		}
	}
	for _, c := range v.Invalidos {
		k, s := c.claves(t)
		if _, _, err := k.Abrir(s, c.Cabecera.cabecera(), hx(t, c.Bloque)); !errors.Is(err, ErrSello) {
			t.Errorf("%s: se esperaba ErrSello, dio %v", c.Motivo, err)
		}
	}
	for _, c := range v.Credenciales {
		k, _ := c.claves(t)
		if n, err := k.AbrirCredencial(c.Cabecera.cabecera(), c.Texto); err != nil || n != c.Numero {
			t.Errorf("credencial: %d, %v", n, err)
		}
	}
	nombres := map[Recepcion]string{Nuevo: "nuevo", Repetido: "repetido", Viejo: "viejo"}
	for _, s := range v.Secuencias {
		w := NuevaVentana(s.Ultimo)
		for i, n := range s.Numeros {
			if r := nombres[w.Recibir(n)]; r != s.Resultados[i] {
				t.Errorf("%s: el número %d (posición %d) dio %s; se esperaba %s", s.Nombre, n, i, r, s.Resultados[i])
			}
		}
	}
}

// Vectores oficiales de las tres piezas, tal como se usan.
func TestVectoresOficiales(t *testing.T) {
	// NIST SP 800-38A, F.5.1 (AES-128-CTR)
	b, _ := aes.NewCipher(hx(t, "2b7e151628aed2a6abf7158809cf4f3c"))
	x := hx(t, "6bc1bee22e409f96e93d7e117393172aae2d8a571e03ac9c9eb76fac45af8e51")
	cipher.NewCTR(b, hx(t, "f0f1f2f3f4f5f6f7f8f9fafbfcfdfeff")).XORKeyStream(x, x)
	if hex.EncodeToString(x) != "874d6191b620e3261bef6864990db6ce9806f66b7970fdff8617187bb9fffdff" {
		t.Error("AES-CTR")
	}
	// RFC 4231, caso 2 (HMAC-SHA256)
	h := hmac.New(sha256.New, []byte("Jefe"))
	h.Write([]byte("what do ya want for nothing?"))
	if hex.EncodeToString(h.Sum(nil)) != "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843" {
		t.Error("HMAC")
	}
	// RFC 5869, caso 3 (HKDF-SHA256 sin sal)
	okm, err := hkdf.Key(sha256.New, bytes.Repeat([]byte{0x0b}, 22), nil, "", 42)
	if err != nil || hex.EncodeToString(okm) != "8da4e775a563c18f715f802a063c5a31b8a11f5c5ee1879ec3454e5f3c738d2d9d201395faa4b61a96c8" {
		t.Error("HKDF")
	}
}

func clavesPrueba(t testing.TB) *Claves {
	k, err := Derivar("sensor1", bytes.Repeat([]byte{7}, LargoClave))
	if err != nil {
		t.Fatal(err)
	}
	return k
}

// Cambiar cualquier bit del bloque lo invalida.
func TestCualquierBitAlterado(t *testing.T) {
	k := clavesPrueba(t)
	cab := Cabecera{Tipo: TipoMensaje, Topico: "a/b", QoS: 1, MensajeID: "id"}
	b, err := k.Cifrar(Ida, cab, 9, []byte("encender"))
	if err != nil {
		t.Fatal(err)
	}
	for i := range len(b) * 8 {
		b[i/8] ^= 1 << (i % 8)
		if _, _, err := k.Abrir(Ida, cab, b); err == nil {
			t.Fatalf("se aceptó con el bit %d cambiado", i)
		}
		b[i/8] ^= 1 << (i % 8)
	}
	if _, _, err := k.Abrir(Ida, cab, b); err != nil {
		t.Fatal(err)
	}
}

func TestDerivarRechaza(t *testing.T) {
	buena := make([]byte, LargoClave)
	for _, id := range []string{"", "a/b", "a b", "ñ", "a\n", strings.Repeat("a", 65)} {
		if _, err := Derivar(id, buena); !errors.Is(err, ErrID) {
			t.Errorf("ID %q: %v", id, err)
		}
	}
	for _, n := range []int{0, 8, 31, 33} {
		if _, err := Derivar("a", make([]byte, n)); !errors.Is(err, ErrClave) {
			t.Errorf("clave de %d: %v", n, err)
		}
	}
}

// La misma clave en dos dispositivos, o en los dos sentidos, da claves
// distintas; y la huella no se parece a la clave.
func TestClavesSeparadas(t *testing.T) {
	clave := make([]byte, LargoClave)
	a, _ := Derivar("a", clave)
	b, _ := Derivar("b", clave)
	if a.Huella() == b.Huella() || bytes.Equal(a.sellos[Ida], b.sellos[Ida]) || bytes.Equal(a.sellos[Ida], a.sellos[Vuelta]) {
		t.Error("claves repetidas")
	}
}

// La ventana da lo mismo que recordar todos los números.
func TestVentanaContraReferencia(t *testing.T) {
	azar := rand.New(rand.NewPCG(1, 2))
	for range 200 {
		piso := azar.Uint64N(3000)
		v, vistos, ultimo := NuevaVentana(piso), map[uint64]bool{}, piso
		centro := piso
		for range 2000 {
			centro += azar.Uint64N(4)
			if azar.IntN(200) == 0 {
				centro += azar.Uint64N(3000)
			}
			n := centro - min(centro, azar.Uint64N(1500))
			esperado := Nuevo
			switch {
			case n <= piso || n+TamVentana <= ultimo:
				esperado = Viejo
			case vistos[n]:
				esperado = Repetido
			}
			if r := v.Recibir(n); r != esperado {
				t.Fatalf("número %d con último %d: dio %d, se esperaba %d", n, ultimo, r, esperado)
			}
			if esperado == Nuevo {
				vistos[n], ultimo = true, max(ultimo, n)
			}
		}
	}
}

func FuzzAbrir(f *testing.F) {
	k := clavesPrueba(f)
	f.Add("a", 0, []byte("corto"), "x")
	f.Add("a", 1, make([]byte, 28), "")
	f.Fuzz(func(t *testing.T, topico string, qos int, b []byte, texto string) {
		if _, _, err := k.Abrir(Ida, Cabecera{Tipo: TipoMensaje, Topico: topico, QoS: qos}, b); err == nil {
			t.Fatal("se aceptó un bloque inventado")
		}
		if _, err := k.AbrirCredencial(Cabecera{Tipo: TipoConectar}, texto); err == nil {
			t.Fatal("se aceptó una credencial inventada")
		}
	})
}
