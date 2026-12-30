package contador

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sensorwave-dev/sensorwave/middleware/internal/seguridad"
)

func callar(string, ...any) {}

func abrir(t *testing.T, ruta string) *Archivo {
	t.Helper()
	a, err := Abrir(ruta, callar)
	if err != nil {
		t.Fatal(err)
	}
	return a
}

func cerrar(t *testing.T, a *Archivo) {
	t.Helper()
	if err := a.Cerrar(); err != nil {
		t.Fatal(err)
	}
}

func siguiente(t *testing.T, c *Cuenta) uint64 {
	t.Helper()
	n, err := c.Siguiente()
	if err != nil {
		t.Fatal(err)
	}
	return n
}

func atrasarReloj(t *testing.T) {
	Ahora = func() time.Time { return time.Date(1970, 1, 1, 0, 0, 1, 0, time.UTC) }
	t.Cleanup(func() { Ahora = time.Now })
}

// Con el reloj 50 años atrasado después de un reinicio, los números siguen.
func TestRelojAtrasado(t *testing.T) {
	ruta := filepath.Join(t.TempDir(), "n")
	a := abrir(t, ruta)
	c := a.Cuenta("x")
	var ultimo uint64
	for range 2500 { // varias reservas
		n := siguiente(t, c)
		if n <= ultimo {
			t.Fatalf("%d después de %d", n, ultimo)
		}
		ultimo = n
	}
	c.Recibir(77)
	cerrar(t, a)
	atrasarReloj(t)
	a = abrir(t, ruta)
	defer cerrar(t, a)
	if n := siguiente(t, a.Cuenta("x")); n <= ultimo {
		t.Errorf("repitió: %d, el último era %d", n, ultimo)
	}
	if r := a.Cuenta("x").Recibir(77); r != seguridad.Viejo {
		t.Errorf("aceptó otra vez un número recibido antes de reiniciar (%d)", r)
	}
}

// El tope se escribe antes de usar los números: si el proceso se corta en
// cualquier momento, el archivo ya los cubre.
func TestTopeEscritoAntes(t *testing.T) {
	atrasarReloj(t)
	ruta := filepath.Join(t.TempDir(), "n")
	a := abrir(t, ruta)
	defer cerrar(t, a)
	c := a.Cuenta("x")
	for range 2100 {
		n := siguiente(t, c)
		r, err := leer(ruta)
		if err != nil {
			t.Fatal(err)
		}
		if r["x"].Enviar < n {
			t.Fatalf("se entregó %d con el tope guardado en %d", n, r["x"].Enviar)
		}
	}
}

// Un corte en cada paso de la escritura deja un archivo que se puede leer y que
// cubre lo entregado; y si no se pudo escribir, no se entrega el número.
func TestCorteAlEscribir(t *testing.T) {
	atrasarReloj(t)
	defer func() { alEscribir = func(string) error { return nil } }()
	for _, paso := range []string{"escrito", "sincronizado", "renombrado"} {
		t.Run(paso, func(t *testing.T) {
			ruta := filepath.Join(t.TempDir(), "n")
			a := abrir(t, ruta)
			c := a.Cuenta("x")
			ultimo := siguiente(t, c)
			for range reserva - 1 {
				ultimo = siguiente(t, c)
			}
			alEscribir = func(p string) error {
				if p == paso {
					return errors.New("corte")
				}
				return nil
			}
			if n, err := c.Siguiente(); err == nil {
				t.Fatalf("entregó %d sin poder guardarlo", n)
			}
			r, err := leer(ruta)
			if err != nil {
				t.Fatalf("archivo dañado: %v", err)
			}
			if r["x"].Enviar < ultimo {
				t.Fatalf("tope %d, entregado %d", r["x"].Enviar, ultimo)
			}
			alEscribir = func(string) error { return nil }
			if n := siguiente(t, c); n <= ultimo {
				t.Fatalf("repitió %d", n)
			}
			cerrar(t, a)
		})
	}
}

func TestArchivoDanado(t *testing.T) {
	for nombre, datos := range map[string]string{
		"vacío": "", "cortado": `{"cuentas":{"x":{"env`, "otra cosa": "[]", "sin suma": `{"cuentas":{}}`,
		"número cambiado": `{"cuentas":{"x":{"enviar":1,"recibir":0}},"suma":"` + suma([]byte(`{"x":{"enviar":9,"recibir":0}}`)) + `"}`,
	} {
		ruta := filepath.Join(t.TempDir(), "n")
		if err := os.WriteFile(ruta, []byte(datos), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := Abrir(ruta, callar); !errors.Is(err, ErrDanado) {
			t.Errorf("%s: %v", nombre, err)
		}
		if b, _ := os.ReadFile(ruta); string(b) != datos {
			t.Errorf("%s: se modificó el archivo", nombre)
		}
	}
}

func TestArchivoNuevoAvisaYRenombradoNo(t *testing.T) {
	dir := t.TempDir()
	avisos := 0
	aviso := func(f string, args ...any) {
		avisos++
		if s := fmt.Sprintf(f, args...); !strings.Contains(s, filepath.Join(dir, "a")) {
			t.Errorf("el aviso no tiene la ruta completa: %s", s)
		}
	}
	a, err := Abrir(filepath.Join(dir, "a"), aviso)
	if err != nil || avisos != 1 {
		t.Fatalf("avisos %d, %v", avisos, err)
	}
	a.Cuenta("x").Recibir(5)
	cerrar(t, a)
	if err := os.Rename(filepath.Join(dir, "a"), filepath.Join(dir, "b")); err != nil {
		t.Fatal(err)
	}
	if a, err = Abrir(filepath.Join(dir, "b"), aviso); err != nil || avisos != 1 {
		t.Fatalf("avisos %d, %v", avisos, err)
	}
	defer cerrar(t, a)
	if a.Cuenta("x").Recibir(5) != seguridad.Viejo {
		t.Error("al renombrar se perdió lo recibido")
	}
}

// Dos conexiones del mismo programa comparten la cuenta, aunque escriban la
// ruta de otra forma.
func TestCompartidoEnElProceso(t *testing.T) {
	dir := t.TempDir()
	a, b := abrir(t, filepath.Join(dir, "n")), abrir(t, dir+"/./n")
	if a != b {
		t.Fatal("se abrió dos veces")
	}
	var mu sync.Mutex
	vistos := map[uint64]bool{}
	var wg sync.WaitGroup
	for _, x := range []*Archivo{a, b, a, b} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 1500 {
				n, err := x.Cuenta("x").Siguiente()
				mu.Lock()
				if err != nil || vistos[n] {
					t.Errorf("número %d repetido o con error: %v", n, err)
				}
				vistos[n] = true
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	cerrar(t, a)
	siguiente(t, b.Cuenta("x")) // sigue abierto para la otra conexión
	cerrar(t, b)
}

func TestGuardaLoRecibidoCadaSegundo(t *testing.T) {
	ruta := filepath.Join(t.TempDir(), "n")
	a := abrir(t, ruta)
	defer cerrar(t, a)
	a.Cuenta("x").Recibir(42)
	for fin := time.Now().Add(4 * time.Second); time.Now().Before(fin); time.Sleep(50 * time.Millisecond) {
		if r, err := leer(ruta); err == nil && r["x"].Recibir == 42 {
			return
		}
	}
	t.Fatal("no se guardó")
}

// El segundo proceso con el mismo archivo recibe un error.
func TestUnSoloProceso(t *testing.T) {
	if ruta := os.Getenv("CONTADOR_RUTA"); ruta != "" { // proceso hijo
		_, err := Abrir(ruta, callar)
		fmt.Printf("en uso: %v\n", errors.Is(err, ErrEnUso))
		return
	}
	ruta := filepath.Join(t.TempDir(), "n")
	otro := func() string {
		cmd := exec.Command(os.Args[0], "-test.run=^TestUnSoloProceso$")
		cmd.Env = append(os.Environ(), "CONTADOR_RUTA="+ruta)
		b, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("%v: %s", err, b)
		}
		return string(b)
	}
	a := abrir(t, ruta)
	siguiente(t, a.Cuenta("x")) // reemplaza el archivo: el bloqueo tiene que seguir
	if s := otro(); !strings.Contains(s, "en uso: true") {
		t.Errorf("el segundo proceso pudo abrirlo: %s", s)
	}
	cerrar(t, a)
	if s := otro(); !strings.Contains(s, "en uso: false") {
		t.Errorf("quedó bloqueado: %s", s)
	}
}
