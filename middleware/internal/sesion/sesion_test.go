package sesion

import (
	"bytes"
	"io"
	"log"
	"path/filepath"
	"testing"

	"github.com/sensorwave-dev/sensorwave/middleware"
	"github.com/sensorwave-dev/sensorwave/middleware/internal/seguridad"
)

func TestAbrir(t *testing.T) {
	log.SetOutput(io.Discard)
	clave := bytes.Repeat([]byte{1}, 32)
	ruta := filepath.Join(t.TempDir(), "n")
	opciones := []middleware.ConectarOpcion{middleware.ConSeguridad("valvula1", clave, ruta)}
	s, err := Abrir(opciones)
	if err != nil {
		t.Fatal(err)
	}
	k, _ := seguridad.Derivar("valvula1", clave)
	sellar := func(n uint64, topico string) middleware.Mensaje {
		m := middleware.Mensaje{Topico: topico, KID: "valvula1"}
		m.Payload, _ = k.Cifrar(seguridad.Vuelta, cabecera(m), n, []byte("encender"))
		return m
	}
	m := sellar(5, "a/comando")
	if _, err := s.Abrir(m, "otro/+"); err != errOtroLugar {
		t.Errorf("entregado por otra suscripción: %v", err)
	}
	r, err := s.Abrir(m, "/a/+/")
	if err != nil || string(r.Payload) != "encender" || r.KID != "" {
		t.Errorf("legítimo: %+v, %v", r, err)
	}
	if _, err := s.Abrir(m, "a/+"); err != errRepetido {
		t.Errorf("repetido: %v", err)
	}
	if _, err := s.Abrir(middleware.Mensaje{Topico: "a/comando", Payload: []byte("encender")}, "a/+"); err != errSinSello {
		t.Errorf("sin sello: %v", err)
	}
	s.Cerrar()
	if s, err = Abrir(opciones); err != nil {
		t.Fatal(err)
	}
	defer s.Cerrar()
	if _, err := s.Abrir(m, "a/+"); err != errRepetido {
		t.Errorf("repetido después de reiniciar el cliente: %v", err)
	}
	if _, err := (*Sesion)(nil).Abrir(m, "a/+"); err != errCifrado {
		t.Errorf("cliente sin seguridad: %v", err)
	}
}

func TestAbrirRechaza(t *testing.T) {
	log.SetOutput(io.Discard)
	ruta := filepath.Join(t.TempDir(), "n")
	for nombre, o := range map[string]middleware.ConectarOpcion{
		"clave corta": middleware.ConSeguridad("a", []byte("hola"), ruta),
		"sin ID":      middleware.ConSeguridad("", make([]byte, 32), ruta),
		"sin archivo": middleware.ConSeguridad("a", make([]byte, 32), ""),
		"sin carpeta": middleware.ConSeguridad("a", make([]byte, 32), ruta+"/no/existe"),
	} {
		if s, err := Abrir([]middleware.ConectarOpcion{o}); err == nil {
			s.Cerrar()
			t.Errorf("%s: sin error", nombre)
		}
	}
}
