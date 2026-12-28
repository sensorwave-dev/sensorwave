package mensaje

import (
	"errors"
	"strings"
	"testing"

	"github.com/sensorwave-dev/sensorwave/middleware"
)

func TestConstruir_Tipos(t *testing.T) {
	casos := []struct {
		payload  any
		esperado string
	}{
		{"hola", "hola"},
		{[]byte("bytes"), "bytes"},
		{42, "42"},
		{2.5, "2.5"},
		{map[string]int{"a": 1}, `{"a":1}`},
	}
	for _, c := range casos {
		m, err := Construir("a/b", c.payload)
		if err != nil {
			t.Fatalf("Construir(%v): %v", c.payload, err)
		}
		if string(m.Payload) != c.esperado {
			t.Fatalf("Construir(%v): payload %q, se esperaba %q", c.payload, m.Payload, c.esperado)
		}
		if !m.Original || m.Interno || m.Topico != "a/b" || m.QoS != 0 || m.MensajeID != "" {
			t.Fatalf("Construir(%v): mensaje inesperado %+v", c.payload, m)
		}
	}
}

func TestConstruir_TopicoCanonizadoYValidado(t *testing.T) {
	m, err := Construir("/a//b/", "x")
	if err != nil || m.Topico != "a/b" {
		t.Fatalf("tópico canonizado = %q (err %v), se esperaba a/b", m.Topico, err)
	}
	for _, topico := range []string{"", "a/+", "a/#", "swctl/x"} {
		if _, err := Construir(topico, "x"); err == nil {
			t.Fatalf("Construir(%q) no devolvió error", topico)
		}
	}
	if _, err := Construir("swctl/nodos/x", "x"); !errors.Is(err, middleware.ErrTopicoControl) {
		t.Fatalf("swctl: error %v, se esperaba ErrTopicoControl", err)
	}
}

func TestConstruir_LimiteDePayload(t *testing.T) {
	if _, err := Construir("a", strings.Repeat("x", tamanoMaximoPayload)); err != nil {
		t.Fatalf("payload en el límite: %v", err)
	}
	if _, err := Construir("a", strings.Repeat("x", tamanoMaximoPayload+1)); !errors.Is(err, errPayloadMuyGrande) {
		t.Fatalf("payload sobre el límite: error %v", err)
	}
}

func TestConstruir_QoS(t *testing.T) {
	m, err := Construir("a", "x", middleware.ConQoS(1))
	if err != nil || m.QoS != 1 || len(m.MensajeID) != 32 {
		t.Fatalf("QoS 1: %+v (err %v); se esperaba un mensajeId de 32 hex", m, err)
	}
	m2, _ := Construir("a", "x", middleware.ConQoS(1))
	if m2.MensajeID == m.MensajeID {
		t.Fatal("dos mensajes QoS 1 con el mismo mensajeId")
	}
	if _, err := Construir("a", "x", middleware.ConQoS(2)); !errors.Is(err, errQoSInvalido) {
		t.Fatalf("QoS 2: error %v, se esperaba errQoSInvalido", err)
	}
	fallida := func(*middleware.Mensaje) error { return errors.New("opción inválida") }
	if _, err := Construir("a", "x", fallida); err == nil {
		t.Fatal("una opción que falla no devolvió error")
	}
}

func TestConstruir_MensajeYaArmado(t *testing.T) {
	base := middleware.Mensaje{Topico: "/a/b", Payload: []byte("p"), QoS: 1, MensajeID: "fijo"}
	m, err := Construir("a/b", base)
	if err != nil || m.Topico != "a/b" || m.MensajeID != "fijo" {
		t.Fatalf("mensaje armado: %+v (err %v)", m, err)
	}
	if _, err := Construir("a/c", &base); err == nil {
		t.Fatal("tópico del mensaje distinto del parámetro: no devolvió error")
	}
}
