package servidor

import (
	"context"
	"net/url"
	"strconv"
	"testing"
	"time"

	"github.com/plgd-dev/go-coap/v3/message"
	"github.com/plgd-dev/go-coap/v3/message/pool"
	"github.com/plgd-dev/go-coap/v3/udp"
)

// iniciarCoAPTest levanta un servidor con solo CoAP en un puerto libre, con
// una inactividad corta; se cierra en t.Cleanup.
func iniciarCoAPTest(t *testing.T) (*Servidor, string) {
	t.Helper()
	s := iniciarServidorTest(t, Config{CoAP: local(), InactividadCoAP: 3 * time.Second})
	return s, puertoDe(t, s, ProtocoloCoAP)
}

func observarCoAP(t *testing.T, puerto, filtro string, cb func(*pool.Message)) func() {
	t.Helper()
	c, err := udp.Dial("127.0.0.1:" + puerto)
	if err != nil {
		t.Fatal(err)
	}
	q := message.Option{ID: message.URIQuery, Value: []byte("topico=" + url.QueryEscape(filtro))}
	if _, err := c.Observe(context.Background(), "/sensorwave", cb, q); err != nil {
		t.Fatal(err)
	}
	// Cerrar la conexión sin cancelar la observación simula un dispositivo
	// que desaparece (reinicio, sin red): el servidor no recibe la baja.
	return func() { _ = c.Close() }
}

func cantidadObservadores(s *Servidor, filtro string) (int, bool) {
	s.muCoAP.Lock()
	defer s.muCoAP.Unlock()
	_, hayRep := s.representaciones[filtro]
	return len(s.observadores[filtro]), hayRep
}

// TestCoAP_ObservadorMuertoNoFrenaAOtros: con un observador que desapareció,
// una notificación QoS 1 (CON) le llega enseguida a un observador vivo; el
// muerto se borra cuando no responde los ping del servidor, mientras que el
// vivo, aunque no haga ping propio ni re-registro (como un cliente de
// terceros), sigue registrado porque responde los ping. Las notificaciones
// llevan Max-Age (RFC 7641 §4.3.1). Falencias 67, 114 y 115.
func TestCoAP_ObservadorMuertoNoFrenaAOtros(t *testing.T) {
	s, puerto := iniciarCoAPTest(t)
	filtro := "prueba/muerto/#"

	morir := observarCoAP(t, puerto, filtro, func(*pool.Message) {})
	// El mensaje de go-coap se libera al volver del callback: se copia lo
	// que hace falta (Max-Age) dentro del callback.
	llegadas := make(chan uint32, 8)
	cerrarVivo := observarCoAP(t, puerto, filtro, func(m *pool.Message) {
		if _, err := m.Options().Observe(); err == nil && m.Body() != nil {
			ma, _ := m.Options().GetUint32(message.MaxAge)
			llegadas <- ma
		}
	})
	// Descartar la respuesta al registro
	time.Sleep(300 * time.Millisecond)
	for len(llegadas) > 0 {
		<-llegadas
	}
	morir()
	time.Sleep(200 * time.Millisecond)

	recibir := func(i int) uint32 {
		t.Helper()
		inicio := time.Now()
		s.enviarCoAP(LOG_COAP, Mensaje{Original: false, Topico: "prueba/muerto/" + strconv.Itoa(i),
			Payload: []byte("x"), QoS: 1, MensajeID: "id" + strconv.Itoa(i)})
		select {
		case ma := <-llegadas:
			if d := time.Since(inicio); d > time.Second {
				t.Fatalf("notificación %d: el observador vivo la recibió a los %v", i, d)
			}
			return ma
		case <-time.After(2 * time.Second):
			t.Fatalf("notificación %d: el observador vivo no la recibió", i)
		}
		return 0
	}
	for i := 0; i < 3; i++ {
		if ma := recibir(i); ma != uint32(s.cfg.MaxAgeCoAP/time.Second) {
			t.Fatalf("Max-Age = %d, se esperaba %d", ma, s.cfg.MaxAgeCoAP/time.Second)
		}
	}

	// El muerto no responde los ping: se borra. El vivo los responde: queda.
	// go-coap revisa la inactividad cada 4 s: se da ese margen.
	fin := time.Now().Add(s.cfg.InactividadCoAP + 10*time.Second)
	for time.Now().Before(fin) {
		if n, _ := cantidadObservadores(s, filtro); n == 1 {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if n, _ := cantidadObservadores(s, filtro); n != 1 {
		t.Fatalf("después de la inactividad: %d observadores, se esperaba 1 (el vivo)", n)
	}
	time.Sleep(3*s.cfg.InactividadCoAP + 4*time.Second)
	if n, _ := cantidadObservadores(s, filtro); n != 1 {
		t.Fatalf("el observador vivo y quieto se borró (%d observadores)", n)
	}
	recibir(10)

	// Al irse el último observador se borra también la representación.
	cerrarVivo()
	fin = time.Now().Add(s.cfg.InactividadCoAP + 10*time.Second)
	for time.Now().Before(fin) {
		if n, hayRep := cantidadObservadores(s, filtro); n == 0 && !hayRep {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	n, hayRep := cantidadObservadores(s, filtro)
	t.Fatalf("después de cerrar el último: %d observadores, representación=%v; se esperaba nada", n, hayRep)
}

// TestCoAP_ReRegistroNoDuplica: el mismo token desde la misma conexión no
// agrega un segundo observador (re-registro, RFC 7641 §3.3.1).
func TestCoAP_ReRegistroNoDuplica(t *testing.T) {
	s, puerto := iniciarCoAPTest(t)
	filtro := "prueba/rereg/#"
	c, err := udp.Dial("127.0.0.1:" + puerto)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	q := message.Option{ID: message.URIQuery, Value: []byte("topico=" + url.QueryEscape(filtro))}
	for i := 0; i < 2; i++ {
		req, err := c.NewGetRequest(context.Background(), "/sensorwave", q)
		if err != nil {
			t.Fatal(err)
		}
		req.SetObserve(0)
		req.SetToken(message.Token("fijo1234"))
		if _, err := c.Do(req); err != nil {
			t.Fatal(err)
		}
	}
	if n, _ := cantidadObservadores(s, filtro); n != 1 {
		t.Fatalf("%d observadores, se esperaba 1", n)
	}
}
