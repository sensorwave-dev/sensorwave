package servidor

import (
	"bufio"
	"bytes"
	"context"
	"encoding/hex"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// TestHTTP_EnvioConcurrenteConDesconexiones reproduce la falencia 63: el
// reenvío a suscriptores HTTP mientras se desconectan. Antes provocaba
// "panic: send on closed channel"; con el envío bajo el lock del suscriptor
// no hay pánico ni carreras (correr con -race).
func TestHTTP_EnvioConcurrenteConDesconexiones(t *testing.T) {
	const filtro = "prueba63/#"
	s := iniciarServidorTest(t, Config{HTTP: local()})
	var wg sync.WaitGroup
	fin := time.Now().Add(1500 * time.Millisecond)

	// Altas y bajas continuas de suscriptores
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; time.Now().Before(fin); i++ {
			id := "s" + strconv.Itoa(i)
			c := &Cliente{ID: id, Canal: make(chan Mensaje, 4)}
			s.muHTTP.Lock()
			if s.clientesPorTopico[filtro] == nil {
				s.clientesPorTopico[filtro] = make(map[string]*Cliente)
			}
			s.clientesPorTopico[filtro][id] = c
			s.clientesPorID[id] = c
			s.muHTTP.Unlock()
			time.Sleep(100 * time.Microsecond)
			// Desconexión: igual que el defer de manejarSuscripcionHTTP
			s.muHTTP.Lock()
			delete(s.clientesPorTopico[filtro], id)
			delete(s.clientesPorID, id)
			s.muHTTP.Unlock()
			c.cerrar()
		}
	}()
	// Publicaciones continuas, QoS 0 y QoS 1
	for p := 0; p < 4; p++ {
		wg.Add(1)
		go func(p int) {
			defer wg.Done()
			for i := 0; time.Now().Before(fin); i++ {
				qos := i % 2
				m := Mensaje{Topico: "prueba63/x", Payload: []byte("x"), QoS: qos}
				if qos == 1 {
					m.MensajeID = "m" + strconv.Itoa(p) + "-" + strconv.Itoa(i)
				}
				s.enviarHTTP(LOG_HTTP, m)
			}
		}(p)
	}
	wg.Wait()
}

// TestHTTP_IDSuscriptorAleatorio: falencia 65.
func TestHTTP_IDSuscriptorAleatorio(t *testing.T) {
	vistos := make(map[string]bool)
	for i := 0; i < 1000; i++ {
		id := nuevoIDSuscriptor()
		if len(id) != 32 {
			t.Fatalf("ID %q: largo %d, se esperaban 32", id, len(id))
		}
		if _, err := hex.DecodeString(id); err != nil {
			t.Fatalf("ID %q no es hex: %v", id, err)
		}
		if vistos[id] {
			t.Fatalf("ID repetido: %s", id)
		}
		vistos[id] = true
	}
}

// abrirSSE abre una suscripción SSE y espera el handshake.
func abrirSSE(t *testing.T, base, topico string) (*http.Response, func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, base+"/sensorwave?topico="+topico, nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	if resp.StatusCode == http.StatusOK {
		if _, err := bufio.NewReader(resp.Body).ReadString('\n'); err != nil {
			t.Fatalf("handshake: %v", err)
		}
	}
	return resp, func() { cancel(); resp.Body.Close() }
}

// TestHTTP_LimiteSuscriptores: falencia 66 (503 por encima del máximo).
func TestHTTP_LimiteSuscriptores(t *testing.T) {
	s := iniciarServidorTest(t, Config{HTTP: local(), MaxSuscriptoresHTTP: 2})
	base := baseHTTP(t, s)

	_, cerrar1 := abrirSSE(t, base, "lim/a")
	defer cerrar1()
	_, cerrar2 := abrirSSE(t, base, "lim/b")
	resp3, cerrar3 := abrirSSE(t, base, "lim/c")
	if resp3.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("tercera suscripción: código %d, se esperaba 503", resp3.StatusCode)
	}
	cerrar3()
	// Al irse una, vuelve a haber lugar
	cerrar2()
	fin := time.Now().Add(3 * time.Second)
	for time.Now().Before(fin) {
		resp, cerrar := abrirSSE(t, base, "lim/d")
		codigo := resp.StatusCode
		cerrar()
		if codigo == http.StatusOK {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("no se liberó el lugar después de cerrar una suscripción")
}

// TestHTTP_CuerpoDemasiadoGrande: falencia 66 (413 en POST /sensorwave).
func TestHTTP_CuerpoDemasiadoGrande(t *testing.T) {
	base := baseHTTP(t, iniciarServidorTest(t, Config{HTTP: local()}))
	cuerpo := `{"topico":"lim/x","payload":"` + strings.Repeat("A", maxCuerpoPublicacion) + `"}`
	resp, err := http.Post(base+"/sensorwave?topico=lim/x", "application/json", bytes.NewReader([]byte(cuerpo)))
	if err != nil {
		t.Fatal(err)
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("código %d, se esperaba 413", resp.StatusCode)
	}
}

// TestHTTP_TimeoutCabecera: falencia 66. Una conexión que manda las cabeceras
// a cuentagotas (Slowloris) se corta después de Config.TimeoutCabeceraHTTP.
func TestHTTP_TimeoutCabecera(t *testing.T) {
	s := iniciarServidorTest(t, Config{HTTP: local(), TimeoutCabeceraHTTP: time.Second})

	conn, err := net.Dial("tcp", s.Direcciones(ProtocoloHTTP)[0].String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := conn.Write([]byte("GET /sensorwave?topico=a HTTP/1.1\r\nHost: x\r\n")); err != nil {
		t.Fatal(err)
	}
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	inicio := time.Now()
	_, err = io.ReadAll(conn)
	if err != nil {
		t.Fatalf("la conexión no se cerró: %v", err)
	}
	if d := time.Since(inicio); d > 4*time.Second {
		t.Fatalf("se cerró a los %v, se esperaba ~1 s", d)
	}
}
