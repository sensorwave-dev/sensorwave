package clientehttp

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sensorwave-dev/sensorwave/middleware/internal/errores"
)

// acortar deja los tiempos de reconexión en milisegundos y los restaura al
// terminar el test. Hay que llamarlo antes de crear el cliente (Conectar copia
// los valores).
func acortar(t *testing.T) {
	ini, max, sil := BackoffInicial, BackoffMaximo, SilencioMaximoSSE
	BackoffInicial, BackoffMaximo, SilencioMaximoSSE = 10*time.Millisecond, 50*time.Millisecond, 5*time.Second
	t.Cleanup(func() { BackoffInicial, BackoffMaximo, SilencioMaximoSSE = ini, max, sil })
}

func escribirSSE(w http.ResponseWriter, lineas ...string) {
	f, _ := w.(http.Flusher)
	for _, l := range lineas {
		fmt.Fprintf(w, "data: %s\n\n", l)
	}
	if f != nil {
		f.Flush()
	}
}

func mensajeSSE(topico, payload string, qos int, id string) string {
	b, _ := json.Marshal(map[string]any{"topico": topico, "payload": []byte(payload), "qos": qos, "mensajeId": id})
	return string(b)
}

// TestSSE_ReconexionSinLimite (falencias 69 y 70): el servidor corta la
// conexión después de cada mensaje. El cliente reconecta más de 5 veces (antes
// moría a las 5 en toda la vida del proceso), recibe en cada conexión, nunca
// llama al callback con datos vacíos y actualiza el clienteID del tópico.
func TestSSE_ReconexionSinLimite(t *testing.T) {
	acortar(t)
	var conexiones atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := conexiones.Add(1)
		escribirSSE(w, fmt.Sprintf(`{"clienteID":"id-%d"}`, n))
		if n > 1 {
			escribirSSE(w, mensajeSSE("t/x", fmt.Sprintf("m%d", n), 0, ""))
		}
		time.Sleep(20 * time.Millisecond) // cierra -> EOF -> reconecta
	}))
	defer srv.Close()
	c := nuevoClienteHTTPTest(t, srv)
	defer c.Desconectar()

	var mu sync.Mutex
	var recibidos []string
	vacios := 0
	if err := c.Suscribir("t/#", func(topico string, p []byte) {
		mu.Lock()
		defer mu.Unlock()
		if topico == "" || p == nil {
			vacios++
		}
		recibidos = append(recibidos, string(p))
	}); err != nil {
		t.Fatalf("Suscribir: %v", err)
	}
	fin := time.Now().Add(10 * time.Second)
	for time.Now().Before(fin) && conexiones.Load() < 10 {
		time.Sleep(20 * time.Millisecond)
	}
	time.Sleep(100 * time.Millisecond)
	mu.Lock()
	defer mu.Unlock()
	if conexiones.Load() < 10 {
		t.Fatalf("solo %d conexiones: dejó de reconectar", conexiones.Load())
	}
	if vacios != 0 {
		t.Fatalf("%d llamadas al callback con datos vacíos", vacios)
	}
	if len(recibidos) < 8 {
		t.Fatalf("recibió %d mensajes, se esperaban al menos 8", len(recibidos))
	}
	c.mu.Lock()
	id := c.clienteIDs["t/#"]
	c.mu.Unlock()
	if id == "id-1" || id == "" {
		t.Fatalf("clienteID del tópico = %q: no se actualizó al reconectar", id)
	}
}

// TestSSE_AvisoYRecuperacion (falencia 69): con el servidor rechazando las
// reconexiones, OnError avisa una vez a los FallosAviso fallos seguidos y el
// cliente sigue reintentando; cuando el servidor vuelve, recibe.
func TestSSE_AvisoYRecuperacion(t *testing.T) {
	acortar(t)
	var conexiones atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := conexiones.Add(1)
		switch {
		case n == 1:
			escribirSSE(w, `{"clienteID":"a"}`) // y corta
		case n <= 1+FallosAviso+2:
			http.Error(w, "no disponible", http.StatusServiceUnavailable)
		default:
			escribirSSE(w, `{"clienteID":"b"}`, mensajeSSE("t/x", "volvio", 0, ""))
			<-r.Context().Done()
		}
	}))
	defer srv.Close()
	c := nuevoClienteHTTPTest(t, srv)
	var avisos atomic.Int32
	c.OnError = func(err error) {
		if errores.Es(err, errores.ErrSuscripcion) {
			avisos.Add(1)
		}
	}
	defer c.Desconectar()
	llego := make(chan string, 1)
	if err := c.Suscribir("t/#", func(_ string, p []byte) { llego <- string(p) }); err != nil {
		t.Fatalf("Suscribir: %v", err)
	}
	select {
	case p := <-llego:
		if p != "volvio" {
			t.Fatalf("recibió %q", p)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("no se recuperó cuando volvió el servidor")
	}
	if a := avisos.Load(); a != 1 {
		t.Fatalf("OnError se llamó %d veces, se esperaba 1", a)
	}
}

// TestSSE_SilencioReconecta (falencia 69): una conexión que no manda nada (ni
// keepalive) se da por muerta y se reconecta.
func TestSSE_SilencioReconecta(t *testing.T) {
	acortar(t)
	SilencioMaximoSSE = 300 * time.Millisecond
	var conexiones atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conexiones.Add(1)
		escribirSSE(w, `{"clienteID":"x"}`)
		<-r.Context().Done() // queda abierta y en silencio
	}))
	defer srv.Close()
	c := nuevoClienteHTTPTest(t, srv)
	defer c.Desconectar()
	if err := c.Suscribir("t", func(string, []byte) {}); err != nil {
		t.Fatalf("Suscribir: %v", err)
	}
	fin := time.Now().Add(5 * time.Second)
	for time.Now().Before(fin) && conexiones.Load() < 3 {
		time.Sleep(20 * time.Millisecond)
	}
	if conexiones.Load() < 3 {
		t.Fatalf("%d conexiones: no reconectó ante el silencio", conexiones.Load())
	}
}

// TestPublicar_Timeout (falencia 71): un servidor que no responde no deja
// colgado a Publicar.
func TestPublicar_Timeout(t *testing.T) {
	anterior := TimeoutHTTP
	TimeoutHTTP = 300 * time.Millisecond
	defer func() { TimeoutHTTP = anterior }()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-time.After(2 * time.Second):
		}
	}))
	defer srv.Close()
	c := nuevoClienteHTTPTest(t, srv)
	inicio := time.Now()
	err := c.Publicar("t", "x")
	if err == nil {
		t.Fatal("Publicar no devolvió error")
	}
	if d := time.Since(inicio); d > 2*time.Second {
		t.Fatalf("Publicar tardó %v", d)
	}
}

// TestACK_IDPorTopico (falencia 70): el ACK de un mensaje QoS 1 usa el
// clienteID de la suscripción por la que llegó, no el de la última.
func TestACK_IDPorTopico(t *testing.T) {
	acks := make(chan map[string]string, 4)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			var a map[string]string
			b, _ := io.ReadAll(r.Body)
			_ = json.Unmarshal(b, &a)
			acks <- a
			return
		}
		switch r.URL.Query().Get("topico") {
		case "a":
			escribirSSE(w, `{"clienteID":"id-a"}`)
			time.Sleep(200 * time.Millisecond)
			escribirSSE(w, mensajeSSE("a", "x", 1, "msg-a"))
		case "b":
			escribirSSE(w, `{"clienteID":"id-b"}`)
		}
		<-r.Context().Done()
	}))
	defer srv.Close()
	c := nuevoClienteHTTPTest(t, srv)
	defer c.Desconectar()
	if err := c.Suscribir("a", func(string, []byte) {}); err != nil {
		t.Fatal(err)
	}
	if err := c.Suscribir("b", func(string, []byte) {}); err != nil {
		t.Fatal(err)
	}
	select {
	case a := <-acks:
		if a["clienteId"] != "id-a" || a["mensajeId"] != "msg-a" {
			t.Fatalf("ACK = %v, se esperaba clienteId=id-a", a)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("no llegó el ACK")
	}
}
