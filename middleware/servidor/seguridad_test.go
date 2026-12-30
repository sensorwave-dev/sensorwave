package servidor_test

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	mochi "github.com/mochi-mqtt/server/v2"
	"github.com/mochi-mqtt/server/v2/hooks/auth"
	"github.com/mochi-mqtt/server/v2/listeners"
	"github.com/plgd-dev/go-coap/v3/message"
	"github.com/plgd-dev/go-coap/v3/message/codes"
	"github.com/plgd-dev/go-coap/v3/message/pool"
	"github.com/plgd-dev/go-coap/v3/mux"
	coapNet "github.com/plgd-dev/go-coap/v3/net"
	"github.com/plgd-dev/go-coap/v3/options"
	"github.com/plgd-dev/go-coap/v3/udp"
	"github.com/sensorwave-dev/sensorwave/middleware"
	"github.com/sensorwave-dev/sensorwave/middleware/internal/contador"
	"github.com/sensorwave-dev/sensorwave/middleware/internal/errores"
	"github.com/sensorwave-dev/sensorwave/middleware/internal/seguridad"
	"github.com/sensorwave-dev/sensorwave/middleware/servidor"
)

func clave(b byte) []byte { return bytes.Repeat([]byte{b}, 32) }

func huerta() []servidor.Dispositivo {
	return []servidor.Dispositivo{
		{ID: "sensor1", Clave: clave(1), Publica: []string{"inv1/sensor1/#"}},
		{ID: "valvula1", Clave: clave(2), Publica: []string{"inv1/valvula1/estado"}, Suscribe: []string{topicoComando}},
		{ID: "borde", Clave: clave(3), Publica: []string{"#"}, Suscribe: []string{"#"}},
	}
}

func segura(t *testing.T) servidor.Config {
	return servidor.Config{Dispositivos: huerta(), ArchivoContadores: filepath.Join(t.TempDir(), "servidor")}
}

func como(t *testing.T, id string, b byte) middleware.ConectarOpcion {
	return middleware.ConSeguridad(id, clave(b), filepath.Join(t.TempDir(), id))
}

func debeConectar(t *testing.T, s *servidor.Servidor, p servidor.Protocolo, o ...middleware.ConectarOpcion) middleware.Cliente {
	t.Helper()
	c, err := conectar(s, p, o...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Desconectar)
	return c
}

// buzon junta lo que recibe un suscriptor.
type buzon struct {
	mu   sync.Mutex
	msgs []string
}

func (b *buzon) recibir(_ string, m []byte) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.msgs = append(b.msgs, string(m))
}

func (b *buzon) lista() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]string(nil), b.msgs...)
}

func (b *buzon) esperar(t *testing.T, n int) []string {
	t.Helper()
	for fin := time.Now().Add(5 * time.Second); time.Now().Before(fin); time.Sleep(5 * time.Millisecond) {
		if l := b.lista(); len(l) >= n {
			return l
		}
	}
	t.Fatalf("llegaron %d mensajes; se esperaban %d", len(b.lista()), n)
	return nil
}

// quieto controla que no llegue nada más que lo esperado.
func (b *buzon) quieto(t *testing.T, esperado ...string) {
	t.Helper()
	time.Sleep(300 * time.Millisecond)
	if l := b.lista(); strings.Join(l, "|") != strings.Join(esperado, "|") {
		t.Fatalf("llegó %q; se esperaba %q", l, esperado)
	}
}

func suscribir(t *testing.T, c middleware.Cliente, topico string) *buzon {
	t.Helper()
	b := &buzon{}
	if err := c.Suscribir(topico, b.recibir); err != nil {
		t.Fatal(err)
	}
	return b
}

// Lo que entra por un protocolo sale por los tres, una sola vez, y se puede dar
// de baja.
func TestSeguro_CrucesDeProtocolos(t *testing.T) {
	s := iniciar(t, segura(t))
	archivo := filepath.Join(t.TempDir(), "valvula1") // una sola cuenta para las tres
	buzones := map[servidor.Protocolo]*buzon{}
	clientes := map[servidor.Protocolo]middleware.Cliente{}
	for _, p := range protocolos {
		c := debeConectar(t, s, p, middleware.ConSeguridad("valvula1", clave(2), archivo))
		buzones[p], clientes[p] = suscribir(t, c, topicoComando), c
	}
	op := como(t, "borde", 3)
	var esperado []string
	for _, p := range protocolos {
		borde := debeConectar(t, s, p, op)
		for qos := range 2 {
			m := fmt.Sprintf("encender %s %d", p, qos)
			if err := borde.Publicar(topicoComando, m, middleware.ConQoS(qos)); err != nil {
				t.Fatalf("%s: %v", m, err)
			}
			esperado = append(esperado, m)
			for _, b := range buzones {
				b.esperar(t, len(esperado))
			}
		}
	}
	for p, b := range buzones {
		b.quieto(t, esperado...)
		if err := clientes[p].Desuscribir(topicoComando); err != nil {
			t.Errorf("%v: baja: %v", p, err)
		}
	}
	borde := debeConectar(t, s, servidor.ProtocoloMQTT, op)
	if err := borde.Publicar(topicoComando, "después", middleware.ConQoS(1)); err != nil {
		t.Fatal(err)
	}
	for _, b := range buzones {
		b.quieto(t, esperado...)
	}
}

// Lo que no puede hacer cada uno, en los tres protocolos.
func TestSeguro_Rechazos(t *testing.T) {
	s := iniciar(t, segura(t))
	todo := suscribir(t, debeConectar(t, s, servidor.ProtocoloMQTT, como(t, "borde", 3)), "#")
	for _, p := range protocolos {
		for _, x := range []struct {
			nombre string
			o      []middleware.ConectarOpcion
		}{
			{"visitante", nil},
			{"clave equivocada", []middleware.ConectarOpcion{como(t, "valvula1", 9)}},
			{"clave de otro", []middleware.ConectarOpcion{como(t, "valvula1", 1)}},
			{"desconocido", []middleware.ConectarOpcion{como(t, "nadie", 1)}},
			{"sensor1", []middleware.ConectarOpcion{como(t, "sensor1", 1)}},
		} {
			t.Run(p.String()+"/"+x.nombre, func(t *testing.T) {
				inicio := time.Now()
				c, err := conectar(s, p, x.o...)
				if p == servidor.ProtocoloMQTT && x.nombre != "sensor1" {
					if err == nil {
						c.Desconectar()
						t.Fatal("se conectó")
					}
					if time.Since(inicio) > time.Second {
						t.Error("insistió con una clave rechazada")
					}
					return
				}
				if err != nil {
					t.Fatal(err)
				}
				defer c.Desconectar()
				if err := c.Publicar(topicoComando, "encender", middleware.ConQoS(1)); !errors.Is(err, errores.ErrPublicacion) {
					t.Errorf("publicar: %v", err)
				}
				// MQTT 3.1.1 no puede decir por qué no confirma: se espera el plazo.
				if p != servidor.ProtocoloMQTT && time.Since(inicio) > 2*time.Second {
					t.Error("insistió con una publicación rechazada")
				}
				if err := c.Suscribir(topicoComando, func(string, []byte) {}); !errors.Is(err, errores.ErrSuscripcion) {
					t.Errorf("suscribir: %v", err)
				}
			})
		}
		t.Run(p.String()+"/comodines", func(t *testing.T) {
			c := debeConectar(t, s, p, como(t, "valvula1", 2))
			for _, filtro := range []string{"#", "inv1/#", "inv1/+/comando", "inv1/valvula1/+", "inv1/sensor1/temperatura", "$SYS/#", "swctl/#", "$share/g/" + topicoComando} {
				if err := c.Suscribir(filtro, func(string, []byte) {}); err == nil {
					t.Errorf("se aceptó %s", filtro)
				}
			}
			if err := c.Suscribir("/"+topicoComando+"/", func(string, []byte) {}); err != nil {
				t.Errorf("lo permitido, escrito con barras: %v", err)
			}
		})
	}
	todo.quieto(t)
}

// Cliente y servidor tienen que coincidir: si uno tiene seguridad y el otro no,
// el error se ve enseguida.
func TestSeguro_ClienteConServidorSin(t *testing.T) {
	s := iniciar(t, servidor.Config{})
	for _, p := range protocolos {
		t.Run(p.String(), func(t *testing.T) {
			c, err := conectar(s, p, como(t, "borde", 3))
			if p == servidor.ProtocoloMQTT {
				if err == nil {
					c.Desconectar()
					t.Fatal("se conectó")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			defer c.Desconectar()
			if err := c.Publicar("a", "x"); err == nil {
				t.Error("publicó")
			}
			if err := c.Suscribir("a", func(string, []byte) {}); err == nil {
				t.Error("suscribió")
			}
		})
	}
}

// grabado es un mensaje sellado como viajaría por la red.
func grabado(t *testing.T, id string, b byte, topico, contenido string, qos int, numero uint64) []byte {
	t.Helper()
	k, err := seguridad.Derivar(id, clave(b))
	if err != nil {
		t.Fatal(err)
	}
	m := middleware.Mensaje{Original: true, Topico: topico, QoS: qos, KID: id}
	if qos == 1 {
		m.MensajeID = "id1"
	}
	m.Payload, err = k.Cifrar(seguridad.Ida, seguridad.Cabecera{Tipo: seguridad.TipoMensaje, Topico: topico, QoS: qos,
		Original: true, MensajeID: m.MensajeID}, numero, []byte(contenido))
	if err != nil {
		t.Fatal(err)
	}
	j, _ := json.Marshal(m)
	return j
}

func postHTTP(t *testing.T, s *servidor.Servidor, topico string, cuerpo []byte) int {
	t.Helper()
	r, err := http.Post("http://"+s.Direcciones(servidor.ProtocoloHTTP)[0].String()+"/sensorwave?topico="+url.QueryEscape(topico), "application/json", bytes.NewReader(cuerpo))
	if err != nil {
		t.Fatal(err)
	}
	r.Body.Close()
	return r.StatusCode
}

func postCoAP(t *testing.T, s *servidor.Servidor, topico string, cuerpo []byte) codes.Code {
	t.Helper()
	c, err := udp.Dial(s.Direcciones(servidor.ProtocoloCoAP)[0].String())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	r, err := c.Post(t.Context(), "/sensorwave", message.TextPlain, bytes.NewReader(cuerpo),
		message.Option{ID: message.URIQuery, Value: []byte("topico=" + topico)})
	if err != nil {
		t.Fatal(err)
	}
	return r.Code()
}

// Un mensaje grabado de la red no vuelve a entregarse: ni por el mismo
// protocolo, ni por otro, ni después de reiniciar el servidor. Un reenvío
// legítimo es igual, y por eso se confirma.
func TestSeguro_Repetidos(t *testing.T) {
	cfg := segura(t)
	s := iniciar(t, cfg)
	op := como(t, "valvula1", 2)
	c, err := conectar(s, servidor.ProtocoloMQTT, op)
	if err != nil {
		t.Fatal(err)
	}
	b := suscribir(t, c, topicoComando)
	numero := uint64(time.Now().UnixMicro())
	m := grabado(t, "borde", 3, topicoComando, "encender", 1, numero)
	if r := postHTTP(t, s, topicoComando, m); r != 200 {
		t.Fatal(r)
	}
	b.esperar(t, 1)
	if r := postHTTP(t, s, topicoComando, m); r != 200 {
		t.Errorf("reenvío por HTTP: %d", r)
	}
	if r := postCoAP(t, s, topicoComando, m); r != codes.Created {
		t.Errorf("reenvío por CoAP: %v", r)
	}
	if r := postHTTP(t, s, "inv1/valvula2/comando", m); r != 400 {
		t.Errorf("en otro tópico: %d", r)
	}
	b.quieto(t, "encender")
	c.Desconectar()
	cerrar(t, s)

	s = iniciar(t, cfg)
	b = suscribir(t, debeConectar(t, s, servidor.ProtocoloMQTT, op), topicoComando)
	if r := postHTTP(t, s, topicoComando, m); r != 401 {
		t.Errorf("después de reiniciar: %d", r)
	}
	b.quieto(t)
	if r := postHTTP(t, s, topicoComando, grabado(t, "borde", 3, topicoComando, "apagar", 1, numero+1)); r != 200 {
		t.Errorf("uno nuevo: %d", r)
	}
	b.esperar(t, 1)
}

// Cambiar cualquier campo a la vista invalida el mensaje.
func TestSeguro_CamposAlterados(t *testing.T) {
	s := iniciar(t, segura(t))
	b := suscribir(t, debeConectar(t, s, servidor.ProtocoloMQTT, como(t, "borde", 3)), "#")
	numero := uint64(time.Now().UnixMicro())
	const topico = "inv1/sensor1/t"
	for campo, valor := range map[string]any{
		"topico": "inv1/sensor1/x", "qos": 0, "interno": true, "original": false, "mensajeId": "id2", "kid": "borde",
	} {
		numero++
		var m map[string]any
		_ = json.Unmarshal(grabado(t, "sensor1", 1, topico, "23.5", 1, numero), &m)
		m[campo] = valor
		j, _ := json.Marshal(m)
		if r := postHTTP(t, s, m["topico"].(string), j); r != 401 {
			t.Errorf("%s: %d", campo, r)
		}
	}
	// Un mensaje del servidor para la válvula, devuelto como si fuera de ella.
	b.quieto(t)
}

// Reiniciar el servidor y el cliente con el reloj atrasado años no corta los
// comandos.
func TestSeguro_RelojAtrasado(t *testing.T) {
	cfg := segura(t)
	oBorde, oValvula := como(t, "borde", 3), como(t, "valvula1", 2)
	defer func() { contador.Ahora = time.Now }()
	for vuelta, reloj := range []func() time.Time{
		time.Now,
		func() time.Time { return time.Date(1980, 1, 1, 0, 0, 0, 0, time.UTC) },
		func() time.Time { return time.Date(1975, 1, 1, 0, 0, 0, 0, time.UTC) },
	} {
		contador.Ahora = reloj
		func() {
			s := iniciar(t, cfg)
			defer cerrar(t, s)
			for _, p := range protocolos {
				v, err := conectar(s, p, oValvula)
				if err != nil {
					t.Fatalf("vuelta %d, %v: %v", vuelta, p, err)
				}
				b := suscribir(t, v, topicoComando)
				c, err := conectar(s, p, oBorde)
				if err != nil {
					t.Fatalf("vuelta %d, %v: %v", vuelta, p, err)
				}
				if err := c.Publicar(topicoComando, "encender", middleware.ConQoS(1)); err != nil {
					t.Fatalf("vuelta %d, %v: %v", vuelta, p, err)
				}
				b.esperar(t, 1)
				c.Desconectar()
				v.Desconectar()
			}
		}()
	}
}

// FijarDispositivos: sale el quitado, siguen los demás, y una lista con error
// no cambia nada.
func TestSeguro_CambioEnCaliente(t *testing.T) {
	for _, p := range protocolos {
		t.Run(p.String(), func(t *testing.T) {
			s := iniciar(t, segura(t))
			borde := debeConectar(t, s, p, como(t, "borde", 3))
			oV := como(t, "valvula1", 2)
			b := suscribir(t, debeConectar(t, s, p, oV), topicoComando)
			bBorde := suscribir(t, borde, "inv1/#")
			publicar := func(m string, n int) {
				t.Helper()
				if err := borde.Publicar(topicoComando, m, middleware.ConQoS(1)); err != nil {
					t.Fatal(err)
				}
				bBorde.esperar(t, n)
			}
			publicar("uno", 1)
			b.esperar(t, 1)
			malo := huerta()[:1]
			malo[0].Clave = []byte("corta")
			if err := s.FijarDispositivos(malo); err == nil {
				t.Fatal("aceptó una lista con error")
			}
			publicar("dos", 2)
			b.esperar(t, 2)

			nueva := []servidor.Dispositivo{huerta()[2], {ID: "sensor2", Clave: clave(4), Publica: []string{"inv1/sensor2/#"}}}
			if err := s.FijarDispositivos(nueva); err != nil {
				t.Fatal(err)
			}
			publicar("tres", 3)
			b.quieto(t, "uno", "dos")
			if c, err := conectar(s, p, oV); err == nil {
				if err := c.Suscribir(topicoComando, func(string, []byte) {}); err == nil {
					t.Error("el quitado volvió a entrar")
				}
				c.Desconectar()
			}
			s2 := debeConectar(t, s, p, como(t, "sensor2", 4))
			if err := s2.Publicar("inv1/sensor2/t", "20", middleware.ConQoS(1)); err != nil {
				t.Errorf("el nuevo no puede publicar: %v", err)
			}
			bBorde.esperar(t, 4)
		})
	}
	s := iniciar(t, servidor.Config{})
	if err := s.FijarDispositivos(huerta()); !errors.Is(err, servidor.ErrSinSeguridad) {
		t.Errorf("sin seguridad: %v", err)
	}
}

func TestSeguro_ErroresDeConfiguracion(t *testing.T) {
	d := func(x ...servidor.Dispositivo) []servidor.Dispositivo { return x }
	ruta := filepath.Join(t.TempDir(), "n")
	for nombre, cfg := range map[string]servidor.Config{
		"sin archivo":      {Dispositivos: huerta()},
		"archivo sin nada": {ArchivoContadores: ruta},
		"ID repetido":      {ArchivoContadores: ruta, Dispositivos: d(servidor.Dispositivo{ID: "a", Clave: clave(1)}, servidor.Dispositivo{ID: "a", Clave: clave(2)})},
		"clave repetida":   {ArchivoContadores: ruta, Dispositivos: d(servidor.Dispositivo{ID: "a", Clave: clave(1)}, servidor.Dispositivo{ID: "b", Clave: clave(1)})},
		"clave corta":      {ArchivoContadores: ruta, Dispositivos: d(servidor.Dispositivo{ID: "a", Clave: clave(1)[1:]})},
		"ID inválido":      {ArchivoContadores: ruta, Dispositivos: d(servidor.Dispositivo{ID: "a/b", Clave: clave(1)})},
		"permiso inválido": {ArchivoContadores: ruta, Dispositivos: d(servidor.Dispositivo{ID: "a", Clave: clave(1), Publica: []string{"a/#/b"}})},
		"permiso control":  {ArchivoContadores: ruta, Dispositivos: d(servidor.Dispositivo{ID: "a", Clave: clave(1), Suscribe: []string{"swctl/#"}})},
	} {
		cfg.HTTP = []servidor.Escucha{{Direccion: "127.0.0.1:0"}}
		if _, err := servidor.Nuevo(cfg); err == nil {
			t.Errorf("%s: sin error", nombre)
		} else if strings.Contains(err.Error(), string(clave(1))) {
			t.Errorf("%s: el error muestra la clave", nombre)
		}
	}
	// Después de un error el archivo queda libre, y una lista vacía rechaza a todos.
	s := iniciar(t, servidor.Config{ArchivoContadores: ruta, Dispositivos: []servidor.Dispositivo{}})
	if c, err := conectar(s, servidor.ProtocoloMQTT); err == nil {
		c.Desconectar()
		t.Error("una lista vacía aceptó a un visitante")
	}
}

// Cada suscriptor MQTT recibe su propia versión, también cuando el largo del
// paquete pasa de 127 a 128 bytes (un byte más de encabezado) y para mensajes
// de varios bloques CoAP.
func TestSeguro_VariosSuscriptoresYTamanos(t *testing.T) {
	cfg := segura(t)
	for i := range 5 {
		cfg.Dispositivos = append(cfg.Dispositivos, servidor.Dispositivo{ID: fmt.Sprint("v", i), Clave: clave(byte(10 + i)), Suscribe: []string{"t"}})
	}
	s := iniciar(t, cfg)
	var buzones []*buzon
	for i := range 5 {
		buzones = append(buzones, suscribir(t, debeConectar(t, s, protocolos[[]int{0, 0, 0, 1, 2}[i]], como(t, fmt.Sprint("v", i), byte(10+i))), "t"))
	}
	borde := debeConectar(t, s, servidor.ProtocoloMQTT, como(t, "borde", 3))
	var esperado []string
	tamanos := []int{0, 663, 5000, 65536}
	for n := 1; n < 70; n += 3 {
		tamanos = append(tamanos, n)
	}
	for _, n := range tamanos {
		m := strings.Repeat("x", n)
		if err := borde.Publicar("t", m, middleware.ConQoS(1)); err != nil {
			t.Fatalf("%d bytes: %v", n, err)
		}
		esperado = append(esperado, m)
		for i, b := range buzones {
			if l := b.esperar(t, len(esperado)); l[len(l)-1] != m {
				t.Fatalf("suscriptor %d, %d bytes: distinto", i, n)
			}
		}
	}
	if err := borde.Publicar("t", strings.Repeat("x", 65537)); err == nil {
		t.Error("aceptó más de 64 KB")
	}
}

// espia deja pasar el tráfico y lo guarda. cortar corta las conexiones.
type espia struct {
	l    net.Listener
	mu   sync.Mutex
	red  bytes.Buffer
	cons []net.Conn
}

func nuevoEspia(t *testing.T, destino string) *espia {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	e := &espia{l: l}
	copiar := func(a, b net.Conn) {
		defer a.Close()
		defer b.Close()
		buf := make([]byte, 4096)
		for {
			n, err := b.Read(buf)
			e.mu.Lock()
			e.red.Write(buf[:n])
			e.mu.Unlock()
			if err != nil {
				return
			}
			if _, err := a.Write(buf[:n]); err != nil {
				return
			}
		}
	}
	go func() {
		for {
			a, err := l.Accept()
			if err != nil {
				return
			}
			b, err := net.Dial("tcp", destino)
			if err != nil {
				a.Close()
				continue
			}
			e.mu.Lock()
			e.cons = append(e.cons, a, b)
			e.mu.Unlock()
			go copiar(a, b)
			go copiar(b, a)
		}
	}()
	t.Cleanup(func() { l.Close(); e.cortar() })
	return e
}

func (e *espia) cortar() {
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, c := range e.cons {
		c.Close()
	}
	e.cons = nil
}

// En la red no aparecen la clave ni el contenido.
func TestSeguro_RedEscuchada(t *testing.T) {
	const secreto = "encender-la-bomba"
	for _, con := range []bool{false, true} {
		for _, p := range protocolos[:2] {
			cfg := servidor.Config{}
			var oV, oB []middleware.ConectarOpcion
			if con {
				cfg = segura(t)
				oV, oB = []middleware.ConectarOpcion{como(t, "valvula1", 2)}, []middleware.ConectarOpcion{como(t, "borde", 3)}
			}
			s := iniciar(t, cfg)
			e := nuevoEspia(t, s.Direcciones(p)[0].String())
			v, err := conectarA(e.l.Addr().String(), p, oV...)
			if err != nil {
				t.Fatal(err)
			}
			b := suscribir(t, v, topicoComando)
			c, err := conectarA(e.l.Addr().String(), p, oB...)
			if err != nil {
				t.Fatal(err)
			}
			if err := c.Publicar(topicoComando, secreto, middleware.ConQoS(1)); err != nil {
				t.Fatal(err)
			}
			b.esperar(t, 1)
			c.Desconectar()
			v.Desconectar()
			e.mu.Lock()
			red := e.red.String()
			e.mu.Unlock()
			visto := strings.Contains(red, secreto) || strings.Contains(red, base64.StdEncoding.EncodeToString([]byte(secreto)))
			if visto == con {
				t.Errorf("%v con seguridad=%v: contenido a la vista=%v", p, con, visto)
			}
			for _, k := range [][]byte{clave(2), clave(3)} {
				if strings.Contains(red, string(k)) || strings.Contains(red, base64.StdEncoding.EncodeToString(k)) ||
					strings.Contains(red, base64.RawURLEncoding.EncodeToString(k)) {
					t.Errorf("%v: la clave está a la vista", p)
				}
			}
		}
	}
}

// Cada reconexión MQTT necesita una credencial nueva; las grabadas no sirven.
func TestSeguro_ReconexionesMQTT(t *testing.T) {
	s := iniciar(t, segura(t))
	e := nuevoEspia(t, s.Direcciones(servidor.ProtocoloMQTT)[0].String())
	v, err := conectarA(e.l.Addr().String(), servidor.ProtocoloMQTT, como(t, "valvula1", 2))
	if err != nil {
		t.Fatal(err)
	}
	defer v.Desconectar()
	b := suscribir(t, v, topicoComando)
	borde := debeConectar(t, s, servidor.ProtocoloMQTT, como(t, "borde", 3))
	for i := range 4 {
		e.cortar()
		llego := false
		for fin := time.Now().Add(8 * time.Second); !llego && time.Now().Before(fin); {
			antes := len(b.lista())
			if err := borde.Publicar(topicoComando, "encender", middleware.ConQoS(1)); err != nil {
				t.Fatal(err)
			}
			time.Sleep(100 * time.Millisecond)
			llego = len(b.lista()) > antes
		}
		if !llego {
			t.Fatalf("no volvió después del corte %d", i+1)
		}
	}
}

// pahoCrudo se conecta con un paho común y la credencial que se indique.
func pahoCrudo(t *testing.T, s *servidor.Servidor, id string, b byte, clienteID string, cambiar func(*mqtt.ClientOptions)) (mqtt.Client, error) {
	t.Helper()
	k, err := seguridad.Derivar(id, clave(b))
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(time.Millisecond)
	cred, _ := k.Credencial(seguridad.Cabecera{Tipo: seguridad.TipoConectar, MensajeID: clienteID}, uint64(time.Now().UnixMicro()))
	o := mqtt.NewClientOptions().AddBroker("tcp://" + s.Direcciones(servidor.ProtocoloMQTT)[0].String()).SetClientID(clienteID).
		SetUsername(id).SetPassword(middleware.EsquemaSeguridad + " " + cred).SetAutoReconnect(false).SetProtocolVersion(4)
	if cambiar != nil {
		cambiar(o)
	}
	c := mqtt.NewClient(o)
	tk := c.Connect()
	tk.WaitTimeout(3 * time.Second)
	if tk.Error() == nil {
		t.Cleanup(func() { c.Disconnect(0) })
	}
	return c, tk.Error()
}

func TestSeguro_ParticularidadesMQTT(t *testing.T) {
	s := iniciar(t, segura(t))
	valvula, err := pahoCrudo(t, s, "valvula1", 2, "esp32", nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Run("ClientID de otro", func(t *testing.T) {
		if _, err := pahoCrudo(t, s, "sensor1", 1, "esp32", nil); err != nil {
			t.Fatal(err)
		}
		time.Sleep(200 * time.Millisecond)
		if !valvula.IsConnectionOpen() {
			t.Error("sensor1 desplazó a valvula1 con su ClientID")
		}
	})
	t.Run("credencial usada con otro ClientID", func(t *testing.T) {
		if _, err := pahoCrudo(t, s, "sensor1", 1, "x", func(o *mqtt.ClientOptions) { o.SetClientID("y") }); err == nil {
			t.Error("se conectó")
		}
	})
	t.Run("última voluntad", func(t *testing.T) {
		if _, err := pahoCrudo(t, s, "sensor1", 1, "w", func(o *mqtt.ClientOptions) { o.SetWill(topicoComando, "encender", 1, false) }); err == nil {
			t.Error("se aceptó un mensaje que se publicaría sin control")
		}
	})
	t.Run("mensaje de otro en la conexión propia", func(t *testing.T) {
		b := suscribir(t, debeConectar(t, s, servidor.ProtocoloHTTP, como(t, "borde", 3)), "#")
		c, err := pahoCrudo(t, s, "sensor1", 1, "z", nil)
		if err != nil {
			t.Fatal(err)
		}
		c.Publish(topicoComando, 0, false, grabado(t, "borde", 3, topicoComando, "encender", 0, uint64(time.Now().Add(time.Hour).UnixMicro())))
		b.quieto(t)
	})
	t.Run("retenido", func(t *testing.T) {
		c, err := pahoCrudo(t, s, "borde", 3, "r", nil)
		if err != nil {
			t.Fatal(err)
		}
		m := grabado(t, "borde", 3, topicoComando, "encender", 0, uint64(time.Now().Add(2*time.Hour).UnixMicro()))
		c.Publish(topicoComando, 1, true, m).WaitTimeout(time.Second)
		c.Publish(topicoComando, 1, true, m).WaitTimeout(time.Second) // repetido
		suscribir(t, debeConectar(t, s, servidor.ProtocoloMQTT, como(t, "valvula1", 2)), topicoComando).quieto(t)
	})
}

// Dos suscripciones del mismo cliente que alcanzan el mismo mensaje.
func TestSeguro_FiltrosSuperpuestos(t *testing.T) {
	s := iniciar(t, segura(t))
	for _, p := range protocolos {
		c := debeConectar(t, s, p, como(t, "borde", 3))
		a, b := suscribir(t, c, "x/#"), suscribir(t, c, "x/+")
		if err := c.Publicar("x/1", "hola", middleware.ConQoS(1)); err != nil {
			t.Fatal(err)
		}
		a.esperar(t, 1)
		b.esperar(t, 1)
		a.quieto(t, "hola")
		b.quieto(t, "hola")
	}
}

// Un servidor falso manda «encender» sin sello, sellado con otra clave, y un
// mensaje de ida devuelto. La válvula no se mueve.
func TestSeguro_ServidorFalso(t *testing.T) {
	malos := func(t *testing.T) [][]byte {
		sin, _ := json.Marshal(middleware.Mensaje{Topico: topicoComando, Payload: []byte("encender")})
		conKID, _ := json.Marshal(middleware.Mensaje{Topico: topicoComando, Payload: []byte("encender con un payload de más de 28 bytes"), KID: "valvula1"})
		return [][]byte{sin, conKID, grabado(t, "valvula1", 9, topicoComando, "encender", 0, 1<<52), grabado(t, "valvula1", 2, topicoComando, "encender", 0, 1<<52)}
	}
	t.Run("MQTT", func(t *testing.T) {
		b := mochi.New(&mochi.Options{InlineClient: true})
		_ = b.AddHook(new(auth.AllowHook), nil)
		l := listeners.NewTCP(listeners.Config{ID: "f", Address: "127.0.0.1:0"})
		if err := b.AddListener(l); err != nil {
			t.Fatal(err)
		}
		go b.Serve()
		defer b.Close()
		v, err := conectarA(l.Address(), servidor.ProtocoloMQTT, como(t, "valvula1", 2))
		if err != nil {
			t.Fatal(err)
		}
		defer v.Desconectar()
		buz := suscribir(t, v, topicoComando)
		for _, m := range malos(t) {
			_ = b.Publish(topicoComando, m, false, 1)
		}
		buz.quieto(t)
	})
	t.Run("HTTP", func(t *testing.T) {
		acks := 0
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodGet {
				acks++
				return
			}
			fmt.Fprint(w, "data: {\"clienteID\":\"1\"}\n\n")
			for _, m := range malos(t) {
				fmt.Fprintf(w, "data: %s\n\n", m)
			}
			w.(http.Flusher).Flush()
			<-r.Context().Done()
		}))
		defer srv.Close()
		v, err := conectarA(srv.Listener.Addr().String(), servidor.ProtocoloHTTP, como(t, "valvula1", 2))
		if err != nil {
			t.Fatal(err)
		}
		buz := suscribir(t, v, topicoComando)
		buz.quieto(t)
		v.Desconectar()
		srv.CloseClientConnections()
	})
	t.Run("CoAP", func(t *testing.T) {
		r := mux.NewRouter()
		_ = r.Handle("/sensorwave", mux.HandlerFunc(func(w mux.ResponseWriter, r *mux.Message) {
			cc, tk := w.Conn(), append([]byte(nil), r.Token()...)
			for i, cuerpo := range append([][]byte{[]byte(`{"interno":true}`)}, malos(t)...) {
				m := cc.AcquireMessage(cc.Context())
				m.SetCode(codes.Content)
				m.SetToken(tk)
				m.SetObserve(uint32(i + 2))
				m.SetBody(bytes.NewReader(cuerpo))
				_ = cc.WriteMessage(m)
				cc.ReleaseMessage(m)
			}
		}))
		l, err := coapNet.NewListenUDP("udp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		srv := udp.NewServer(options.WithMux(r))
		go srv.Serve(l)
		defer srv.Stop()
		v, err := conectarA(l.LocalAddr().String(), servidor.ProtocoloCoAP, como(t, "valvula1", 2))
		if err != nil {
			t.Fatal(err)
		}
		defer v.Desconectar()
		suscribir(t, v, topicoComando).quieto(t)
	})
}

// Límite conocido: las confirmaciones no están selladas. Un intermediario
// descarta «encender» y responde «recibido». Se nota si la orden espera el
// estado de la válvula, y la orden lleva un identificador que la válvula repite.
func TestSeguro_ConfirmacionFalsaSeNotaConElEstado(t *testing.T) {
	s := iniciar(t, segura(t))
	real := "http://" + s.Direcciones(servidor.ProtocoloHTTP)[0].String()
	falso := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var m middleware.Mensaje
		_ = json.NewDecoder(r.Body).Decode(&m)
		fmt.Fprintf(w, `{"ack":"ok","mensajeId":%q}`, m.MensajeID)
	}))
	defer falso.Close()
	oBorde := como(t, "borde", 3)
	estado := make(chan string, 10)
	escucha := debeConectar(t, s, servidor.ProtocoloMQTT, oBorde)
	if err := escucha.Suscribir("inv1/valvula1/estado", func(_ string, m []byte) { estado <- string(m) }); err != nil {
		t.Fatal(err)
	}
	// La válvula responde con el identificador de la orden que recibió.
	valvula := debeConectar(t, s, servidor.ProtocoloMQTT, como(t, "valvula1", 2))
	if err := valvula.Suscribir(topicoComando, func(_ string, m []byte) {
		_ = valvula.Publicar("inv1/valvula1/estado", strings.Replace(string(m), "encender", "abierta", 1), middleware.ConQoS(1))
	}); err != nil {
		t.Fatal(err)
	}
	ordenar := func(donde, orden string) error {
		c, err := conectarA(strings.TrimPrefix(donde, "http://"), servidor.ProtocoloHTTP, oBorde)
		if err != nil {
			t.Fatal(err)
		}
		defer c.Desconectar()
		if err := c.Publicar(topicoComando, orden+" encender", middleware.ConQoS(1)); err != nil {
			t.Fatalf("la confirmación falsa se tenía que creer: %v", err)
		}
		plazo := time.After(700 * time.Millisecond)
		for {
			select {
			case e := <-estado:
				if e == orden+" abierta" {
					return nil
				}
			case <-plazo:
				return errors.New("la válvula no confirmó")
			}
		}
	}
	if err := ordenar(real, "o1"); err != nil {
		t.Fatal(err)
	}
	// Un «abierta» verdadero de una orden anterior, retenido y entregado ahora.
	if r := postHTTP(t, s, "inv1/valvula1/estado", grabado(t, "valvula1", 2, "inv1/valvula1/estado", "o1 abierta", 1, uint64(time.Now().Add(time.Hour).UnixMicro()))); r != 200 {
		t.Fatal(r)
	}
	if err := ordenar(falso.URL, "o2"); err == nil {
		t.Error("no se notó que la orden no llegó")
	}
}

// La lista cambia mientras los clientes entran, publican y salen.
func TestSeguro_CambiosConcurrentes(t *testing.T) {
	s := iniciar(t, segura(t))
	fin := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; ; i++ {
			select {
			case <-fin:
				return
			default:
			}
			l := huerta()
			if i%2 == 1 {
				l = l[2:]
			}
			if err := s.FijarDispositivos(l); err != nil {
				t.Error(err)
			}
			time.Sleep(3 * time.Millisecond)
		}
	}()
	borde := debeConectar(t, s, servidor.ProtocoloMQTT, como(t, "borde", 3))
	b := suscribir(t, borde, "inv1/#")
	for _, p := range protocolos {
		o := como(t, "valvula1", 2)
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 25 {
				if c, err := conectar(s, p, o); err == nil {
					_ = c.Suscribir(topicoComando, func(string, []byte) {})
					_ = c.Publicar("inv1/valvula1/estado", "x")
					c.Desconectar()
				}
			}
		}()
	}
	for range 100 {
		if err := borde.Publicar(topicoComando, "x", middleware.ConQoS(1)); err != nil {
			t.Error(err)
		}
	}
	time.Sleep(time.Second)
	close(fin)
	wg.Wait()
	b.esperar(t, 100) // el borde no se vio afectado
}

// Nadie puede dar de baja la suscripción de otro, aunque vea su identificador
// en la red.
func TestSeguro_BajaAjena(t *testing.T) {
	s := iniciar(t, segura(t))
	base := "http://" + s.Direcciones(servidor.ProtocoloHTTP)[0].String() + "/sensorwave?topico=" + url.QueryEscape(topicoComando)
	credencial := func(id string, b byte, tipo seguridad.Tipo, clienteID string) string {
		k, _ := seguridad.Derivar(id, clave(b))
		time.Sleep(time.Millisecond)
		c, _ := k.Credencial(seguridad.Cabecera{Tipo: tipo, Topico: topicoComando, MensajeID: clienteID}, uint64(time.Now().UnixMicro()))
		return middleware.EsquemaSeguridad + " " + id + " " + c
	}
	pedir := func(metodo, u, autorizacion string) *http.Response {
		req, _ := http.NewRequest(metodo, u, nil)
		if autorizacion != "" {
			req.Header.Set("Authorization", autorizacion)
		}
		r, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { r.Body.Close() })
		return r
	}
	alta := credencial("valvula1", 2, seguridad.TipoSuscribir, "")
	r := pedir("GET", base, alta)
	var linea struct{ ClienteID string }
	buf := make([]byte, 200)
	n, _ := r.Body.Read(buf)
	if err := json.Unmarshal(bytes.TrimPrefix(bytes.TrimSpace(buf[:n]), []byte("data: ")), &linea); err != nil {
		t.Fatal(err)
	}
	u := base + "&clienteID=" + linea.ClienteID
	for nombre, x := range map[string]struct {
		autorizacion string
		codigo       int
	}{
		"sin credencial":       {"", 401},
		"la del alta":          {alta, 401},
		"la de otro":           {credencial("borde", 3, seguridad.TipoDesuscribir, linea.ClienteID), 404},
		"para otro clienteID":  {credencial("valvula1", 2, seguridad.TipoDesuscribir, "x"), 401},
		"una alta como baja":   {credencial("valvula1", 2, seguridad.TipoSuscribir, linea.ClienteID), 401},
		"credencial sin forma": {middleware.EsquemaSeguridad + " valvula1", 401},
	} {
		if r := pedir("DELETE", u, x.autorizacion); r.StatusCode != x.codigo {
			t.Errorf("%s: %d; se esperaba %d", nombre, r.StatusCode, x.codigo)
		}
	}
	if r := pedir("GET", base, alta); r.StatusCode != 401 {
		t.Errorf("alta con una credencial grabada: %d", r.StatusCode)
	}
	if r := pedir("DELETE", u, credencial("valvula1", 2, seguridad.TipoDesuscribir, linea.ClienteID)); r.StatusCode != 200 {
		t.Errorf("la propia: %d", r.StatusCode)
	}
}

func TestSeguro_QuitadoSeDesconectaDeMQTT(t *testing.T) {
	s := iniciar(t, segura(t))
	sale, err := pahoCrudo(t, s, "valvula1", 2, "v", nil)
	if err != nil {
		t.Fatal(err)
	}
	sigue, err := pahoCrudo(t, s, "borde", 3, "b", nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.FijarDispositivos(huerta()[2:]); err != nil {
		t.Fatal(err)
	}
	for fin := time.Now().Add(3 * time.Second); sale.IsConnectionOpen(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(fin) {
			t.Fatal("sigue conectado")
		}
	}
	if !sigue.IsConnectionOpen() {
		t.Error("se desconectó uno que seguía en la lista")
	}
}

func TestSeguro_BajaCoAPSinCredencial(t *testing.T) {
	s := iniciar(t, segura(t))
	c, err := udp.Dial(s.Direcciones(servidor.ProtocoloCoAP)[0].String())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	k, _ := seguridad.Derivar("valvula1", clave(2))
	cred, _ := k.Credencial(seguridad.Cabecera{Tipo: seguridad.TipoSuscribir, Topico: topicoComando}, uint64(time.Now().UnixMicro()))
	opcion := func(s string) message.Option { return message.Option{ID: message.URIQuery, Value: []byte(s)} }
	alta := []message.Option{opcion("topico=" + topicoComando), opcion("kid=valvula1"), opcion("sello=" + cred)}
	o, err := c.Observe(t.Context(), "/sensorwave", func(*pool.Message) {}, alta...)
	if err != nil {
		t.Fatal(err)
	}
	if err := o.Cancel(t.Context(), alta...); err == nil || !strings.Contains(err.Error(), "Unauthorized") {
		t.Errorf("baja con la credencial del alta: %v", err)
	}
	if _, err := c.Observe(t.Context(), "/sensorwave", func(*pool.Message) {}, alta...); err == nil {
		t.Error("alta con una credencial grabada")
	}
}
