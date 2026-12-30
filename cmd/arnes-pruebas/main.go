// Arnés de pruebas de datos largos por CoAP (ver LEEME.md): levanta el middleware real
// (servidor CoAP, MQTT y HTTP), un suscriptor y un publicador MQTT de
// referencia, y una API HTTP de control para los tests de cada cliente.
// Con -go además ejecuta la matriz con el cliente CoAP de Go.
package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/sensorwave-dev/sensorwave/middleware"
	"github.com/sensorwave-dev/sensorwave/middleware/cliente_coap"
	"github.com/sensorwave-dev/sensorwave/middleware/cliente_mqtt"
	"github.com/sensorwave-dev/sensorwave/middleware/servidor"
)

var Tamanos = []int{100, 700, 1000, 1500, 4096, 16384, 49152, 65536, 65537}

// Generar el payload determinístico de n bytes (mismo algoritmo en C y Python).
func Generar(n int) []byte {
	p := make([]byte, n)
	for i := range p {
		p[i] = byte('a' + (i*31+n)%26)
	}
	return p
}

type recibido struct {
	Largo int    `json:"largo"`
	Ok    bool   `json:"ok"`
	Sha   string `json:"sha"`
}

var (
	mu        sync.Mutex
	recibidos = map[string]recibido{}
)

// nDelTopico: grandes/<cli>/<dir>/<n>/<qos>
func nDelTopico(t string) int {
	partes := strings.Split(t, "/")
	if len(partes) >= 4 {
		n, _ := strconv.Atoi(partes[3])
		return n
	}
	return -1
}

func registrar(t string, p []byte) {
	h := sha256.Sum256(p)
	ok := string(p) == string(Generar(nDelTopico(t)))
	mu.Lock()
	recibidos[t] = recibido{Largo: len(p), Ok: ok, Sha: hex.EncodeToString(h[:8])}
	mu.Unlock()
}

func esperar(t string, d time.Duration) (recibido, bool) {
	fin := time.Now().Add(d)
	for time.Now().Before(fin) {
		mu.Lock()
		r, ok := recibidos[t]
		mu.Unlock()
		if ok {
			return r, true
		}
		time.Sleep(20 * time.Millisecond)
	}
	return recibido{}, false
}

func main() {
	pCoAP := flag.String("coap", "15683", "puerto CoAP")
	pMQTT := flag.String("mqtt", "11883", "puerto MQTT")
	pHTTP := flag.String("http", "18080", "puerto HTTP del middleware")
	pCtl := flag.String("control", "18090", "puerto de la API de control")
	conGo := flag.Bool("go", false, "ejecutar la matriz con el cliente CoAP de Go y salir")
	inactividad := flag.Duration("inactividad", servidor.InactividadCoAPDefecto, "inactividad tras la que el servidor CoAP cierra una conexión")
	maxAge := flag.Duration("maxage", servidor.MaxAgeCoAPDefecto, "Max-Age de las notificaciones CoAP")
	seguro := flag.Bool("seguro", false, "exigir seguridad: el cliente a probar es el dispositivo \"prueba\" y su clave son los bytes 0 a 31")
	flag.Parse()

	var dispositivos []servidor.Dispositivo
	var archivo, temporal string
	var opRef, opCliente []middleware.ConectarOpcion
	if *seguro {
		dir, err := os.MkdirTemp("", "arnes-pruebas")
		if err != nil {
			log.Fatal(err)
		}
		temporal = dir
		// Claves fijas a propósito: son solo para probar los clientes.
		clavePrueba, claveRef := make([]byte, 32), make([]byte, 32)
		for i := range clavePrueba {
			clavePrueba[i], claveRef[i] = byte(i), byte(100+i)
		}
		archivo = filepath.Join(dir, "servidor")
		dispositivos = []servidor.Dispositivo{
			{ID: "prueba", Clave: clavePrueba, Publica: []string{"grandes/#"}, Suscribe: []string{"grandes/#"}},
			{ID: "referencia", Clave: claveRef, Publica: []string{"#"}, Suscribe: []string{"#"}},
		}
		opRef = append(opRef, middleware.ConSeguridad("referencia", claveRef, filepath.Join(dir, "referencia")))
		opCliente = append(opCliente, middleware.ConSeguridad("prueba", clavePrueba, filepath.Join(dir, "prueba")))
	}

	mw, err := servidor.Nuevo(servidor.Config{
		Dispositivos:      dispositivos,
		ArchivoContadores: archivo,
		MQTT:              []servidor.Escucha{{Direccion: ":" + *pMQTT}},
		HTTP:              []servidor.Escucha{{Direccion: ":" + *pHTTP}},
		CoAP:              []servidor.Escucha{{Direccion: ":" + *pCoAP}},
		InactividadCoAP:   *inactividad,
		MaxAgeCoAP:        *maxAge,
	})
	if err != nil {
		log.Fatalf("configuración del middleware: %v", err)
	}
	if err := mw.Iniciar(); err != nil {
		log.Fatalf("middleware: %v", err)
	}
	defer mw.Cerrar(context.Background())

	ref, err := cliente_mqtt.Conectar("127.0.0.1", *pMQTT, opRef...)
	if err != nil {
		log.Fatalf("cliente MQTT de referencia: %v", err)
	}
	if err := ref.Suscribir("grandes/#", func(t string, p []byte) { registrar(t, p) }); err != nil {
		log.Fatalf("suscripción de referencia: %v", err)
	}

	http.HandleFunc("/recibido", func(w http.ResponseWriter, r *http.Request) {
		t := r.URL.Query().Get("topico")
		ms, _ := strconv.Atoi(r.URL.Query().Get("espera_ms"))
		rec, llego := esperar(t, time.Duration(ms)*time.Millisecond)
		json.NewEncoder(w).Encode(map[string]any{"llego": llego, "largo": rec.Largo, "ok": rec.Ok})
	})
	http.HandleFunc("/publicar", func(w http.ResponseWriter, r *http.Request) {
		t := r.URL.Query().Get("topico")
		n, _ := strconv.Atoi(r.URL.Query().Get("n"))
		q, _ := strconv.Atoi(r.URL.Query().Get("qos"))
		if err := ref.Publicar(t, Generar(n), middleware.ConQoS(q)); err != nil {
			json.NewEncoder(w).Encode(map[string]any{"error": err.Error()})
			return
		}
		json.NewEncoder(w).Encode(map[string]any{"error": ""})
	})
	go http.ListenAndServe("0.0.0.0:"+*pCtl, nil)
	fmt.Println("ARNES LISTO coap=" + *pCoAP + " control=" + *pCtl)

	if *conGo {
		codigo := matrizGo(*pCoAP, ref, opCliente)
		mw.Cerrar(context.Background()) // os.Exit no ejecuta los defer
		if temporal != "" {
			os.RemoveAll(temporal)
		}
		os.Exit(codigo)
	}
	select {}
}

func linea(cli, dir string, qos, n int, estado, detalle string) {
	fmt.Printf("RESULTADO %-11s %-3s qos=%d n=%-6d %-6s %s\n", cli, dir, qos, n, estado, detalle)
}

func matrizGo(puerto string, ref *cliente_mqtt.ClienteMQTT, opciones []middleware.ConectarOpcion) int {
	c, err := cliente_coap.Conectar("127.0.0.1", puerto, opciones...)
	if err != nil {
		fmt.Println("no conecta:", err)
		return 1
	}
	var rmu sync.Mutex
	rx := map[string][]byte{}
	if err := c.Suscribir("grandes/go/rx/#", func(t string, p []byte) {
		rmu.Lock()
		rx[t] = append([]byte(nil), p...)
		rmu.Unlock()
	}); err != nil {
		fmt.Println("no suscribe:", err)
		return 1
	}
	time.Sleep(200 * time.Millisecond)
	for _, qos := range []int{0, 1} {
		for _, n := range Tamanos {
			t := fmt.Sprintf("grandes/go/tx/%d/%d", n, qos)
			err := c.Publicar(t, Generar(n), middleware.ConQoS(qos))
			switch {
			case n > 65536 && err != nil:
				linea("go", "tx", qos, n, "OK", "rechazado: "+err.Error())
			case err != nil:
				linea("go", "tx", qos, n, "FALLA", "publicar: "+err.Error())
			default:
				r, llego := esperar(t, 5*time.Second)
				switch {
				case n > 65536:
					linea("go", "tx", qos, n, "FALLA", "se aceptó un payload mayor al límite")
				case !llego:
					linea("go", "tx", qos, n, "FALLA", "no llegó al middleware")
				case !r.Ok:
					linea("go", "tx", qos, n, "FALLA", fmt.Sprintf("llegó distinto (%d B)", r.Largo))
				default:
					linea("go", "tx", qos, n, "OK", "")
				}
			}
		}
		for _, n := range Tamanos {
			if n > 65536 {
				continue
			}
			t := fmt.Sprintf("grandes/go/rx/%d/%d", n, qos)
			if err := ref.Publicar(t, Generar(n), middleware.ConQoS(qos)); err != nil {
				linea("go", "rx", qos, n, "FALLA", "referencia no publica: "+err.Error())
				continue
			}
			fin := time.Now().Add(5 * time.Second)
			var p []byte
			for time.Now().Before(fin) {
				rmu.Lock()
				p = rx[t]
				rmu.Unlock()
				if p != nil {
					break
				}
				time.Sleep(20 * time.Millisecond)
			}
			switch {
			case p == nil:
				linea("go", "rx", qos, n, "FALLA", "no llegó al cliente")
			case string(p) != string(Generar(n)):
				linea("go", "rx", qos, n, "FALLA", fmt.Sprintf("llegó distinto (%d B)", len(p)))
			default:
				linea("go", "rx", qos, n, "OK", "")
			}
		}
	}
	return 0
}
