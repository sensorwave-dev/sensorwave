// Package contador guarda en disco los números de los mensajes cifrados, para
// que no se repitan ni se acepten dos veces después de un reinicio.
//
//   - Al enviar se reserva un tope, que se escribe antes de usar esos números.
//     Al arrancar se sigue desde el mayor entre el reloj y el tope: un equipo
//     que vuelve con la fecha atrasada no repite números.
//   - Al recibir se guarda el último número de cada clave, una vez por segundo.
//     Lo recibido en el último segundo antes de un corte se podría repetir.
//
// Los números pertenecen a una clave, identificada por su huella. Las cuentas
// de claves que ya no se usan se conservan: si la clave vuelve, los mensajes
// grabados siguen sin servir.
package contador

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/sensorwave-dev/sensorwave/middleware/internal/seguridad"
)

// reserva es cuántos números cubre cada escritura del tope.
const reserva = 1000

// intervaloGuardado es cada cuánto se guarda lo recibido, si cambió.
const intervaloGuardado = time.Second

var (
	// ErrDanado: el archivo existe pero no se puede usar. No se sigue desde
	// cero: se podrían repetir números y aceptar mensajes grabados.
	ErrDanado = errors.New("archivo de números dañado")
	// ErrEnUso: otro proceso tiene abierto el archivo.
	ErrEnUso = errors.New("el archivo de números está en uso por otro proceso")
	// ErrCerrado: el archivo ya se cerró.
	ErrCerrado = errors.New("archivo de números cerrado")
)

// Ahora es el reloj; los tests lo atrasan.
var Ahora = time.Now

type registro struct {
	Enviar  uint64 `json:"enviar"`  // tope reservado
	Recibir uint64 `json:"recibir"` // último recibido
}

type contenido struct {
	Cuentas json.RawMessage `json:"cuentas"`
	Suma    string          `json:"suma"` // SHA-256 de cuentas
}

// Archivo es un archivo de números abierto. Lo comparten todas las conexiones
// del mismo programa que usan la misma ruta.
type Archivo struct {
	ruta      string
	bloqueo   *os.File
	usos      int // protegido por muAbiertos
	fin       chan struct{}
	terminado chan struct{}
	aviso     func(formato string, args ...any)

	muEscritura sync.Mutex // una escritura por vez; se toma antes que mu
	cerrado     bool       // protegido por muEscritura

	mu        sync.Mutex
	registros map[string]registro
	cuentas   map[string]*Cuenta
	pendiente bool // hay algo recibido sin guardar
}

// Cuenta son los números de una clave.
type Cuenta struct {
	a      *Archivo
	huella string

	muEnviar sync.Mutex
	ultimo   uint64 // último entregado
	tope     uint64 // hasta acá está guardado

	ventana *seguridad.Ventana // protegida por a.mu
}

var (
	muAbiertos sync.Mutex
	abiertos   = map[string]*Archivo{}
)

// Abrir abre el archivo, o lo crea si no existe. Las advertencias se pasan a
// aviso. Cada Abrir necesita su Cerrar.
func Abrir(ruta string, aviso func(formato string, args ...any)) (*Archivo, error) {
	if ruta == "" {
		return nil, errors.New("falta la ruta del archivo de números")
	}
	completa, err := filepath.Abs(ruta)
	if err != nil {
		return nil, err
	}
	// Dos rutas al mismo lugar son el mismo archivo.
	if carpeta, err := filepath.EvalSymlinks(filepath.Dir(completa)); err == nil {
		completa = filepath.Join(carpeta, filepath.Base(completa))
	}

	muAbiertos.Lock()
	defer muAbiertos.Unlock()
	if a, ok := abiertos[completa]; ok {
		a.usos++
		return a, nil
	}
	// El bloqueo va en otro archivo: al renombrar se reemplaza el de números, y
	// un bloqueo puesto en él dejaría de servir.
	bloqueo, err := os.OpenFile(completa+".lock", os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("archivo de números: %w", err)
	}
	if err := bloquear(bloqueo); err != nil {
		_ = bloqueo.Close()
		return nil, fmt.Errorf("%w: %s", ErrEnUso, completa)
	}
	a := &Archivo{
		ruta:      completa,
		bloqueo:   bloqueo,
		usos:      1,
		fin:       make(chan struct{}),
		terminado: make(chan struct{}),
		aviso:     aviso,
		cuentas:   make(map[string]*Cuenta),
	}
	a.registros, err = leer(completa)
	if errors.Is(err, fs.ErrNotExist) {
		aviso("El archivo de números %s no existe y se crea. Si no es la primera vez que se usa, los mensajes grabados antes podrían repetirse", completa)
		a.registros = make(map[string]registro)
		err = a.guardar(nil)
	}
	if err != nil {
		_ = bloqueo.Close()
		return nil, err
	}
	abiertos[completa] = a
	go a.guardarCadaTanto()
	return a, nil
}

func leer(ruta string) (map[string]registro, error) {
	datos, err := os.ReadFile(ruta)
	if err != nil {
		return nil, fmt.Errorf("archivo de números: %w", err)
	}
	danado := func(motivo string) error {
		return fmt.Errorf("%w: %s (%s); para volver a empezar, bórrelo y dé claves nuevas a los dispositivos", ErrDanado, ruta, motivo)
	}
	var c contenido
	if err := json.Unmarshal(datos, &c); err != nil {
		return nil, danado("no es JSON válido")
	}
	if suma(c.Cuentas) != c.Suma {
		return nil, danado("la suma no coincide")
	}
	var registros map[string]registro
	if err := json.Unmarshal(c.Cuentas, &registros); err != nil || registros == nil {
		return nil, danado("cuentas inválidas")
	}
	return registros, nil
}

func suma(b []byte) string {
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}

// guardar escribe todo el archivo. cambiar, si no es nil, modifica antes los
// registros; si la escritura falla, el cambio puede quedar en el archivo o no.
func (a *Archivo) guardar(cambiar func()) error {
	a.muEscritura.Lock()
	defer a.muEscritura.Unlock()
	if a.cerrado {
		return ErrCerrado
	}
	return a.escribir(cambiar)
}

// escribir se llama con muEscritura tomado.
func (a *Archivo) escribir(cambiar func()) error {
	a.mu.Lock()
	if cambiar != nil {
		cambiar()
	}
	for huella, c := range a.cuentas {
		r := a.registros[huella]
		r.Recibir = c.ventana.Ultimo()
		a.registros[huella] = r
	}
	a.pendiente = false
	cuentas, err := json.Marshal(a.registros)
	a.mu.Unlock()
	if err == nil {
		var datos bytes.Buffer
		fmt.Fprintf(&datos, `{"cuentas":%s,"suma":"%s"}`+"\n", cuentas, suma(cuentas))
		err = reemplazar(a.ruta, datos.Bytes())
	}
	if err != nil {
		a.mu.Lock()
		a.pendiente = true
		a.mu.Unlock()
		return fmt.Errorf("archivo de números: %w", err)
	}
	return nil
}

// alEscribir, en los tests, interrumpe la escritura en cada paso.
var alEscribir = func(paso string) error { return nil }

// reemplazar cambia el contenido de un archivo sin que un corte de luz lo deje
// a medias: queda el anterior completo o el nuevo completo.
func reemplazar(ruta string, datos []byte) error {
	temporal := ruta + ".tmp"
	f, err := os.OpenFile(temporal, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	_, err = f.Write(datos)
	if err == nil {
		err = alEscribir("escrito")
	}
	if err == nil {
		err = f.Sync()
	}
	if errCierre := f.Close(); err == nil {
		err = errCierre
	}
	if err == nil {
		err = alEscribir("sincronizado")
	}
	if err == nil {
		err = os.Rename(temporal, ruta)
	}
	if err == nil {
		err = alEscribir("renombrado")
	}
	if err != nil {
		return err
	}
	return sincronizarCarpeta(filepath.Dir(ruta))
}

func (a *Archivo) guardarCadaTanto() {
	defer close(a.terminado)
	t := time.NewTicker(intervaloGuardado)
	defer t.Stop()
	fallo := false
	for {
		select {
		case <-a.fin:
			return
		case <-t.C:
		}
		a.mu.Lock()
		pendiente := a.pendiente
		a.mu.Unlock()
		if !pendiente {
			continue
		}
		err := a.guardar(nil)
		if err != nil && !fallo { // un aviso por falla, no uno por segundo
			a.aviso("Error - No se pudo guardar lo recibido: %v", err)
		}
		fallo = err != nil
	}
}

// Cerrar guarda lo pendiente y libera el archivo cuando nadie más lo usa.
func (a *Archivo) Cerrar() error {
	muAbiertos.Lock()
	defer muAbiertos.Unlock()
	if a.usos == 0 {
		return nil
	}
	if a.usos--; a.usos > 0 {
		return nil
	}
	delete(abiertos, a.ruta)
	close(a.fin)
	<-a.terminado
	a.muEscritura.Lock()
	defer a.muEscritura.Unlock()
	a.mu.Lock()
	pendiente := a.pendiente
	a.mu.Unlock()
	var err error
	if pendiente {
		err = a.escribir(nil)
	}
	a.cerrado = true
	return errors.Join(err, a.bloqueo.Close()) // cerrar libera el bloqueo
}

// Cuenta devuelve los números de una clave.
func (a *Archivo) Cuenta(huella string) *Cuenta {
	a.mu.Lock()
	defer a.mu.Unlock()
	if c, ok := a.cuentas[huella]; ok {
		return c
	}
	r := a.registros[huella]
	c := &Cuenta{a: a, huella: huella, ventana: seguridad.NuevaVentana(r.Recibir)}
	c.ultimo = r.Enviar
	if reloj := Ahora().UnixMicro(); reloj > 0 && uint64(reloj) > c.ultimo {
		c.ultimo = uint64(reloj)
	}
	a.cuentas[huella] = c
	return c
}

// Siguiente devuelve un número que nunca se usó con esta clave. Si no se puede
// guardar la reserva, devuelve error: enviar igual arriesgaría repetirlo.
func (c *Cuenta) Siguiente() (uint64, error) {
	c.muEnviar.Lock()
	defer c.muEnviar.Unlock()
	if c.ultimo >= c.tope {
		tope := c.ultimo + reserva
		err := c.a.guardar(func() {
			r := c.a.registros[c.huella]
			r.Enviar = tope
			c.a.registros[c.huella] = r
		})
		if err != nil {
			return 0, err
		}
		c.tope = tope
	}
	c.ultimo++
	return c.ultimo, nil
}

// Recibir registra un número recibido, con el sello ya verificado.
func (c *Cuenta) Recibir(n uint64) seguridad.Recepcion {
	c.a.mu.Lock()
	defer c.a.mu.Unlock()
	r := c.ventana.Recibir(n)
	if r == seguridad.Nuevo {
		c.a.pendiente = true
	}
	return r
}
