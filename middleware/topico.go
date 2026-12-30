package middleware

import (
	"errors"
	"strings"
)

// ErrTopicoInvalido indica que el tópico/fliltro no supera la validación.
var ErrTopicoInvalido = errors.New("topico invalido")

// ErrTopicoControl indica que un cliente intentó publicar en el nivel de
// control reservado (swctl/...), que solo usa el sistema.
var ErrTopicoControl = errors.New("tópico de control reservado (swctl/...)")

// PrefijoControl identifica al plano de control federado (swctl/).
// Se define en este paquete (y no se importa desde tipos) para no
// arrastrar las dependencias pesadas de tipos hacia los clientes livianos.
const PrefijoControl = "swctl/"

// NivelControl es el primer nivel reservado para el sistema. Lo usan los
// tópicos de la federación (swctl/nodos/..., swctl/despachadores/...) y las
// series internas del motor de reglas (swctl/reglas/...).
const NivelControl = "swctl"

// EsTopicoControl indica si un tópico pertenece al plano de control federado.
func EsTopicoControl(topico string) bool {
	return primerNivel(topico) == NivelControl
}

// EsNombreReservado indica si un tópico o path pertenece a un espacio que los
// comodines iniciales no alcanzan: el primer nivel empieza con '$' (MQTT 4.7.2)
// o es el nivel de control de SensorWave (swctl).
func EsNombreReservado(nombre string) bool {
	primero := primerNivel(nombre)
	return strings.HasPrefix(primero, "$") || primero == NivelControl
}

func primerNivel(nombre string) string {
	nombre = strings.TrimPrefix(nombre, "/")
	if i := strings.IndexByte(nombre, '/'); i >= 0 {
		return nombre[:i]
	}
	return nombre
}

// TieneComodines indica si algún nivel del filtro es un comodín MQTT (+ o #).
func TieneComodines(filtro string) bool {
	for _, parte := range strings.Split(filtro, "/") {
		if parte == "+" || parte == "#" {
			return true
		}
	}
	return false
}

// CoincideFiltro indica si un tópico (o path de serie) coincide con un filtro
// con la semántica de MQTT 5.0 §4.7:
//   - '+' coincide con exactamente un nivel y debe ocupar el nivel completo.
//   - '#' coincide con cero o más niveles, incluido el padre ("a/#" coincide
//     con "a"), y solo puede ser el último nivel.
//   - Un filtro que empieza con '+' o '#' no coincide con nombres reservados
//     (primer nivel que empieza con '$' o igual a swctl; ver EsNombreReservado).
//
// Un filtro mal formado (comodín parcial o '#' en el medio) no coincide con nada.
func CoincideFiltro(topico, filtro string) bool {
	if filtro == "" || topico == "" {
		return false
	}

	partesFiltro := strings.Split(filtro, "/")
	if (partesFiltro[0] == "+" || partesFiltro[0] == "#") && EsNombreReservado(topico) {
		return false
	}

	partesTopico := strings.Split(topico, "/")
	for i, parte := range partesFiltro {
		if parte == "#" {
			return i == len(partesFiltro)-1
		}
		if strings.ContainsAny(parte, "+#") && parte != "+" {
			return false
		}
		if i >= len(partesTopico) {
			return false
		}
		if parte != "+" && parte != partesTopico[i] {
			return false
		}
	}
	return len(partesTopico) == len(partesFiltro)
}

// FiltroContenido indica si todo lo que alcanza el filtro pedido también lo
// alcanza el filtro permitido. Con "inv1/+/estado" permitido, se puede pedir
// "inv1/valvula1/estado", pero no "inv1/#". Los dos deben ser válidos. Un tópico
// sin comodines está contenido si coincide.
func FiltroContenido(pedido, permitido string) bool {
	if pedido == "" || permitido == "" {
		return false
	}
	p, q := strings.Split(permitido, "/"), strings.Split(pedido, "/")
	if (p[0] == "+" || p[0] == "#") && EsNombreReservado(pedido) {
		return false
	}
	for i, nivel := range p {
		if nivel == "#" {
			return i == len(p)-1
		}
		if i >= len(q) || q[i] == "#" {
			return false
		}
		if nivel != "+" && nivel != q[i] {
			return false
		}
	}
	return len(p) == len(q)
}

// NormalizarYValidarTopico canoniza el topico y valida su formato.
//   - Quita espacios, slash inicial/final y colapsa multiples slashes.
//   - Si permitirWildcards es false, no admite + ni #.
//   - Si permitirWildcards es true, valida sintaxis MQTT: + y # como segmentos
//     completos, # solo al final.
//
// Si el topico normaliza bien, devuelve (canon, nil). Si es invalido,
// devuelve ("", ErrTopicoInvalido). Nunca devuelve canon y error a la vez.
func NormalizarYValidarTopico(topico string, permitirWildcards bool) (string, error) {
	t := strings.TrimSpace(topico)
	if t == "" {
		return "", ErrTopicoInvalido
	}

	for strings.Contains(t, "//") {
		t = strings.ReplaceAll(t, "//", "/")
	}

	t = strings.TrimPrefix(t, "/")
	t = strings.TrimSuffix(t, "/")
	if t == "" {
		return "", ErrTopicoInvalido
	}

	partes := strings.Split(t, "/")
	for i, parte := range partes {
		if parte == "" {
			return "", ErrTopicoInvalido
		}
		if strings.Contains(parte, "#") && parte != "#" {
			return "", ErrTopicoInvalido
		}
		if strings.Contains(parte, "+") && parte != "+" {
			return "", ErrTopicoInvalido
		}
		if parte == "#" {
			if !permitirWildcards || i != len(partes)-1 {
				return "", ErrTopicoInvalido
			}
			continue
		}
		if parte == "+" {
			if !permitirWildcards {
				return "", ErrTopicoInvalido
			}
			continue
		}
		if !permitirWildcards && (strings.Contains(parte, "+") || strings.Contains(parte, "#")) {
			return "", ErrTopicoInvalido
		}
	}

	return t, nil
}
