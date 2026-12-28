package sensorwaveql

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// ExprTiempo es un instante: relativo a la hora de quien ejecuta ("now",
// "now-1h") o absoluto. La hora se toma al ejecutar, con el reloj del nodo (o
// del despachador), no con el del cliente.
type ExprTiempo struct {
	Relativo       bool
	Desplazamiento time.Duration // con Relativo: now + Desplazamiento
	Absoluto       int64         // sin Relativo: Unix nanosegundos
}

// Resolver devuelve el instante en Unix nanosegundos.
func (e ExprTiempo) Resolver(ahora time.Time) int64 {
	if e.Relativo {
		return ahora.Add(e.Desplazamiento).UnixNano()
	}
	return e.Absoluto
}

var formatosFecha = []string{
	time.RFC3339Nano,
	"2006-01-02T15:04:05",
	"2006-01-02 15:04:05",
	"2006-01-02T15:04",
	"2006-01-02 15:04",
	"2006-01-02",
}

// analizarTiempo interpreta:
//   - now, now-<duración>, now+<duración>
//   - un entero Unix: segundos si es menor que 1e12, milisegundos si es menor
//     que 1e15 y nanosegundos en otro caso
//   - una fecha ISO 8601 (2024-01-01T12:00:00Z, 2024-01-01 12:00:00,
//     2024-01-01); sin zona horaria se toma UTC
func analizarTiempo(texto string) (ExprTiempo, error) {
	t := strings.TrimSpace(texto)
	minus := strings.ToLower(t)

	if minus == "now" {
		return ExprTiempo{Relativo: true}, nil
	}
	if strings.HasPrefix(minus, "now") && len(minus) > 4 && (minus[3] == '-' || minus[3] == '+') {
		d, err := analizarDuracion(t[4:])
		if err != nil {
			return ExprTiempo{}, err
		}
		if minus[3] == '-' {
			d = -d
		}
		return ExprTiempo{Relativo: true, Desplazamiento: d}, nil
	}

	if n, err := strconv.ParseInt(t, 10, 64); err == nil {
		switch {
		case n < 0:
			return ExprTiempo{}, fmt.Errorf("tiempo negativo: %s", t)
		case n < 1e12:
			return ExprTiempo{Absoluto: n * 1e9}, nil
		case n < 1e15:
			return ExprTiempo{Absoluto: n * 1e6}, nil
		default:
			return ExprTiempo{Absoluto: n}, nil
		}
	}

	for _, formato := range formatosFecha {
		if fecha, err := time.Parse(formato, t); err == nil {
			return ExprTiempo{Absoluto: fecha.UnixNano()}, nil
		}
	}
	return ExprTiempo{}, fmt.Errorf("tiempo no reconocido %q: use now, now-1h, un número Unix o una fecha como 2024-01-31T12:00:00Z", texto)
}

var regexDuracionLarga = regexp.MustCompile(`^(\d+)([dwy])$`)

// analizarDuracion interpreta una duración positiva: las de Go (500ms, 30s,
// 5m, 1h30m) y además d (días), w (semanas) e y (años de 365 días). "m" son
// minutos.
func analizarDuracion(texto string) (time.Duration, error) {
	t := strings.ToLower(strings.TrimSpace(texto))
	if d, err := time.ParseDuration(t); err == nil {
		if d <= 0 {
			return 0, fmt.Errorf("la duración debe ser mayor que cero: %s", texto)
		}
		return d, nil
	}
	if m := regexDuracionLarga.FindStringSubmatch(t); m != nil {
		n, err := strconv.ParseInt(m[1], 10, 64)
		if err != nil || n <= 0 {
			return 0, fmt.Errorf("duración inválida: %s", texto)
		}
		dia := 24 * time.Hour
		unidad := map[string]time.Duration{"d": dia, "w": 7 * dia, "y": 365 * dia}[m[2]]
		if n > int64(1<<62)/int64(unidad) {
			return 0, fmt.Errorf("duración demasiado grande: %s", texto)
		}
		return time.Duration(n) * unidad, nil
	}
	return 0, fmt.Errorf("duración inválida %q: use, por ejemplo, 30s, 5m, 1h, 7d, 2w o 1y", texto)
}
