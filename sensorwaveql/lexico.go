// Package sensorwaveql implementa SensorWaveQL, el lenguaje de consulta y
// administración de SensorWave: el analizador, la ejecución sobre un
// GestorBorde o un GestorDespachador y un handler HTTP (POST /api/ql).
//
// La gramática está en sensorwave-shell/docs/paper_semantica.md §3.2. Cada
// sentencia se traduce a los mismos métodos de los gestores que usa la API
// REST, de modo que SensorWaveQL y REST son dos accesos al mismo conjunto de
// operaciones.
package sensorwaveql

import (
	"fmt"
	"strings"
	"unicode"
)

// Posicion indica línea y columna (desde 1) de un token en el texto.
type Posicion struct {
	Linea   int `json:"linea"`
	Columna int `json:"columna"`
}

func (p Posicion) String() string {
	return fmt.Sprintf("línea %d, columna %d", p.Linea, p.Columna)
}

type claseToken int

const (
	tokenFin     claseToken = iota
	tokenPalabra            // palabra clave, identificador, path, número, duración, tiempo sin comillas
	tokenCadena             // texto entre comillas simples o dobles
	tokenSimbolo            // ( ) , ; = == != < > <= >=
)

type token struct {
	clase claseToken
	texto string // para cadenas, sin las comillas
	pos   Posicion
}

func (t token) String() string {
	switch t.clase {
	case tokenFin:
		return "el fin del texto"
	case tokenCadena:
		return fmt.Sprintf("'%s'", t.texto)
	default:
		return fmt.Sprintf("%q", t.texto)
	}
}

// esDelimitador indica si r corta una palabra.
func esDelimitador(r rune) bool {
	if unicode.IsSpace(r) {
		return true
	}
	return strings.ContainsRune("(),;=<>!'\"", r)
}

// ErrorSintaxis es un error de análisis con su posición.
type ErrorSintaxis struct {
	Pos     Posicion
	Mensaje string
}

func (e *ErrorSintaxis) Error() string {
	return fmt.Sprintf("%s: %s", e.Pos, e.Mensaje)
}

// tokenizar divide el texto en tokens. Los comentarios van de "--" al fin de
// la línea y solo empiezan entre tokens.
func tokenizar(texto string) ([]token, error) {
	var tokens []token
	runas := []rune(texto)
	linea, columna := 1, 1
	i := 0

	avanzar := func() rune {
		r := runas[i]
		i++
		if r == '\n' {
			linea++
			columna = 1
		} else {
			columna++
		}
		return r
	}

	for i < len(runas) {
		r := runas[i]
		pos := Posicion{linea, columna}

		switch {
		case unicode.IsSpace(r):
			avanzar()

		case r == '-' && i+1 < len(runas) && runas[i+1] == '-':
			for i < len(runas) && runas[i] != '\n' {
				avanzar()
			}

		case r == '\'' || r == '"':
			comilla := avanzar()
			var b strings.Builder
			cerrada := false
			for i < len(runas) {
				c := avanzar()
				if c == comilla {
					// Dos comillas seguidas son una comilla dentro del texto.
					if i < len(runas) && runas[i] == comilla {
						avanzar()
						b.WriteRune(comilla)
						continue
					}
					cerrada = true
					break
				}
				b.WriteRune(c)
			}
			if !cerrada {
				return nil, &ErrorSintaxis{pos, "falta cerrar las comillas"}
			}
			tokens = append(tokens, token{tokenCadena, b.String(), pos})

		case strings.ContainsRune("(),;", r):
			avanzar()
			tokens = append(tokens, token{tokenSimbolo, string(r), pos})

		case r == '=' || r == '<' || r == '>' || r == '!':
			avanzar()
			simbolo := string(r)
			if i < len(runas) && runas[i] == '=' {
				avanzar()
				simbolo += "="
			}
			if simbolo == "!" {
				return nil, &ErrorSintaxis{pos, "se esperaba '!='"}
			}
			tokens = append(tokens, token{tokenSimbolo, simbolo, pos})

		default:
			var b strings.Builder
			for i < len(runas) && !esDelimitador(runas[i]) {
				b.WriteRune(avanzar())
			}
			tokens = append(tokens, token{tokenPalabra, b.String(), pos})
		}
	}

	tokens = append(tokens, token{tokenFin, "", Posicion{linea, columna}})
	return tokens, nil
}
