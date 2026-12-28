package sensorwaveql

import (
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/sensorwave-dev/sensorwave/tipos"
)

// Analizar convierte un texto en sentencias. Las sentencias se separan con
// ';' (el último es opcional) y "--" comenta hasta el fin de la línea. Un
// texto vacío no tiene sentencias.
//
// El analizador es estricto: cualquier palabra que sobre, falte o no se
// entienda es un error con su línea y columna. No ignora nada en silencio.
func Analizar(texto string) ([]Sentencia, error) {
	tokens, err := tokenizar(texto)
	if err != nil {
		return nil, err
	}
	a := &analizador{tokens: tokens}
	var sentencias []Sentencia
	for {
		for a.esSimbolo(";") {
			a.avanzar()
		}
		if a.actual().clase == tokenFin {
			return sentencias, nil
		}
		s, err := a.sentencia()
		if err != nil {
			return nil, err
		}
		sentencias = append(sentencias, s)
		if t := a.actual(); t.clase != tokenFin && !a.esSimbolo(";") {
			return nil, a.errorEn(t, "se esperaba ';' o el fin del comando y se encontró %s", t)
		}
	}
}

type analizador struct {
	tokens []token
	i      int
}

func (a *analizador) actual() token { return a.tokens[a.i] }

func (a *analizador) siguiente() token {
	if a.i+1 < len(a.tokens) {
		return a.tokens[a.i+1]
	}
	return a.tokens[len(a.tokens)-1]
}

func (a *analizador) avanzar() token {
	t := a.tokens[a.i]
	if t.clase != tokenFin {
		a.i++
	}
	return t
}

func (a *analizador) errorEn(t token, formato string, args ...any) error {
	return &ErrorSintaxis{Pos: t.pos, Mensaje: fmt.Sprintf(formato, args...)}
}

// esPalabra indica si el token actual es una de las palabras clave (sin
// distinguir mayúsculas).
func (a *analizador) esPalabra(claves ...string) bool {
	t := a.actual()
	if t.clase != tokenPalabra {
		return false
	}
	for _, c := range claves {
		if strings.EqualFold(t.texto, c) {
			return true
		}
	}
	return false
}

func (a *analizador) esSimbolo(s string) bool {
	t := a.actual()
	return t.clase == tokenSimbolo && t.texto == s
}

func (a *analizador) esperarPalabra(claves ...string) (token, error) {
	if !a.esPalabra(claves...) {
		return token{}, a.errorEn(a.actual(), "se esperaba %s y se encontró %s", strings.Join(claves, " o "), a.actual())
	}
	return a.avanzar(), nil
}

func (a *analizador) esperarSimbolo(s string) error {
	if !a.esSimbolo(s) {
		return a.errorEn(a.actual(), "se esperaba '%s' y se encontró %s", s, a.actual())
	}
	a.avanzar()
	return nil
}

// palabra lee una palabra sin comillas (un path, un id, una duración).
func (a *analizador) palabra(que string) (token, error) {
	t := a.actual()
	if t.clase != tokenPalabra {
		return token{}, a.errorEn(t, "se esperaba %s y se encontró %s", que, t)
	}
	return a.avanzar(), nil
}

// texto lee una palabra o una cadena entre comillas.
func (a *analizador) texto(que string) (token, error) {
	t := a.actual()
	if t.clase != tokenPalabra && t.clase != tokenCadena {
		return token{}, a.errorEn(t, "se esperaba %s y se encontró %s", que, t)
	}
	return a.avanzar(), nil
}

// path lee el path de una serie (sin comodines).
func (a *analizador) path() (string, error) {
	t, err := a.texto("el path de una serie")
	if err != nil {
		return "", err
	}
	if strings.ContainsAny(t.texto, "+#*{}") {
		return "", a.errorEn(t, "el path de una serie no admite comodines: %q", t.texto)
	}
	return t.texto, nil
}

// patron lee un path o un patrón con comodines MQTT.
func (a *analizador) patron(conVariables bool) (string, error) {
	t, err := a.texto("un path o un patrón (+, #)")
	if err != nil {
		return "", err
	}
	if err := tipos.ValidarPatron(t.texto); err != nil {
		return "", a.errorEn(t, "%v", err)
	}
	if !conVariables && strings.ContainsAny(t.texto, "{}") {
		return "", a.errorEn(t, "las variables {nombre} solo se usan en las reglas: use '+'")
	}
	return t.texto, nil
}

func (a *analizador) duracion() (token, error) {
	t, err := a.texto("una duración (30s, 5m, 1h, 7d)")
	if err != nil {
		return token{}, err
	}
	return t, nil
}

func (a *analizador) entero(que string) (int64, token, error) {
	t, err := a.palabra(que)
	if err != nil {
		return 0, t, err
	}
	n, err := strconv.ParseInt(t.texto, 10, 64)
	if err != nil {
		return 0, t, a.errorEn(t, "se esperaba %s y se encontró %s", que, t)
	}
	return n, t, nil
}

// valor lee un literal: true/false, un entero, un real o un texto entre
// comillas. Un texto sin comillas es un error, para no confundirlo con una
// palabra clave mal escrita.
func (a *analizador) valor() (any, error) {
	t := a.actual()
	switch t.clase {
	case tokenCadena:
		a.avanzar()
		return t.texto, nil
	case tokenPalabra:
		a.avanzar()
		if strings.EqualFold(t.texto, "true") {
			return true, nil
		}
		if strings.EqualFold(t.texto, "false") {
			return false, nil
		}
		if n, err := strconv.ParseInt(t.texto, 10, 64); err == nil {
			return n, nil
		}
		if empiezaConNumero(t.texto) {
			if f, err := strconv.ParseFloat(t.texto, 64); err == nil && !math.IsInf(f, 0) {
				return f, nil
			}
		}
		return nil, a.errorEn(t, "valor inválido %s: use un número, true, false o un texto entre comillas", t)
	default:
		return nil, a.errorEn(t, "se esperaba un valor y se encontró %s", t)
	}
}

func empiezaConNumero(s string) bool {
	s = strings.TrimPrefix(s, "-")
	return s != "" && (s[0] >= '0' && s[0] <= '9' || s[0] == '.')
}

// pares lee clave=valor separados por comas o espacios. Los valores pueden ir
// sin comillas. Se detiene cuando lo que sigue no es "palabra =".
func (a *analizador) pares(que string) (map[string]string, error) {
	resultado := make(map[string]string)
	for {
		clave, err := a.palabra(que + " (clave=valor)")
		if err != nil {
			return nil, err
		}
		if err := a.esperarSimbolo("="); err != nil {
			return nil, err
		}
		valor, err := a.texto("el valor de " + clave.texto)
		if err != nil {
			return nil, err
		}
		if _, repetida := resultado[clave.texto]; repetida {
			return nil, a.errorEn(clave, "la clave %q aparece dos veces", clave.texto)
		}
		resultado[clave.texto] = valor.texto

		if a.esSimbolo(",") {
			a.avanzar()
			continue
		}
		if a.actual().clase == tokenPalabra && a.siguiente().clase == tokenSimbolo && a.siguiente().texto == "=" {
			continue
		}
		return resultado, nil
	}
}

// ============================================================================
// SENTENCIAS
// ============================================================================

func (a *analizador) sentencia() (Sentencia, error) {
	t := a.actual()
	if t.clase != tokenPalabra {
		return nil, a.errorEn(t, "se esperaba un comando y se encontró %s", t)
	}
	b := base{t.pos}
	switch strings.ToUpper(t.texto) {
	case "CREATE":
		a.avanzar()
		switch {
		case a.esPalabra("SERIE", "SERIES"):
			a.avanzar()
			return a.crearSerie(b)
		case a.esPalabra("RULE"):
			a.avanzar()
			return a.crearRegla(b, false)
		}
		return nil, a.errorEn(a.actual(), "se esperaba SERIE o RULE después de CREATE y se encontró %s", a.actual())
	case "ALTER":
		a.avanzar()
		if _, err := a.esperarPalabra("RULE"); err != nil {
			return nil, err
		}
		return a.crearRegla(b, true)
	case "DROP":
		a.avanzar()
		switch {
		case a.esPalabra("SERIE", "SERIES"):
			a.avanzar()
			p, err := a.path()
			return &EliminarSerie{base: b, Path: p}, err
		case a.esPalabra("RULE"):
			a.avanzar()
			id, err := a.texto("el id de la regla")
			return &EliminarRegla{base: b, ID: id.texto}, err
		}
		return nil, a.errorEn(a.actual(), "se esperaba SERIE o RULE después de DROP y se encontró %s", a.actual())
	case "INSERT":
		a.avanzar()
		return a.insertar(b)
	case "SELECT":
		a.avanzar()
		return a.seleccionar(b)
	case "LIST", "SHOW":
		a.avanzar()
		return a.listar(b)
	case "DESCRIBE", "DESC":
		a.avanzar()
		if a.esPalabra("SERIE", "SERIES") && a.siguiente().clase != tokenFin && !(a.siguiente().clase == tokenSimbolo && a.siguiente().texto == ";") {
			a.avanzar()
		}
		p, err := a.path()
		return &Describir{base: b, Path: p}, err
	case "SET":
		a.avanzar()
		if _, err := a.esperarPalabra("TAGS"); err != nil {
			return nil, err
		}
		if a.esPalabra("NONE") {
			a.avanzar()
			return &FijarTags{base: b}, nil
		}
		tags, err := a.pares("un tag")
		return &FijarTags{base: b, Tags: tags}, err
	case "ENABLE", "DISABLE":
		a.avanzar()
		habilitar := strings.EqualFold(t.texto, "ENABLE")
		switch {
		case a.esPalabra("RULES"):
			a.avanzar()
			return &HabilitarMotor{base: b, Habilitar: habilitar}, nil
		case a.esPalabra("RULE"):
			a.avanzar()
			id, err := a.texto("el id de la regla")
			return &HabilitarRegla{base: b, ID: id.texto, Habilitar: habilitar}, err
		}
		return nil, a.errorEn(a.actual(), "se esperaba RULE <id> o RULES y se encontró %s", a.actual())
	case "STATUS":
		a.avanzar()
		return &Estado{base: b}, nil
	case "HELP", "?":
		a.avanzar()
		var partes []string
		for a.actual().clase == tokenPalabra || a.actual().clase == tokenCadena {
			partes = append(partes, a.avanzar().texto)
		}
		return &Ayuda{base: b, Tema: strings.Join(partes, " ")}, nil
	}
	return nil, a.errorEn(t, "comando desconocido %s (HELP muestra los comandos)", t)
}

var compresionesValores = map[string]tipos.TipoCompresion{
	"sincompresion": tipos.SinCompresionBytes, "sincompresionbytes": tipos.SinCompresionBytes,
	"none": tipos.SinCompresionBytes, "ninguna": tipos.SinCompresionBytes,
	"deltadelta": tipos.DeltaDelta, "delta_delta": tipos.DeltaDelta,
	"xor": tipos.Xor, "rle": tipos.RLE, "bits": tipos.Bits,
	"diccionario": tipos.Diccionario, "dictionary": tipos.Diccionario,
}

var compresionesBloque = map[string]tipos.TipoCompresionBloque{
	"ninguna": tipos.SinCompresionBloque, "none": tipos.SinCompresionBloque,
	"sincompresion": tipos.SinCompresionBloque, "sincompresionbloque": tipos.SinCompresionBloque,
	"lz4": tipos.LZ4, "zstd": tipos.ZSTD, "snappy": tipos.Snappy, "gzip": tipos.Gzip,
}

func (a *analizador) crearSerie(b base) (Sentencia, error) {
	p, err := a.path()
	if err != nil {
		return nil, err
	}
	serie := tipos.Serie{Path: p}
	vistas := make(map[string]bool)
	tieneTipo := false

	for a.actual().clase == tokenPalabra {
		opcion := a.actual()
		nombre := strings.ToUpper(strings.ReplaceAll(opcion.texto, "_", ""))
		if vistas[nombre] {
			return nil, a.errorEn(opcion, "la opción %s aparece dos veces", strings.ToUpper(opcion.texto))
		}
		vistas[nombre] = true
		a.avanzar()

		switch nombre {
		case "TYPE":
			t, err := a.palabra("el tipo (Boolean, Integer, Real o Text)")
			if err != nil {
				return nil, err
			}
			tipo, ok := tipos.ParsearTipoDatos(t.texto)
			if !ok {
				return nil, a.errorEn(t, "tipo de datos inválido %s: use Boolean, Integer, Real o Text", t)
			}
			serie.TipoDatos, tieneTipo = tipo, true
		case "BLOCKSIZE":
			n, t, err := a.entero("el tamaño de bloque (un entero)")
			if err != nil {
				return nil, err
			}
			if n <= 0 || n > tipos.MaxTamañoBloque {
				return nil, a.errorEn(t, "BLOCK_SIZE debe estar entre 1 y %d", tipos.MaxTamañoBloque)
			}
			serie.TamañoBloque = int(n)
		case "COMPRESSION":
			t, err := a.palabra("un algoritmo de compresión")
			if err != nil {
				return nil, err
			}
			c, ok := compresionesValores[strings.ToLower(t.texto)]
			if !ok {
				return nil, a.errorEn(t, "compresión desconocida %s: use SinCompresion, DeltaDelta, Xor, RLE, Bits o Diccionario", t)
			}
			serie.CompresionBytes = c
		case "BLOCKCOMPRESSION":
			t, err := a.palabra("una compresión de bloque")
			if err != nil {
				return nil, err
			}
			c, ok := compresionesBloque[strings.ToLower(t.texto)]
			if !ok {
				return nil, a.errorEn(t, "compresión de bloque desconocida %s: use Ninguna, LZ4, ZSTD, Snappy o Gzip", t)
			}
			serie.CompresionBloque = c
		case "TAGS":
			tags, err := a.pares("un tag")
			if err != nil {
				return nil, err
			}
			serie.Tags = tags
		case "STORAGETIME":
			t, err := a.duracion()
			if err != nil {
				return nil, err
			}
			d, err := analizarDuracion(t.texto)
			if err != nil {
				return nil, a.errorEn(t, "STORAGE_TIME: %v", err)
			}
			serie.TiempoAlmacenamiento = int64(d)
		default:
			return nil, a.errorEn(opcion, "opción desconocida %s: use TYPE, BLOCK_SIZE, COMPRESSION, BLOCK_COMPRESSION, TAGS o STORAGE_TIME", opcion)
		}
	}
	if !tieneTipo {
		return nil, a.errorEn(a.actual(), "falta TYPE: CREATE SERIE <path> TYPE <Boolean|Integer|Real|Text>")
	}
	if serie.CompresionBytes != "" {
		if err := serie.TipoDatos.ValidarCompresion(serie.CompresionBytes); err != nil {
			return nil, &ErrorSintaxis{Pos: b.pos, Mensaje: err.Error()}
		}
	}
	return &CrearSerie{base: b, Serie: serie}, nil
}

func (a *analizador) insertar(b base) (Sentencia, error) {
	if _, err := a.esperarPalabra("INTO"); err != nil {
		return nil, err
	}
	p, err := a.path()
	if err != nil {
		return nil, err
	}
	if _, err := a.esperarPalabra("VALUES"); err != nil {
		return nil, err
	}
	if err := a.esperarSimbolo("("); err != nil {
		return nil, err
	}
	primero := a.actual()
	v1, err1 := a.valorOTiempo()
	if err1 != nil {
		return nil, err1
	}
	s := &Insertar{base: b, Path: p}
	if a.esSimbolo(",") {
		a.avanzar()
		tiempo, err := analizarTiempo(primero.texto)
		if err != nil || (primero.clase != tokenPalabra && primero.clase != tokenCadena) {
			return nil, a.errorEn(primero, "tiempo inválido %s: %v", primero, err)
		}
		s.Tiempo = &tiempo
		valor, err := a.valor()
		if err != nil {
			return nil, err
		}
		s.Valor = valor
	} else {
		if v1 == nil {
			return nil, a.errorEn(primero, "valor inválido %s: use un número, true, false o un texto entre comillas", primero)
		}
		s.Valor = v1
	}
	if err := a.esperarSimbolo(")"); err != nil {
		return nil, err
	}
	return s, nil
}

// valorOTiempo lee el primer elemento de VALUES: si después viene una coma es
// un tiempo; si no, un valor. Devuelve el valor si se pudo leer como tal.
func (a *analizador) valorOTiempo() (any, error) {
	t := a.actual()
	if t.clase != tokenPalabra && t.clase != tokenCadena {
		return nil, a.errorEn(t, "se esperaba un valor y se encontró %s", t)
	}
	inicio := a.i
	v, err := a.valor()
	if err == nil {
		return v, nil
	}
	// Puede ser un tiempo (now, now-1h, una fecha): se decide al ver la coma.
	a.i = inicio + 1
	return nil, nil
}

var agregacionesSQL = map[string]tipos.TipoAgregacion{
	"AVG": tipos.AgregacionPromedio, "MAX": tipos.AgregacionMaximo, "MIN": tipos.AgregacionMinimo,
	"SUM": tipos.AgregacionSuma, "COUNT": tipos.AgregacionConteo,
}

func (a *analizador) seleccionar(b base) (Sentencia, error) {
	s := &Seleccionar{base: b}
	switch {
	case a.esPalabra("*"):
		a.avanzar()
		s.Forma = SeleccionPuntos
	case a.esPalabra("LAST"):
		a.avanzar()
		s.Forma = SeleccionUltimo
	default:
		s.Forma = SeleccionAgregacion
		for {
			t, err := a.palabra("*, LAST o una agregación (AVG, MAX, MIN, SUM, COUNT)")
			if err != nil {
				return nil, err
			}
			nombre := strings.ToUpper(t.texto)
			agregacion, ok := agregacionesSQL[nombre]
			if !ok {
				return nil, a.errorEn(t, "agregación desconocida %s: use AVG, MAX, MIN, SUM o COUNT", t)
			}
			for _, previo := range s.Nombres {
				if previo == nombre {
					return nil, a.errorEn(t, "la agregación %s aparece dos veces", nombre)
				}
			}
			s.Agregaciones = append(s.Agregaciones, agregacion)
			s.Nombres = append(s.Nombres, nombre)
			if !a.esSimbolo(",") {
				break
			}
			a.avanzar()
		}
	}

	if _, err := a.esperarPalabra("FROM"); err != nil {
		return nil, err
	}
	p, err := a.patron(false)
	if err != nil {
		return nil, err
	}
	s.Path = p

	if a.esPalabra("WHERE") {
		a.avanzar()
		for {
			if _, err := a.esperarPalabra("time"); err != nil {
				return nil, err
			}
			op := a.actual()
			operadoresTiempo := map[string]bool{">": true, ">=": true, "<": true, "<=": true, "=": true, "==": true}
			if op.clase != tokenSimbolo || !operadoresTiempo[op.texto] {
				return nil, a.errorEn(op, "se esperaba un operador de tiempo (>, >=, <, <=, =) y se encontró %s", op)
			}
			a.avanzar()
			tt, err := a.texto("un tiempo (now, now-1h, una fecha)")
			if err != nil {
				return nil, err
			}
			tiempo, err := analizarTiempo(tt.texto)
			if err != nil {
				return nil, a.errorEn(tt, "%v", err)
			}
			operador := op.texto
			if operador == "==" {
				operador = "="
			}
			s.Donde = append(s.Donde, PredicadoTiempo{Operador: operador, Tiempo: tiempo})
			if a.esPalabra("OR") {
				return nil, a.errorEn(a.actual(), "OR no está soportado en WHERE: un SELECT consulta un solo rango (use AND)")
			}
			if !a.esPalabra("AND") {
				break
			}
			a.avanzar()
		}
	}

	for a.esPalabra("GROUP", "LIMIT") {
		clausula := a.avanzar()
		if strings.EqualFold(clausula.texto, "GROUP") {
			if _, err := a.esperarPalabra("BY"); err != nil {
				return nil, err
			}
			if s.Intervalo != 0 {
				return nil, a.errorEn(clausula, "GROUP BY aparece dos veces")
			}
			t, err := a.duracion()
			if err != nil {
				return nil, err
			}
			d, err := analizarDuracion(t.texto)
			if err != nil {
				return nil, a.errorEn(t, "GROUP BY: %v", err)
			}
			s.Intervalo = d
			continue
		}
		if s.Limite != 0 {
			return nil, a.errorEn(clausula, "LIMIT aparece dos veces")
		}
		n, t, err := a.entero("el límite (un entero positivo)")
		if err != nil {
			return nil, err
		}
		if n <= 0 || n > math.MaxInt32 {
			return nil, a.errorEn(t, "LIMIT debe ser un entero positivo")
		}
		s.Limite = int(n)
	}

	switch s.Forma {
	case SeleccionPuntos:
		if s.Intervalo != 0 {
			return nil, &ErrorSintaxis{b.pos, "GROUP BY necesita agregaciones: SELECT AVG, MAX, ... FROM ... GROUP BY 1h"}
		}
	case SeleccionUltimo:
		if s.Intervalo != 0 || s.Limite != 0 {
			return nil, &ErrorSintaxis{b.pos, "SELECT LAST no admite GROUP BY ni LIMIT"}
		}
	case SeleccionAgregacion:
		if s.Limite != 0 && s.Intervalo == 0 {
			return nil, &ErrorSintaxis{b.pos, "LIMIT con agregaciones necesita GROUP BY (limita los intervalos)"}
		}
	}
	return s, nil
}

func (a *analizador) listar(b base) (Sentencia, error) {
	t := a.actual()
	switch {
	case a.esPalabra("SERIES", "SERIE"):
		a.avanzar()
		s := &ListarSeries{base: b}
		if a.actual().clase == tokenPalabra && !a.esPalabra("WHERE") || a.actual().clase == tokenCadena {
			p, err := a.patron(false)
			if err != nil {
				return nil, err
			}
			s.Patron = p
		}
		if a.esPalabra("WHERE") {
			a.avanzar()
			for {
				campo, err := a.palabra("tag:<clave> o path")
				if err != nil {
					return nil, err
				}
				if err := a.esperarSimbolo("="); err != nil {
					return nil, err
				}
				valor, err := a.texto("un valor")
				if err != nil {
					return nil, err
				}
				switch {
				case strings.EqualFold(campo.texto, "path"):
					if s.Patron != "" {
						return nil, a.errorEn(campo, "el patrón aparece dos veces")
					}
					if err := tipos.ValidarPatron(valor.texto); err != nil {
						return nil, a.errorEn(valor, "%v", err)
					}
					s.Patron = valor.texto
				case len(campo.texto) > 4 && strings.EqualFold(campo.texto[:4], "tag:"):
					if s.Tags == nil {
						s.Tags = make(map[string]string)
					}
					s.Tags[campo.texto[4:]] = valor.texto
				default:
					return nil, a.errorEn(campo, "se esperaba tag:<clave> o path y se encontró %s", campo)
				}
				if !a.esPalabra("AND") {
					break
				}
				a.avanzar()
			}
		}
		return s, nil
	case a.esPalabra("RULES"):
		a.avanzar()
		return &ListarReglas{base: b}, nil
	case a.esPalabra("NODES"):
		a.avanzar()
		return &ListarNodos{base: b}, nil
	case a.esPalabra("TAGS"):
		a.avanzar()
		return &MostrarTags{base: b}, nil
	}
	return nil, a.errorEn(t, "se esperaba SERIES, RULES, NODES o TAGS y se encontró %s", t)
}

// ============================================================================
// REGLAS
// ============================================================================

var agregacionesRegla = map[string]tipos.TipoAgregacion{
	"AVG": tipos.AgregacionPromedio, "MAX": tipos.AgregacionMaximo, "MIN": tipos.AgregacionMinimo,
	"SUM": tipos.AgregacionSuma, "COUNT": tipos.AgregacionConteo, "LAST": "",
}

var accionesRegla = map[string]bool{"LOG": true, "PUBLICAR_MQTT": true, "PUBLICAR_HTTP": true, "PUBLICAR_COAP": true}

func (a *analizador) crearRegla(b base, modificar bool) (Sentencia, error) {
	id, err := a.texto("el id de la regla")
	if err != nil {
		return nil, err
	}
	// Sin NAME, CREATE RULE usa el id como nombre y ALTER RULE conserva el
	// nombre actual (el nodo completa el nombre vacío).
	regla := tipos.Regla{ID: id.texto, Activa: true, Logica: "AND"}
	if !modificar {
		regla.Nombre = id.texto
	}

	if a.esPalabra("NAME") {
		a.avanzar()
		nombre, err := a.texto("el nombre de la regla")
		if err != nil {
			return nil, err
		}
		regla.Nombre = nombre.texto
	}

	if _, err := a.esperarPalabra("WHEN"); err != nil {
		return nil, err
	}
	if regla.Condiciones, regla.Logica, err = a.condiciones(); err != nil {
		return nil, err
	}
	if a.esPalabra("RECOVER") {
		a.avanzar()
		if _, err := a.esperarPalabra("WHEN"); err != nil {
			return nil, err
		}
		if regla.Recuperacion, regla.LogicaRecuperacion, err = a.condiciones(); err != nil {
			return nil, err
		}
	}

	if _, err := a.esperarPalabra("THEN"); err != nil {
		return nil, err
	}
	if regla.Acciones, err = a.acciones(); err != nil {
		return nil, err
	}
	for a.esPalabra("ON") {
		a.avanzar()
		evento := a.actual()
		if !a.esPalabra("RECOVER", "NODATA") {
			return nil, a.errorEn(evento, "se esperaba RECOVER o NODATA después de ON y se encontró %s", evento)
		}
		a.avanzar()
		destino := &regla.AccionesRecuperacion
		if strings.EqualFold(evento.texto, "NODATA") {
			destino = &regla.AccionesSinDatos
		}
		if *destino != nil {
			return nil, a.errorEn(evento, "ON %s aparece dos veces: use THEN para agregar otra acción", strings.ToUpper(evento.texto))
		}
		if *destino, err = a.acciones(); err != nil {
			return nil, err
		}
	}
	return &CrearRegla{base: b, Regla: regla, Modificar: modificar}, nil
}

// condiciones: condicion {AND|OR condicion}
func (a *analizador) condiciones() ([]tipos.Condicion, string, error) {
	var condiciones []tipos.Condicion
	logica := ""
	for {
		cond, err := a.condicion()
		if err != nil {
			return nil, "", err
		}
		condiciones = append(condiciones, cond)
		if !a.esPalabra("AND", "OR") {
			break
		}
		op := a.avanzar()
		if logica != "" && !strings.EqualFold(logica, op.texto) {
			return nil, "", a.errorEn(op, "no se pueden mezclar AND y OR en una regla: use dos reglas")
		}
		logica = strings.ToUpper(op.texto)
	}
	if logica == "" {
		logica = "AND"
	}
	return condiciones, logica, nil
}

// acciones: accion {THEN accion}
func (a *analizador) acciones() ([]tipos.Accion, error) {
	var acciones []tipos.Accion
	for {
		accion, err := a.accion()
		if err != nil {
			return nil, err
		}
		acciones = append(acciones, accion)
		if !a.esPalabra("THEN") {
			return acciones, nil
		}
		a.avanzar()
	}
}

// condicion: AGG(path) op valor WINDOW dur [ALL]
func (a *analizador) condicion() (tipos.Condicion, error) {
	t, err := a.palabra("una agregación (AVG, MAX, MIN, SUM, COUNT o LAST)")
	if err != nil {
		return tipos.Condicion{}, err
	}
	nombre := strings.ToUpper(t.texto)
	agregacion, ok := agregacionesRegla[nombre]
	if !ok {
		return tipos.Condicion{}, a.errorEn(t, "agregación desconocida %s: use AVG, MAX, MIN, SUM, COUNT o LAST", t)
	}
	if err := a.esperarSimbolo("("); err != nil {
		return tipos.Condicion{}, err
	}
	p, err := a.patron(true)
	if err != nil {
		return tipos.Condicion{}, err
	}
	if err := a.esperarSimbolo(")"); err != nil {
		return tipos.Condicion{}, err
	}
	op := a.actual()
	operadores := map[string]string{">": ">", ">=": ">=", "<": "<", "<=": "<=", "=": "==", "==": "==", "!=": "!="}
	operador, ok := operadores[op.texto]
	if op.clase != tokenSimbolo || !ok {
		return tipos.Condicion{}, a.errorEn(op, "se esperaba un operador (>, >=, <, <=, ==, !=) y se encontró %s", op)
	}
	a.avanzar()
	valor, err := a.valor()
	if err != nil {
		return tipos.Condicion{}, err
	}
	cond := tipos.Condicion{Path: p, Agregacion: string(agregacion), Operador: operador, Valor: valor}

	for a.esPalabra("WINDOW", "ALL") {
		clave := a.avanzar()
		if strings.EqualFold(clave.texto, "ALL") {
			if cond.AgregarSeries {
				return tipos.Condicion{}, a.errorEn(clave, "ALL aparece dos veces")
			}
			cond.AgregarSeries = true
			continue
		}
		if cond.VentanaT != "" {
			return tipos.Condicion{}, a.errorEn(clave, "WINDOW aparece dos veces")
		}
		dt, err := a.duracion()
		if err != nil {
			return tipos.Condicion{}, err
		}
		d, err := analizarDuracion(dt.texto)
		if err != nil {
			return tipos.Condicion{}, a.errorEn(dt, "WINDOW: %v", err)
		}
		cond.VentanaT = d.String()
	}
	if cond.VentanaT == "" {
		// También LAST: el motor busca el último valor dentro de la ventana.
		return tipos.Condicion{}, a.errorEn(a.actual(), "%s necesita WINDOW <duración> (por ejemplo WINDOW 5m)", nombre)
	}
	return cond, nil
}

// accion: TIPO 'destino' [WITH clave=valor,...]
func (a *analizador) accion() (tipos.Accion, error) {
	t, err := a.palabra("una acción (LOG, PUBLICAR_MQTT, PUBLICAR_HTTP o PUBLICAR_COAP)")
	if err != nil {
		return tipos.Accion{}, err
	}
	if !accionesRegla[strings.ToUpper(t.texto)] {
		return tipos.Accion{}, a.errorEn(t, "acción desconocida %s: use LOG, PUBLICAR_MQTT, PUBLICAR_HTTP o PUBLICAR_COAP", t)
	}
	destino, err := a.texto("el destino de la acción")
	if err != nil {
		return tipos.Accion{}, err
	}
	accion := tipos.Accion{Tipo: strings.ToLower(t.texto), Destino: destino.texto, Parametros: map[string]string{}}
	if a.esPalabra("WITH") {
		a.avanzar()
		// Compatibilidad con el shell anterior: WITH 'clave=valor,clave=valor'.
		if t := a.actual(); t.clase == tokenCadena && strings.Contains(t.texto, "=") {
			a.avanzar()
			params, err := paresDeTexto(t.texto)
			if err != nil {
				return tipos.Accion{}, a.errorEn(t, "%v", err)
			}
			accion.Parametros = params
			return accion, nil
		}
		params, err := a.pares("un parámetro")
		if err != nil {
			return tipos.Accion{}, err
		}
		accion.Parametros = params
	}
	return accion, nil
}

// paresDeTexto lee "clave=valor,clave=valor" de una cadena.
func paresDeTexto(texto string) (map[string]string, error) {
	resultado := make(map[string]string)
	for _, par := range strings.Split(texto, ",") {
		clave, valor, ok := strings.Cut(strings.TrimSpace(par), "=")
		clave = strings.TrimSpace(clave)
		if !ok || clave == "" {
			return nil, fmt.Errorf("parámetro inválido %q: se esperaba clave=valor", par)
		}
		resultado[clave] = strings.TrimSpace(valor)
	}
	return resultado, nil
}
