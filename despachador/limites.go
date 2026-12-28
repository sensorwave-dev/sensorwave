package despachador

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
)

const (
	// maxPuntosConsultaPorDefecto es el valor de Opciones.MaxPuntosConsulta
	// cuando es 0. Medido: el peor caso (10 series que miden en instantes
	// distintos) llega a unos 120 MB, la mitad de una máquina de 256 MB.
	maxPuntosConsultaPorDefecto = 250_000

	// maxDescargasPorDefecto es el valor de Opciones.MaxDescargas cuando es 0.
	maxDescargasPorDefecto = 64

	// maxDescargasPorConsulta reparte los lugares de la réplica: una consulta
	// de muchas series no deja esperando a las demás (58).
	maxDescargasPorConsulta = 16

	// celdasPorPunto acota la tabla del resultado (filas × series) según el
	// máximo de puntos. Series que miden en instantes distintos dan una tabla
	// casi vacía, mucho más grande que sus puntos (61).
	celdasPorPunto = 10
)

// ErrConsultaDemasiadoGrande: la consulta supera Opciones.MaxPuntosConsulta, o
// su resultado tendría demasiadas celdas o intervalos. REST y SensorWaveQL
// responden 400.
var ErrConsultaDemasiadoGrande = errors.New("consulta demasiado grande")

// errorTamaño es un ErrConsultaDemasiadoGrande con el mensaje para el usuario.
type errorTamaño struct{ mensaje string }

func (e errorTamaño) Error() string { return e.mensaje }

func (e errorTamaño) Is(objetivo error) bool { return objetivo == ErrConsultaDemasiadoGrande }

// valorOpcion aplica la convención de las opciones: 0 usa el valor por defecto
// y un negativo significa sin límite, que se representa con 0.
func valorOpcion(valor, porDefecto int) int {
	switch {
	case valor == 0:
		return porDefecto
	case valor < 0:
		return 0
	default:
		return valor
	}
}

// nuevosLugares crea un semáforo de n lugares; nil (n = 0) no limita.
func nuevosLugares(n int) chan struct{} {
	if n <= 0 {
		return nil
	}
	return make(chan struct{}, n)
}

func ocupar(ctx context.Context, lugares chan struct{}) error {
	// Con lugares libres y el contexto cancelado, select elegiría al azar.
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	if lugares == nil {
		return nil
	}
	select {
	case lugares <- struct{}{}:
		return nil
	case <-ctx.Done():
		return context.Cause(ctx)
	}
}

func liberar(lugares chan struct{}) {
	if lugares != nil {
		<-lugares
	}
}

type nodoKey struct{}

// ConNodo limita a un nodo las consultas globales que usen el contexto
// devuelto: ni se le pide nada a los demás ni se leen sus datos de S3. Con ""
// se consultan todos, que es lo que pasa sin ConNodo.
func ConNodo(ctx context.Context, nodoID string) context.Context {
	return context.WithValue(ctx, nodoKey{}, nodoID)
}

func nodoDe(ctx context.Context) string {
	nodoID, _ := ctx.Value(nodoKey{}).(string)
	return nodoID
}

type consultaKey struct{}

// consulta es el estado compartido por las goroutines de una consulta global.
// Viaja en el contexto, como los tiempos.
type consulta struct {
	cancelar  context.CancelCauseFunc
	lugares   chan struct{}
	maxPuntos int64 // 0 = sin límite
	puntos    atomic.Int64
}

// iniciarConsulta devuelve el contexto de una consulta global. Quien la inicia
// llama a la función devuelta al terminar, para cortar lo que siga en curso.
func (m *GestorDespachador) iniciarConsulta(ctx context.Context) (context.Context, func()) {
	ctx, cancelar := context.WithCancelCause(ctx)
	c := &consulta{
		cancelar:  cancelar,
		lugares:   nuevosLugares(maxDescargasPorConsulta),
		maxPuntos: int64(m.maxPuntos),
	}
	return context.WithValue(ctx, consultaKey{}, c), func() { cancelar(nil) }
}

func consultaDe(ctx context.Context) *consulta {
	c, _ := ctx.Value(consultaKey{}).(*consulta)
	return c
}

// contarPuntos suma puntos leídos. Al superar el máximo cancela la consulta:
// las descargas que faltan no empiezan y las que están en curso se cortan.
func contarPuntos(ctx context.Context, n int) error {
	c := consultaDe(ctx)
	if c == nil || c.maxPuntos == 0 || c.puntos.Add(int64(n)) <= c.maxPuntos {
		return nil
	}
	err := errorTamaño{fmt.Sprintf("la consulta supera el máximo de %d puntos: acote el rango de tiempo o elija menos series", c.maxPuntos)}
	c.cancelar(err)
	return err
}

// validarCeldas controla el tamaño del resultado antes de reservarlo.
func (m *GestorDespachador) validarCeldas(dimensiones ...int) error {
	if m.maxPuntos == 0 {
		return nil
	}
	maximo := float64(m.maxPuntos) * celdasPorPunto
	celdas := 1.0
	for _, d := range dimensiones {
		celdas *= float64(d)
	}
	if celdas > maximo {
		return errorTamaño{fmt.Sprintf("el resultado tendría %.0f celdas y el máximo es %.0f: acote el rango de tiempo o elija menos series", celdas, maximo)}
	}
	return nil
}

// conLugar ejecuta una operación contra S3 ocupando un lugar de la consulta y
// uno de la réplica (58). Primero el de la consulta: así, lo que espera por el
// tope propio no retiene lugares de todos.
func (m *GestorDespachador) conLugar(ctx context.Context, operacion func() error) error {
	var propios chan struct{}
	if c := consultaDe(ctx); c != nil {
		propios = c.lugares
	}
	if err := ocupar(ctx, propios); err != nil {
		return err
	}
	defer liberar(propios)
	if err := ocupar(ctx, m.lugares); err != nil {
		return err
	}
	defer liberar(m.lugares)
	return operacion()
}

// errBloqueIlegible: S3 respondió, pero el bloque no sirve (dañado, o ya no
// existe). Se distingue de que S3 no responda (59).
var errBloqueIlegible = errors.New("bloque ilegible")

// errorLecturaS3 dice qué no se pudo leer de una serie. Acompaña a las
// mediciones que sí se leyeron: el resultado es parcial (59).
type errorLecturaS3 struct {
	causas       []error
	sinRespuesta bool // S3 no respondió nada útil para la serie
}

func (e *errorLecturaS3) Error() string {
	const maximo = 3
	textos := make([]string, 0, maximo)
	for _, causa := range e.causas[:min(maximo, len(e.causas))] {
		textos = append(textos, causa.Error())
	}
	texto := strings.Join(textos, "; ")
	if resto := len(e.causas) - maximo; resto > 0 {
		texto += fmt.Sprintf("; y %d más", resto)
	}
	return texto
}

func (e *errorLecturaS3) Unwrap() []error { return e.causas }

// sinRespuestaS3 indica si el error es que S3 no respondió.
func sinRespuestaS3(err error) bool {
	var lectura *errorLecturaS3
	return errors.As(err, &lectura) && lectura.sinRespuesta
}
