package despachador

import (
	"context"
	"math"
	"reflect"
	"testing"
	"time"

	"github.com/sensorwave-dev/sensorwave/tipos"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func crearConLimites(t *testing.T, opts Opciones) *GestorDespachador {
	t.Helper()
	opts.ConfigS3 = tipos.ConfiguracionS3{Bucket: "prueba"}
	m, err := crearConOpciones(opcionesInternas{Opciones: opts, clienteS3: &s3Memoria{}, clienteBorde: &mockClienteBorde{}})
	require.NoError(t, err)
	t.Cleanup(func() { m.Cerrar() })
	return m
}

// N22: ninguna opción numérica acepta un negativo, y el error dice cuál es.
// Recorre los campos: una opción nueva sin validar hace fallar este test. Se
// revisa antes de usar S3: sin configuración, ese sería el error.
func TestOpciones_NegativoEsError(t *testing.T) {
	numericos := 0
	for _, campo := range reflect.VisibleFields(reflect.TypeOf(Opciones{})) {
		if campo.Type.Kind() != reflect.Int && campo.Type.Kind() != reflect.Int64 {
			continue
		}
		numericos++
		t.Run(campo.Name, func(t *testing.T) {
			var opts Opciones
			reflect.ValueOf(&opts).Elem().FieldByIndex(campo.Index).SetInt(-1)
			_, err := Crear(opts)
			require.ErrorContains(t, err, campo.Name)
		})
	}
	assert.GreaterOrEqual(t, numericos, 3)
}

func TestOpciones_ValoresPorDefectoYPropios(t *testing.T) {
	m := crearConLimites(t, Opciones{})
	assert.Equal(t, 250_000, m.maxPuntos)
	assert.Equal(t, 64, cap(m.lugares))
	assert.Equal(t, 5*time.Second, m.timeoutBordeEfectivo())

	m = crearConLimites(t, Opciones{MaxPuntosConsulta: 1234, MaxDescargas: 5, TimeoutBorde: time.Minute})
	assert.Equal(t, 1234, m.maxPuntos)
	assert.Equal(t, 5, cap(m.lugares))
	assert.Equal(t, time.Minute, m.timeoutBordeEfectivo())
	_ = m.Cerrar()
	assert.Error(t, m.contextoGestor().Err(), "Cerrar corta la carga del catálogo")
}

// comandoAnotado guarda la solicitud que recibiría el nodo.
type comandoAnotado struct {
	mockClienteBorde
	solicitud tipos.SolicitudControlComando
}

func (c *comandoAnotado) EjecutarComando(_ context.Context, s tipos.SolicitudControlComando) (*tipos.RespuestaControlComando, error) {
	c.solicitud = s
	return nil, context.Canceled
}

// El valor más grande que admite Go reemplaza a «sin límite»: no desborda. Un
// comando con ese plazo no puede llegar ya vencido al nodo.
func TestOpciones_ValorMaximo(t *testing.T) {
	m := crearConLimites(t, Opciones{MaxPuntosConsulta: math.MaxInt, MaxDescargas: math.MaxInt, TimeoutBorde: math.MaxInt64})
	assert.Equal(t, math.MaxInt, m.maxPuntos)
	ctx, terminar := m.iniciarConsulta(context.Background())
	defer terminar()
	require.NoError(t, contarPuntos(ctx, 1000))

	anotado := &comandoAnotado{}
	m.clienteBorde = anotado
	m.nodos["norte"] = &tipos.Nodo{NodoID: "norte"}
	_, _ = m.ejecutarComandoEnNodo(context.Background(), "norte", "", tipos.ArgumentosComando{})
	assert.Greater(t, anotado.solicitud.VenceUnixNano, time.Now().UnixNano())
}
