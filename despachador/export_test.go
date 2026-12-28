package despachador

import (
	"testing"
	"time"

	"github.com/sensorwave-dev/sensorwave/tipos"
)

// Accesos para los tests externos (paquete despachador_test), que pueden
// importar sensorwaveql sin crear un ciclo.

// CrearParaPruebas crea un despachador con un S3 dado y el cliente MQTT real.
func CrearParaPruebas(s3 tipos.ClienteS3, broker string, timeoutBorde time.Duration) (*GestorDespachador, error) {
	cb, err := nuevoClienteBordeMQTT(broker)
	if err != nil {
		return nil, err
	}
	return crearConOpciones(opcionesInternas{
		Opciones:     Opciones{ConfigS3: tipos.ConfiguracionS3{Bucket: "prueba"}, TimeoutBorde: timeoutBorde},
		clienteS3:    s3,
		clienteBorde: cb,
	})
}

// RecargarNodos relee el catálogo de S3, como el ciclo de 30 segundos.
func (m *GestorDespachador) RecargarNodos() error { return m.cargarNodosDesdeS3() }

// FijarTimeoutComandoMinimo cambia el plazo mínimo de los comandos y devuelve
// una función que lo restaura.
func FijarTimeoutComandoMinimo(d time.Duration) func() {
	anterior := timeoutComandoMinimo
	timeoutComandoMinimo = d
	return func() { timeoutComandoMinimo = anterior }
}

// IDReplica devuelve el id de réplica del cliente MQTT del despachador.
func (m *GestorDespachador) IDReplica() string {
	if cb, ok := m.clienteBorde.(*clienteBordeMQTT); ok {
		return cb.idDespachador
	}
	return ""
}

// GestorParcialPruebas crea un despachador sin red con dos series, una de ellas
// con un bloque dañado en S3, y el máximo de puntos dado (0 = sin límite).
func GestorParcialPruebas(t *testing.T, maxPuntos int) *GestorDespachador {
	almacen := &s3Memoria{objetos: map[string][]byte{}}
	agregarBloque(t, almacen, 1, 1, 10, 5, 1)
	agregarBloque(t, almacen, 2, 1, 10, 5, 1)
	almacen.objetos[agregarBloque(t, almacen, 2, 2, 20, 5, 1)] = []byte{1}
	m := gestorLimites(2, almacen)
	m.maxPuntos = maxPuntos
	return m
}
