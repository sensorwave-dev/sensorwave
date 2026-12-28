package despachador

import (
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/sensorwave-dev/sensorwave/tipos"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// N20: si un tiempo está en dos objetos de S3, vale el de mayor secuencia,
// siempre, aunque las descargas en paralelo terminen en cualquier orden. El
// bloque nuevo empieza antes que el viejo, así que ordenar por nombre daría
// el valor viejo.
func TestN20_S3GanaLaMayorSecuencia(t *testing.T) {
	serie := tipos.Serie{
		SerieId: 1, Path: "inv/temp", TipoDatos: tipos.Integer,
		CompresionBytes: tipos.DeltaDelta, CompresionBloque: tipos.SinCompresionBloque,
	}
	viejo := tipos.GenerarClaveS3Datos("nodo1", 1, 1000, 1004, 1)
	nuevo := tipos.GenerarClaveS3Datos("nodo1", 1, 999, 1059, 2)
	datos := map[string][]byte{
		viejo: crearBloqueComprimidoTest(t, []tipos.Medicion{
			{Tiempo: 1000, Valor: int64(20)}, {Tiempo: 1002, Valor: int64(20)}, {Tiempo: 1004, Valor: int64(20)},
		}, serie.TipoDatos, serie.CompresionBytes, serie.CompresionBloque),
		nuevo: crearBloqueComprimidoTest(t, []tipos.Medicion{
			{Tiempo: 999, Valor: int64(30)}, {Tiempo: 1002, Valor: int64(21)}, {Tiempo: 1059, Valor: int64(30)},
		}, serie.TipoDatos, serie.CompresionBytes, serie.CompresionBloque),
	}
	// Además, unos cuantos bloques más para que las descargas se mezclen.
	contenidos := []s3types.Object{{Key: aws.String(nuevo)}, {Key: aws.String(viejo)}}
	for i := range int64(20) {
		clave := tipos.GenerarClaveS3Datos("nodo1", 1, 2000+i, 2000+i, 10+i)
		datos[clave] = crearBloqueComprimidoTest(t, []tipos.Medicion{{Tiempo: 2000 + i, Valor: i}},
			serie.TipoDatos, serie.CompresionBytes, serie.CompresionBloque)
		contenidos = append(contenidos, s3types.Object{Key: aws.String(clave)})
	}
	m := &GestorDespachador{
		s3: &mockClienteS3{
			listObjectsOutput: &s3.ListObjectsV2Output{Contents: contenidos},
			datosPorClave:     datos,
		},
		config: tipos.ConfiguracionS3{Bucket: "test-bucket"},
	}

	for range 50 {
		mediciones, err := m.consultarDatosS3(t.Context(), tipos.Nodo{NodoID: "nodo1"}, serie, 0, 3000)
		require.NoError(t, err)
		res := m.combinarResultadosTabular(mediciones, tipos.ResultadoConsultaRango{}, "inv/temp")
		for i, tiempo := range res.Tiempos {
			if tiempo == 1002 {
				require.Equal(t, int64(21), res.Valores[i][0])
			}
		}
	}

	// LAST: dos bloques con el mismo fin; vale el de mayor secuencia.
	otro := tipos.GenerarClaveS3Datos("nodo1", 1, 1050, 1059, 3)
	for _, claves := range [][]string{{otro, nuevo}, {nuevo, otro}} {
		bloques := bloquesPorFin(claves)
		require.Len(t, bloques, 2)
		assert.Equal(t, int64(1059), bloques[0].fin)
		assert.Equal(t, otro, bloques[0].clave)
	}
}
