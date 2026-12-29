package despachador_test

import (
	"encoding/xml"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/sensorwave-dev/sensorwave/borde"
	"github.com/sensorwave-dev/sensorwave/tipos"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// servir publica el S3 en memoria por HTTP, para que lo use un nodo real.
func (m *s3Memoria) servir(t *testing.T) *tipos.ConfiguracionS3 {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		clave := strings.TrimPrefix(strings.TrimPrefix(r.URL.Path, "/prueba"), "/")
		var err error
		switch {
		case r.Method == http.MethodPut && clave != "":
			_, err = m.PutObject(r.Context(), &s3.PutObjectInput{Key: &clave, Body: r.Body})
		case r.Method == http.MethodDelete:
			_, err = m.DeleteObject(r.Context(), &s3.DeleteObjectInput{Key: &clave})
			w.WriteHeader(http.StatusNoContent)
		case r.Method == http.MethodGet && r.URL.Query().Has("list-type"):
			lista, _ := m.ListObjectsV2(r.Context(), &s3.ListObjectsV2Input{
				Prefix: aws.String(r.URL.Query().Get("prefix")), StartAfter: aws.String(r.URL.Query().Get("start-after"))})
			w.Header().Set("Content-Type", "application/xml")
			fmt.Fprint(w, `<ListBucketResult><IsTruncated>false</IsTruncated>`)
			for _, o := range lista.Contents {
				fmt.Fprint(w, `<Contents><Key>`)
				_ = xml.EscapeText(w, []byte(*o.Key))
				fmt.Fprint(w, `</Key></Contents>`)
			}
			fmt.Fprint(w, `</ListBucketResult>`)
		}
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
		}
	}))
	t.Cleanup(srv.Close)
	return &tipos.ConfiguracionS3{Endpoint: srv.URL, AccessKeyID: "prueba", SecretAccessKey: "prueba", Bucket: "prueba", Region: "auto"}
}

// Un nodo real sube sus bloques; el despachador los consulta con el nodo
// conectado y apagado. Al eliminar la serie no queda ninguno en S3 (57).
func TestListado_NodoReal(t *testing.T) {
	e := nuevoEntorno(t)
	norte, err := borde.Crear(borde.Opciones{
		NombreDB: filepath.Join(t.TempDir(), "db"), Direccion: "localhost",
		ConfigS3: e.s3.servir(t), BrokerMQTT: e.broker, IntervaloS3: time.Hour,
		IntervaloSincronizacion: time.Minute,
	})
	require.NoError(t, err)
	cerrado := false
	t.Cleanup(func() {
		if !cerrado {
			norte.Cerrar()
		}
	})
	const puntos = 500
	inicio := time.Now().Add(-48 * time.Hour).Truncate(time.Minute)
	instante := func(i int) time.Time { return inicio.Add(time.Duration(i) * time.Minute) }
	for _, path := range []string{"sensor1/humedad", "sensor2/humedad"} {
		require.NoError(t, norte.CrearSerie(tipos.Serie{Path: path, TipoDatos: tipos.Integer, TamañoBloque: 10,
			CompresionBytes: tipos.DeltaDelta, CompresionBloque: tipos.LZ4, TiempoAlmacenamiento: int64(time.Hour)}))
		for i := range puntos {
			require.NoError(t, norte.Insertar(path, instante(i).UnixNano(), int64(i)))
		}
	}
	bloques := func(serie int) (n int) {
		e.s3.mu.Lock()
		defer e.s3.mu.Unlock()
		for clave := range e.s3.datos {
			if strings.HasPrefix(clave, tipos.GenerarPrefijoS3Serie(norte.ObtenerNodoID(), serie)) {
				n++
			}
		}
		return n
	}
	serie1 := norte.Catalogo().Series["sensor1/humedad"].SerieId
	serie2 := norte.Catalogo().Series["sensor2/humedad"].SerieId
	// Son 100 bloques y cada uno se fuerza al disco: con el disco ocupado,
	// cada uno puede tardar más de medio segundo.
	require.Eventually(t, func() bool {
		norte.EjecutarCicloS3()
		return bloques(serie1) == puntos/10 && bloques(serie2) == puntos/10
	}, 90*time.Second, 50*time.Millisecond)

	d := e.iniciarDespachador(t)
	comprobar := func(t *testing.T) {
		for _, r := range [][2]int{{0, 24}, {237, 251}, {485, 499}, {0, 499}} {
			res, err := d.ConsultarRango(t.Context(), "sensor1/humedad", instante(r[0]), instante(r[1]))
			require.NoError(t, err)
			require.Len(t, res.Tiempos, r[1]-r[0]+1)
			assert.EqualValues(t, r[0], res.Valores[0][0])
			assert.EqualValues(t, r[1], res.Valores[len(res.Valores)-1][0])
		}
		ultimo, err := d.ConsultarUltimoPunto(t.Context(), "+/humedad", nil, nil)
		require.NoError(t, err)
		require.Len(t, ultimo.Valores, 2)
		assert.EqualValues(t, puntos-1, ultimo.Valores[0])
		assert.EqualValues(t, puntos-1, ultimo.Valores[1])
	}
	t.Run("conectado", comprobar)

	require.NoError(t, norte.EliminarSerie("sensor2/humedad"))
	require.Eventually(t, func() bool { return bloques(serie2) == 0 }, 20*time.Second, 50*time.Millisecond)
	assert.Equal(t, puntos/10, bloques(serie1))

	t.Run("apagado", func(t *testing.T) {
		norte.Cerrar()
		cerrado = true
		res, err := d.ConsultarUltimoPunto(t.Context(), "sensor1/humedad", nil, nil)
		require.NoError(t, err)
		require.Len(t, res.Valores, 1)
		assert.EqualValues(t, puntos-1, res.Valores[0])
	})
}
