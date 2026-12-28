package despachador

import (
	"fmt"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/sensorwave-dev/sensorwave/tipos"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Listado de los bloques de una serie en S3 (57).

const dia = int64(24 * time.Hour)

// serieLarga guarda n bloques de 2 puntos, uno cada 1000 ns, desde t0. El
// valor de cada punto es el número de bloque.
func serieLarga(t *testing.T, n int, t0 int64) (*GestorDespachador, *s3Memoria) {
	t.Helper()
	almacen := &s3Memoria{objetos: map[string][]byte{}, fallaGet: map[string]error{}}
	for i := range n {
		agregarBloque(t, almacen, 1, i+1, t0+int64(i)*1000, 2, int64(i))
	}
	return gestorLimites(1, almacen), almacen
}

func consultar(t *testing.T, m *GestorDespachador, inicio, fin int64) tipos.ResultadoConsultaRango {
	t.Helper()
	res, err := m.ConsultarRango(t.Context(), "inv/s1/temp", time.Unix(0, inicio), time.Unix(0, fin))
	require.NoError(t, err)
	assert.Empty(t, res.SeriesIncompletas)
	return res
}

func TestListado_RangoSoloDesdeSuInicio(t *testing.T) {
	const t0 = 1_000_000
	m, almacen := serieLarga(t, 5000, t0)
	casos := []struct {
		nombre          string
		primero, ultimo int64 // bloques pedidos
		listados        int64
	}{
		{"reciente", 4990, 4999, 1},
		{"intermedio", 2500, 2509, 3},
		{"el más viejo", 0, 9, 5},
	}
	for _, c := range casos {
		t.Run(c.nombre, func(t *testing.T) {
			almacen.listados.Store(0)
			res := consultar(t, m, t0+c.primero*1000, t0+c.ultimo*1000+1)
			assert.Len(t, res.Tiempos, 20)
			assert.Equal(t, c.primero, res.Valores[0][0])
			assert.Equal(t, c.listados, almacen.listados.Load())
		})
	}
	t.Run("sin bloques en el rango", func(t *testing.T) {
		almacen.listados.Store(0)
		assert.Empty(t, consultar(t, m, t0+6_000_000, t0+7_000_000).Tiempos)
		assert.EqualValues(t, 1, almacen.listados.Load())
	})
}

func TestListado_BordesYBloquesLargos(t *testing.T) {
	m, almacen := serieLarga(t, 10, 1000)
	almacen.pagina = 2 // cortes de página en el medio
	// El rango empieza en el último punto de un bloque y termina en el primero de otro.
	assert.Equal(t, []int64{3001, 4000, 4001, 5000}, consultar(t, m, 3001, 5000).Tiempos)
	// Un solo instante.
	assert.Equal(t, []int64{4001}, consultar(t, m, 4001, 4001).Tiempos)
	// Un bloque atrasado que empieza mucho antes del rango y termina adentro.
	agregarBloque(t, almacen, 1, 20, 100, 4500, 99) // 100 a 4599
	res := consultar(t, m, 4500, 5000)
	assert.Len(t, res.Tiempos, 101)
	assert.EqualValues(t, 99, res.Valores[0][0])
	// Y otro que contiene al rango entero.
	agregarBloque(t, almacen, 1, 21, 50, 9000, 77)
	res = consultar(t, m, 4500, 4502)
	assert.Equal(t, [][]any{{int64(77)}, {int64(77)}, {int64(77)}}, res.Valores)
}

func TestListado_NombresViejosYServicioSinStartAfter(t *testing.T) {
	m, almacen := serieLarga(t, 30, 1000)
	almacen.pagina = 7
	for i := range 20 {
		almacen.objetos[fmt.Sprintf("nodo1/0000000001_%020d_%020d_%020d", 20000+i, 25000+i, i+100)] = []byte("viejo")
	}
	antes := consultar(t, m, 20000, 25001)
	assert.Len(t, antes.Tiempos, 12)
	almacen.sinDesde = true
	assert.Equal(t, antes, consultar(t, m, 20000, 25001))
	p, err := m.ultimoPuntoS3(t.Context(), *m.nodos["nodo1"], serieLimites(1), 0, 100_000, nil)
	require.NoError(t, err)
	assert.EqualValues(t, 30001, p.Tiempo)
}

func TestListado_Ultimo(t *testing.T) {
	ahora := time.Now().UnixNano()
	ultimo := func(t *testing.T, m *GestorDespachador, inicio, fin int64, desde *tipos.Medicion) *tipos.Medicion {
		t.Helper()
		p, err := m.ultimoPuntoS3(t.Context(), *m.nodos["nodo1"], serieLimites(1), inicio, fin, desde)
		require.NoError(t, err)
		return p
	}
	// El nodo no respondió: se busca hacia atrás por tramos.
	for _, c := range []struct {
		hace     int64 // días
		listados int64
	}{{0, 3}, {5, 4}, {50, 5}, {500, 6}} {
		t.Run(fmt.Sprintf("nodo apagado, dato de hace %d días", c.hace), func(t *testing.T) {
			m, almacen := serieLarga(t, 3000, ahora-c.hace*dia-3_000_000)
			p := ultimo(t, m, 0, ahora, nil)
			require.NotNil(t, p)
			assert.EqualValues(t, 2999, p.Valor)
			assert.EqualValues(t, 1, almacen.lecturas.Load(), "descarga solo el bloque más nuevo")
			// 3 páginas por los 3000 bloques, más un pedido por cada tramo vacío.
			assert.Equal(t, c.listados, almacen.listados.Load())
		})
	}
	t.Run("nodo conectado", func(t *testing.T) {
		t0 := ahora - 400*dia
		m, almacen := serieLarga(t, 5000, t0)
		p := ultimo(t, m, 0, ahora, &tipos.Medicion{Tiempo: ahora - 1000, Valor: int64(1)})
		assert.Nil(t, p, "vale el del nodo")
		assert.EqualValues(t, 1, almacen.listados.Load())
		assert.Zero(t, almacen.lecturas.Load())
		// El punto del nodo es más viejo que uno de S3.
		p = ultimo(t, m, 0, ahora, &tipos.Medicion{Tiempo: t0 + 4_990_000, Valor: int64(1)})
		require.NotNil(t, p)
		assert.EqualValues(t, 4999, p.Valor)
		assert.EqualValues(t, 2, almacen.listados.Load())
	})
	t.Run("el bloque más nuevo tiene su punto más nuevo fuera del rango", func(t *testing.T) {
		m, almacen := serieLarga(t, 0, 0)
		// A va de hace 30 días a ahora+10, pero su último punto dentro del
		// rango es de hace 30 días; B, de hace 5, está en el tramo siguiente.
		s := serieLimites(1)
		a := []tipos.Medicion{{Tiempo: ahora - 30*dia, Valor: int64(1)}, {Tiempo: ahora + 10, Valor: int64(2)}}
		almacen.objetos[tipos.GenerarClaveS3Datos("nodo1", 1, a[0].Tiempo, a[1].Tiempo, 1)] =
			crearBloqueComprimidoTest(t, a, s.TipoDatos, s.CompresionBytes, s.CompresionBloque)
		agregarBloque(t, almacen, 1, 2, ahora-5*dia, 2, 3)
		assert.EqualValues(t, 3, ultimo(t, m, 0, ahora, nil).Valor)
		assert.EqualValues(t, 2, almacen.lecturas.Load(), "ningún bloque se descarga dos veces")
	})
	t.Run("igual fin", func(t *testing.T) {
		m, almacen := serieLarga(t, 0, 0)
		almacen.pagina = 1
		agregarBloque(t, almacen, 1, 9, ahora-100, 50, 9)
		agregarBloque(t, almacen, 1, 3, ahora-70, 20, 3)
		assert.EqualValues(t, 9, ultimo(t, m, 0, ahora, nil).Valor)
	})
	t.Run("con rango", func(t *testing.T) {
		m, _ := serieLarga(t, 100, 1000)
		assert.EqualValues(t, 50001, ultimo(t, m, 20000, 50500, nil).Tiempo)
		assert.Nil(t, ultimo(t, m, 1500, 1600, nil))
	})
	t.Run("bloque más nuevo dañado", func(t *testing.T) {
		m, almacen := serieLarga(t, 0, 0)
		agregarBloque(t, almacen, 1, 1, ahora-5*dia, 2, 1)
		almacen.objetos[agregarBloque(t, almacen, 1, 2, ahora-100, 2, 2)] = []byte{1}
		p, err := m.ultimoPuntoS3(t.Context(), *m.nodos["nodo1"], serieLimites(1), 0, ahora, nil)
		var fallos *errorLecturaS3
		require.ErrorAs(t, err, &fallos)
		assert.Len(t, fallos.causas, 1)
		assert.False(t, fallos.sinRespuesta)
		require.NotNil(t, p)
		assert.EqualValues(t, 1, p.Valor)
	})
	t.Run("S3 falla al leer el más nuevo", func(t *testing.T) {
		m, almacen := serieLarga(t, 0, 0)
		agregarBloque(t, almacen, 1, 1, ahora-5*dia, 2, 1)
		almacen.fallaGet[agregarBloque(t, almacen, 1, 2, ahora-100, 2, 2)] = assert.AnError
		_, err := m.ultimoPuntoS3(t.Context(), *m.nodos["nodo1"], serieLimites(1), 0, ahora, nil)
		var fallos *errorLecturaS3
		require.ErrorAs(t, err, &fallos)
		assert.True(t, fallos.sinRespuesta)
		assert.EqualValues(t, 1, almacen.listados.Load(), "no sigue buscando")
	})
}

// Bloques al azar, solapados y con tiempos repetidos: el resultado es el de
// mirar todos los bloques uno por uno.
func TestListado_AlAzar(t *testing.T) {
	azar := rand.New(rand.NewSource(57))
	for caso := range 300 {
		almacen := &s3Memoria{objetos: map[string][]byte{}, pagina: 1 + azar.Intn(5)}
		m := gestorLimites(1, almacen)
		unidad := []int64{1, dia / 10, 3 * dia}[azar.Intn(3)]
		base := int64(1_000) * dia
		valores := map[int64]int64{} // el de mayor secuencia
		s := serieLimites(1)
		for seq := range 1 + azar.Intn(25) {
			var meds []tipos.Medicion
			tiempo := base + int64(azar.Intn(200))*unidad
			for range 1 + azar.Intn(6) {
				meds = append(meds, tipos.Medicion{Tiempo: tiempo, Valor: int64(seq)})
				valores[tiempo] = int64(seq)
				tiempo += int64(1+azar.Intn(20)) * unidad
			}
			clave := tipos.GenerarClaveS3Datos("nodo1", 1, meds[0].Tiempo, meds[len(meds)-1].Tiempo, int64(seq))
			almacen.objetos[clave] = crearBloqueComprimidoTest(t, meds, s.TipoDatos, s.CompresionBytes, s.CompresionBloque)
		}
		for range 5 {
			inicio := base + int64(azar.Intn(300))*unidad
			if azar.Intn(3) == 0 {
				inicio = 0
			}
			fin := max(inicio, base) + int64(azar.Intn(200))*unidad
			esperado := map[int64]int64{}
			mayor := int64(-1)
			for tiempo, v := range valores {
				if tiempo >= inicio && tiempo <= fin {
					esperado[tiempo] = v
					mayor = max(mayor, tiempo)
				}
			}
			res := consultar(t, m, inicio, fin)
			obtenido := map[int64]int64{}
			for i, tiempo := range res.Tiempos {
				obtenido[tiempo] = res.Valores[i][0].(int64)
			}
			require.Equal(t, esperado, obtenido, "caso %d", caso)

			p, err := m.ultimoPuntoS3(t.Context(), *m.nodos["nodo1"], s, inicio, fin, nil)
			require.NoError(t, err)
			if mayor < 0 {
				require.Nil(t, p, "caso %d", caso)
				continue
			}
			require.NotNil(t, p, "caso %d", caso)
			require.Equal(t, mayor, p.Tiempo, "caso %d", caso)
		}
	}
}

// El cliente real de AWS manda start-after y lo mantiene al pasar de página.
func TestListado_ClienteS3Real(t *testing.T) {
	var pedidos []string
	claves := []string{tipos.GenerarClaveS3Datos("nodo1", 1, 900, 1000, 1), tipos.GenerarClaveS3Datos("nodo1", 1, 1001, 1100, 2)}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		pedidos = append(pedidos, q.Get("prefix")+"|"+q.Get("start-after")+"|"+q.Get("continuation-token"))
		w.Header().Set("Content-Type", "application/xml")
		if q.Get("continuation-token") == "" {
			fmt.Fprintf(w, `<ListBucketResult><IsTruncated>true</IsTruncated><NextContinuationToken>t1</NextContinuationToken><Contents><Key>%s</Key></Contents></ListBucketResult>`, claves[0])
			return
		}
		fmt.Fprintf(w, `<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>%s</Key></Contents></ListBucketResult>`, claves[1])
	}))
	defer srv.Close()
	cliente, err := tipos.CrearClienteS3(tipos.ConfiguracionS3{
		Endpoint: srv.URL, AccessKeyID: "prueba", SecretAccessKey: "prueba", Bucket: "prueba", Region: "auto"})
	require.NoError(t, err)
	m := gestorLimites(1, &s3Memoria{})
	m.s3 = cliente
	obtenidas, err := m.listarBloquesEnRango(t.Context(), "nodo1", 1, 1000, 2000)
	require.NoError(t, err)
	assert.Equal(t, claves, obtenidas)
	const desde = "nodo1/0000000001_|nodo1/0000000001_00000000000000001000|"
	assert.Equal(t, []string{desde, desde + "t1"}, pedidos)
}
