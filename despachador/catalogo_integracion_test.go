package despachador_test

import (
	"path/filepath"
	"testing"

	"github.com/sensorwave-dev/sensorwave/borde"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Cuando un nodo se reinicia, el despachador descarga solo su catálogo. Un
// despachador que se reinicia los descarga todos.
func TestCatalogo_Reinicios(t *testing.T) {
	e := nuevoEntorno(t)
	nuevoNodo(t, e, true, false)
	opciones := borde.Opciones{NombreDB: filepath.Join(t.TempDir(), "db"), Direccion: "localhost"}
	norte, err := borde.Crear(opciones)
	require.NoError(t, err)
	e.s3.publicarCatalogo(t, norte)
	id := norte.ObtenerNodoID()
	descargas := func() []string {
		e.s3.mu.Lock()
		defer e.s3.mu.Unlock()
		gets := e.s3.gets
		e.s3.gets = nil
		return gets
	}

	d := e.iniciarDespachador(t)
	assert.Len(t, descargas(), 2)
	require.NoError(t, d.RecargarNodos())
	assert.Empty(t, descargas())

	norte.Cerrar()
	require.NoError(t, d.RecargarNodos())
	assert.Empty(t, descargas())
	assert.Len(t, d.ListarNodos(), 2, "un nodo apagado sigue en el catálogo")

	norte, err = borde.Crear(opciones)
	require.NoError(t, err)
	t.Cleanup(norte.Cerrar)
	require.Equal(t, id, norte.ObtenerNodoID())
	require.NoError(t, norte.ActualizarTags(map[string]string{"zona": "nueva"}))
	e.s3.publicarCatalogo(t, norte)
	require.NoError(t, d.RecargarNodos())
	assert.Equal(t, []string{"nodos/" + id + ".json"}, descargas())
	r, err := ql(t, d, id, "SHOW TAGS")
	require.NoError(t, err)
	assert.Contains(t, r[0].Filas[0], "nueva")

	e.iniciarDespachador(t)
	assert.Len(t, descargas(), 2)
}
