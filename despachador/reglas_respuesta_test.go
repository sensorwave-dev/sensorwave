package despachador

import (
	"encoding/json"
	"testing"

	"github.com/sensorwave-dev/sensorwave/tipos"
	"github.com/stretchr/testify/require"
)

// La respuesta trae todos los campos de la regla, más el nodo.
func TestReglaAResponse_TraeTodosLosCampos(t *testing.T) {
	condicion := []tipos.Condicion{{Path: "n/humedad", VentanaT: "10m0s", Operador: "<", Valor: 40.0}}
	accion := []tipos.Accion{{Tipo: "log", Destino: "aviso"}}
	regla := tipos.Regla{ID: "riego", Nombre: "riego", Activa: true, Logica: "AND",
		Condiciones: condicion, Acciones: accion,
		Recuperacion: condicion, LogicaRecuperacion: "OR", AccionesRecuperacion: accion, AccionesSinDatos: accion}

	campos := func(v any) map[string]any {
		datos, err := json.Marshal(v)
		require.NoError(t, err)
		var m map[string]any
		require.NoError(t, json.Unmarshal(datos, &m))
		return m
	}
	esperado := campos(regla)
	esperado["nodo_id"] = "borde-1"
	require.Equal(t, esperado, campos(reglaAResponse(regla, "borde-1")))
}
