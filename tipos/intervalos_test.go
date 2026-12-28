package tipos

import (
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestIntervalos(t *testing.T) {
	assert.NoError(t, ValidarIntervalos(0, MaxIntervalos, 1))
	assert.Error(t, ValidarIntervalos(0, MaxIntervalos+1, 1))
	assert.Error(t, ValidarIntervalos(0, 10, 0))
	assert.Error(t, ValidarIntervalos(math.MinInt64, math.MaxInt64, 1000), "el rango no entra en un int64")
	assert.NoError(t, ValidarIntervalos(10, 0, 1), "rango vacío")

	assert.Equal(t, []int64{0, 4, 8}, GenerarIntervalos(0, 10, 4))
	assert.Equal(t, []int64{0, 5}, GenerarIntervalos(0, 10, 5))
	assert.Empty(t, GenerarIntervalos(10, 10, 5))
	assert.Len(t, GenerarIntervalos(math.MaxInt64-10, math.MaxInt64, 4), 3, "no desborda")
}
