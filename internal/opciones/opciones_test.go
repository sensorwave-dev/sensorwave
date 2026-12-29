package opciones

import (
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestValor(t *testing.T) {
	v, err := Valor("Plazo", 0, time.Minute)
	assert.NoError(t, err)
	assert.Equal(t, time.Minute, v)
	v, err = Valor("Plazo", time.Hour, time.Minute)
	assert.NoError(t, err)
	assert.Equal(t, time.Hour, v)
	_, err = Valor("Plazo", -time.Second, time.Minute)
	assert.ErrorContains(t, err, "Plazo no puede ser negativo (-1s)")
}

func TestSumar(t *testing.T) {
	ahora := time.Now()
	assert.Equal(t, ahora.Add(time.Hour), Sumar(ahora, time.Hour))
	assert.EqualValues(t, math.MaxInt64, Sumar(ahora, math.MaxInt64).UnixNano())
	assert.Equal(t, time.Unix(0, -1), Sumar(time.Unix(0, -2), 1))
}
