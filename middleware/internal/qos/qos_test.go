package qos

import (
	"testing"
	"time"
)

func TestJitterAckTimeout_Rango(t *testing.T) {
	min := time.Duration(float64(AckTimeout) * (1 - RandomFactor))
	max := time.Duration(float64(AckTimeout) * (1 + RandomFactor))
	distintos := map[time.Duration]bool{}
	for i := 0; i < 1000; i++ {
		d := JitterAckTimeout()
		if d < min || d > max {
			t.Fatalf("JitterAckTimeout() = %v, fuera de [%v, %v]", d, min, max)
		}
		distintos[d] = true
	}
	if len(distintos) < 100 {
		t.Fatalf("solo %d valores distintos en 1000: no parece aleatorio", len(distintos))
	}
}
