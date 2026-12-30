package seguridad

// TamVentana es cuántos números hacia atrás se recuerdan. Los mensajes de un
// dispositivo pueden llegar desordenados: usa la misma cuenta en varios
// protocolos, y un reenvío QoS 1 puede llegar después de otros mensajes.
const TamVentana = 1024

// Recepcion es el resultado de presentar un número a una Ventana.
type Recepcion int

const (
	// Nuevo: primera vez que se recibe.
	Nuevo Recepcion = iota
	// Repetido: ya se recibió. Si es un reenvío QoS 1, se confirma sin volver
	// a entregarlo.
	Repetido
	// Viejo: anterior a lo que se recuerda; no se sabe si se recibió. Se
	// rechaza.
	Viejo
)

// Ventana recuerda los números recibidos de una clave.
type Ventana struct {
	ultimo uint64
	piso   uint64 // hasta acá, inclusive, no se recuerda nada
	bits   [TamVentana / 64]uint64
}

// NuevaVentana continúa después del último número guardado (0: ninguno).
func NuevaVentana(ultimo uint64) *Ventana {
	return &Ventana{ultimo: ultimo, piso: ultimo}
}

// Ultimo es el mayor número recibido.
func (v *Ventana) Ultimo() uint64 { return v.ultimo }

// Recibir registra un número ya verificado.
func (v *Ventana) Recibir(n uint64) Recepcion {
	if n <= v.piso || (v.ultimo >= TamVentana && n <= v.ultimo-TamVentana) {
		return Viejo
	}
	if n > v.ultimo {
		if n-v.ultimo >= TamVentana {
			v.bits = [TamVentana / 64]uint64{}
		} else {
			for i := v.ultimo + 1; i <= n; i++ {
				v.bits[i%TamVentana/64] &^= 1 << (i % 64)
			}
		}
		v.ultimo = n
	}
	palabra, bit := n%TamVentana/64, uint64(1)<<(n%64)
	if v.bits[palabra]&bit != 0 {
		return Repetido
	}
	v.bits[palabra] |= bit
	return Nuevo
}
