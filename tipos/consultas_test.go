package tipos

import (
	"math"
	"testing"
	"time"
)

// ==================== Tests de SerializarGob ====================

// TestSerializarDeserializarGob_Medicion verifica serialización de Medicion
func TestSerializarDeserializarGob_Medicion(t *testing.T) {
	original := Medicion{
		Tiempo: time.Now().UnixNano(),
		Valor:  float64(25.5),
	}

	// Serializar
	data, err := SerializarGob(original)
	if err != nil {
		t.Fatalf("Error al serializar Medicion: %v", err)
	}

	if len(data) == 0 {
		t.Fatal("Datos serializados vacíos")
	}

	// Deserializar
	var deserializada Medicion
	err = DeserializarGob(data, &deserializada)
	if err != nil {
		t.Fatalf("Error al deserializar Medicion: %v", err)
	}

	// Verificar
	if deserializada.Tiempo != original.Tiempo {
		t.Errorf("Tiempo incorrecto: esperado %d, obtenido %d", original.Tiempo, deserializada.Tiempo)
	}

	valorOriginal := original.Valor.(float64)
	valorDeserializado := deserializada.Valor.(float64)
	if valorDeserializado != valorOriginal {
		t.Errorf("Valor incorrecto: esperado %f, obtenido %f", valorOriginal, valorDeserializado)
	}

	t.Logf("✓ Medicion serializada/deserializada correctamente: tiempo=%d, valor=%v", deserializada.Tiempo, deserializada.Valor)
}

// TestSerializarDeserializarGob_MedicionTodosTipos verifica serialización con diferentes tipos de valor
func TestSerializarDeserializarGob_MedicionTodosTipos(t *testing.T) {
	casosDePrueba := []struct {
		nombre string
		valor  interface{}
	}{
		{"Boolean true", true},
		{"Boolean false", false},
		{"Integer", int64(12345)},
		{"Real", float64(3.14159)},
		{"Text", "sensor_value"},
	}

	for _, tc := range casosDePrueba {
		t.Run(tc.nombre, func(t *testing.T) {
			original := Medicion{
				Tiempo: time.Now().UnixNano(),
				Valor:  tc.valor,
			}

			data, err := SerializarGob(original)
			if err != nil {
				t.Fatalf("Error al serializar: %v", err)
			}

			var deserializada Medicion
			err = DeserializarGob(data, &deserializada)
			if err != nil {
				t.Fatalf("Error al deserializar: %v", err)
			}

			if deserializada.Valor != tc.valor {
				t.Errorf("Valor incorrecto: esperado %v (%T), obtenido %v (%T)",
					tc.valor, tc.valor, deserializada.Valor, deserializada.Valor)
			}

			t.Logf("✓ Tipo %s serializado correctamente", tc.nombre)
		})
	}
}

// TestSerializarDeserializarGob_Serie verifica serialización de Serie
func TestSerializarDeserializarGob_Serie(t *testing.T) {
	original := Serie{
		SerieId:              123,
		Path:                 "dispositivo/temperatura",
		TipoDatos:            Real,
		CompresionBloque:     LZ4,
		CompresionBytes:      DeltaDelta,
		TamañoBloque:         1000,
		TiempoAlmacenamiento: 7 * 24 * time.Hour.Nanoseconds(),
		Tags: map[string]string{
			"ubicacion": "sala1",
			"tipo":      "DHT22",
		},
	}

	// Serializar
	data, err := SerializarGob(original)
	if err != nil {
		t.Fatalf("Error al serializar Serie: %v", err)
	}

	// Deserializar
	var deserializada Serie
	err = DeserializarGob(data, &deserializada)
	if err != nil {
		t.Fatalf("Error al deserializar Serie: %v", err)
	}

	// Verificar campos
	if deserializada.SerieId != original.SerieId {
		t.Errorf("SerieId incorrecto: %d != %d", deserializada.SerieId, original.SerieId)
	}
	if deserializada.Path != original.Path {
		t.Errorf("Path incorrecto: %s != %s", deserializada.Path, original.Path)
	}
	if deserializada.TipoDatos != original.TipoDatos {
		t.Errorf("TipoDatos incorrecto: %v != %v", deserializada.TipoDatos, original.TipoDatos)
	}
	if deserializada.TamañoBloque != original.TamañoBloque {
		t.Errorf("TamañoBloque incorrecto: %d != %d", deserializada.TamañoBloque, original.TamañoBloque)
	}
	if deserializada.Tags["ubicacion"] != "sala1" {
		t.Errorf("Tag 'ubicacion' incorrecto: %s", deserializada.Tags["ubicacion"])
	}

	t.Log("✓ Serie serializada/deserializada correctamente")
}

// TestSerializarDeserializarGob_ResultadoConsultaPunto verifica serialización de ResultadoConsultaPunto
func TestSerializarDeserializarGob_ResultadoConsultaPunto(t *testing.T) {
	ahora := time.Now().UnixNano()
	original := ResultadoConsultaPunto{
		Series:  []string{"sensor1/temp", "sensor2/temp", "sensor3/temp"},
		Tiempos: []int64{ahora, ahora - 1000, ahora - 2000},
		Valores: []interface{}{25.5, 26.0, 24.8},
	}

	data, err := SerializarGob(original)
	if err != nil {
		t.Fatalf("Error al serializar ResultadoConsultaPunto: %v", err)
	}

	var deserializado ResultadoConsultaPunto
	err = DeserializarGob(data, &deserializado)
	if err != nil {
		t.Fatalf("Error al deserializar ResultadoConsultaPunto: %v", err)
	}

	// Verificar series
	if len(deserializado.Series) != len(original.Series) {
		t.Errorf("Cantidad de series incorrecta: esperadas %d, obtenidas %d",
			len(original.Series), len(deserializado.Series))
	}
	for i, serie := range deserializado.Series {
		if serie != original.Series[i] {
			t.Errorf("Serie %d incorrecta: esperada %s, obtenida %s", i, original.Series[i], serie)
		}
	}

	// Verificar tiempos
	if len(deserializado.Tiempos) != len(original.Tiempos) {
		t.Errorf("Cantidad de tiempos incorrecta: esperados %d, obtenidos %d",
			len(original.Tiempos), len(deserializado.Tiempos))
	}
	for i, tiempo := range deserializado.Tiempos {
		if tiempo != original.Tiempos[i] {
			t.Errorf("Tiempo %d incorrecto: esperado %d, obtenido %d", i, original.Tiempos[i], tiempo)
		}
	}

	// Verificar valores
	if len(deserializado.Valores) != len(original.Valores) {
		t.Errorf("Cantidad de valores incorrecta: esperados %d, obtenidos %d",
			len(original.Valores), len(deserializado.Valores))
	}

	t.Logf("✓ ResultadoConsultaPunto con %d series serializado correctamente", len(deserializado.Series))
}

// TestDeserializarGob_DatosInvalidos verifica error con datos corruptos
func TestDeserializarGob_DatosInvalidos(t *testing.T) {
	datosInvalidos := []byte{0x00, 0x01, 0x02, 0x03, 0xFF, 0xFE}

	var medicion Medicion
	err := DeserializarGob(datosInvalidos, &medicion)
	if err == nil {
		t.Error("Se esperaba error al deserializar datos inválidos")
	} else {
		t.Logf("✓ Error esperado con datos inválidos: %v", err)
	}
}

// TestDeserializarGob_DatosVacios verifica error con datos vacíos
func TestDeserializarGob_DatosVacios(t *testing.T) {
	datosVacios := []byte{}

	var medicion Medicion
	err := DeserializarGob(datosVacios, &medicion)
	if err == nil {
		t.Error("Se esperaba error al deserializar datos vacíos")
	} else {
		t.Logf("✓ Error esperado con datos vacíos: %v", err)
	}
}

// TestSerializarGob_SliceMediciones verifica serialización de slice
func TestSerializarGob_SliceMediciones(t *testing.T) {
	original := []Medicion{
		{Tiempo: 1000000000, Valor: int64(100)},
		{Tiempo: 2000000000, Valor: int64(200)},
		{Tiempo: 3000000000, Valor: int64(300)},
	}

	data, err := SerializarGob(original)
	if err != nil {
		t.Fatalf("Error al serializar slice: %v", err)
	}

	var deserializado []Medicion
	err = DeserializarGob(data, &deserializado)
	if err != nil {
		t.Fatalf("Error al deserializar slice: %v", err)
	}

	if len(deserializado) != len(original) {
		t.Errorf("Longitud incorrecta: %d != %d", len(deserializado), len(original))
	}

	t.Logf("✓ Slice de %d mediciones serializado correctamente", len(deserializado))
}

// TestSerializarGob_ErrorTipoNoSerializable verifica error con tipo no serializable
func TestSerializarGob_ErrorTipoNoSerializable(t *testing.T) {
	// Los canales no se pueden serializar con gob
	ch := make(chan int)

	_, err := SerializarGob(ch)
	if err == nil {
		t.Error("Se esperaba error al serializar un channel")
	} else {
		t.Logf("✓ Error esperado con channel: %v", err)
	}
}

// TestSerializarGob_ErrorFuncion verifica error con función
func TestSerializarGob_ErrorFuncion(t *testing.T) {
	// Las funciones no se pueden serializar con gob
	fn := func() {}

	_, err := SerializarGob(fn)
	if err == nil {
		t.Error("Se esperaba error al serializar una función")
	} else {
		t.Logf("✓ Error esperado con función: %v", err)
	}
}

// TestSerializarDeserializarGob_ResultadoAgregacion verifica serialización de ResultadoAgregacion
func TestSerializarDeserializarGob_ResultadoAgregacion(t *testing.T) {
	original := ResultadoAgregacion{
		Series:       []string{"sensor1/temp", "sensor2/temp", "sensor3/temp"},
		Agregaciones: []TipoAgregacion{AgregacionPromedio},
		Valores:      [][]float64{{25.5, 26.0, 24.8}}, // [agregacion][serie]
	}

	data, err := SerializarGob(original)
	if err != nil {
		t.Fatalf("Error al serializar ResultadoAgregacion: %v", err)
	}

	var deserializado ResultadoAgregacion
	err = DeserializarGob(data, &deserializado)
	if err != nil {
		t.Fatalf("Error al deserializar ResultadoAgregacion: %v", err)
	}

	if len(deserializado.Series) != len(original.Series) {
		t.Errorf("Cantidad de series incorrecta: esperadas %d, obtenidas %d",
			len(original.Series), len(deserializado.Series))
	}

	if len(deserializado.Agregaciones) != len(original.Agregaciones) {
		t.Errorf("Cantidad de agregaciones incorrecta: esperadas %d, obtenidas %d",
			len(original.Agregaciones), len(deserializado.Agregaciones))
	}

	if len(deserializado.Valores) != len(original.Valores) {
		t.Errorf("Cantidad de filas de valores incorrecta: esperadas %d, obtenidas %d",
			len(original.Valores), len(deserializado.Valores))
	}

	for i, serie := range deserializado.Series {
		if serie != original.Series[i] {
			t.Errorf("Serie %d incorrecta: esperada %s, obtenida %s", i, original.Series[i], serie)
		}
	}

	// Verificar valores [agregacion][serie]
	for i, agregacion := range deserializado.Valores {
		for j, valor := range agregacion {
			if valor != original.Valores[i][j] {
				t.Errorf("Valor [%d][%d] incorrecto: esperado %f, obtenido %f", i, j, original.Valores[i][j], valor)
			}
		}
	}

	t.Logf("✓ ResultadoAgregacion con %d series y %d agregaciones serializado correctamente",
		len(deserializado.Series), len(deserializado.Agregaciones))
}

// TestSerializarDeserializarGob_ResultadoAgregacionTemporal verifica serialización de ResultadoAgregacionTemporal matricial
func TestSerializarDeserializarGob_ResultadoAgregacionTemporal(t *testing.T) {
	ahora := time.Now().UnixNano()
	intervalo := int64(time.Minute)

	original := ResultadoAgregacionTemporal{
		Series:       []string{"sensor1/temp", "sensor2/temp"},
		Tiempos:      []int64{ahora, ahora + intervalo, ahora + 2*intervalo},
		Agregaciones: []TipoAgregacion{AgregacionPromedio},
		Valores: [][][]float64{
			{ // agregación 0 (promedio)
				{25.5, 26.0}, // bucket 0
				{25.8, 26.3}, // bucket 1
				{26.0, 26.5}, // bucket 2
			},
		},
	}

	data, err := SerializarGob(original)
	if err != nil {
		t.Fatalf("Error al serializar ResultadoAgregacionTemporal: %v", err)
	}

	var deserializado ResultadoAgregacionTemporal
	err = DeserializarGob(data, &deserializado)
	if err != nil {
		t.Fatalf("Error al deserializar ResultadoAgregacionTemporal: %v", err)
	}

	// Verificar series
	if len(deserializado.Series) != len(original.Series) {
		t.Errorf("Cantidad de series incorrecta: esperadas %d, obtenidas %d",
			len(original.Series), len(deserializado.Series))
	}
	for i, serie := range deserializado.Series {
		if serie != original.Series[i] {
			t.Errorf("Serie %d incorrecta: esperada %s, obtenida %s", i, original.Series[i], serie)
		}
	}

	// Verificar tiempos
	if len(deserializado.Tiempos) != len(original.Tiempos) {
		t.Errorf("Cantidad de tiempos incorrecta: esperados %d, obtenidos %d",
			len(original.Tiempos), len(deserializado.Tiempos))
	}
	for i, tiempo := range deserializado.Tiempos {
		if tiempo != original.Tiempos[i] {
			t.Errorf("Tiempo %d incorrecto: esperado %d, obtenido %d", i, original.Tiempos[i], tiempo)
		}
	}

	// Verificar agregaciones
	if len(deserializado.Agregaciones) != len(original.Agregaciones) {
		t.Errorf("Cantidad de agregaciones incorrecta: esperadas %d, obtenidas %d",
			len(original.Agregaciones), len(deserializado.Agregaciones))
	}

	// Verificar matriz de valores [agregacion][bucket][serie]
	if len(deserializado.Valores) != len(original.Valores) {
		t.Errorf("Cantidad de agregaciones en valores incorrecta: esperadas %d, obtenidas %d",
			len(original.Valores), len(deserializado.Valores))
	}
	for a, agregacion := range deserializado.Valores {
		if len(agregacion) != len(original.Valores[a]) {
			t.Errorf("Agregación %d: cantidad de buckets incorrecta: esperados %d, obtenidos %d",
				a, len(original.Valores[a]), len(agregacion))
		}
		for b, bucket := range agregacion {
			if len(bucket) != len(original.Valores[a][b]) {
				t.Errorf("Bucket [%d][%d]: cantidad de series incorrecta: esperadas %d, obtenidas %d",
					a, b, len(original.Valores[a][b]), len(bucket))
			}
			for s, valor := range bucket {
				if valor != original.Valores[a][b][s] {
					t.Errorf("Valor [%d][%d][%d] incorrecto: esperado %f, obtenido %f",
						a, b, s, original.Valores[a][b][s], valor)
				}
			}
		}
	}

	t.Logf("✓ ResultadoAgregacionTemporal con %d series, %d buckets y %d agregaciones serializado correctamente",
		len(deserializado.Series), len(deserializado.Tiempos), len(deserializado.Agregaciones))
}

// TestSerializarDeserializarGob_ResultadoAgregacionTemporalConNaN verifica serialización con valores NaN
func TestSerializarDeserializarGob_ResultadoAgregacionTemporalConNaN(t *testing.T) {
	ahora := time.Now().UnixNano()
	intervalo := int64(time.Minute)

	original := ResultadoAgregacionTemporal{
		Series:       []string{"sensor1/temp", "sensor2/temp"},
		Tiempos:      []int64{ahora, ahora + intervalo},
		Agregaciones: []TipoAgregacion{AgregacionPromedio},
		Valores: [][][]float64{
			{ // agregación 0 (promedio)
				{25.5, math.NaN()}, // bucket 0: sensor1 tiene dato, sensor2 no
				{math.NaN(), 26.0}, // bucket 1: sensor1 no tiene, sensor2 sí
			},
		},
	}

	data, err := SerializarGob(original)
	if err != nil {
		t.Fatalf("Error al serializar ResultadoAgregacionTemporal con NaN: %v", err)
	}

	var deserializado ResultadoAgregacionTemporal
	err = DeserializarGob(data, &deserializado)
	if err != nil {
		t.Fatalf("Error al deserializar ResultadoAgregacionTemporal con NaN: %v", err)
	}

	// Verificar que los NaN se preservan [agregacion][bucket][serie]
	if !math.IsNaN(deserializado.Valores[0][0][1]) {
		t.Errorf("Valor [0][0][1] debería ser NaN, obtenido %f", deserializado.Valores[0][0][1])
	}
	if !math.IsNaN(deserializado.Valores[0][1][0]) {
		t.Errorf("Valor [0][1][0] debería ser NaN, obtenido %f", deserializado.Valores[0][1][0])
	}

	// Verificar que los valores normales se preservan
	if deserializado.Valores[0][0][0] != 25.5 {
		t.Errorf("Valor [0][0][0] incorrecto: esperado 25.5, obtenido %f", deserializado.Valores[0][0][0])
	}
	if deserializado.Valores[0][1][1] != 26.0 {
		t.Errorf("Valor [0][1][1] incorrecto: esperado 26.0, obtenido %f", deserializado.Valores[0][1][1])
	}

	t.Log("✓ ResultadoAgregacionTemporal con NaN serializado/deserializado correctamente")
}
