package middleware

import "testing"

func TestNormalizarYValidarTopico(t *testing.T) {
	casos := []struct {
		entrada           string
		permitirWildcards bool
		esperado          string
		ok                bool
	}{
		{entrada: "/sensores/temp", permitirWildcards: false, esperado: "sensores/temp", ok: true},
		{entrada: "//sensores//temp//", permitirWildcards: false, esperado: "sensores/temp", ok: true},
		{entrada: "sensores/+/temp", permitirWildcards: true, esperado: "sensores/+/temp", ok: true},
		{entrada: "sensores/#", permitirWildcards: true, esperado: "sensores/#", ok: true},
		{entrada: "sensores/#/temp", permitirWildcards: true, ok: false},
		{entrada: "sensores/te+mp", permitirWildcards: true, ok: false},
		{entrada: "sensores/te#mp", permitirWildcards: true, ok: false},
		{entrada: "sensores/#", permitirWildcards: false, ok: false},
		{entrada: "", permitirWildcards: true, ok: false},
		{entrada: "/", permitirWildcards: true, ok: false},
	}

	for _, caso := range casos {
		got, err := NormalizarYValidarTopico(caso.entrada, caso.permitirWildcards)
		if caso.ok {
			if err != nil {
				t.Fatalf("NormalizarYValidarTopico(%q) error inesperado: %v", caso.entrada, err)
			}
			if got != caso.esperado {
				t.Fatalf("NormalizarYValidarTopico(%q) = %q, esperado %q", caso.entrada, got, caso.esperado)
			}
			continue
		}
		if err == nil {
			t.Fatalf("NormalizarYValidarTopico(%q) esperaba error", caso.entrada)
		}
	}
}

func TestEsTopicoControl(t *testing.T) {
	casos := []struct {
		topico   string
		esperado bool
	}{
		{"swctl/nodos/x/consulta/solicitud/1", true},
		{"swctl/", true},
		{"swctl", true}, // el primer nivel swctl está reservado aunque esté solo
		{"swctlx/a", false},
		{"sensores/temp", false},
		{"", false},
	}
	for _, c := range casos {
		if got := EsTopicoControl(c.topico); got != c.esperado {
			t.Fatalf("EsTopicoControl(%q) = %v, esperado %v", c.topico, got, c.esperado)
		}
	}
}

func TestCoincideFiltro(t *testing.T) {
	casos := []struct {
		topico, filtro string
		espera         bool
		motivo         string
	}{
		{"casa/sala/temp", "casa/+/temp", true, "+ coincide un nivel"},
		{"casa/sala/temp", "casa/#", true, "# coincide varios niveles"},
		{"casa", "#", true, "# coincide con todo"},
		{"sport", "sport/#", true, "# incluye al padre (MQTT 4.7.1.2)"},
		{"sport", "sport/+", false, "+ no coincide con cero niveles"},
		{"casa/sala/temp", "casa/+/humedad", false, "nivel final distinto"},
		{"otra/casa/temp", "casa/#", false, "prefijo distinto"},
		{"casa/sala/temp", "casa/#/temp", false, "# en el medio"},
		{"casa/sala/temp", "casa/te+mp", false, "+ parcial"},
		{"casa/sala/temp", "casa/te#mp", false, "# parcial"},
		{"a/b/d/c", "a/+/c", false, "+ cubre un solo nivel"},
		{"a/b/c", "a/b/c", true, "sin comodines: igualdad"},
		{"sensor_01/temp", "sensor_*/temp", false, "* no es comodín"},
		{"sensor1/temp", "sensor?/temp", false, "? no es comodín"},
		{"$SYS/x", "+/x", false, "+ inicial no alcanza a $ (MQTT 4.7.2)"},
		{"$SYS/x", "#", false, "# inicial no alcanza a $ (MQTT 4.7.2)"},
		{"$SYS/x", "$SYS/#", true, "nombrando $SYS sí coincide"},
		{"swctl/x", "#", false, "# inicial no alcanza al nivel de control"},
		{"swctl/x", "+/x", false, "+ inicial no alcanza al nivel de control"},
		{"swctl/x", "swctl/#", true, "nombrando swctl sí coincide"},
		{"swctlx/a", "#", true, "solo el nivel exacto swctl es reservado"},
	}
	for _, c := range casos {
		t.Run(c.motivo, func(t *testing.T) {
			if got := CoincideFiltro(c.topico, c.filtro); got != c.espera {
				t.Fatalf("CoincideFiltro(%q, %q) = %v, esperado %v", c.topico, c.filtro, got, c.espera)
			}
		})
	}
}

func TestEsNombreReservadoYControl(t *testing.T) {
	for nombre, espera := range map[string]bool{
		"swctl/nodos/x": true, "swctl": true, "/swctl/x": true, "$SYS/a": true,
		"swctlx/a": false, "sensor/swctl": false, "a/$b": false,
	} {
		if got := EsNombreReservado(nombre); got != espera {
			t.Fatalf("EsNombreReservado(%q) = %v, esperado %v", nombre, got, espera)
		}
	}
	if !EsTopicoControl("swctl/nodos/x") || EsTopicoControl("$SYS/x") || EsTopicoControl("swctlx/a") {
		t.Fatal("EsTopicoControl no reconoce solo el nivel swctl")
	}
	if !TieneComodines("a/+/b") || !TieneComodines("a/#") || TieneComodines("a/b*") || TieneComodines("a/b+c") {
		t.Fatal("TieneComodines incorrecto")
	}
}
