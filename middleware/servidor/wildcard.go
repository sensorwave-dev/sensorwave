package servidor

import "github.com/sensorwave-dev/sensorwave/middleware"

// coincidePatron verifica si un tópico de publicación coincide con un patrón de
// suscripción. Delega en middleware.CoincideFiltro, el matcher único de
// SensorWave (semántica MQTT: + un nivel, # varios niveles al final, y los
// comodines iniciales no alcanzan a nombres reservados: '$...' y swctl/...).
func coincidePatron(topico, patron string) bool {
	return middleware.CoincideFiltro(topico, patron)
}
