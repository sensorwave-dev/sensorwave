package despachador

import (
	"io"
	"log/slog"
	"net"
	"testing"
	"time"

	mochi "github.com/mochi-mqtt/server/v2"
	"github.com/mochi-mqtt/server/v2/hooks/auth"
	"github.com/mochi-mqtt/server/v2/listeners"
	"github.com/stretchr/testify/require"
)

// N24. Tras un corte largo del broker, el despachador espera como máximo 60 s
// entre intentos, y no los 10 minutos de paho.
func TestClienteBorde_EsperaMaximaDeReconexion(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	direccion := l.Addr().String()
	require.NoError(t, l.Close())
	srv := mochi.New(&mochi.Options{Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	require.NoError(t, srv.AddHook(new(auth.AllowHook), nil))
	require.NoError(t, srv.AddListener(listeners.NewTCP(listeners.Config{ID: "tcp", Address: direccion})))
	require.NoError(t, srv.Serve())

	cb, err := nuevoClienteBordeMQTT("tcp://" + direccion)
	require.NoError(t, err)
	lector := cb.cliente.OptionsReader()
	require.Equal(t, time.Minute, lector.MaxReconnectInterval())
	cb.cerrar()
	// Se espera a que se vaya el cliente: mochi se bloquea si coinciden (N4).
	require.Eventually(t, func() bool { return srv.Clients.Len() <= 1 }, 5*time.Second, 5*time.Millisecond)
	time.Sleep(100 * time.Millisecond)
	require.NoError(t, srv.Close())
}
