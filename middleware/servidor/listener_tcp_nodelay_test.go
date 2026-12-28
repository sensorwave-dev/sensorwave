package servidor

import (
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/eclipse/paho.mqtt.golang/packets"
	mochi "github.com/mochi-mqtt/server/v2"
	"github.com/mochi-mqtt/server/v2/hooks/auth"
)

// N13. Una conexión que no envía el CONNECT se corta al vencer el plazo; un
// cliente conectado, aunque no use keepalive, sigue después de ese plazo.
func TestListener_PlazoParaElConnect(t *testing.T) {
	const plazo = 300 * time.Millisecond
	l := newTCPNoDelay("t", "127.0.0.1:0")
	l.plazoConnect = plazo
	b := mochi.New(&mochi.Options{Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	if err := b.AddHook(new(auth.AllowHook), nil); err != nil {
		t.Fatal(err)
	}
	if err := b.AddListener(l); err != nil {
		t.Fatal(err)
	}
	if err := b.Serve(); err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	dir := l.listen.Addr().String()

	normal := conectarCrudo(t, dir, "normal")
	muda := marcar(t, dir)
	_ = muda.SetReadDeadline(time.Now().Add(cierreMaximo))
	if _, err := muda.Read(make([]byte, 1)); err != io.EOF {
		t.Fatalf("la conexión muda terminó con %v, se esperaba EOF", err)
	}

	time.Sleep(plazo)
	if err := packets.NewControlPacket(packets.Pingreq).Write(normal); err != nil {
		t.Fatal(err)
	}
	_ = normal.SetReadDeadline(time.Now().Add(cierreMaximo))
	if p, err := packets.ReadPacket(normal); err != nil {
		t.Fatalf("el cliente normal perdió la conexión: %v", err)
	} else if _, ok := p.(*packets.PingrespPacket); !ok {
		t.Fatalf("se esperaba PINGRESP, llegó %v", p)
	}

	l.mu.Lock()
	defer l.mu.Unlock()
	if len(l.conexiones) != 1 {
		t.Fatalf("%d conexiones registradas, se esperaba 1", len(l.conexiones))
	}
}
