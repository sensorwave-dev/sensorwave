//go:build linux || darwin || freebsd || netbsd || openbsd || dragonfly

package contador

import (
	"os"
	"syscall"
)

// bloquear impide que otro proceso abra el mismo archivo. El sistema libera el
// bloqueo al cerrar f, también si el proceso se corta.
func bloquear(f *os.File) error {
	return syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
}

// sincronizarCarpeta lleva al disco el cambio de nombre.
func sincronizarCarpeta(ruta string) error {
	d, err := os.Open(ruta)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
