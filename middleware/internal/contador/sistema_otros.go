//go:build !(linux || darwin || freebsd || netbsd || openbsd || dragonfly)

package contador

import "os"

// Sin flock (por ejemplo, en Windows) no se detecta que otro proceso use el
// mismo archivo.
func bloquear(*os.File) error { return nil }

func sincronizarCarpeta(string) error { return nil }
