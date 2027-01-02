//go:build !(darwin || dragonfly || freebsd || illumos || linux || netbsd || openbsd)

package filestore

import (
	"errors"
	"os"
)

var errNoLock = errors.New("filestore: this system has no file locks the store can use")

func tryLock(*os.File) (bool, error) { return false, errNoLock }
