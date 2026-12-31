//go:build !unix

package filestore

import (
	"errors"
	"os"
)

var errNoLock = errors.New("filestore: this system has no file locks the store can use")

func tryLock(*os.File) (bool, error) { return false, errNoLock }

func waitLock(*os.File) error { return errNoLock }
