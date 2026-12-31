package filestore

import (
	"errors"
	"os"
	"path/filepath"
)

// writeFile replaces a file in one rename, and returns when both the bytes and
// the rename are on the disk.
func (t *table) writeFile(path string, b []byte) error {
	if err := t.put(path, b); err != nil {
		return err
	}
	return syncDir(filepath.Dir(path))
}

// put replaces a file in one rename, after its bytes are on the disk.
func (t *table) put(path string, b []byte) error {
	f, err := os.CreateTemp(filepath.Dir(path), ".tmp-*")
	if err != nil {
		return err
	}
	_, err = f.Write(b)
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = t.rename(f.Name(), path)
	}
	if err != nil {
		_ = os.Remove(f.Name())
	}
	return err
}

// syncDir puts a folder's renames on the disk: without it a power cut can
// take back a write that was reported as done.
func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	return errors.Join(d.Sync(), d.Close())
}
