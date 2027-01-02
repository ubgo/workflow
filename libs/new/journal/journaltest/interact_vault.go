package journaltest

import (
	"bytes"
	"context"
	"fmt"
	"math/rand/v2"
	"sync"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/codec"
)

// errKeyService is an outage that passes.
var errKeyService error = outage{}

type outage struct{}

func (outage) Error() string   { return "the key service does not answer" }
func (outage) Temporary() bool { return true }

// vault is an encrypting codec whose key service comes and goes, and whose keys
// rotate.
type vault struct {
	mu    sync.Mutex
	r     *rand.Rand
	chaos bool
	codec workflow.Codec // the one that never fails
	keys  codec.Keys
	made  int
}

func newVault(r *rand.Rand) *vault {
	v := &vault{r: r, chaos: true}
	v.keys = codec.Keys{Seal: []codec.Key{v.key("s")}, Hash: []codec.Key{v.key("h")}}
	v.build()
	return v
}

// key makes up a key: its bytes say so.
func (v *vault) key(kind string) codec.Key {
	v.made++
	return codec.Key{ID: fmt.Sprintf("%s%d", kind, v.made), Secret: bytes.Repeat([]byte{byte(v.made)}, 32)}
}

func (v *vault) build() {
	c, err := codec.Encrypted(codec.JSON(), v.keys)
	if err != nil {
		panic(err)
	}
	v.codec = c
}

func (v *vault) rotate(seal bool) string {
	list := &v.keys.Hash
	kind := "h"
	if seal {
		list, kind = &v.keys.Seal, "s"
	}
	k := v.key(kind)
	*list = append([]codec.Key{k}, *list...)
	v.build()
	return k.ID
}

// foreign gives the vault keys nobody else has.
func (v *vault) foreign() {
	v.chaos, v.made = false, 100
	v.keys = codec.Keys{Seal: []codec.Key{v.key("x")}, Hash: []codec.Key{v.key("y")}}
	v.build()
}

func (v *vault) calm() {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.chaos = false
}

func (v *vault) down() bool {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.chaos && v.r.IntN(150) == 0
}

func (v *vault) Name() string { return v.codec.Name() }

func (v *vault) Marshal(ctx context.Context, i workflow.CodecInfo, x any) ([]byte, error) {
	if v.down() {
		return nil, errKeyService
	}
	return v.codec.Marshal(ctx, i, x)
}

func (v *vault) Unmarshal(ctx context.Context, i workflow.CodecInfo, b []byte, x any) error {
	if v.down() {
		return errKeyService
	}
	return v.codec.Unmarshal(ctx, i, b, x)
}

func (v *vault) KeyHashID() string { return v.codec.(workflow.KeyHasher).KeyHashID() }

func (v *vault) KeyHash(ctx context.Context, id string, b []byte) ([]byte, error) {
	if v.down() {
		return nil, errKeyService
	}
	return v.codec.(workflow.KeyHasher).KeyHash(ctx, id, b)
}
