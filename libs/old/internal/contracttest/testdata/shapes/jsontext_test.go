//go:build go1.27 && goexperiment.jsonv2

// TestGeneratedShapes compiles this file with the root package, on a Go that has
// encoding/json/jsontext.

package workflow

import (
	"encoding/json/jsontext"
	"errors"
	"reflect"
	"testing"
)

type (
	quietTo   struct{ N int }
	quietFrom struct{ N int }
	dropsTo   struct {
		quietTo `json:"M"`
		Need    string `workflow:"required"`
	}
	dropsFrom struct {
		quietFrom `json:"M"`
		Need      string `workflow:"required"`
	}
)

func (*quietTo) MarshalJSONTo(*jsontext.Encoder) error       { return nil }
func (*quietFrom) UnmarshalJSONFrom(*jsontext.Decoder) error { return nil }

// The methods only a Go with encoding/json/jsontext can have count too.
func TestRequiredNeedsPlainTagsForStreams(t *testing.T) {
	for _, v := range []any{dropsTo{}, dropsFrom{}} {
		if err := plainTags(reflect.TypeOf(v)); !errors.Is(err, ErrMisuse) {
			t.Errorf("%T: %v", v, err)
		}
	}
}
