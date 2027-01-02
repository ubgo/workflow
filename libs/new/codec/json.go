package codec

import (
	"context"
	"encoding/json"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// JSON is the codec a host uses when it is given none.
func JSON() workflow.Codec { return plainJSON{} }

type plainJSON struct{}

func (plainJSON) Name() string { return journal.JSONCodec }

func (plainJSON) Marshal(_ context.Context, _ workflow.CodecInfo, v any) ([]byte, error) {
	return json.Marshal(v)
}

func (plainJSON) Unmarshal(_ context.Context, _ workflow.CodecInfo, b []byte, v any) error {
	return json.Unmarshal(b, v)
}
