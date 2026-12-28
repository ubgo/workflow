package sdktest

import (
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	wfotel "github.com/ubgo/workflow/otel"
)

func TestLabels(t *testing.T) {
	job := workflow.Define("otel-labels", func(ctx workflow.Ctx, in item) (item, error) { return in, nil })
	labels := workflow.Labels(map[string]string{"region": "eu", "customer": "c-9"})
	for _, c := range []struct {
		name string
		opts []wfotel.Option
		want map[string]string
	}{
		{"default", nil, map[string]string{}},
		{"some", []wfotel.Option{wfotel.WithLabels("region")}, map[string]string{"workflow.label.region": "eu"}},
		{"all", []wfotel.Option{wfotel.WithAllLabels()}, map[string]string{"workflow.label.region": "eu", "workflow.label.customer": "c-9"}},
		{"tenant", []wfotel.Option{wfotel.WithTenant("customer")}, map[string]string{wfotel.AttrTenant: "c-9"}},
		{"tenant missing", []wfotel.Option{wfotel.WithTenant("account")}, map[string]string{}},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := newRig(t, c.opts...)
			if _, err := onEngine(r, job, item{1}, labels); err != nil {
				t.Fatal(err)
			}
			body := r.named("workflow.body")
			if len(body) != 1 {
				t.Fatalf("spans %v", r.ended())
			}
			got := map[string]string{}
			for _, kv := range body[0].Attributes() {
				if k := string(kv.Key); strings.HasPrefix(k, wfotel.AttrLabelPrefix) || k == wfotel.AttrTenant {
					got[k] = kv.Value.Emit()
				}
			}
			if len(got) != len(c.want) {
				t.Fatalf("label attributes %v, want %v", got, c.want)
			}
			for k, v := range c.want {
				if got[k] != v {
					t.Errorf("%s = %q, want %q", k, got[k], v)
				}
			}
			for k := range r.keys(wfotel.MetricTryDuration) {
				if strings.HasPrefix(k, wfotel.AttrLabelPrefix) || k == wfotel.AttrTenant {
					t.Errorf("metric attribute %s", k)
				}
			}
		})
	}
}
