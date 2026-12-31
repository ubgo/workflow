package sqlstore

import (
	"reflect"
	"testing"
	"time"

	"github.com/ubgo/workflow/journal"
)

// rowFromMeta names the RunRow fields that come from the row's columns or
// its lease, not from the journal state; every other field must be filled
// from the state by stateRow.
var rowFromMeta = map[string]bool{
	"Records": true, "KeepKey": true, "LibraryKey": true, "Tick": true, "Queue": true,
	"Priority": true, "Source": true, "LeaseEnd": true, "Node": true, "FullKey": true,
}

// rowStateName maps a RunRow field to the RunState field it is read from,
// where the names differ.
var rowStateName = map[string]string{"ID": "Run", "InputFP": "StartFP"}

// TestStateRowCarriesEveryField fills every field of a RunState and checks
// that stateRow copies each one the RunRow names, so a field the engine adds
// to both can never be dropped by sqlstore's reads (ChangedBy was).
func TestStateRowCarriesEveryField(t *testing.T) {
	var st journal.RunState
	fill(reflect.ValueOf(&st).Elem())
	row := stateRow(&st, 0)
	rv, sv := reflect.ValueOf(row), reflect.ValueOf(st)
	rt := rv.Type()
	for i := 0; i < rt.NumField(); i++ {
		name := rt.Field(i).Name
		if rowFromMeta[name] || !rt.Field(i).IsExported() {
			continue
		}
		from := name
		if n, ok := rowStateName[name]; ok {
			from = n
		}
		f := sv.FieldByName(from)
		if !f.IsValid() {
			t.Errorf("RunRow.%s has no RunState field %s: add it to rowFromMeta or rowStateName", name, from)
			continue
		}
		if !reflect.DeepEqual(rv.Field(i).Interface(), f.Interface()) {
			t.Errorf("stateRow drops RunRow.%s (state %v, row %v)", name, f.Interface(), rv.Field(i).Interface())
		}
	}
}

// fill sets every settable field of v to a non-zero value.
func fill(v reflect.Value) {
	if v.Type() == reflect.TypeOf(time.Time{}) {
		v.Set(reflect.ValueOf(time.Unix(1700000000, 0).UTC()))
		return
	}
	switch v.Kind() {
	case reflect.String:
		v.SetString("x")
	case reflect.Bool:
		v.SetBool(true)
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		v.SetInt(3)
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		v.SetUint(3)
	case reflect.Float32, reflect.Float64:
		v.SetFloat(0.5)
	case reflect.Ptr:
		e := reflect.New(v.Type().Elem())
		fill(e.Elem())
		v.Set(e)
	case reflect.Slice:
		s := reflect.MakeSlice(v.Type(), 1, 1)
		fill(s.Index(0))
		v.Set(s)
	case reflect.Map:
		m := reflect.MakeMap(v.Type())
		k, e := reflect.New(v.Type().Key()).Elem(), reflect.New(v.Type().Elem()).Elem()
		fill(k)
		fill(e)
		m.SetMapIndex(k, e)
		v.Set(m)
	case reflect.Struct:
		for i := 0; i < v.NumField(); i++ {
			if f := v.Type().Field(i); f.IsExported() || f.Anonymous { // the fields of an embedded struct are the outer one's
				fill(v.Field(i))
			}
		}
	case reflect.Interface:
		// an error or any: left nil unless a concrete value fits
		if v.Type().NumMethod() == 0 {
			v.Set(reflect.ValueOf("x"))
		}
	}
}
