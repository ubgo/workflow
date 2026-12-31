package journal

import (
	"encoding/json"
	"hash/crc32"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"
)

// TestASavedStateIsRead reads a state as a store keeps it since v0.3, with every
// field set, and wants each value in the field it was written from. The value of
// a field in testdata/runstate.json is made from the Go name of the field, so one
// that lands in another field is seen.
//
// Runs are saved in this form, so the file is never written anew. A field that
// the file does not have is a new one, and is passed over.
func TestASavedStateIsRead(t *testing.T) {
	b, err := os.ReadFile("testdata/runstate.json")
	if err != nil {
		t.Fatal(err)
	}
	var st RunState
	var file any
	if err := json.Unmarshal(b, &st); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(b, &file); err != nil {
		t.Fatal(err)
	}
	wantSaved(t, "RunState", "", file, reflect.ValueOf(st))

	// It is written again under the same names.
	if b, err = json.Marshal(st); err != nil {
		t.Fatal(err)
	}
	var again any
	if err := json.Unmarshal(b, &again); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(again, file) {
		t.Errorf("written again it is\n%s", b)
	}
}

// numberOf is the number that the file has for a field.
func numberOf(name string) int64 {
	return int64(crc32.ChecksumIEEE([]byte(name))%1_000_000) + 1
}

// wantSaved compares v, read from the part of the file, with what the file has for
// the field called name. at is where it is, for the message.
func wantSaved(t *testing.T, at, name string, file any, v reflect.Value) {
	t.Helper()
	var got, want any
	switch v.Kind() {
	case reflect.Pointer:
		if v.IsNil() {
			t.Errorf("%s is nil", at)
			return
		}
		wantSaved(t, at, name, file, v.Elem())
		return
	case reflect.Slice:
		if v.Type().Elem().Kind() == reflect.Uint8 {
			got, want = string(v.Bytes()), name
			break
		}
		if v.Len() != 1 {
			t.Errorf("%s has %d elements, want 1", at, v.Len())
			return
		}
		wantSaved(t, at+"[0]", name, file.([]any)[0], v.Index(0))
		return
	case reflect.Map:
		if v.Len() != 1 {
			t.Errorf("%s has %d entries, want 1", at, v.Len())
			return
		}
		for _, k := range v.MapKeys() {
			for key, elem := range file.(map[string]any) {
				wantSaved(t, at+" key", name, key, k)
				wantSaved(t, at+"["+key+"]", name, elem, v.MapIndex(k))
			}
		}
		return
	case reflect.Struct:
		if when, ok := v.Interface().(time.Time); ok {
			got, want = when.Unix(), numberOf(name)
			break
		}
		wantSavedFields(t, at, file.(map[string]any), v)
		return
	case reflect.String:
		got, want = v.String(), name
	case reflect.Bool:
		got, want = v.Bool(), true
	case reflect.Int, reflect.Int64:
		got, want = v.Int(), numberOf(name)
	default:
		t.Errorf("%s is a %s, which this test cannot compare", at, v.Kind())
		return
	}
	if got != want {
		t.Errorf("%s is %v, want %v", at, got, want)
	}
}

// wantSavedFields compares each field that the file has of a struct.
func wantSavedFields(t *testing.T, at string, file map[string]any, v reflect.Value) {
	t.Helper()
	fields := map[string]reflect.StructField{}
	for _, f := range reflect.VisibleFields(v.Type()) {
		if name, _, _ := strings.Cut(f.Tag.Get("json"), ","); f.IsExported() && !f.Anonymous && name != "-" {
			fields[name] = f
		}
	}
	for key, value := range file {
		f, ok := fields[key]
		if !ok {
			t.Errorf("%s: no field reads %q", at, key)
			continue
		}
		wantSaved(t, at+"."+f.Name, f.Name, value, v.FieldByIndex(f.Index))
	}
}
