package contracttest

import (
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

// TestGeneratedShapes makes random struct types from a seed, plants one secret
// at a time, and compares the check with what encoding/json really writes. What
// json writes also has every required field. Go cannot make types with methods
// at run time, so the types are written as source and compiled with the root
// package by an overlay, where checkShapes judges them; nothing is written into
// the repository.
//
//	WORKFLOW_SHAPES_SEED=7 WORKFLOW_SHAPES_COUNT=3000 go test -run TestGeneratedShapes -v ./internal/contracttest
//
// GOEXPERIMENT and GOTOOLCHAIN choose the json that is compared.
func TestGeneratedShapes(t *testing.T) {
	seed, count := shapesSetting(t, "WORKFLOW_SHAPES_SEED", 1), shapesSetting(t, "WORKFLOW_SHAPES_COUNT", 400)
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	src, overlay := filepath.Join(dir, "shapes.go"), filepath.Join(dir, "overlay.json")
	hasTo := exec.Command("go", "list", "encoding/json/jsontext").Run() == nil // Go 1.27's MarshalJSONTo
	added := map[string]string{filepath.Join(root, "zz_shapes_test.go"): src}
	if hasTo {
		added[filepath.Join(root, "zz_jsontext_test.go")] = filepath.Join(root, "internal", "contracttest", "testdata", "shapes", "jsontext_test.go")
	}
	list, err := json.Marshal(map[string]any{"Replace": added})
	if err != nil {
		t.Fatal(err)
	}
	for name, b := range map[string][]byte{src: shapesSource(uint64(seed), count, hasTo), overlay: list} {
		if err := os.WriteFile(name, b, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	cmd := exec.CommandContext(t.Context(), "go", "test", "-count=1", "-timeout=10m", "-vet=off", "-v", "-overlay", overlay, "-run", "^(TestShapesInside|TestRequiredNeedsPlainTagsForStreams)$", ".")
	cmd.Dir = root
	cmd.WaitDelay = 10 * time.Second
	out, err := cmd.CombinedOutput()
	if err != nil || !strings.Contains(string(out), "shapes: ") {
		t.Fatalf("seed %d, %d types: %v\n%s", seed, count, err, out)
	}
	for _, l := range strings.Split(string(out), "\n") {
		if _, said, ok := strings.Cut(l, "shapes: "); ok {
			t.Logf("seed %d, %d types: %s", seed, count, said)
		}
	}
}

func shapesSetting(t *testing.T, name string, or int) int {
	s := os.Getenv(name)
	if s == "" {
		return or
	}
	n, err := strconv.Atoi(s)
	if err != nil || n < 1 {
		t.Fatalf("%s=%q: want a number of 1 or more", name, s)
	}
	return n
}

// shapesSource is the generated file: the types, and a call of checkShapes.
func shapesSource(seed uint64, count int, hasTo bool) []byte {
	r := rand.New(rand.NewPCG(seed, 14))
	one := func(ss ...string) string { return ss[r.IntN(len(ss))] }
	var b strings.Builder
	b.WriteString("package workflow\n\nimport (\n\t\"testing\"\n")
	if hasTo {
		b.WriteString("\t\"encoding/json/jsontext\"\n")
	}
	b.WriteString(")\n\n")
	names := make([]string, count)
	isStruct := make([]bool, count)
	for i := range count {
		names[i] = shapeName(i)
		later := func() int { return min(count-1, i+1+r.IntN(4)) }
		earlier := func() int { return max(0, i-1-r.IntN(min(max(i, 1), 14))) } // near ones, so shapes nest
		typ := func() string {
			if i == 0 || r.IntN(3) == 0 {
				return one("*mxTok", "string", "int", "any", "*mxTok")
			}
			if r.IntN(12) == 0 { // a type still to come, so that types hold each other
				return one("*", "[]", "map[string]", "[]*") + shapeName(later())
			}
			return one("", "*", "[]", "[2]", "map[string]", "[]*") + names[earlier()]
		}
		if isStruct[i] = r.IntN(8) > 0; !isStruct[i] {
			fmt.Fprintf(&b, "type %s %s\n", names[i], one("[]", "map[string]", "[1]")+typ())
		} else {
			fmt.Fprintf(&b, "type %s struct {\n", names[i])
			used := map[string]bool{}
			for range 1 + r.IntN(4) {
				if i > 0 && r.IntN(2) == 0 {
					j := earlier()
					switch r.IntN(40) { // itself, or one still to come: a circle
					case 0:
						j = i
					case 1:
						j = later()
					}
					if used[shapeName(j)] {
						continue
					}
					used[shapeName(j)] = true
					star := one("", "", "*")
					if j >= i {
						star = "*"
					} else if !isStruct[j] {
						star = ""
					}
					fmt.Fprintf(&b, "\t%s%s%s\n", star, shapeName(j), shapesTag(r, 12, i > count/2))
					continue
				}
				f := one("Key", "Need", "N", "M", "hidden")
				if used[f] {
					continue
				}
				used[f] = true
				ft, tag := typ(), shapesTag(r, 4, i > count/2)
				if f == "Need" && r.IntN(4) > 0 { // never null, so what json writes always has it
					ft, tag = one("string", "int"), " `"+strings.TrimSpace(strings.Trim(tag, " `")+` workflow:"required"`)+"`"
				}
				fmt.Fprintf(&b, "\t%s %s%s\n", f, ft, tag)
			}
			b.WriteString("}\n")
		}
		star := one("", "*")
		switch r.IntN(16) {
		case 0, 1:
			fmt.Fprintf(&b, "func (%s%s) MarshalJSON() ([]byte, error) { return []byte(`\"R\"`), nil }\n", star, names[i])
		case 2, 3:
			fmt.Fprintf(&b, "func (%s%s) MarshalText() ([]byte, error) { return []byte(`R`), nil }\n", star, names[i])
		case 4:
			if r.IntN(2) == 0 && hasTo { // drawn first, so a seed makes the same types on every Go version
				fmt.Fprintf(&b, "func (%s%s) MarshalJSONTo(e *jsontext.Encoder) error { return e.WriteToken(jsontext.String(`R`)) }\n", star, names[i])
			} else {
				fmt.Fprintf(&b, "func (%s%s) AppendText(b []byte) ([]byte, error) { return append(b, 'R'), nil }\n", star, names[i])
			}
		case 6, 7: // read by json only: they decide what Go 1.27 drops, and where the required check stops
			switch r.IntN(8) {
			case 0:
				fmt.Fprintf(&b, "func (*%s) UnmarshalJSON([]byte) error { return nil }\n", names[i])
			case 1:
				fmt.Fprintf(&b, "func (*%s) UnmarshalText([]byte) error { return nil }\n", names[i])
			case 2:
				if hasTo {
					fmt.Fprintf(&b, "func (*%s) UnmarshalJSONFrom(*jsontext.Decoder) error { return nil }\n", names[i])
				}
			case 3, 4:
				fmt.Fprintf(&b, "func (%s%s) IsZero() bool { return false }\n", star, names[i])
			case 5: // another signature: not json's
				fmt.Fprintf(&b, "func (%s%s) AppendText(string) {}\n", star, names[i])
			}
		case 5:
			if r.IntN(4) == 0 {
				fmt.Fprintf(&b, "func (%s%s) WorkflowSecret() {}\n", star, names[i])
			}
		}
	}
	if hasTo {
		b.WriteString("var _ jsontext.Kind\n")
	}
	fmt.Fprintf(&b, "\nfunc TestShapesInside(t *testing.T) {\n\tcheckShapes(t, %d, []any{\n", seed)
	for _, n := range names {
		fmt.Fprintf(&b, "\t\tnew(%s),\n", n)
	}
	b.WriteString("\t})\n}\n")
	return []byte(b.String())
}

// shapeName is the name of the nth type: every third one is exported.
func shapeName(n int) string {
	if n%3 == 0 {
		return fmt.Sprintf("Gx%d", n)
	}
	return fmt.Sprintf("gx%d", n)
}

// shapesTag is a json tag for one field in n. Only the later half of the types
// has odd ones, so that the earlier half has no such excuse for a refusal.
func shapesTag(r *rand.Rand, n int, odd bool) string {
	if r.IntN(n) > 0 {
		return ""
	}
	tags := []string{"Key", "Need", "N", "M", "Key,omitempty", ",omitempty", "-", "-,", ",omitzero"}
	if odd && r.IntN(4) == 0 {
		tags = []string{"Key,case:strict", "Need,case:ignore", "it's", "Key🙂", ",embed", "N,embed", "Key,zzz"}
	}
	return fmt.Sprintf(" `json:\"%s\"`", tags[r.IntN(len(tags))])
}
