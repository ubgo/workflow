package changelog

import "testing"

const sample = `# Changelog

## [Unreleased]

### Added

## [0.4.0, every module] - 2027-02-01

### Upgrade

- Run the migration.

## [store 0.3.2] - 2027-01-20

### Upgrading from 0.1

- Rename it.

### Added

- More.

## [0.3.1, store/outbox 0.3.1] - 2027-01-10
`

func TestParse(t *testing.T) {
	l, err := parse(sample)
	if err != nil {
		t.Fatal(err)
	}
	if len(l) != 4 {
		t.Fatalf("sections = %d, want 4", len(l))
	}
	for i, want := range []string{"", "- Run the migration.\n", "- Rename it.\n", ""} {
		if l[i].Upgrade != want {
			t.Errorf("[%s] upgrade = %q, want %q", l[i].Heading, l[i].Upgrade, want)
		}
	}
	for module, want := range map[string]string{Root: "v0.4.0", "store": "v0.4.0", "store/outbox": "v0.4.0"} {
		if v, ok := l.Newest(module); !ok || v.String() != want {
			t.Errorf("newest %q = %v, %v, want %s", module, v, ok, want)
		}
		if _, ok := l[0].Version(module); ok {
			t.Errorf("[Unreleased] names a version of %q", module)
		}
	}
	if v, ok := l[2:].Newest("store"); !ok || v.String() != "v0.3.2" {
		t.Errorf("store = %v, %v", v, ok)
	}
	if v, ok := l[2:].Newest("other"); ok {
		t.Errorf("a module no heading names has version %v", v)
	}
}

func TestParseRefuses(t *testing.T) {
	for _, bad := range []string{"", "# Changelog\n", "## [soon]\n", "## [store v0.3.0]\n", "## [store 0.3.0, every module]\n"} {
		if l, err := parse(bad); err == nil {
			t.Errorf("parse(%q) = %v, want an error", bad, l)
		}
	}
}
