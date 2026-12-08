package eventsourced_test

import (
	"context"
	"errors"
	"sort"
	"strings"
	"testing"

	es "github.com/tigawanna/locally-first/packages/event-sourced-go"
)

// queryDevice loads every fixture row into JSONTables.
func queryDevice(t *testing.T) (realDevice, realFixture) {
	t.Helper()
	ctx := context.Background()
	fixture := loadRealFixture(t)
	device := openRealDevice(t, fixture.collectionNames(), nil)
	err := device.engine.Write(ctx, func(w *es.Writer) error {
		for name, rows := range fixture.Collections {
			for _, row := range rows {
				if err := w.Insert(ctx, name, row); err != nil {
					return err
				}
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return device, fixture
}

func runQuery(t *testing.T, device realDevice, collection string, query es.Query) []es.Payload {
	t.Helper()
	rows, err := device.tables[collection].Query(context.Background(), device.pool, query)
	if err != nil {
		t.Fatal(err)
	}
	return rows
}

func ids(rows []es.Payload) []string {
	out := make([]string, len(rows))
	for index, row := range rows {
		out[index] = es.KeyString(row["id"])
	}
	return out
}

func idsWhere(rows []es.Payload, keep func(es.Payload) bool) []string {
	var out []string
	for _, row := range rows {
		if keep(row) {
			out = append(out, es.KeyString(row["id"]))
		}
	}
	sort.Strings(out)
	return out
}

func sameSet(t *testing.T, label string, got, want []string) {
	t.Helper()
	sorted := append([]string(nil), got...)
	sort.Strings(sorted)
	if strings.Join(sorted, ",") != strings.Join(want, ",") {
		t.Fatalf("%s: got %v, want %v", label, sorted, want)
	}
}

func TestQueryFiltersRealRows(t *testing.T) {
	device, fixture := queryDevice(t)
	skills := fixture.Collections["resumeSkill"]
	resumes := fixture.Collections["resume"]
	first := skills[0]["name"].(string)

	t.Run("eq", func(t *testing.T) {
		got := runQuery(t, device, "resumeSkill", es.Query{Where: &es.Filter{Field: "name", Op: es.OpEq, Value: first}})
		sameSet(t, "eq", ids(got), idsWhere(skills, func(r es.Payload) bool { return r["name"] == first }))
	})
	t.Run("in", func(t *testing.T) {
		names := []any{skills[0]["name"], skills[1]["name"], "not-a-skill"}
		got := runQuery(t, device, "resumeSkill", es.Query{Where: &es.Filter{Field: "name", Op: es.OpIn, Value: names}})
		sameSet(t, "in", ids(got), idsWhere(skills, func(r es.Payload) bool {
			return r["name"] == names[0] || r["name"] == names[1]
		}))
	})
	t.Run("ilike is case-insensitive, like is not", func(t *testing.T) {
		needle := strings.ToUpper(first[:3])
		ilike := runQuery(t, device, "resumeSkill", es.Query{Where: &es.Filter{Field: "name", Op: es.OpILike, Value: "%" + needle + "%"}})
		sameSet(t, "ilike", ids(ilike), idsWhere(skills, func(r es.Payload) bool {
			return strings.Contains(strings.ToLower(r["name"].(string)), strings.ToLower(needle))
		}))
		like := runQuery(t, device, "resumeSkill", es.Query{Where: &es.Filter{Field: "name", Op: es.OpLike, Value: "%" + needle + "%"}})
		sameSet(t, "like", ids(like), idsWhere(skills, func(r es.Payload) bool {
			return strings.Contains(r["name"].(string), needle)
		}))
	})
	t.Run("numbers", func(t *testing.T) {
		got := runQuery(t, device, "resumeSkill", es.Query{Where: &es.Filter{Field: "sortOrder", Op: es.OpGte, Value: 2}})
		sameSet(t, "gte", ids(got), idsWhere(skills, func(r es.Payload) bool { return r["sortOrder"].(int64) >= 2 }))
	})
	t.Run("nested object, array index and boolean", func(t *testing.T) {
		var contact any
		for _, resume := range resumes {
			if layout, ok := resume["layout"].(map[string]any); ok {
				contact = layout["contacts"].([]any)[0]
			}
		}
		got := runQuery(t, device, "resume", es.Query{Where: &es.Filter{And: []es.Filter{
			{Field: "layout.contacts.0", Op: es.OpEq, Value: contact},
			{Field: "layout.sections.0.enabled", Op: es.OpEq, Value: true},
		}}})
		sameSet(t, "nested", ids(got), idsWhere(resumes, func(r es.Payload) bool {
			layout, _ := r["layout"].(map[string]any)
			contacts, _ := layout["contacts"].([]any)
			return len(contacts) > 0 && contacts[0] == contact
		}))
	})
	t.Run("null, or, not", func(t *testing.T) {
		got := runQuery(t, device, "resumeSkill", es.Query{Where: &es.Filter{Field: "embedding", Op: es.OpIsNull, Value: true}})
		if len(got) != len(skills) {
			t.Fatalf("isNull: got %d, want %d", len(got), len(skills))
		}
		either := runQuery(t, device, "resumeSkill", es.Query{Where: &es.Filter{Or: []es.Filter{
			{Field: "name", Op: es.OpEq, Value: skills[0]["name"]},
			{Field: "name", Op: es.OpEq, Value: skills[1]["name"]},
		}}})
		rest := runQuery(t, device, "resumeSkill", es.Query{Where: &es.Filter{Not: &es.Filter{Or: []es.Filter{
			{Field: "name", Op: es.OpEq, Value: skills[0]["name"]},
			{Field: "name", Op: es.OpEq, Value: skills[1]["name"]},
		}}}})
		if len(either)+len(rest) != len(skills) {
			t.Fatalf("or + not(or) = %d + %d, want %d", len(either), len(rest), len(skills))
		}
	})
}

func TestQueryOrdersPagesAndCounts(t *testing.T) {
	device, fixture := queryDevice(t)
	skills := fixture.Collections["resumeSkill"]
	ctx := context.Background()

	want := append([]es.Payload(nil), skills...)
	sort.SliceStable(want, func(i, j int) bool {
		left, right := want[i]["name"].(string), want[j]["name"].(string)
		if left != right {
			return left > right
		}
		return es.KeyString(want[i]["id"]) < es.KeyString(want[j]["id"])
	})
	var paged []string
	for offset := 0; offset < len(skills); offset += 7 {
		page := runQuery(t, device, "resumeSkill", es.Query{
			OrderBy: []es.OrderTerm{{Field: "name", Desc: true}}, Limit: 7, Offset: offset,
		})
		paged = append(paged, ids(page)...)
	}
	if strings.Join(paged, ",") != strings.Join(ids(want), ",") {
		t.Fatalf("paged order differs\n got %v\nwant %v", paged, ids(want))
	}

	total, err := device.tables["resumeSkill"].Count(ctx, device.pool, nil)
	if err != nil || total != len(skills) {
		t.Fatalf("count all = %d %v, want %d", total, err, len(skills))
	}
	filter := &es.Filter{Field: "sortOrder", Op: es.OpLt, Value: 2}
	counted, err := device.tables["resumeSkill"].Count(ctx, device.pool, filter)
	if err != nil {
		t.Fatal(err)
	}
	if listed := runQuery(t, device, "resumeSkill", es.Query{Where: filter}); counted != len(listed) {
		t.Fatalf("count %d != query %d", counted, len(listed))
	}
}

func TestQueryRejectsUnsafeInput(t *testing.T) {
	device, fixture := queryDevice(t)
	ctx := context.Background()
	table := device.tables["resumeSkill"]

	for _, field := range []string{"name; DROP TABLE resumeSkill", "name')", "a..b", ""} {
		_, err := table.Query(ctx, device.pool, es.Query{Where: &es.Filter{Field: field, Op: es.OpEq, Value: "x"}})
		if !errors.Is(err, es.ErrBadQuery) {
			t.Fatalf("field %q: err = %v, want ErrBadQuery", field, err)
		}
	}
	if _, err := table.Query(ctx, device.pool, es.Query{Where: &es.Filter{Field: "name", Op: "regex", Value: "x"}}); !errors.Is(err, es.ErrBadQuery) {
		t.Fatalf("unknown op: %v", err)
	}
	// Values are always bound: a quote-laden value is just a string that matches nothing.
	got := runQuery(t, device, "resumeSkill", es.Query{Where: &es.Filter{Field: "name", Op: es.OpEq, Value: "x' OR '1'='1"}})
	if len(got) != 0 {
		t.Fatalf("injection value matched %d rows", len(got))
	}
	if total, _ := table.Count(ctx, device.pool, nil); total != len(fixture.Collections["resumeSkill"]) {
		t.Fatal("table changed after unsafe queries")
	}
}
