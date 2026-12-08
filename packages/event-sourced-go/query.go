package eventsourced

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
)

// Query selects rows from a JSONTable by fields of the stored payload. It is
// plain data, so a frontend can send it over a binding: hosts expose one
// generic query instead of a hand-written method per screen.
type Query struct {
	Where   *Filter     `json:"where,omitempty"`
	OrderBy []OrderTerm `json:"orderBy,omitempty"`
	// Limit 0 means no limit.
	Limit  int `json:"limit,omitempty"`
	Offset int `json:"offset,omitempty"`
}

// Filter is one node of a where tree: either a combinator (And, Or, Not) or a
// comparison (Field, Op, Value). Field is a payload path such as "name" or
// "layout.sections.0.key".
type Filter struct {
	And   []Filter `json:"and,omitempty"`
	Or    []Filter `json:"or,omitempty"`
	Not   *Filter  `json:"not,omitempty"`
	Field string   `json:"field,omitempty"`
	Op    FilterOp `json:"op,omitempty"`
	Value any      `json:"value,omitempty"`
}

// FilterOp is a comparison operator.
type FilterOp string

const (
	OpEq     FilterOp = "eq"
	OpNeq    FilterOp = "neq"
	OpGt     FilterOp = "gt"
	OpGte    FilterOp = "gte"
	OpLt     FilterOp = "lt"
	OpLte    FilterOp = "lte"
	OpIn     FilterOp = "in"
	OpLike   FilterOp = "like"   // case-sensitive, % and _ wildcards
	OpILike  FilterOp = "ilike"  // case-insensitive
	OpIsNull FilterOp = "isNull" // Value true: IS NULL, false: IS NOT NULL
)

// OrderTerm sorts by one payload path. Nulls is "first", "last" or "" (SQLite
// default: first ascending, last descending).
type OrderTerm struct {
	Field string `json:"field"`
	Desc  bool   `json:"desc,omitempty"`
	Nulls string `json:"nulls,omitempty"`
}

// ErrBadQuery means a Query could not be compiled: an unknown operator, an
// invalid field path, or a value of the wrong shape.
var ErrBadQuery = errors.New("es: bad query")

const maxFilterNodes = 256

var pathSegment = regexp.MustCompile(`^(?:[A-Za-z_$][A-Za-z0-9_$]*|[0-9]+)$`)

// jsonPath turns "layout.sections.0.key" into "$.layout.sections[0].key".
func jsonPath(field string) (string, error) {
	if field == "" {
		return "", fmt.Errorf("%w: empty field", ErrBadQuery)
	}
	var path strings.Builder
	path.WriteString("$")
	for _, segment := range strings.Split(field, ".") {
		if !pathSegment.MatchString(segment) {
			return "", fmt.Errorf("%w: invalid field %q", ErrBadQuery, field)
		}
		if segment[0] >= '0' && segment[0] <= '9' {
			path.WriteString("[" + segment + "]")
		} else {
			path.WriteString("." + segment)
		}
	}
	return path.String(), nil
}

type compiler struct {
	payload string
	args    []any
	nodes   int
}

func (c *compiler) value(field string) (string, error) {
	path, err := jsonPath(field)
	if err != nil {
		return "", err
	}
	c.args = append(c.args, path)
	return "json_extract(" + c.payload + ", ?)", nil
}

// bind adds a comparison value; booleans compare as json_extract returns them.
func (c *compiler) bind(value any) string {
	switch typed := value.(type) {
	case bool:
		if typed {
			c.args = append(c.args, 1)
		} else {
			c.args = append(c.args, 0)
		}
	default:
		c.args = append(c.args, value)
	}
	return "?"
}

func (c *compiler) filter(node Filter) (string, error) {
	c.nodes++
	if c.nodes > maxFilterNodes {
		return "", fmt.Errorf("%w: more than %d filter nodes", ErrBadQuery, maxFilterNodes)
	}
	switch {
	case len(node.And) > 0:
		return c.group(node.And, " AND ")
	case len(node.Or) > 0:
		return c.group(node.Or, " OR ")
	case node.Not != nil:
		inner, err := c.filter(*node.Not)
		if err != nil {
			return "", err
		}
		return "NOT (" + inner + ")", nil
	}

	column, err := c.value(node.Field)
	if err != nil {
		return "", err
	}
	switch node.Op {
	case OpEq:
		if node.Value == nil {
			return column + " IS NULL", nil
		}
		return column + " = " + c.bind(node.Value), nil
	case OpNeq:
		return column + " IS NOT " + c.bind(node.Value), nil
	case OpGt, OpGte, OpLt, OpLte:
		operator := map[FilterOp]string{OpGt: ">", OpGte: ">=", OpLt: "<", OpLte: "<="}[node.Op]
		return column + " " + operator + " " + c.bind(node.Value), nil
	case OpIn:
		values, ok := node.Value.([]any)
		if !ok {
			return "", fmt.Errorf("%w: in needs a list for %q", ErrBadQuery, node.Field)
		}
		if len(values) == 0 {
			return "0", nil
		}
		marks := make([]string, len(values))
		for index, value := range values {
			marks[index] = c.bind(value)
		}
		return column + " IN (" + strings.Join(marks, ", ") + ")", nil
	case OpLike, OpILike:
		pattern, ok := node.Value.(string)
		if !ok {
			return "", fmt.Errorf("%w: %s needs a string for %q", ErrBadQuery, node.Op, node.Field)
		}
		if node.Op == OpILike {
			return "lower(" + column + ") LIKE lower(" + c.bind(pattern) + ")", nil
		}
		return column + " GLOB " + c.bind(likeToGlob(pattern)), nil
	case OpIsNull:
		if want, _ := node.Value.(bool); want || node.Value == nil {
			return column + " IS NULL", nil
		}
		return column + " IS NOT NULL", nil
	default:
		return "", fmt.Errorf("%w: unknown operator %q", ErrBadQuery, node.Op)
	}
}

func (c *compiler) group(nodes []Filter, joiner string) (string, error) {
	parts := make([]string, 0, len(nodes))
	for _, node := range nodes {
		part, err := c.filter(node)
		if err != nil {
			return "", err
		}
		parts = append(parts, "("+part+")")
	}
	return strings.Join(parts, joiner), nil
}

// likeToGlob converts a SQL LIKE pattern to a case-sensitive GLOB pattern.
func likeToGlob(pattern string) string {
	var glob strings.Builder
	for _, char := range pattern {
		switch char {
		case '%':
			glob.WriteRune('*')
		case '_':
			glob.WriteRune('?')
		case '*', '?', '[', ']':
			glob.WriteString("[" + string(char) + "]")
		default:
			glob.WriteRune(char)
		}
	}
	return glob.String()
}

// compileQuery returns the WHERE/ORDER BY/LIMIT tail and its arguments.
func compileQuery(query Query, withOrder bool) (string, []any, error) {
	c := &compiler{payload: jsonTablePayloadColumn}
	var sql strings.Builder
	if query.Where != nil {
		where, err := c.filter(*query.Where)
		if err != nil {
			return "", nil, err
		}
		sql.WriteString(" WHERE " + where)
	}
	if !withOrder {
		return sql.String(), c.args, nil
	}
	terms := make([]string, 0, len(query.OrderBy)+1)
	for _, term := range query.OrderBy {
		column, err := c.value(term.Field)
		if err != nil {
			return "", nil, err
		}
		direction := " ASC"
		if term.Desc {
			direction = " DESC"
		}
		switch term.Nulls {
		case "first":
			terms = append(terms, "("+column+" IS NULL) DESC")
			column, _ = c.value(term.Field)
		case "last":
			terms = append(terms, "("+column+" IS NULL) ASC")
			column, _ = c.value(term.Field)
		case "":
		default:
			return "", nil, fmt.Errorf("%w: nulls must be first or last", ErrBadQuery)
		}
		terms = append(terms, column+direction)
	}
	terms = append(terms, jsonTableKeyColumn+" ASC")
	sql.WriteString(" ORDER BY " + strings.Join(terms, ", "))
	if query.Limit < 0 || query.Offset < 0 {
		return "", nil, fmt.Errorf("%w: negative limit or offset", ErrBadQuery)
	}
	if query.Limit > 0 || query.Offset > 0 {
		limit := query.Limit
		if limit == 0 {
			limit = -1
		}
		sql.WriteString(" LIMIT " + strconv.Itoa(limit) + " OFFSET " + strconv.Itoa(query.Offset))
	}
	return sql.String(), c.args, nil
}

// Query returns the rows matching query, decoded as payloads.
func (t *JSONTable) Query(ctx context.Context, db Executor, query Query) ([]Payload, error) {
	tail, args, err := compileQuery(query, true)
	if err != nil {
		return nil, err
	}
	rows, err := db.QueryContext(ctx,
		"SELECT "+jsonTablePayloadColumn+" FROM "+quoteIdent(t.Name)+tail, args...)
	if err != nil {
		return nil, fmt.Errorf("es: query %s: %w", t.Name, err)
	}
	defer rows.Close()
	out := make([]Payload, 0)
	for rows.Next() {
		var text string
		if err := rows.Scan(&text); err != nil {
			return nil, fmt.Errorf("es: scan %s: %w", t.Name, err)
		}
		payload, err := ParsePayload(text)
		if err != nil {
			return nil, err
		}
		out = append(out, payload)
	}
	return out, rows.Err()
}

// Count returns how many rows match where (nil counts every row).
func (t *JSONTable) Count(ctx context.Context, db Executor, where *Filter) (int, error) {
	tail, args, err := compileQuery(Query{Where: where}, false)
	if err != nil {
		return 0, err
	}
	var total int
	err = db.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+quoteIdent(t.Name)+tail, args...).Scan(&total)
	if err != nil {
		return 0, fmt.Errorf("es: count %s: %w", t.Name, err)
	}
	return total, nil
}
