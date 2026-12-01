package minitapis

import (
	"fmt"
	"strconv"
	"strings"
)

// This file implements the YAML subset accepted for seed configs, so the
// package needs nothing outside the standard library. Supported: block
// mappings and sequences, "- key: value" sequence items, plain, single- and
// double-quoted scalars, "|" / "|-" literal blocks, flow [..] and {..}
// collections, and # comments. Anchors, tags, multi-document streams and
// folded (">") scalars are not supported.

type yamlLine struct {
	num    int
	indent int
	text   string
}

func parseYAML(src string) (any, error) {
	var lines []yamlLine
	for i, raw := range strings.Split(strings.ReplaceAll(src, "\r\n", "\n"), "\n") {
		trimmed := strings.TrimLeft(raw, " ")
		if strings.HasPrefix(trimmed, "\t") && strings.TrimSpace(trimmed) != "" {
			return nil, fmt.Errorf("yaml line %d: tabs are not allowed for indentation", i+1)
		}
		lines = append(lines, yamlLine{num: i + 1, indent: len(raw) - len(trimmed), text: raw})
	}
	p := &yamlParser{lines: lines}
	p.skipBlank()
	if p.pos >= len(p.lines) {
		return map[string]any{}, nil
	}
	if t := strings.TrimSpace(p.lines[p.pos].text); t == "---" {
		p.pos++
		p.skipBlank()
	}
	v, err := p.parseBlock(p.lines[p.pos].indent)
	if err != nil {
		return nil, err
	}
	p.skipBlank()
	if p.pos < len(p.lines) {
		return nil, fmt.Errorf("yaml line %d: unexpected content", p.lines[p.pos].num)
	}
	return v, nil
}

type yamlParser struct {
	lines []yamlLine
	pos   int
}

// content returns the line's text without indentation and trailing comment.
func content(l yamlLine) string {
	return strings.TrimRight(stripComment(l.text[l.indent:]), " ")
}

func stripComment(s string) string {
	inS, inD := false, false
	for i := 0; i < len(s); i++ {
		switch c := s[i]; {
		case c == '\'' && !inD:
			inS = !inS
		case c == '"' && !inS:
			if i == 0 || s[i-1] != '\\' {
				inD = !inD
			}
		case c == '#' && !inS && !inD && (i == 0 || s[i-1] == ' '):
			return s[:i]
		}
	}
	return s
}

func (p *yamlParser) skipBlank() {
	for p.pos < len(p.lines) && strings.TrimSpace(content(p.lines[p.pos])) == "" {
		p.pos++
	}
}

func isSeqItem(s string) bool { return s == "-" || strings.HasPrefix(s, "- ") }

func (p *yamlParser) parseBlock(indent int) (any, error) {
	p.skipBlank()
	if p.pos >= len(p.lines) {
		return nil, nil
	}
	if isSeqItem(content(p.lines[p.pos])) {
		return p.parseSeq(indent)
	}
	return p.parseMap(indent, "")
}

func (p *yamlParser) parseSeq(indent int) (any, error) {
	out := []any{}
	for {
		p.skipBlank()
		if p.pos >= len(p.lines) {
			return out, nil
		}
		l := p.lines[p.pos]
		c := content(l)
		if l.indent != indent || !isSeqItem(c) {
			if l.indent > indent {
				return nil, fmt.Errorf("yaml line %d: bad indentation", l.num)
			}
			return out, nil
		}
		rest := strings.TrimLeft(strings.TrimPrefix(c, "-"), " ")
		if rest == "" {
			p.pos++
			p.skipBlank()
			if p.pos < len(p.lines) && p.lines[p.pos].indent > indent {
				v, err := p.parseBlock(p.lines[p.pos].indent)
				if err != nil {
					return nil, err
				}
				out = append(out, v)
			} else {
				out = append(out, nil)
			}
			continue
		}
		itemIndent := l.indent + (len(c) - len(rest))
		if _, _, ok := splitKey(rest); ok && !strings.HasPrefix(rest, "{") && !strings.HasPrefix(rest, "[") && !strings.HasPrefix(rest, "\"") && !strings.HasPrefix(rest, "'") {
			v, err := p.parseMap(itemIndent, rest)
			if err != nil {
				return nil, err
			}
			out = append(out, v)
			continue
		}
		p.pos++
		v, err := parseScalarOrFlow(rest, l.num)
		if err != nil {
			return nil, err
		}
		out = append(out, v)
	}
}

// splitKey splits "key: value" / "key:" at the first unquoted ": ".
func splitKey(s string) (string, string, bool) {
	inS, inD := false, false
	for i := 0; i < len(s); i++ {
		switch c := s[i]; {
		case c == '\'' && !inD:
			inS = !inS
		case c == '"' && !inS:
			inD = !inD
		case c == ':' && !inS && !inD && (i == len(s)-1 || s[i+1] == ' '):
			k := strings.TrimSpace(s[:i])
			if uq, err := unquoteScalar(k); err == nil {
				if str, ok := uq.(string); ok {
					k = str
				}
			}
			return k, strings.TrimSpace(s[i+1:]), true
		}
	}
	return "", "", false
}

// parseMap parses a mapping at indent. first, if non-empty, is the first
// "key: value" entry taken from a "- " sequence line.
func (p *yamlParser) parseMap(indent int, first string) (any, error) {
	out := map[string]any{}
	pending := first
	for {
		var c string
		var num int
		if pending != "" {
			c, pending = pending, ""
			num = p.lines[p.pos].num
		} else {
			p.skipBlank()
			if p.pos >= len(p.lines) {
				return out, nil
			}
			l := p.lines[p.pos]
			if l.indent < indent {
				return out, nil
			}
			if l.indent > indent {
				return nil, fmt.Errorf("yaml line %d: bad indentation", l.num)
			}
			c, num = content(l), l.num
			if isSeqItem(c) {
				return out, nil
			}
		}
		key, val, ok := splitKey(c)
		if !ok {
			return nil, fmt.Errorf("yaml line %d: expected \"key: value\"", num)
		}
		p.pos++
		switch {
		case val == "|" || val == "|-" || val == "|+":
			out[key] = p.literalBlock(indent, val)
		case val == "":
			p.skipBlank()
			if p.pos < len(p.lines) {
				nl := p.lines[p.pos]
				nc := content(nl)
				if nl.indent > indent || (nl.indent == indent && isSeqItem(nc)) {
					v, err := p.parseBlock(nl.indent)
					if err != nil {
						return nil, err
					}
					out[key] = v
					continue
				}
			}
			out[key] = nil
		default:
			v, err := parseScalarOrFlow(val, num)
			if err != nil {
				return nil, err
			}
			out[key] = v
		}
	}
}

func (p *yamlParser) literalBlock(indent int, style string) string {
	var body []string
	blockIndent := -1
	for p.pos < len(p.lines) {
		l := p.lines[p.pos]
		if strings.TrimSpace(l.text) == "" {
			body = append(body, "")
			p.pos++
			continue
		}
		if l.indent <= indent {
			break
		}
		if blockIndent < 0 {
			blockIndent = l.indent
		}
		if l.indent < blockIndent {
			break
		}
		body = append(body, l.text[blockIndent:])
		p.pos++
	}
	// Trailing blank lines belong to the chomping indicator, not content.
	for len(body) > 0 && body[len(body)-1] == "" {
		body = body[:len(body)-1]
		if style == "|+" {
			break
		}
	}
	s := strings.Join(body, "\n")
	if style != "|-" && s != "" {
		s += "\n"
	}
	return s
}

func parseScalarOrFlow(s string, line int) (any, error) {
	if strings.HasPrefix(s, "[") || strings.HasPrefix(s, "{") {
		f := &flowParser{s: s}
		v, err := f.value()
		if err != nil {
			return nil, fmt.Errorf("yaml line %d: %v", line, err)
		}
		f.ws()
		if f.i != len(f.s) {
			return nil, fmt.Errorf("yaml line %d: trailing characters after flow collection", line)
		}
		return v, nil
	}
	v, err := unquoteScalar(s)
	if err != nil {
		return nil, fmt.Errorf("yaml line %d: %v", line, err)
	}
	return v, nil
}

func unquoteScalar(s string) (any, error) {
	switch {
	case len(s) >= 2 && s[0] == '"' && s[len(s)-1] == '"':
		return strconv.Unquote(s)
	case len(s) >= 2 && s[0] == '\'' && s[len(s)-1] == '\'':
		return strings.ReplaceAll(s[1:len(s)-1], "''", "'"), nil
	}
	return plainScalar(s), nil
}

func plainScalar(s string) any {
	switch s {
	case "", "~", "null", "Null", "NULL":
		return nil
	case "true", "True", "TRUE":
		return true
	case "false", "False", "FALSE":
		return false
	}
	if i, err := strconv.ParseInt(s, 10, 64); err == nil {
		return i
	}
	if f, err := strconv.ParseFloat(s, 64); err == nil && strings.ContainsAny(s, ".eE") {
		return f
	}
	return s
}

type flowParser struct {
	s string
	i int
}

func (f *flowParser) ws() {
	for f.i < len(f.s) && f.s[f.i] == ' ' {
		f.i++
	}
}

func (f *flowParser) value() (any, error) {
	f.ws()
	if f.i >= len(f.s) {
		return nil, fmt.Errorf("unexpected end of flow collection")
	}
	switch f.s[f.i] {
	case '[':
		f.i++
		out := []any{}
		for {
			f.ws()
			if f.i < len(f.s) && f.s[f.i] == ']' {
				f.i++
				return out, nil
			}
			v, err := f.value()
			if err != nil {
				return nil, err
			}
			out = append(out, v)
			f.ws()
			if f.i < len(f.s) && f.s[f.i] == ',' {
				f.i++
			}
		}
	case '{':
		f.i++
		out := map[string]any{}
		for {
			f.ws()
			if f.i < len(f.s) && f.s[f.i] == '}' {
				f.i++
				return out, nil
			}
			k, err := f.scalar(true)
			if err != nil {
				return nil, err
			}
			f.ws()
			if f.i >= len(f.s) || f.s[f.i] != ':' {
				return nil, fmt.Errorf("expected ':' in flow mapping")
			}
			f.i++
			v, err := f.value()
			if err != nil {
				return nil, err
			}
			out[fmt.Sprint(k)] = v
			f.ws()
			if f.i < len(f.s) && f.s[f.i] == ',' {
				f.i++
			}
		}
	}
	return f.scalar(false)
}

func (f *flowParser) scalar(isKey bool) (any, error) {
	f.ws()
	start := f.i
	if f.i < len(f.s) && (f.s[f.i] == '"' || f.s[f.i] == '\'') {
		q := f.s[f.i]
		f.i++
		for f.i < len(f.s) {
			if f.s[f.i] == '\\' && q == '"' {
				f.i += 2
				continue
			}
			if f.s[f.i] == q {
				if q == '\'' && f.i+1 < len(f.s) && f.s[f.i+1] == '\'' {
					f.i += 2
					continue
				}
				f.i++
				return unquoteScalar(f.s[start:f.i])
			}
			f.i++
		}
		return nil, fmt.Errorf("unterminated quoted string")
	}
	for f.i < len(f.s) {
		c := f.s[f.i]
		if c == ',' || c == ']' || c == '}' || (isKey && c == ':') {
			break
		}
		if c == ':' && f.i+1 < len(f.s) && f.s[f.i+1] == ' ' {
			break
		}
		f.i++
	}
	return plainScalar(strings.TrimSpace(f.s[start:f.i])), nil
}
