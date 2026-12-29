// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package tui

import (
	"io"
	"strings"
)

// Block is a vertical layout element inside a Section (KVList, Table, Line).
type Block interface {
	renderBlock(b *strings.Builder, opts Options, labelWidth int)
}

// Header renders a report title, optional bracket tag, and '=' divider rule.
type Header struct {
	Title string // If Title=="" && Tag=="", header line and '=' divider are omitted.
	Tag   string // Optional bracket tag: "  [" + Tag + "]" after Title (or "[" + Tag + "]" if Title=="").
	Width int    // Optional '=' divider width override; <= 0 uses opts.Width (or DefaultWidth=74).
}

func (h Header) render(b *strings.Builder, opts Options) {
	if h.Title == "" && h.Tag == "" {
		return
	}
	if h.Title != "" {
		b.WriteString(sgr(opts.Color, "1", h.Title))
	}
	if h.Tag != "" {
		if h.Title != "" {
			b.WriteString("  ")
		}
		b.WriteString(sgr(opts.Color, "2", "["+h.Tag+"]"))
	}
	b.WriteByte('\n')

	w := h.Width
	if w <= 0 {
		w = opts.effectiveWidth()
	}
	b.WriteString(sgr(opts.Color, "2", strings.Repeat("=", w)))
	b.WriteByte('\n')
}

// Section groups an optional heading line with vertical layout blocks.
type Section struct {
	Heading string  // Optional heading line; omitted when empty.
	Blocks  []Block // Nil blocks are skipped.
}

func (s Section) render(b *strings.Builder, opts Options, labelWidth int) {
	if s.Heading != "" {
		b.WriteString(sgr(opts.Color, "1", s.Heading))
		b.WriteByte('\n')
	}
	for _, blk := range s.Blocks {
		if isNilBlock(blk) {
			continue
		}
		blk.renderBlock(b, opts, labelWidth)
	}
}

func isNilBlock(blk Block) bool {
	if blk == nil {
		return true
	}
	switch b := blk.(type) {
	case *KVList:
		return b == nil
	case *Table:
		return b == nil
	case *Line:
		return b == nil
	default:
		return false
	}
}

// KVRow represents a single label-value row inside a KVList.
type KVRow struct {
	Label string
	Value Inline
}

// KV constructs a KVRow with a literal string value.
func KV(label, value string) KVRow {
	return KVRow{Label: label, Value: Text(value)}
}

// KVInline constructs a KVRow with an Inline value.
func KVInline(label string, value Inline) KVRow {
	return KVRow{Label: label, Value: value}
}

// KVList renders aligned key-value rows ("  <label><pad> : <value>").
type KVList []KVRow

// Render formats the KVList standalone using max(DefaultLabelWidth, longest visible label).
func (k KVList) Render(opts Options) string {
	if len(k) == 0 {
		return ""
	}
	lw := DefaultLabelWidth
	for _, row := range k {
		if w := VisibleWidth(row.Label); w > lw {
			lw = w
		}
	}
	var b strings.Builder
	k.renderBlock(&b, opts, lw)
	return b.String()
}

func (k KVList) renderBlock(b *strings.Builder, opts Options, labelWidth int) {
	for _, row := range k {
		pad := max(0, labelWidth-VisibleWidth(row.Label))
		b.WriteString("  ")
		b.WriteString(row.Label)
		if pad > 0 {
			b.WriteString(strings.Repeat(" ", pad))
		}

		var val string
		if row.Value != nil {
			val = row.Value.RenderInline(opts)
		}
		if val == "" {
			b.WriteString(" :\n")
		} else {
			b.WriteString(" : ")
			b.WriteString(val)
			b.WriteByte('\n')
		}
	}
}

// Line renders a single 2-space-indented inline line inside a Section.
type Line struct {
	Content Inline
}

func (l Line) renderBlock(b *strings.Builder, opts Options, _ int) {
	if l.Content == nil {
		return
	}
	s := l.Content.RenderInline(opts)
	if s == "" {
		return
	}
	b.WriteString("  ")
	b.WriteString(s)
	b.WriteByte('\n')
}

// Table renders an aligned, 2-space-indented multi-column table.
type Table struct {
	Headers   []string
	Rows      [][]Inline
	EmptyText string
}

// Row constructs a table row from literal cell strings.
func Row(cells ...string) []Inline {
	row := make([]Inline, len(cells))
	for i, c := range cells {
		row[i] = Text(c)
	}
	return row
}

// Render formats the Table standalone.
func (t Table) Render(opts Options) string {
	var b strings.Builder
	t.renderBlock(&b, opts, 0)
	return b.String()
}

func (t Table) renderBlock(b *strings.Builder, opts Options, _ int) {
	numCols := len(t.Headers)
	for _, row := range t.Rows {
		if len(row) > numCols {
			numCols = len(row)
		}
	}

	colWidths := make([]int, numCols)
	lastHeader := -1
	for i, h := range t.Headers {
		if h != "" {
			lastHeader = i
		}
		if w := VisibleWidth(h); w > colWidths[i] {
			colWidths[i] = w
		}
	}

	renderedRows := make([][]string, len(t.Rows))
	for rIdx, row := range t.Rows {
		rendered := make([]string, len(row))
		for cIdx, cell := range row {
			if cell == nil {
				continue
			}
			s := cell.RenderInline(opts)
			rendered[cIdx] = s
			if w := VisibleWidth(s); w > colWidths[cIdx] {
				colWidths[cIdx] = w
			}
		}
		renderedRows[rIdx] = rendered
	}

	lastNonZeroCol := -1
	for i, w := range colWidths {
		if w > 0 {
			lastNonZeroCol = i
		}
	}

	if lastHeader >= 0 {
		b.WriteString("  ")
		for i := 0; i <= lastHeader; i++ {
			h := t.Headers[i]
			b.WriteString(sgr(opts.Color, "1", h))
			if i < lastHeader {
				if pad := colWidths[i] - VisibleWidth(h); pad > 0 {
					b.WriteString(strings.Repeat(" ", pad))
				}
				b.WriteString("  ")
			}
		}
		b.WriteByte('\n')
	}

	if lastHeader >= 0 && lastNonZeroCol >= 0 {
		b.WriteString("  ")
		for i := 0; i <= lastNonZeroCol; i++ {
			if colWidths[i] > 0 {
				b.WriteString(sgr(opts.Color, "2", strings.Repeat("-", colWidths[i])))
			}
			if i < lastNonZeroCol {
				b.WriteString("  ")
			}
		}
		b.WriteByte('\n')
	}

	if len(t.Rows) == 0 {
		if t.EmptyText != "" {
			b.WriteString("  ")
			b.WriteString(sgr(opts.Color, "2", t.EmptyText))
			b.WriteByte('\n')
		}
		return
	}

	for _, row := range renderedRows {
		lastCell := -1
		for i, cell := range row {
			if cell != "" {
				lastCell = i
			}
		}
		if lastCell < 0 {
			continue
		}
		b.WriteString("  ")
		for i := 0; i <= lastCell; i++ {
			cell := row[i]
			b.WriteString(cell)
			if i < lastCell {
				if pad := colWidths[i] - VisibleWidth(cell); pad > 0 {
					b.WriteString(strings.Repeat(" ", pad))
				}
				b.WriteString("  ")
			}
		}
		b.WriteByte('\n')
	}
}

// Report composes an optional Header and aligned Sections into a rendered terminal view.
type Report struct {
	Header     Header
	Sections   []Section
	LabelWidth int // <= 0 auto-computes max(DefaultLabelWidth, longestVisibleLabelAcrossAllSections).
}

// String renders the complete report using opts. A nil *Report returns "".
func (r *Report) String(opts Options) string {
	if r == nil {
		return ""
	}
	lw := r.resolveLabelWidth()
	var b strings.Builder
	r.Header.render(&b, opts)
	for _, sec := range r.Sections {
		sec.render(&b, opts, lw)
	}
	return b.String()
}

// Render writes the rendered report to w. It performs zero writes and returns nil
// when r == nil, w == nil, or the rendered report is empty.
func (r *Report) Render(w io.Writer, opts Options) error {
	if r == nil || w == nil {
		return nil
	}
	out := r.String(opts)
	if out == "" {
		return nil
	}
	_, err := io.WriteString(w, out)
	return err
}

func (r *Report) resolveLabelWidth() int {
	if r.LabelWidth > 0 {
		return r.LabelWidth
	}
	lw := DefaultLabelWidth
	for _, sec := range r.Sections {
		for _, blk := range sec.Blocks {
			var kv KVList
			switch b := blk.(type) {
			case KVList:
				kv = b
			case *KVList:
				if b == nil {
					continue
				}
				kv = *b
			default:
				continue
			}
			for _, row := range kv {
				if w := VisibleWidth(row.Label); w > lw {
					lw = w
				}
			}
		}
	}
	return lw
}
