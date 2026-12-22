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

package config

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"reflect"
	"strings"
	"unicode/utf8"

	"go.yaml.in/yaml/v3"
)

func decodeStrictFile(path string, dst any) (*yaml.Node, error) {
	if strings.TrimSpace(path) == "" {
		return nil, errors.New("config file path must not be empty")
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config file %q: %w", path, err)
	}
	return decodeStrict(data, dst)
}

// decodeStrict validates and decodes YAML/JSON bytes into dst, which must be a non-nil pointer to a struct.
func decodeStrict(data []byte, dst any) (*yaml.Node, error) {
	if !utf8.Valid(data) {
		return nil, errors.New("config input must be valid UTF-8")
	}
	if len(bytes.TrimSpace(data)) == 0 {
		return nil, errors.New("config input must not be empty")
	}
	dec := yaml.NewDecoder(bytes.NewReader(data))
	var doc yaml.Node
	if err := dec.Decode(&doc); err != nil {
		if errors.Is(err, io.EOF) {
			return nil, errors.New("config input must not be empty")
		}
		return nil, fmt.Errorf("parse config YAML/JSON: %w", err)
	}

	var extra yaml.Node
	if err := dec.Decode(&extra); err == nil {
		return nil, errors.New("multiple YAML documents are not supported")
	} else if !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("parse trailing YAML document: %w", err)
	}

	if doc.Kind != yaml.DocumentNode || len(doc.Content) != 1 || doc.Content[0].Kind != yaml.MappingNode {
		return nil, errors.New("config root must be a mapping object")
	}

	root := doc.Content[0]
	if err := validateYAMLNode(root, ""); err != nil {
		return nil, err
	}
	if err := validateNodeTypes(root, reflect.TypeOf(dst), ""); err != nil {
		return nil, err
	}

	// Second pass enforces additionalProperties: false at every struct level while
	// preserving pre-populated defaults on dst.
	structDec := yaml.NewDecoder(bytes.NewReader(data))
	structDec.KnownFields(true)
	if err := structDec.Decode(dst); err != nil {
		return nil, fmt.Errorf("decode config: %w", err)
	}
	return root, nil
}

// validateYAMLNode rejects YAML features that can cause ambiguity, silent
// aliasing, or unexpected null coercion (anchors, aliases, merge keys, explicit
// or custom tags, null scalars, non-string keys, and duplicate mapping keys).
func validateYAMLNode(node *yaml.Node, path string) error {
	if node == nil {
		return fmt.Errorf("%s: unexpected nil YAML node", formatNodePath(path))
	}
	if node.Anchor != "" {
		return fmt.Errorf("%s: YAML anchors are not allowed", formatNodePath(path))
	}
	if node.Kind == yaml.AliasNode {
		return fmt.Errorf("%s: YAML aliases are not allowed", formatNodePath(path))
	}
	if node.Style&yaml.TaggedStyle != 0 {
		return fmt.Errorf("%s: explicit YAML tag %q is not allowed", formatNodePath(path), node.Tag)
	}

	// Defense-in-depth: ShortTag normalizes verbatim URIs such as !<tag:yaml.org,2002:null> to !!null.
	shortTag := node.ShortTag()
	if !strings.HasPrefix(shortTag, "!!") {
		return fmt.Errorf("%s: custom YAML tag %q is not allowed", formatNodePath(path), node.Tag)
	}
	if node.Kind == yaml.ScalarNode && shortTag == "!!null" {
		return fmt.Errorf("%s: null values are not allowed", formatNodePath(path))
	}

	switch node.Kind {
	case yaml.MappingNode:
		seen := make(map[string]struct{}, len(node.Content)/2)
		for i := 0; i+1 < len(node.Content); i += 2 {
			key := node.Content[i]
			val := node.Content[i+1]

			if key.Anchor != "" {
				return fmt.Errorf("%s: YAML anchors are not allowed on keys", formatNodePath(path))
			}
			if key.Kind == yaml.AliasNode {
				return fmt.Errorf("%s: YAML aliases are not allowed on keys", formatNodePath(path))
			}
			if key.Style&yaml.TaggedStyle != 0 {
				return fmt.Errorf("%s: explicit YAML tag %q is not allowed on key", formatNodePath(path), key.Tag)
			}
			keyTag := key.ShortTag()
			if !strings.HasPrefix(keyTag, "!!") {
				return fmt.Errorf("%s: custom YAML tag %q is not allowed on key", formatNodePath(path), key.Tag)
			}
			if keyTag == "!!merge" {
				return fmt.Errorf("%s: YAML merge keys (<<) are not allowed", formatNodePath(path))
			}
			if key.Kind != yaml.ScalarNode || keyTag != "!!str" {
				return fmt.Errorf("%s: mapping keys must be strings, got %s", formatNodePath(path), keyTag)
			}
			if _, exists := seen[key.Value]; exists {
				return fmt.Errorf("%s: duplicate key %q", formatNodePath(path), key.Value)
			}
			seen[key.Value] = struct{}{}

			if err := validateYAMLNode(val, joinNodePath(path, key.Value)); err != nil {
				return err
			}
		}
		return nil

	case yaml.SequenceNode:
		for i, elem := range node.Content {
			elemPath := fmt.Sprintf("%s[%d]", formatNodePath(path), i)
			if err := validateYAMLNode(elem, elemPath); err != nil {
				return err
			}
		}
		return nil

	case yaml.ScalarNode:
		return nil

	default:
		return fmt.Errorf("%s: unsupported YAML node kind", formatNodePath(path))
	}
}

// validateNodeTypes prevents YAML's permissive scalar-to-string decoding (e.g.
// unquoted booleans, numbers, or dates into string fields) and rejects legacy
// non-decimal numeric literals such as YAML 1.1 octals, underscores, or sexagesimals.
func validateNodeTypes(node *yaml.Node, t reflect.Type, path string) error {
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}

	switch t.Kind() {
	case reflect.Struct:
		if node.Kind != yaml.MappingNode || node.ShortTag() != "!!map" {
			return fmt.Errorf("%s: expected mapping object, got %s", formatNodePath(path), node.ShortTag())
		}
		fields := structYAMLFields(t)
		for i := 0; i+1 < len(node.Content); i += 2 {
			key := node.Content[i]
			val := node.Content[i+1]
			field, ok := fields[key.Value]
			if !ok {
				// Unknown fields are left for yaml.Decoder.KnownFields(true).
				continue
			}
			if err := validateNodeTypes(val, field.Type, joinNodePath(path, key.Value)); err != nil {
				return err
			}
		}
		return nil

	case reflect.Map:
		if node.Kind != yaml.MappingNode || node.ShortTag() != "!!map" {
			return fmt.Errorf("%s: expected mapping object, got %s", formatNodePath(path), node.ShortTag())
		}
		for i := 0; i+1 < len(node.Content); i += 2 {
			key := node.Content[i]
			val := node.Content[i+1]
			if err := validateNodeTypes(val, t.Elem(), joinNodePath(path, key.Value)); err != nil {
				return err
			}
		}
		return nil

	case reflect.Slice:
		if node.Kind != yaml.SequenceNode || node.ShortTag() != "!!seq" {
			return fmt.Errorf("%s: expected array, got %s", formatNodePath(path), node.ShortTag())
		}
		for i, elem := range node.Content {
			elemPath := fmt.Sprintf("%s[%d]", formatNodePath(path), i)
			if err := validateNodeTypes(elem, t.Elem(), elemPath); err != nil {
				return err
			}
		}
		return nil

	case reflect.String:
		if node.Kind != yaml.ScalarNode || node.ShortTag() != "!!str" {
			return fmt.Errorf("%s: expected string, got %s", formatNodePath(path), node.ShortTag())
		}
		return nil

	case reflect.Bool:
		if node.Kind != yaml.ScalarNode || node.ShortTag() != "!!bool" {
			return fmt.Errorf("%s: expected boolean, got %s", formatNodePath(path), node.ShortTag())
		}
		return nil

	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		if node.Kind != yaml.ScalarNode || node.ShortTag() != "!!int" || !isStrictDecimalInt(node.Value) {
			return fmt.Errorf("%s: expected base-10 integer, got %s (%q)", formatNodePath(path), node.ShortTag(), node.Value)
		}
		return nil

	case reflect.Float32, reflect.Float64:
		if node.Kind != yaml.ScalarNode {
			return fmt.Errorf("%s: expected number, got %s", formatNodePath(path), node.ShortTag())
		}
		switch node.ShortTag() {
		case "!!float":
			if !isStrictDecimalFloat(node.Value) {
				return fmt.Errorf("%s: expected base-10 number, got %s (%q)", formatNodePath(path), node.ShortTag(), node.Value)
			}
			return nil
		case "!!int":
			if !isStrictDecimalInt(node.Value) {
				return fmt.Errorf("%s: expected base-10 number, got %s (%q)", formatNodePath(path), node.ShortTag(), node.Value)
			}
			return nil
		default:
			return fmt.Errorf("%s: expected number, got %s", formatNodePath(path), node.ShortTag())
		}

	default:
		return fmt.Errorf("%s: unsupported config field type %s", formatNodePath(path), t.Kind())
	}
}

func structYAMLFields(t reflect.Type) map[string]reflect.StructField {
	fields := make(map[string]reflect.StructField, t.NumField())
	for i := 0; i < t.NumField(); i++ {
		f := t.Field(i)
		if !f.IsExported() {
			continue
		}
		tag := f.Tag.Get("yaml")
		if tag == "-" {
			continue
		}
		name, _, _ := strings.Cut(tag, ",")
		if name == "" {
			name = strings.ToLower(f.Name)
		}
		fields[name] = f
	}
	return fields
}

func isStrictDecimalInt(s string) bool {
	if s == "" {
		return false
	}
	if s[0] == '+' || s[0] == '-' {
		s = s[1:]
	}
	if s == "" {
		return false
	}
	if s == "0" {
		return true
	}
	if s[0] < '1' || s[0] > '9' {
		return false
	}
	for i := 1; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

func isStrictDecimalFloat(s string) bool {
	if s == "" {
		return false
	}
	i := 0
	if s[i] == '+' || s[i] == '-' {
		i++
		if i == len(s) {
			return false
		}
	}

	// Integer part: "0" or [1-9][0-9]*.
	if s[i] == '0' {
		i++
		if i < len(s) && s[i] >= '0' && s[i] <= '9' {
			return false
		}
	} else if s[i] >= '1' && s[i] <= '9' {
		for i < len(s) && s[i] >= '0' && s[i] <= '9' {
			i++
		}
	} else {
		return false
	}

	// Optional fractional part: .[0-9]+.
	if i < len(s) && s[i] == '.' {
		i++
		fracStart := i
		for i < len(s) && s[i] >= '0' && s[i] <= '9' {
			i++
		}
		if i == fracStart {
			return false
		}
	}

	// Optional exponent: [eE][+-]?[0-9]+.
	if i < len(s) && (s[i] == 'e' || s[i] == 'E') {
		i++
		if i < len(s) && (s[i] == '+' || s[i] == '-') {
			i++
		}
		expStart := i
		for i < len(s) && s[i] >= '0' && s[i] <= '9' {
			i++
		}
		if i == expStart {
			return false
		}
	}

	return i == len(s)
}

func lookupMappingValue(mapping *yaml.Node, key string) (*yaml.Node, bool) {
	if mapping == nil || mapping.Kind != yaml.MappingNode {
		return nil, false
	}
	for i := 0; i+1 < len(mapping.Content); i += 2 {
		if mapping.Content[i].Value == key {
			return mapping.Content[i+1], true
		}
	}
	return nil, false
}

func joinNodePath(parent, child string) string {
	if parent == "" {
		return child
	}
	return parent + "." + child
}

func formatNodePath(path string) string {
	if path == "" {
		return "<root>"
	}
	return path
}
