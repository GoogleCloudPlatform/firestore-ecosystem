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
	"strings"
	"unicode/utf8"

	"go.yaml.in/yaml/v3"
)

type decodeRules struct {
	floatPaths       map[string]bool
	stringPaths      map[string]bool
	wildcardMapPaths map[string]bool
}

func decodeStrictFile(path string, dst any, rules decodeRules) error {
	if strings.TrimSpace(path) == "" {
		return errors.New("config file path must not be empty")
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("read config file %q: %w", path, err)
	}
	return decodeStrict(data, dst, rules)
}

// decodeStrict decodes a single UTF-8 YAML or JSON document into dst and rejects
// unknown fields, explicit nulls, YAML anchors/aliases, float-to-int truncation,
// and unquoted non-string scalars on string fields.
func decodeStrict(data []byte, dst any, rules decodeRules) error {
	if !utf8.Valid(data) {
		return errors.New("config input must be valid UTF-8")
	}
	if len(bytes.TrimSpace(data)) == 0 {
		return errors.New("config input must not be empty")
	}

	nodeDec := yaml.NewDecoder(bytes.NewReader(data))
	var doc yaml.Node
	if err := nodeDec.Decode(&doc); err != nil {
		if errors.Is(err, io.EOF) {
			return errors.New("config input must not be empty")
		}
		return fmt.Errorf("decode config: %w", err)
	}

	var extra yaml.Node
	if err := nodeDec.Decode(&extra); err == nil {
		return errors.New("multiple YAML documents are not supported")
	} else if !errors.Is(err, io.EOF) {
		return fmt.Errorf("parse trailing YAML document: %w", err)
	}

	if doc.Kind == yaml.DocumentNode && len(doc.Content) > 0 {
		if err := validateYAMLNode(doc.Content[0], "", "", rules); err != nil {
			return fmt.Errorf("decode config: %w", err)
		}
	}

	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	if err := dec.Decode(dst); err != nil {
		if errors.Is(err, io.EOF) {
			return errors.New("config input must not be empty")
		}
		return fmt.Errorf("decode config: %w", err)
	}
	return nil
}

func validateYAMLNode(node *yaml.Node, rulePath, displayPath string, rules decodeRules) error {
	if node == nil {
		return nil
	}
	loc := displayPath
	if loc == "" {
		loc = "root"
	}
	if node.Anchor != "" || node.Kind == yaml.AliasNode {
		return fmt.Errorf("%s: YAML anchors and aliases are not supported", loc)
	}

	switch node.Kind {
	case yaml.MappingNode:
		isWildcard := rules.wildcardMapPaths[rulePath]
		for i := 0; i+1 < len(node.Content); i += 2 {
			k, v := node.Content[i], node.Content[i+1]
			if k.Anchor != "" || k.Kind == yaml.AliasNode {
				return fmt.Errorf("%s: YAML anchors and aliases are not supported", loc)
			}
			if k.Kind != yaml.ScalarNode || k.ShortTag() != "!!str" {
				return fmt.Errorf("%s: mapping key %q must be a string, got %s", loc, k.Value, k.ShortTag())
			}
			childDisplay := k.Value
			if displayPath != "" {
				childDisplay = displayPath + "." + k.Value
			}
			childRule := k.Value
			if isWildcard {
				childRule = rulePath + ".*"
			} else if rulePath != "" {
				childRule = rulePath + "." + k.Value
			}
			if err := validateYAMLNode(v, childRule, childDisplay, rules); err != nil {
				return err
			}
		}
	case yaml.SequenceNode:
		childRule := rulePath + "[]"
		for i, elem := range node.Content {
			childDisplay := fmt.Sprintf("%s[%d]", loc, i)
			if err := validateYAMLNode(elem, childRule, childDisplay, rules); err != nil {
				return err
			}
		}
	case yaml.ScalarNode:
		tag := node.ShortTag()
		if tag == "!!null" {
			return fmt.Errorf("%s must not be null", loc)
		}
		if tag == "!!float" && !rules.floatPaths[rulePath] {
			return fmt.Errorf("%s: cannot unmarshal !!float %q into non-float field", loc, node.Value)
		}
		if rules.stringPaths[rulePath] && tag != "!!str" {
			return fmt.Errorf("%s must be a string, got %s", loc, tag)
		}
	}
	return nil
}
