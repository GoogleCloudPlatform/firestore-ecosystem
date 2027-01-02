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

func decodeStrictFile(path string, dst any) error {
	if strings.TrimSpace(path) == "" {
		return errors.New("config file path must not be empty")
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("read config file %q: %w", path, err)
	}
	return decodeStrict(data, dst)
}

// decodeStrict decodes a single UTF-8 YAML or JSON document into dst and rejects unknown fields.
func decodeStrict(data []byte, dst any) error {
	if !utf8.Valid(data) {
		return errors.New("config input must be valid UTF-8")
	}
	if len(bytes.TrimSpace(data)) == 0 {
		return errors.New("config input must not be empty")
	}

	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	if err := dec.Decode(dst); err != nil {
		if errors.Is(err, io.EOF) {
			return errors.New("config input must not be empty")
		}
		return fmt.Errorf("decode config: %w", err)
	}

	var extra any
	if err := dec.Decode(&extra); err == nil {
		return errors.New("multiple YAML documents are not supported")
	} else if !errors.Is(err, io.EOF) {
		return fmt.Errorf("parse trailing YAML document: %w", err)
	}
	return nil
}
