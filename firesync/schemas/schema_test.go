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

package schemas_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"go.yaml.in/yaml/v4"
)

const (
	draft202012            = "https://json-schema.org/draft/2020-12/schema"
	yamlSchemaHeaderPrefix = "# yaml-language-server: $schema="
)

func loadJSON(t *testing.T, path string) any {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	var doc any
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&doc); err != nil {
		t.Fatalf("parse %s: %v", path, err)
	}
	return doc
}

func loadYAML(t *testing.T, path string) (any, string) {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	var schemaRel string
	for _, line := range strings.Split(string(raw), "\n") {
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, yamlSchemaHeaderPrefix) {
			schemaRel = strings.TrimSpace(strings.TrimPrefix(trimmed, yamlSchemaHeaderPrefix))
			break
		}
	}
	doc, err := parseYAMLBytes(raw)
	if err != nil {
		t.Fatalf("parse %s: %v", path, err)
	}
	return doc, schemaRel
}

// parseYAMLBytes parses a single YAML document into JSON-compatible Go values
// while enforcing FireSync's strict YAML subset rules (no anchors/aliases,
// no merge keys, no explicit tags, no implicit timestamps, no duplicate keys,
// and string-only map keys so unquoted `null:` fails closed).
func parseYAMLBytes(raw []byte) (any, error) {
	var root yaml.Node
	if err := yaml.Load(raw, &root, yaml.WithUniqueKeys()); err != nil {
		return nil, err
	}
	if root.Kind != yaml.DocumentNode || len(root.Content) != 1 {
		return nil, fmt.Errorf("expected a single YAML document")
	}
	return yamlNodeToValue(root.Content[0], "$")
}

func yamlNodeToValue(n *yaml.Node, path string) (any, error) {
	if n.Anchor != "" {
		return nil, fmt.Errorf("%s (line %d): YAML anchors (&%s) are not allowed", path, n.Line, n.Anchor)
	}
	if n.Style&yaml.TaggedStyle != 0 {
		return nil, fmt.Errorf("%s (line %d): explicit YAML tags (%s) are not allowed", path, n.Line, n.Tag)
	}
	switch n.Kind {
	case yaml.AliasNode:
		return nil, fmt.Errorf("%s (line %d): YAML aliases (*%s) are not allowed", path, n.Line, n.Value)
	case yaml.MappingNode:
		m := make(map[string]any, len(n.Content)/2)
		for i := 0; i+1 < len(n.Content); i += 2 {
			k := n.Content[i]
			v := n.Content[i+1]
			if k.Anchor != "" {
				return nil, fmt.Errorf("%s (line %d): YAML anchors (&%s) are not allowed", path, k.Line, k.Anchor)
			}
			if k.Style&yaml.TaggedStyle != 0 {
				return nil, fmt.Errorf("%s (line %d): explicit YAML tags (%s) are not allowed", path, k.Line, k.Tag)
			}
			if k.Kind != yaml.ScalarNode {
				return nil, fmt.Errorf("%s (line %d): mapping keys must be strings", path, k.Line)
			}
			tag := k.ShortTag()
			if tag == "!!merge" {
				return nil, fmt.Errorf("%s (line %d): YAML merge keys (<<) are not allowed", path, k.Line)
			}
			if tag != "!!str" {
				return nil, fmt.Errorf("%s (line %d): mapping key %q resolved as %s, want string (quote keys like \"null\" in YAML)", path, k.Line, k.Value, tag)
			}
			if _, exists := m[k.Value]; exists {
				return nil, fmt.Errorf("%s.%s (line %d): duplicate mapping key", path, k.Value, k.Line)
			}
			val, err := yamlNodeToValue(v, path+"."+k.Value)
			if err != nil {
				return nil, err
			}
			m[k.Value] = val
		}
		return m, nil
	case yaml.SequenceNode:
		out := make([]any, 0, len(n.Content))
		for i, item := range n.Content {
			val, err := yamlNodeToValue(item, fmt.Sprintf("%s[%d]", path, i))
			if err != nil {
				return nil, err
			}
			out = append(out, val)
		}
		return out, nil
	case yaml.ScalarNode:
		switch tag := n.ShortTag(); tag {
		case "!!str":
			return n.Value, nil
		case "!!bool":
			var b bool
			if err := n.Decode(&b); err != nil {
				return nil, fmt.Errorf("%s (line %d): invalid bool %q: %w", path, n.Line, n.Value, err)
			}
			return b, nil
		case "!!int":
			var iv int64
			if err := n.Decode(&iv); err == nil {
				return json.Number(strconv.FormatInt(iv, 10)), nil
			}
			var uv uint64
			if err := n.Decode(&uv); err == nil {
				return json.Number(strconv.FormatUint(uv, 10)), nil
			}
			return nil, fmt.Errorf("%s (line %d): invalid integer %q", path, n.Line, n.Value)
		case "!!float":
			var fv float64
			if err := n.Decode(&fv); err != nil {
				return nil, fmt.Errorf("%s (line %d): invalid float %q: %w", path, n.Line, n.Value, err)
			}
			if math.IsNaN(fv) || math.IsInf(fv, 0) {
				return nil, fmt.Errorf("%s (line %d): non-finite float %q is not allowed", path, n.Line, n.Value)
			}
			return json.Number(strconv.FormatFloat(fv, 'g', -1, 64)), nil
		case "!!null":
			return nil, nil
		case "!!timestamp":
			return nil, fmt.Errorf("%s (line %d): unquoted timestamp %q is not allowed; quote RFC-3339 strings in YAML", path, n.Line, n.Value)
		default:
			return nil, fmt.Errorf("%s (line %d): unsupported YAML scalar tag %s", path, n.Line, tag)
		}
	default:
		return nil, fmt.Errorf("%s (line %d): unsupported YAML node kind %v", path, n.Line, n.Kind)
	}
}

func parseJSONString(t *testing.T, raw string) any {
	t.Helper()
	var doc any
	dec := json.NewDecoder(strings.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&doc); err != nil {
		t.Fatalf("parse test JSON: %v", err)
	}
	return doc
}

func parseYAMLString(t *testing.T, raw string) any {
	t.Helper()
	doc, err := parseYAMLBytes([]byte(raw))
	if err != nil {
		t.Fatalf("parse test YAML: %v", err)
	}
	return doc
}

func TestSchemaStructuralIntegrity(t *testing.T) {
	schemaFiles := []string{
		"firesync-config.v1.schema.json",
	}

	for _, name := range schemaFiles {
		t.Run(name, func(t *testing.T) {
			root, ok := loadJSON(t, name).(map[string]any)
			if !ok {
				t.Fatalf("%s: root must be a JSON object", name)
			}
			if got, _ := root["$schema"].(string); got != draft202012 {
				t.Errorf("$schema = %q, want %q", got, draft202012)
			}
			if id, _ := root["$id"].(string); id == "" {
				t.Errorf("$id must be non-empty")
			}

			defs, _ := root["$defs"].(map[string]any)
			var walk func(node any, path string, inCondition bool)
			walk = func(node any, path string, inCondition bool) {
				switch v := node.(type) {
				case map[string]any:
					if ref, ok := v["$ref"].(string); ok {
						if !strings.HasPrefix(ref, "#/$defs/") {
							t.Errorf("%s: unsupported $ref %q", path, ref)
						} else {
							defName := strings.TrimPrefix(ref, "#/$defs/")
							if _, exists := defs[defName]; !exists {
								t.Errorf("%s: unresolved $ref %q", path, ref)
							}
						}
					}
					if pat, ok := v["pattern"].(string); ok {
						if _, err := regexp.Compile(pat); err != nil {
							t.Errorf("%s: invalid regex pattern %q: %v", path, pat, err)
						}
					}
					if !inCondition {
						if props, hasProps := v["properties"].(map[string]any); hasProps {
							if ap, ok := v["additionalProperties"].(bool); !ok || ap {
								t.Errorf("%s: object schema with properties must set additionalProperties: false", path)
							}
							for propName, propRaw := range props {
								propObj, ok := propRaw.(map[string]any)
								if !ok {
									continue
								}
								if desc, _ := propObj["description"].(string); strings.TrimSpace(desc) == "" {
									t.Errorf("%s.properties.%s: property must have a non-empty description", path, propName)
								}
							}
						}
					}
					for k, child := range v {
						childInCondition := inCondition || k == "if" || k == "then" || k == "else" || k == "not"
						walk(child, path+"."+k, childInCondition)
					}
				case []any:
					for i, child := range v {
						walk(child, fmt.Sprintf("%s[%d]", path, i), inCondition)
					}
				}
			}
			walk(root, "$", false)
		})
	}
}

func TestExampleConfigValidatesAgainstSchema(t *testing.T) {
	doc, schemaRel := loadYAML(t, "example_config.yaml")
	if _, ok := doc.(map[string]any); !ok {
		t.Fatal("example_config.yaml: expected YAML mapping object")
	}
	if schemaRel == "" {
		t.Fatal("example_config.yaml: missing # yaml-language-server: $schema=... header")
	}
	schema, ok := loadJSON(t, schemaRel).(map[string]any)
	if !ok {
		t.Fatalf("%s: schema must be a JSON object", schemaRel)
	}
	if errs := validate(schema, schema, doc, "$"); len(errs) > 0 {
		t.Errorf("example_config.yaml failed validation against %s:\n  %s", schemaRel, strings.Join(errs, "\n  "))
	}

	validYAMLVariants := []struct {
		name string
		raw  string
	}{
		{
			name: "yaml_minimal_quickstart",
			raw: `
schemaVersion: 1
schema:
  source:
    connectionStringFile: /run/secrets/src
    database: orders
  target:
    connectionStringFile: /run/secrets/dst
    database: "(default)"
`,
		},
		{
			name: "yaml_cdc_post_image_and_telemetry",
			raw: `
schemaVersion: 1
schema:
  stateDir: /var/lib/firesync
  source:
    connectionStringFile: /run/secrets/src
    database: orders
  target:
    connectionStringFile: /run/secrets/dst
    database: orders-db
  collections:
    rename:
      orders: orders_v2
cdc:
  streamPartitions: 4
  fullDocumentMode: postImage
telemetry:
  httpAddr: "127.0.0.1:9090"
  metricsFile: ./status.json
`,
		},
	}
	for _, tc := range validYAMLVariants {
		t.Run(tc.name, func(t *testing.T) {
			if errs := validate(schema, schema, parseYAMLString(t, tc.raw), "$"); len(errs) > 0 {
				t.Errorf("%s failed validation: %v", tc.name, errs)
			}
		})
	}

	validJSONVariants := []struct {
		name string
		raw  string
	}{
		{
			name: "json_minimal_with_schema_pointer",
			raw: `{
			  "$schema": "./firesync-config.v1.schema.json",
			  "schemaVersion": 1,
			  "schema": {
			    "source": {"connectionStringFile": "/run/secrets/src", "database": "orders"},
			    "target": {"connectionStringFile": "/run/secrets/dst", "database": "orders-db"}
			  }
			}`,
		},
		{
			name: "json_full_runtime_tuning",
			raw: `{
			  "schemaVersion": 1,
			  "schema": {
			    "stateDir": "./.firesync",
			    "source": {"connectionStringFile": "/run/secrets/src", "database": "orders"},
			    "target": {"connectionStringFile": "/run/secrets/dst", "database": "orders-db"},
			    "collections": {
			      "include": ["customers", "orders"],
			      "rename": {"customers": "app_customers"}
			    }
			  },
			  "backfill": {
			    "workers": 16,
			    "writeBatchSize": 256,
			    "maxReadPartitions": 8,
			    "concurrentCollections": 4,
			    "rampUp": {"enabled": true, "startQps": 2000, "rampRatePerMin": 10000}
			  },
			  "cdc": {
			    "streamPartitions": 4,
			    "workers": 8,
			    "writeBatchSize": 128,
			    "fullDocumentMode": "postImage"
			  },
			  "retry": {"maxRetries": 5},
			  "logging": {"level": "debug", "file": "/tmp/firesync.log", "statsIntervalMinutes": 1},
			  "telemetry": {"httpAddr": "127.0.0.1:9090", "allowNonLoopback": false, "metricsFile": "/tmp/metrics.json"}
			}`,
		},
	}
	for _, tc := range validJSONVariants {
		t.Run(tc.name, func(t *testing.T) {
			if errs := validate(schema, schema, parseJSONString(t, tc.raw), "$"); len(errs) > 0 {
				t.Errorf("%s failed JSON validation: %v", tc.name, errs)
			}
			// Valid JSON configs must also parse identically through the YAML loader.
			if errs := validate(schema, schema, parseYAMLString(t, tc.raw), "$"); len(errs) > 0 {
				t.Errorf("%s failed YAML-superset validation: %v", tc.name, errs)
			}
		})
	}
}

func TestYAMLGuardrailsRejectUnsafeConstructs(t *testing.T) {
	cases := []struct {
		name string
		raw  string
	}{
		{
			name: "unquoted_null_map_key_in_rename",
			raw: `
schemaVersion: 1
schema:
  source:
    connectionStringFile: /run/secrets/src
    database: orders
  target:
    connectionStringFile: /run/secrets/dst
    database: orders-db
  collections:
    rename:
      null: renamed_null
`,
		},
		{
			name: "duplicate_mapping_keys",
			raw: `
schemaVersion: 1
schema:
  source:
    connectionStringFile: /run/secrets/src
    database: orders
    database: orders2
  target:
    connectionStringFile: /run/secrets/dst
    database: orders-db
`,
		},
		{
			name: "yaml_anchor_and_alias",
			raw: `
schemaVersion: 1
schema:
  source: &src
    connectionStringFile: /run/secrets/src
    database: orders
  target: *src
`,
		},
		{
			name: "yaml_merge_key",
			raw: `
schemaVersion: 1
schema:
  source: &src
    connectionStringFile: /run/secrets/src
    database: orders
  target:
    <<: *src
    database: orders-db
`,
		},
		{
			name: "unquoted_rfc3339_timestamp",
			raw: `
schemaVersion: 1
schema:
  source:
    connectionStringFile: /run/secrets/src
    database: 2026-09-01T00:00:00Z
  target:
    connectionStringFile: /run/secrets/dst
    database: orders-db
`,
		},
		{
			name: "explicit_custom_yaml_tag",
			raw: `
schemaVersion: 1
schema:
  source:
    connectionStringFile: !!str /run/secrets/src
    database: orders
  target:
    connectionStringFile: /run/secrets/dst
    database: orders-db
`,
		},
		{
			name: "multiple_yaml_documents",
			raw: `
schemaVersion: 1
---
schemaVersion: 1
`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := parseYAMLBytes([]byte(tc.raw)); err == nil {
				t.Errorf("expected YAML parser to reject %s, but it succeeded", tc.name)
			}
		})
	}
}

func TestMainSchemaRejectsInvalidConfigs(t *testing.T) {
	schema := loadJSON(t, "firesync-config.v1.schema.json").(map[string]any)

	base := `{
	  "schemaVersion": 1,
	  "schema": {
	    "source": {"connectionStringFile": "/run/secrets/src", "database": "orders"},
	    "target": {"connectionStringFile": "/run/secrets/dst", "database": "orders-db"}
	  }
	}`
	if errs := validate(schema, schema, parseJSONString(t, base), "$"); len(errs) > 0 {
		t.Fatalf("baseline valid config failed: %v", errs)
	}

	cases := []struct {
		name string
		raw  string
	}{
		{
			name: "unknown_top_level_field",
			raw: `{
			  "schemaVersion": 1,
			  "unknownKey": true,
			  "schema": {
			    "source": {"connectionStringFile": "/src", "database": "orders"},
			    "target": {"connectionStringFile": "/dst", "database": "orders-db"}
			  }
			}`,
		},
		{
			name: "unsupported_schema_version",
			raw: `{
			  "schemaVersion": 2,
			  "schema": {
			    "source": {"connectionStringFile": "/src", "database": "orders"},
			    "target": {"connectionStringFile": "/dst", "database": "orders-db"}
			  }
			}`,
		},
		{
			name: "database_pairs_array_rejected_in_v1",
			raw: `{
			  "schemaVersion": 1,
			  "schema": {
			    "databasePairs": [
			      {"source": {"connectionStringFile": "/s1", "database": "d1"}, "target": {"connectionStringFile": "/t1", "database": "d1"}}
			    ]
			  }
			}`,
		},
		{
			name: "plaintext_source_connection_string_rejected",
			raw: `{
			  "schemaVersion": 1,
			  "schema": {
			    "source": {"connectionString": "mongodb://user:pass@host", "database": "orders"},
			    "target": {"connectionStringFile": "/dst", "database": "orders-db"}
			  }
			}`,
		},
		{
			name: "plaintext_target_connection_string_rejected",
			raw: `{
			  "schemaVersion": 1,
			  "schema": {
			    "source": {"connectionStringFile": "/src", "database": "orders"},
			    "target": {"connectionString": "mongodb://user:pass@host", "database": "orders-db"}
			  }
			}`,
		},
		{
			name: "allow_insecure_transport_in_config_rejected",
			raw: `{
			  "schemaVersion": 1,
			  "schema": {
			    "source": {"connectionStringFile": "/src", "database": "orders"},
			    "target": {"connectionStringFile": "/dst", "database": "orders-db"}
			  },
			  "allowInsecureTransport": true
			}`,
		},
		{
			name: "source_missing_connection",
			raw: `{
			  "schemaVersion": 1,
			  "schema": {
			    "source": {"database": "orders"},
			    "target": {"connectionStringFile": "/dst", "database": "orders-db"}
			  }
			}`,
		},
		{
			name: "unimplemented_collections_exclude_rejected",
			raw: `{
			  "schemaVersion": 1,
			  "schema": {
			    "source": {"connectionStringFile": "/src", "database": "orders"},
			    "target": {"connectionStringFile": "/dst", "database": "orders-db"},
			    "collections": {"exclude": ["tmp_logs"]}
			  }
			}`,
		},
		{
			name: "unimplemented_collections_file_rejected",
			raw: `{
			  "schemaVersion": 1,
			  "schema": {
			    "source": {"connectionStringFile": "/src", "database": "orders"},
			    "target": {"connectionStringFile": "/dst", "database": "orders-db"},
			    "collections": {"file": "./collections.yaml"}
			  }
			}`,
		},
		{
			name: "unimplemented_schema_indexes_rejected",
			raw: `{
			  "schemaVersion": 1,
			  "schema": {
			    "source": {"connectionStringFile": "/src", "database": "orders"},
			    "target": {"connectionStringFile": "/dst", "database": "orders-db"},
			    "indexes": {"include": []}
			  }
			}`,
		},
		{
			name: "unimplemented_top_level_indexes_rejected",
			raw: `{
			  "schemaVersion": 1,
			  "schema": {
			    "source": {"connectionStringFile": "/src", "database": "orders"},
			    "target": {"connectionStringFile": "/dst", "database": "orders-db"}
			  },
			  "indexes": {"mode": "manual"}
			}`,
		},
		{
			name: "unimplemented_transforms_rejected",
			raw: `{
			  "schemaVersion": 1,
			  "schema": {
			    "source": {"connectionStringFile": "/src", "database": "orders"},
			    "target": {"connectionStringFile": "/dst", "database": "orders-db"},
			    "transforms": {"documentId": {"unsupportedType": {"action": "stringify"}}}
			  }
			}`,
		},
		{
			name: "unimplemented_migration_id_rejected",
			raw: `{
			  "schemaVersion": 1,
			  "schema": {
			    "migrationId": "orders-20260412",
			    "source": {"connectionStringFile": "/src", "database": "orders"},
			    "target": {"connectionStringFile": "/dst", "database": "orders-db"}
			  }
			}`,
		},
		{
			name: "unimplemented_target_require_empty_rejected",
			raw: `{
			  "schemaVersion": 1,
			  "schema": {
			    "source": {"connectionStringFile": "/src", "database": "orders"},
			    "target": {"connectionStringFile": "/dst", "database": "orders-db", "requireEmpty": true}
			  }
			}`,
		},
		{
			name: "unimplemented_backfill_mode_rejected",
			raw: `{
			  "schemaVersion": 1,
			  "schema": {
			    "source": {"connectionStringFile": "/src", "database": "orders"},
			    "target": {"connectionStringFile": "/dst", "database": "orders-db"}
			  },
			  "backfill": {"mode": "automatic"}
			}`,
		},
		{
			name: "unimplemented_backfill_runner_rejected",
			raw: `{
			  "schemaVersion": 1,
			  "schema": {
			    "source": {"connectionStringFile": "/src", "database": "orders"},
			    "target": {"connectionStringFile": "/dst", "database": "orders-db"}
			  },
			  "backfill": {"runner": "local"}
			}`,
		},
		{
			name: "unimplemented_backfill_ramp_up_max_qps_rejected",
			raw: `{
			  "schemaVersion": 1,
			  "schema": {
			    "source": {"connectionStringFile": "/src", "database": "orders"},
			    "target": {"connectionStringFile": "/dst", "database": "orders-db"}
			  },
			  "backfill": {"rampUp": {"enabled": true, "maxQps": 50000}}
			}`,
		},
		{
			name: "unimplemented_cdc_mode_rejected",
			raw: `{
			  "schemaVersion": 1,
			  "schema": {
			    "source": {"connectionStringFile": "/src", "database": "orders"},
			    "target": {"connectionStringFile": "/dst", "database": "orders-db"}
			  },
			  "cdc": {"mode": "automatic"}
			}`,
		},
		{
			name: "unimplemented_cdc_start_at_rejected",
			raw: `{
			  "schemaVersion": 1,
			  "schema": {
			    "source": {"connectionStringFile": "/src", "database": "orders"},
			    "target": {"connectionStringFile": "/dst", "database": "orders-db"}
			  },
			  "cdc": {"startAt": {"type": "now"}}
			}`,
		},
		{
			name: "unimplemented_dlq_rejected",
			raw: `{
			  "schemaVersion": 1,
			  "schema": {
			    "source": {"connectionStringFile": "/src", "database": "orders"},
			    "target": {"connectionStringFile": "/dst", "database": "orders-db"}
			  },
			  "dlq": {"maxErrors": 10000}
			}`,
		},
		{
			name: "unimplemented_verify_rejected",
			raw: `{
			  "schemaVersion": 1,
			  "schema": {
			    "source": {"connectionStringFile": "/src", "database": "orders"},
			    "target": {"connectionStringFile": "/dst", "database": "orders-db"}
			  },
			  "verify": {"enabled": true}
			}`,
		},
		{
			name: "backfill_write_batch_size_exceeds_500",
			raw: `{
			  "schemaVersion": 1,
			  "schema": {
			    "source": {"connectionStringFile": "/src", "database": "orders"},
			    "target": {"connectionStringFile": "/dst", "database": "orders-db"}
			  },
			  "backfill": {"writeBatchSize": 501}
			}`,
		},
		{
			name: "backfill_ramp_up_zero_start_qps_rejected",
			raw: `{
			  "schemaVersion": 1,
			  "schema": {
			    "source": {"connectionStringFile": "/src", "database": "orders"},
			    "target": {"connectionStringFile": "/dst", "database": "orders-db"}
			  },
			  "backfill": {"rampUp": {"enabled": true, "startQps": 0}}
			}`,
		},
		{
			name: "backfill_zero_concurrent_collections_rejected",
			raw: `{
			  "schemaVersion": 1,
			  "schema": {
			    "source": {"connectionStringFile": "/src", "database": "orders"},
			    "target": {"connectionStringFile": "/dst", "database": "orders-db"}
			  },
			  "backfill": {"concurrentCollections": 0}
			}`,
		},
		{
			name: "cdc_write_batch_size_exceeds_500",
			raw: `{
			  "schemaVersion": 1,
			  "schema": {
			    "source": {"connectionStringFile": "/src", "database": "orders"},
			    "target": {"connectionStringFile": "/dst", "database": "orders-db"}
			  },
			  "cdc": {"writeBatchSize": 501}
			}`,
		},
		{
			name: "cdc_full_document_mode_default_rejected",
			raw: `{
			  "schemaVersion": 1,
			  "schema": {
			    "source": {"connectionStringFile": "/src", "database": "orders"},
			    "target": {"connectionStringFile": "/dst", "database": "orders-db"}
			  },
			  "cdc": {"fullDocumentMode": "default"}
			}`,
		},
		{
			name: "cdc_full_document_mode_required_renamed_to_post_image",
			raw: `{
			  "schemaVersion": 1,
			  "schema": {
			    "source": {"connectionStringFile": "/src", "database": "orders"},
			    "target": {"connectionStringFile": "/dst", "database": "orders-db"}
			  },
			  "cdc": {"fullDocumentMode": "required"}
			}`,
		},
		{
			name: "legacy_retry_field_rejected_in_v1",
			raw: `{
			  "schemaVersion": 1,
			  "schema": {
			    "source": {"connectionStringFile": "/src", "database": "orders"},
			    "target": {"connectionStringFile": "/dst", "database": "orders-db"}
			  },
			  "retry": {"convertInvalidIds": false}
			}`,
		},
		{
			name: "duplicate_collections_include_rejected",
			raw: `{
			  "schemaVersion": 1,
			  "schema": {
			    "source": {"connectionStringFile": "/src", "database": "orders"},
			    "target": {"connectionStringFile": "/dst", "database": "orders-db"},
			    "collections": {"include": ["orders", "orders"]}
			  }
			}`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			doc := parseJSONString(t, tc.raw)
			if errs := validate(schema, schema, doc, "$"); len(errs) == 0 {
				t.Errorf("expected validation failure for %s, but config passed", tc.name)
			}
		})
	}
}

// validate evaluates the Draft 2020-12 JSON Schema keywords used by FireSync's
// schemas directly in tests without adding a JSON Schema validator dependency.
func validate(root, schema map[string]any, val any, path string) []string {
	var errs []string

	if ref, ok := schema["$ref"].(string); ok {
		defs, _ := root["$defs"].(map[string]any)
		target, exists := defs[strings.TrimPrefix(ref, "#/$defs/")].(map[string]any)
		if !exists {
			return []string{fmt.Sprintf("%s: unresolved $ref %s", path, ref)}
		}
		errs = append(errs, validate(root, target, val, path)...)
	}

	if wantConst, hasConst := schema["const"]; hasConst {
		if !jsonEqual(val, wantConst) {
			errs = append(errs, fmt.Sprintf("%s: got %v, want const %v", path, val, wantConst))
		}
	}

	if enumVals, ok := schema["enum"].([]any); ok {
		matched := false
		for _, candidate := range enumVals {
			if jsonEqual(val, candidate) {
				matched = true
				break
			}
		}
		if !matched {
			errs = append(errs, fmt.Sprintf("%s: value %v not in enum %v", path, val, enumVals))
		}
	}

	if wantType, ok := schema["type"].(string); ok {
		if !matchesType(val, wantType) {
			errs = append(errs, fmt.Sprintf("%s: got %T (%v), want type %s", path, val, val, wantType))
			return errs
		}
	}

	if oneOf, ok := schema["oneOf"].([]any); ok {
		matches := 0
		for _, sub := range oneOf {
			if len(validate(root, sub.(map[string]any), val, path)) == 0 {
				matches++
			}
		}
		if matches != 1 {
			errs = append(errs, fmt.Sprintf("%s: matched %d oneOf branches, want exactly 1", path, matches))
		}
	}

	if anyOf, ok := schema["anyOf"].([]any); ok {
		matched := false
		for _, sub := range anyOf {
			if len(validate(root, sub.(map[string]any), val, path)) == 0 {
				matched = true
				break
			}
		}
		if !matched {
			errs = append(errs, fmt.Sprintf("%s: matched 0 anyOf branches", path))
		}
	}

	if allOf, ok := schema["allOf"].([]any); ok {
		for _, sub := range allOf {
			errs = append(errs, validate(root, sub.(map[string]any), val, path)...)
		}
	}

	if notSchema, ok := schema["not"].(map[string]any); ok {
		if len(validate(root, notSchema, val, path)) == 0 {
			errs = append(errs, fmt.Sprintf("%s: value matched forbidden 'not' schema", path))
		}
	}

	if ifSchema, ok := schema["if"].(map[string]any); ok {
		if len(validate(root, ifSchema, val, path)) == 0 {
			if thenSchema, hasThen := schema["then"].(map[string]any); hasThen {
				errs = append(errs, validate(root, thenSchema, val, path)...)
			}
		} else if elseSchema, hasElse := schema["else"].(map[string]any); hasElse {
			errs = append(errs, validate(root, elseSchema, val, path)...)
		}
	}

	switch v := val.(type) {
	case string:
		if minLen, ok := asInt(schema["minLength"]); ok && len([]rune(v)) < minLen {
			errs = append(errs, fmt.Sprintf("%s: string length %d < minLength %d", path, len([]rune(v)), minLen))
		}
		if maxLen, ok := asInt(schema["maxLength"]); ok && len([]rune(v)) > maxLen {
			errs = append(errs, fmt.Sprintf("%s: string length %d > maxLength %d", path, len([]rune(v)), maxLen))
		}
		if pat, ok := schema["pattern"].(string); ok {
			re, err := regexp.Compile(pat)
			if err != nil {
				errs = append(errs, fmt.Sprintf("%s: invalid pattern %q: %v", path, pat, err))
			} else if !re.MatchString(v) {
				errs = append(errs, fmt.Sprintf("%s: value %q does not match pattern %q", path, v, pat))
			}
		}
	case json.Number:
		f, err := v.Float64()
		if err != nil {
			errs = append(errs, fmt.Sprintf("%s: invalid number %v", path, v))
		} else {
			if minVal, ok := asFloat(schema["minimum"]); ok && f < minVal {
				errs = append(errs, fmt.Sprintf("%s: %v < minimum %v", path, f, minVal))
			}
			if maxVal, ok := asFloat(schema["maximum"]); ok && f > maxVal {
				errs = append(errs, fmt.Sprintf("%s: %v > maximum %v", path, f, maxVal))
			}
		}
	case []any:
		if minItems, ok := asInt(schema["minItems"]); ok && len(v) < minItems {
			errs = append(errs, fmt.Sprintf("%s: array len %d < minItems %d", path, len(v), minItems))
		}
		if maxItems, ok := asInt(schema["maxItems"]); ok && len(v) > maxItems {
			errs = append(errs, fmt.Sprintf("%s: array len %d > maxItems %d", path, len(v), maxItems))
		}
		if uniq, ok := schema["uniqueItems"].(bool); ok && uniq {
			for i := 0; i < len(v); i++ {
				for j := i + 1; j < len(v); j++ {
					if jsonEqual(v[i], v[j]) {
						errs = append(errs, fmt.Sprintf("%s[%d]: duplicate item %v", path, j, v[j]))
					}
				}
			}
		}
		if itemSchema, ok := schema["items"].(map[string]any); ok {
			for i, item := range v {
				errs = append(errs, validate(root, itemSchema, item, fmt.Sprintf("%s[%d]", path, i))...)
			}
		}
	case map[string]any:
		if reqs, ok := schema["required"].([]any); ok {
			for _, r := range reqs {
				key := r.(string)
				if _, present := v[key]; !present {
					errs = append(errs, fmt.Sprintf("%s: missing required field %q", path, key))
				}
			}
		}
		if propNames, ok := schema["propertyNames"].(map[string]any); ok {
			for k := range v {
				errs = append(errs, validate(root, propNames, k, path+"."+k+"(key)")...)
			}
		}
		props, _ := schema["properties"].(map[string]any)
		for k, child := range v {
			if propSchema, defined := props[k].(map[string]any); defined {
				errs = append(errs, validate(root, propSchema, child, path+"."+k)...)
				continue
			}
			switch ap := schema["additionalProperties"].(type) {
			case bool:
				if !ap {
					errs = append(errs, fmt.Sprintf("%s.%s: unknown field not allowed", path, k))
				}
			case map[string]any:
				errs = append(errs, validate(root, ap, child, path+"."+k)...)
			}
		}
	}

	return errs
}

func matchesType(val any, want string) bool {
	switch want {
	case "object":
		_, ok := val.(map[string]any)
		return ok
	case "array":
		_, ok := val.([]any)
		return ok
	case "string":
		_, ok := val.(string)
		return ok
	case "boolean":
		_, ok := val.(bool)
		return ok
	case "number":
		_, ok := val.(json.Number)
		return ok
	case "integer":
		num, ok := val.(json.Number)
		if !ok {
			return false
		}
		if _, err := num.Int64(); err == nil {
			return true
		}
		f, err := num.Float64()
		return err == nil && math.Trunc(f) == f
	case "null":
		return val == nil
	default:
		return false
	}
}

func jsonEqual(a, b any) bool {
	na, aIsNum := a.(json.Number)
	nb, bIsNum := b.(json.Number)
	if aIsNum && bIsNum {
		fa, errA := na.Float64()
		fb, errB := nb.Float64()
		return errA == nil && errB == nil && fa == fb
	}
	return reflect.DeepEqual(a, b)
}

func asInt(v any) (int, bool) {
	num, ok := v.(json.Number)
	if !ok {
		return 0, false
	}
	n, err := num.Int64()
	if err != nil {
		return 0, false
	}
	return int(n), true
}

func asFloat(v any) (float64, bool) {
	num, ok := v.(json.Number)
	if !ok {
		return 0, false
	}
	f, err := num.Float64()
	if err != nil {
		return 0, false
	}
	return f, true
}
