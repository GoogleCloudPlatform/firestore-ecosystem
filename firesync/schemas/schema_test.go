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
	"strings"
	"testing"
)

const draft202012 = "https://json-schema.org/draft/2020-12/schema"

func loadJSON(t *testing.T, path string) any {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	if strings.HasSuffix(path, ".jsonc") {
		raw = stripJSONCComments(raw)
	}
	var doc any
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&doc); err != nil {
		t.Fatalf("parse %s: %v", path, err)
	}
	return doc
}

// stripJSONCComments strips // line comments and /* */ block comments outside
// JSON string literals so commented JSONC examples validate cleanly with stdlib encoding/json.
func stripJSONCComments(src []byte) []byte {
	out := make([]byte, 0, len(src))
	inString := false
	for i := 0; i < len(src); i++ {
		c := src[i]
		if inString {
			out = append(out, c)
			if c == '\\' && i+1 < len(src) {
				i++
				out = append(out, src[i])
			} else if c == '"' {
				inString = false
			}
			continue
		}
		if c == '"' {
			inString = true
			out = append(out, c)
			continue
		}
		if c == '/' && i+1 < len(src) && src[i+1] == '/' {
			i += 2
			for i < len(src) && src[i] != '\n' {
				i++
			}
			if i < len(src) && src[i] == '\n' {
				out = append(out, '\n')
			}
			continue
		}
		if c == '/' && i+1 < len(src) && src[i+1] == '*' {
			i += 2
			for i+1 < len(src) && !(src[i] == '*' && src[i+1] == '/') {
				if src[i] == '\n' {
					out = append(out, '\n')
				}
				i++
			}
			i++
			continue
		}
		out = append(out, c)
	}
	return out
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

func TestSchemaStructuralIntegrity(t *testing.T) {
	schemaFiles := []string{
		"firesync-config.v1.schema.json",
		"firesync-collections.v1.schema.json",
		"firesync-indexes.v1.schema.json",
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
	// Ensure JSONC comment stripping preserves URLs and escaped quotes inside strings.
	stripped := stripJSONCComments([]byte("{\n  // line comment\n  \"uri\": \"gs://bucket/prefix\",\n  \"escaped\": \"a \\\" // not a comment\"\n  /* block */\n}\n"))
	var parsed map[string]string
	if err := json.Unmarshal(stripped, &parsed); err != nil {
		t.Fatalf("stripJSONCComments produced invalid JSON: %v", err)
	}
	if parsed["uri"] != "gs://bucket/prefix" || parsed["escaped"] != `a " // not a comment` {
		t.Fatalf("stripJSONCComments corrupted string values: %#v", parsed)
	}

	doc := loadJSON(t, "example_config.jsonc")
	obj, ok := doc.(map[string]any)
	if !ok {
		t.Fatal("example_config.jsonc: expected JSON object")
	}
	schemaRel, _ := obj["$schema"].(string)
	if schemaRel == "" {
		t.Fatal("example_config.jsonc: missing $schema pointer")
	}
	schema, ok := loadJSON(t, schemaRel).(map[string]any)
	if !ok {
		t.Fatalf("%s: schema must be a JSON object", schemaRel)
	}
	if errs := validate(schema, schema, doc, "$"); len(errs) > 0 {
		t.Errorf("example_config.jsonc failed validation against %s:\n  %s", schemaRel, strings.Join(errs, "\n  "))
	}

	// Also verify external file catalog and stage orchestration variants.
	validVariants := []struct {
		name string
		raw  string
	}{
		{
			name: "external_catalog_files",
			raw: `{
			  "schemaVersion": 1,
			  "schema": {
			    "source": {"connectionStringFile": "/run/secrets/src", "database": "orders"},
			    "target": {"connectionStringFile": "/run/secrets/dst", "database": "orders-db"},
			    "collections": {"file": "./collections.json"},
			    "indexes": {"file": "./indexes.json"}
			  }
			}`,
		},
		{
			name: "backfill_only_mode",
			raw: `{
			  "schemaVersion": 1,
			  "schema": {
			    "source": {"connectionStringFile": "/run/secrets/src", "database": "orders"},
			    "target": {"connectionStringFile": "/run/secrets/dst", "database": "orders-db", "requireEmpty": false},
			    "collections": {"rename": {"orders": "orders_v2"}}
			  },
			  "backfill": {"mode": "automatic"},
			  "cdc": {"mode": "disabled"}
			}`,
		},
		{
			name: "cdc_only_mode_with_timestamp",
			raw: `{
			  "schemaVersion": 1,
			  "schema": {
			    "migrationId": "orders-cdc-20260412-143000z",
			    "source": {"connectionStringFile": "/run/secrets/src", "database": "orders"},
			    "target": {"connectionStringFile": "/run/secrets/dst", "database": "orders-db"},
			    "collections": {"exclude": ["tmp_logs"]}
			  },
			  "backfill": {"mode": "disabled"},
			  "cdc": {
			    "mode": "automatic",
			    "startAt": {"type": "timestamp", "value": "2026-09-01T00:00:00Z"}
			  },
			  "dlq": {"maxErrors": 0}
			}`,
		},
		{
			name: "cdc_only_mode_with_now_and_resume_token",
			raw: `{
			  "schemaVersion": 1,
			  "schema": {
			    "source": {"connectionStringFile": "/run/secrets/src", "database": "orders"},
			    "target": {"connectionStringFile": "/run/secrets/dst", "database": "orders-db"}
			  },
			  "backfill": {"mode": "disabled"},
			  "cdc": {
			    "mode": "manual",
			    "startAt": {"type": "resumeTokenFile", "value": "./.firesync/resume_token.json"}
			  }
			}`,
		},
		{
			name: "cdc_only_mode_with_start_at_now",
			raw: `{
			  "schemaVersion": 1,
			  "schema": {
			    "source": {"connectionStringFile": "/run/secrets/src", "database": "orders"},
			    "target": {"connectionStringFile": "/run/secrets/dst", "database": "orders-db"}
			  },
			  "backfill": {"mode": "disabled"},
			  "cdc": {
			    "mode": "automatic",
			    "startAt": {"type": "now"}
			  }
			}`,
		},
		{
			name: "automatic_indexes_with_default_backfill",
			raw: `{
			  "schemaVersion": 1,
			  "schema": {
			    "source": {"connectionStringFile": "/run/secrets/src", "database": "orders"},
			    "target": {"connectionStringFile": "/run/secrets/dst", "database": "orders-db"}
			  },
			  "indexes": {"mode": "automatic"}
			}`,
		},
		{
			name: "automatic_indexes_with_explicit_automatic_backfill",
			raw: `{
			  "schemaVersion": 1,
			  "schema": {
			    "source": {"connectionStringFile": "/run/secrets/src", "database": "orders"},
			    "target": {"connectionStringFile": "/run/secrets/dst", "database": "orders-db"}
			  },
			  "indexes": {"mode": "automatic"},
			  "backfill": {"mode": "automatic"}
			}`,
		},
		{
			name: "cdc_post_image_mode_and_preserve_field_and_verify_max_mismatches",
			raw: `{
			  "schemaVersion": 1,
			  "schema": {
			    "source": {"connectionStringFile": "/run/secrets/src", "database": "orders"},
			    "target": {"connectionStringFile": "/run/secrets/dst", "database": "orders-db"},
			    "transforms": {
			      "documentId": {
			        "preserveOriginalField": "_firesync_source_id",
			        "supportedTypes": ["objectId", "string"]
			      }
			    }
			  },
			  "cdc": {"fullDocumentMode": "postImage"},
			  "verify": {"enabled": true, "samplePercent": 10, "maxMismatches": 100}
			}`,
		},
	}
	for _, tc := range validVariants {
		t.Run(tc.name, func(t *testing.T) {
			if errs := validate(schema, schema, parseJSONString(t, tc.raw), "$"); len(errs) > 0 {
				t.Errorf("%s failed validation: %v", tc.name, errs)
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
			name: "removed_on_duplicate_rejected",
			raw: `{
			  "schemaVersion": 1,
			  "schema": {
			    "source": {"connectionStringFile": "/src", "database": "orders"},
			    "target": {"connectionStringFile": "/dst", "database": "orders-db", "onDuplicate": "upsert"}
			  }
			}`,
		},
		{
			name: "invalid_migration_id_uppercase",
			raw: `{
			  "schemaVersion": 1,
			  "schema": {
			    "migrationId": "Orders-Prod-20260412",
			    "source": {"connectionStringFile": "/src", "database": "orders"},
			    "target": {"connectionStringFile": "/dst", "database": "orders-db"}
			  }
			}`,
		},
		{
			name: "invalid_migration_id_leading_hyphen",
			raw: `{
			  "schemaVersion": 1,
			  "schema": {
			    "migrationId": "-orders-20260412",
			    "source": {"connectionStringFile": "/src", "database": "orders"},
			    "target": {"connectionStringFile": "/dst", "database": "orders-db"}
			  }
			}`,
		},
		{
			name: "automatic_indexes_rejected_when_backfill_manual",
			raw: `{
			  "schemaVersion": 1,
			  "schema": {
			    "source": {"connectionStringFile": "/src", "database": "orders"},
			    "target": {"connectionStringFile": "/dst", "database": "orders-db"}
			  },
			  "indexes": {"mode": "automatic"},
			  "backfill": {"mode": "manual"}
			}`,
		},
		{
			name: "automatic_indexes_rejected_when_backfill_disabled",
			raw: `{
			  "schemaVersion": 1,
			  "schema": {
			    "source": {"connectionStringFile": "/src", "database": "orders"},
			    "target": {"connectionStringFile": "/dst", "database": "orders-db"}
			  },
			  "indexes": {"mode": "automatic"},
			  "backfill": {"mode": "disabled"}
			}`,
		},
		{
			name: "collections_rename_rejected_in_cdc_only",
			raw: `{
			  "schemaVersion": 1,
			  "schema": {
			    "source": {"connectionStringFile": "/src", "database": "orders"},
			    "target": {"connectionStringFile": "/dst", "database": "orders-db"},
			    "collections": {"rename": {"customers": "app_customers"}}
			  },
			  "backfill": {"mode": "disabled"},
			  "cdc": {"mode": "automatic"}
			}`,
		},
		{
			name: "cdc_start_at_rejected_when_backfill_omitted",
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
			name: "cdc_start_at_rejected_when_backfill_automatic",
			raw: `{
			  "schemaVersion": 1,
			  "schema": {
			    "source": {"connectionStringFile": "/src", "database": "orders"},
			    "target": {"connectionStringFile": "/dst", "database": "orders-db"}
			  },
			  "backfill": {"mode": "automatic"},
			  "cdc": {"mode": "automatic", "startAt": {"type": "timestamp", "value": "2026-09-01T00:00:00Z"}}
			}`,
		},
		{
			name: "cdc_start_at_rejected_when_cdc_disabled",
			raw: `{
			  "schemaVersion": 1,
			  "schema": {
			    "source": {"connectionStringFile": "/src", "database": "orders"},
			    "target": {"connectionStringFile": "/dst", "database": "orders-db"}
			  },
			  "backfill": {"mode": "disabled"},
			  "cdc": {"mode": "disabled", "startAt": {"type": "now"}}
			}`,
		},
		{
			name: "cdc_start_at_timestamp_missing_timezone_rejected",
			raw: `{
			  "schemaVersion": 1,
			  "schema": {
			    "source": {"connectionStringFile": "/src", "database": "orders"},
			    "target": {"connectionStringFile": "/dst", "database": "orders-db"}
			  },
			  "backfill": {"mode": "disabled"},
			  "cdc": {"mode": "automatic", "startAt": {"type": "timestamp", "value": "2026-09-01T00:00:00"}}
			}`,
		},
		{
			name: "cdc_start_at_now_with_extra_value_rejected",
			raw: `{
			  "schemaVersion": 1,
			  "schema": {
			    "source": {"connectionStringFile": "/src", "database": "orders"},
			    "target": {"connectionStringFile": "/dst", "database": "orders-db"}
			  },
			  "backfill": {"mode": "disabled"},
			  "cdc": {"mode": "automatic", "startAt": {"type": "now", "value": "2026-09-01T00:00:00Z"}}
			}`,
		},
		{
			name: "removed_verify_min_sample_docs_rejected",
			raw: `{
			  "schemaVersion": 1,
			  "schema": {
			    "source": {"connectionStringFile": "/src", "database": "orders"},
			    "target": {"connectionStringFile": "/dst", "database": "orders-db"}
			  },
			  "verify": {"enabled": true, "samplePercent": 5, "minSampleDocs": 1000}
			}`,
		},
		{
			name: "removed_verify_max_sample_docs_rejected",
			raw: `{
			  "schemaVersion": 1,
			  "schema": {
			    "source": {"connectionStringFile": "/src", "database": "orders"},
			    "target": {"connectionStringFile": "/dst", "database": "orders-db"}
			  },
			  "verify": {"enabled": true, "samplePercent": 5, "maxSampleDocs": 50000}
			}`,
		},
		{
			name: "negative_dlq_max_errors_rejected",
			raw: `{
			  "schemaVersion": 1,
			  "schema": {
			    "source": {"connectionStringFile": "/src", "database": "orders"},
			    "target": {"connectionStringFile": "/dst", "database": "orders-db"}
			  },
			  "dlq": {"maxErrors": -1}
			}`,
		},
		{
			name: "negative_max_concurrent_reads_rejected",
			raw: `{
			  "schemaVersion": 1,
			  "schema": {
			    "source": {"connectionStringFile": "/src", "database": "orders"},
			    "target": {"connectionStringFile": "/dst", "database": "orders-db"}
			  },
			  "backfill": {"local": {"maxConcurrentReads": -1}}
			}`,
		},
		{
			name: "collections_file_mixed_with_inline",
			raw: `{
			  "schemaVersion": 1,
			  "schema": {
			    "source": {"connectionStringFile": "/src", "database": "orders"},
			    "target": {"connectionStringFile": "/dst", "database": "orders-db"},
			    "collections": {"file": "./collections.json", "exclude": ["tmp"]}
			  }
			}`,
		},
		{
			name: "indexes_sync_all_removed",
			raw: `{
			  "schemaVersion": 1,
			  "schema": {
			    "source": {"connectionStringFile": "/src", "database": "orders"},
			    "target": {"connectionStringFile": "/dst", "database": "orders-db"},
			    "indexes": {"syncAll": true}
			  }
			}`,
		},
		{
			name: "indexes_file_mixed_with_include",
			raw: `{
			  "schemaVersion": 1,
			  "schema": {
			    "source": {"connectionStringFile": "/src", "database": "orders"},
			    "target": {"connectionStringFile": "/dst", "database": "orders-db"},
			    "indexes": {
			      "file": "./indexes.json",
			      "include": [{"collection": "c", "name": "n", "key": [{"field": "a", "order": 1}], "buildTiming": "afterBackfill"}]
			    }
			  }
			}`,
		},
		{
			name: "indexes_default_build_timing_removed",
			raw: `{
			  "schemaVersion": 1,
			  "schema": {
			    "source": {"connectionStringFile": "/src", "database": "orders"},
			    "target": {"connectionStringFile": "/dst", "database": "orders-db"},
			    "indexes": {"defaultBuildTiming": "afterBackfill"}
			  }
			}`,
		},
		{
			name: "indexes_overrides_removed",
			raw: `{
			  "schemaVersion": 1,
			  "schema": {
			    "source": {"connectionStringFile": "/src", "database": "orders"},
			    "target": {"connectionStringFile": "/dst", "database": "orders-db"},
			    "indexes": {"overrides": [{"collection": "orders", "name": "idx1", "multikey": true}]}
			  }
			}`,
		},
		{
			name: "index_key_as_object_instead_of_ordered_array",
			raw: `{
			  "schemaVersion": 1,
			  "schema": {
			    "source": {"connectionStringFile": "/src", "database": "orders"},
			    "target": {"connectionStringFile": "/dst", "database": "orders-db"},
			    "indexes": {
			      "include": [{"collection": "orders", "name": "idx", "key": {"a": 1, "b": -1}, "buildTiming": "afterBackfill"}]
			    }
			  }
			}`,
		},
		{
			name: "index_expire_after_seconds_overflow",
			raw: `{
			  "schemaVersion": 1,
			  "schema": {
			    "source": {"connectionStringFile": "/src", "database": "orders"},
			    "target": {"connectionStringFile": "/dst", "database": "orders-db"},
			    "indexes": {
			      "include": [{"collection": "orders", "name": "ttl", "key": [{"field": "exp", "order": 1}], "expireAfterSeconds": 2147483648, "buildTiming": "afterBackfill"}]
			    }
			  }
			}`,
		},
		{
			name: "invalid_bson_id_type_alias",
			raw: `{
			  "schemaVersion": 1,
			  "schema": {
			    "source": {"connectionStringFile": "/src", "database": "orders"},
			    "target": {"connectionStringFile": "/dst", "database": "orders-db"},
			    "transforms": {
			      "documentId": {"supportedTypes": ["objectId", "subdocument"]}
			    }
			  }
			}`,
		},
		{
			name: "transform_missing_required_action",
			raw: `{
			  "schemaVersion": 1,
			  "schema": {
			    "source": {"connectionStringFile": "/src", "database": "orders"},
			    "target": {"connectionStringFile": "/dst", "database": "orders-db"},
			    "transforms": {
			      "fields": {"longFieldName": {}}
			    }
			  }
			}`,
		},
		{
			name: "transforms_empty_field_name_removed",
			raw: `{
			  "schemaVersion": 1,
			  "schema": {
			    "source": {"connectionStringFile": "/src", "database": "orders"},
			    "target": {"connectionStringFile": "/dst", "database": "orders-db"},
			    "transforms": {
			      "fields": {"emptyFieldName": {"action": "drop"}}
			    }
			  }
			}`,
		},
		{
			name: "transforms_supported_types_rejects_firestore_unsupported_array",
			raw: `{
			  "schemaVersion": 1,
			  "schema": {
			    "source": {"connectionStringFile": "/src", "database": "orders"},
			    "target": {"connectionStringFile": "/dst", "database": "orders-db"},
			    "transforms": {
			      "documentId": {"supportedTypes": ["objectId", "array"]}
			    }
			  }
			}`,
		},
		{
			name: "transforms_oversized_max_bytes_exceeds_1500",
			raw: `{
			  "schemaVersion": 1,
			  "schema": {
			    "source": {"connectionStringFile": "/src", "database": "orders"},
			    "target": {"connectionStringFile": "/dst", "database": "orders-db"},
			    "transforms": {
			      "documentId": {"oversized": {"maxBytes": 1501, "action": "hash_sha256"}}
			    }
			  }
			}`,
		},
		{
			name: "transforms_long_field_name_max_bytes_exceeds_1500",
			raw: `{
			  "schemaVersion": 1,
			  "schema": {
			    "source": {"connectionStringFile": "/src", "database": "orders"},
			    "target": {"connectionStringFile": "/dst", "database": "orders-db"},
			    "transforms": {
			      "fields": {"longFieldName": {"maxBytes": 1501, "action": "stringify_parent"}}
			    }
			  }
			}`,
		},
		{
			name: "transforms_preserve_original_field_id_rejected",
			raw: `{
			  "schemaVersion": 1,
			  "schema": {
			    "source": {"connectionStringFile": "/src", "database": "orders"},
			    "target": {"connectionStringFile": "/dst", "database": "orders-db"},
			    "transforms": {
			      "documentId": {"preserveOriginalField": "_id"}
			    }
			  }
			}`,
		},
		{
			name: "transforms_preserve_original_field_reserved_fs_rejected",
			raw: `{
			  "schemaVersion": 1,
			  "schema": {
			    "source": {"connectionStringFile": "/src", "database": "orders"},
			    "target": {"connectionStringFile": "/dst", "database": "orders-db"},
			    "transforms": {
			      "documentId": {"preserveOriginalField": "__fs_orig__"}
			    }
			  }
			}`,
		},
		{
			name: "transforms_preserve_original_field_reserved_esc_rejected",
			raw: `{
			  "schemaVersion": 1,
			  "schema": {
			    "source": {"connectionStringFile": "/src", "database": "orders"},
			    "target": {"connectionStringFile": "/dst", "database": "orders-db"},
			    "transforms": {
			      "documentId": {"preserveOriginalField": "__esc_source__"}
			    }
			  }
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
			name: "cdc_full_document_mode_when_available_rejected",
			raw: `{
			  "schemaVersion": 1,
			  "schema": {
			    "source": {"connectionStringFile": "/src", "database": "orders"},
			    "target": {"connectionStringFile": "/dst", "database": "orders-db"}
			  },
			  "cdc": {"fullDocumentMode": "whenAvailable"}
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
			name: "cdc_force_ordered_operations_removed",
			raw: `{
			  "schemaVersion": 1,
			  "schema": {
			    "source": {"connectionStringFile": "/src", "database": "orders"},
			    "target": {"connectionStringFile": "/dst", "database": "orders-db"}
			  },
			  "cdc": {"forceOrderedOperations": true}
			}`,
		},
		{
			name: "cdc_group_ops_by_distinct_id_removed",
			raw: `{
			  "schemaVersion": 1,
			  "schema": {
			    "source": {"connectionStringFile": "/src", "database": "orders"},
			    "target": {"connectionStringFile": "/dst", "database": "orders-db"}
			  },
			  "cdc": {"groupOpsByDistinctId": true}
			}`,
		},
		{
			name: "cdc_flush_interval_ms_removed",
			raw: `{
			  "schemaVersion": 1,
			  "schema": {
			    "source": {"connectionStringFile": "/src", "database": "orders"},
			    "target": {"connectionStringFile": "/dst", "database": "orders-db"}
			  },
			  "cdc": {"flushIntervalMs": 250}
			}`,
		},
		{
			name: "cdc_checkpoint_removed",
			raw: `{
			  "schemaVersion": 1,
			  "schema": {
			    "source": {"connectionStringFile": "/src", "database": "orders"},
			    "target": {"connectionStringFile": "/dst", "database": "orders-db"}
			  },
			  "cdc": {"checkpoint": {"saveThreshold": 1000}}
			}`,
		},
		{
			name: "cdc_read_batch_size_removed",
			raw: `{
			  "schemaVersion": 1,
			  "schema": {
			    "source": {"connectionStringFile": "/src", "database": "orders"},
			    "target": {"connectionStringFile": "/dst", "database": "orders-db"}
			  },
			  "cdc": {"readBatchSize": 8192}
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
			name: "backfill_id_type_for_partition_removed",
			raw: `{
			  "schemaVersion": 1,
			  "schema": {
			    "source": {"connectionStringFile": "/src", "database": "orders"},
			    "target": {"connectionStringFile": "/dst", "database": "orders-db"}
			  },
			  "backfill": {"local": {"idTypeForPartition": "objectid"}}
			}`,
		},
		{
			name: "backfill_max_backfill_splits_removed",
			raw: `{
			  "schemaVersion": 1,
			  "schema": {
			    "source": {"connectionStringFile": "/src", "database": "orders"},
			    "target": {"connectionStringFile": "/dst", "database": "orders-db"}
			  },
			  "backfill": {"local": {"maxBackfillSplits": 128}}
			}`,
		},
		{
			name: "backfill_read_batch_size_removed",
			raw: `{
			  "schemaVersion": 1,
			  "schema": {
			    "source": {"connectionStringFile": "/src", "database": "orders"},
			    "target": {"connectionStringFile": "/dst", "database": "orders-db"}
			  },
			  "backfill": {"local": {"readBatchSize": 8192}}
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
			  "backfill": {"local": {"writeBatchSize": 501}}
			}`,
		},
		{
			name: "backfill_ramp_up_update_interval_removed",
			raw: `{
			  "schemaVersion": 1,
			  "schema": {
			    "source": {"connectionStringFile": "/src", "database": "orders"},
			    "target": {"connectionStringFile": "/dst", "database": "orders-db"}
			  },
			  "backfill": {"local": {"rampUp": {"enabled": true, "updateIntervalMs": 1000}}}
			}`,
		},
		{
			name: "backfill_ramp_up_strategy_removed",
			raw: `{
			  "schemaVersion": 1,
			  "schema": {
			    "source": {"connectionStringFile": "/src", "database": "orders"},
			    "target": {"connectionStringFile": "/dst", "database": "orders-db"}
			  },
			  "backfill": {"local": {"rampUp": {"enabled": true, "strategy": "static"}}}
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
			  "backfill": {"local": {"rampUp": {"enabled": true, "startQps": 0}}}
			}`,
		},
		{
			name: "retry_enable_batch_splitting_removed",
			raw: `{
			  "schemaVersion": 1,
			  "schema": {
			    "source": {"connectionStringFile": "/src", "database": "orders"},
			    "target": {"connectionStringFile": "/dst", "database": "orders-db"}
			  },
			  "retry": {"enableBatchSplitting": false}
			}`,
		},
		{
			name: "retry_min_batch_size_removed",
			raw: `{
			  "schemaVersion": 1,
			  "schema": {
			    "source": {"connectionStringFile": "/src", "database": "orders"},
			    "target": {"connectionStringFile": "/dst", "database": "orders-db"}
			  },
			  "retry": {"minBatchSize": 10}
			}`,
		},
		{
			name: "retry_base_delay_ms_removed",
			raw: `{
			  "schemaVersion": 1,
			  "schema": {
			    "source": {"connectionStringFile": "/src", "database": "orders"},
			    "target": {"connectionStringFile": "/dst", "database": "orders-db"}
			  },
			  "retry": {"baseDelayMs": 100}
			}`,
		},
		{
			name: "retry_max_delay_ms_removed",
			raw: `{
			  "schemaVersion": 1,
			  "schema": {
			    "source": {"connectionStringFile": "/src", "database": "orders"},
			    "target": {"connectionStringFile": "/dst", "database": "orders-db"}
			  },
			  "retry": {"maxDelayMs": 5000}
			}`,
		},
		{
			name: "indexes_concurrency_removed",
			raw: `{
			  "schemaVersion": 1,
			  "schema": {
			    "source": {"connectionStringFile": "/src", "database": "orders"},
			    "target": {"connectionStringFile": "/dst", "database": "orders-db"}
			  },
			  "indexes": {"concurrency": 2}
			}`,
		},
		{
			name: "verify_internal_workers_removed",
			raw: `{
			  "schemaVersion": 1,
			  "schema": {
			    "source": {"connectionStringFile": "/src", "database": "orders"},
			    "target": {"connectionStringFile": "/dst", "database": "orders-db"}
			  },
			  "verify": {"enabled": true, "workers": 4}
			}`,
		},
		{
			name: "unsupported_backfill_runner_in_v1",
			raw: `{
			  "schemaVersion": 1,
			  "schema": {
			    "source": {"connectionStringFile": "/src", "database": "orders"},
			    "target": {"connectionStringFile": "/dst", "database": "orders-db"}
			  },
			  "backfill": {"runner": "dataflow"}
			}`,
		},
		{
			name: "verify_sample_percent_out_of_range",
			raw: `{
			  "schemaVersion": 1,
			  "schema": {
			    "source": {"connectionStringFile": "/src", "database": "orders"},
			    "target": {"connectionStringFile": "/dst", "database": "orders-db"}
			  },
			  "verify": {"enabled": true, "samplePercent": 101}
			}`,
		},
		{
			name: "legacy_field_rejected_in_v1",
			raw: `{
			  "schemaVersion": 1,
			  "schema": {
			    "source": {"connectionStringFile": "/src", "database": "orders"},
			    "target": {"connectionStringFile": "/dst", "database": "orders-db"}
			  },
			  "retry": {"convertInvalidIds": false}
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

func TestStandaloneCatalogSchemas(t *testing.T) {
	collSchema := loadJSON(t, "firesync-collections.v1.schema.json").(map[string]any)
	idxSchema := loadJSON(t, "firesync-indexes.v1.schema.json").(map[string]any)

	validColl := parseJSONString(t, `{"$schema": "./firesync-collections.v1.schema.json", "include": ["customers", "orders"], "rename": {"customers": "app_customers"}}`)
	if errs := validate(collSchema, collSchema, validColl, "$"); len(errs) > 0 {
		t.Errorf("expected valid collections file to pass, got: %v", errs)
	}

	// Valid explicit include catalog must pass.
	validExplicit := parseJSONString(t, `{"$schema": "./firesync-indexes.v1.schema.json", "include": [{"collection": "c", "name": "n", "key": [{"field": "a", "order": 1}], "buildTiming": "afterBackfill"}]}`)
	if errs := validate(idxSchema, idxSchema, validExplicit, "$"); len(errs) > 0 {
		t.Errorf("expected explicit include catalog to pass, got: %v", errs)
	}

	if errs := validate(collSchema, collSchema, parseJSONString(t, `{"unknown": []}`), "$"); len(errs) == 0 {
		t.Errorf("expected unknown key in collections schema to fail")
	}
	if errs := validate(idxSchema, idxSchema, parseJSONString(t, `{"syncAll": true}`), "$"); len(errs) == 0 {
		t.Errorf("expected removed syncAll key in indexes schema to fail")
	}
}

// validate evaluates the Draft 2020-12 JSON Schema keywords used by FireSync's
// schemas without adding external dependencies to firesync/go.mod.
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
