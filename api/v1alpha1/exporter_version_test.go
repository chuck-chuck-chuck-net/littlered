/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package v1alpha1

import (
	"os"
	"testing"

	"sigs.k8s.io/yaml"
)

func TestParseExporterImage(t *testing.T) {
	const (
		wantPath = "oliver006/redis_exporter"
		wantTag  = "v1.85.0"
	)
	tests := []struct {
		name       string
		dockerfile string
		wantPath   string
		wantTag    string
	}{
		{
			name:       "registry, path and tag",
			dockerfile: "FROM docker.io/oliver006/redis_exporter:v1.85.0\n",
			wantPath:   wantPath,
			wantTag:    wantTag,
		},
		{
			name:       "no registry host",
			dockerfile: "FROM oliver006/redis_exporter:v1.85.0\n",
			wantPath:   wantPath,
			wantTag:    wantTag,
		},
		{
			name:       "registry with port",
			dockerfile: "FROM localhost:5000/oliver006/redis_exporter:v1.85.0\n",
			wantPath:   wantPath,
			wantTag:    wantTag,
		},
		{
			name:       "comments and blank lines before FROM",
			dockerfile: "# a comment\n\nFROM docker.io/oliver006/redis_exporter:v1.85.0\n",
			wantPath:   wantPath,
			wantTag:    wantTag,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			path, tag := parseExporterImage(tt.dockerfile)
			if path != tt.wantPath || tag != tt.wantTag {
				t.Errorf("parseExporterImage() = (%q, %q), want (%q, %q)", path, tag, tt.wantPath, tt.wantTag)
			}
		})
	}
}

// crdSchema is the slice of an OpenAPI schema node this test navigates.
type crdSchema struct {
	Default    any                  `json:"default"`
	Properties map[string]crdSchema `json:"properties"`
}

// TestExporterTagHasNoCRDDefault keeps redis-exporter.Dockerfile the only place
// the default exporter version is written down. Dependabot edits that file and
// nothing else, so a second copy in the CRD (a +kubebuilder:default marker on
// ExporterSpec.Tag) makes every bump need a manual follow-up commit. The operator
// fills an omitted tag from DefaultExporterTag instead.
//
// The path is a constant that version bumps do not touch, so it keeps its CRD
// default and only has to agree with the Dockerfile.
func TestExporterTagHasNoCRDDefault(t *testing.T) {
	const crdPath = "../../config/crd/bases/redis.chuck-chuck-chuck.net_littlereds.yaml"
	raw, err := os.ReadFile(crdPath)
	if err != nil {
		t.Fatalf("reading generated CRD: %v", err)
	}
	var crd struct {
		Spec struct {
			Versions []struct {
				Name   string `json:"name"`
				Schema struct {
					OpenAPIV3Schema crdSchema `json:"openAPIV3Schema"`
				} `json:"schema"`
			} `json:"versions"`
		} `json:"spec"`
	}
	if err := yaml.Unmarshal(raw, &crd); err != nil {
		t.Fatalf("parsing generated CRD: %v", err)
	}
	if len(crd.Spec.Versions) == 0 {
		t.Fatal("generated CRD declares no versions")
	}

	for _, v := range crd.Spec.Versions {
		exporter := v.Schema.OpenAPIV3Schema.
			Properties["spec"].Properties["metrics"].Properties["exporter"]

		tag, ok := exporter.Properties["tag"]
		if !ok {
			t.Fatalf("%s: spec.metrics.exporter.tag not found in the CRD schema", v.Name)
		}
		if tag.Default != nil {
			t.Errorf("%s: spec.metrics.exporter.tag has CRD default %v, want none: "+
				"redis-exporter.Dockerfile is the only place the version may live", v.Name, tag.Default)
		}
		if got := exporter.Properties["path"].Default; got != DefaultExporterPath {
			t.Errorf("%s: spec.metrics.exporter.path has CRD default %v, want %q", v.Name, got, DefaultExporterPath)
		}
	}
}

// TestOmittedExporterTagUsesDockerfileVersion is the other half: with no CRD
// default, an omitted tag must still resolve, and an explicit one must survive.
func TestOmittedExporterTagUsesDockerfileVersion(t *testing.T) {
	_, want := parseExporterImage(redisExporterDockerfile)

	lr := &LittleRed{}
	lr.SetDefaults()
	if got := lr.Spec.Metrics.Exporter.Tag; got != want {
		t.Errorf("omitted tag defaulted to %q, want %q", got, want)
	}

	const pinned = "v1.0.0-pinned"
	lr = &LittleRed{}
	lr.Spec.Metrics.Exporter.Tag = pinned
	lr.SetDefaults()
	if got := lr.Spec.Metrics.Exporter.Tag; got != pinned {
		t.Errorf("explicit tag became %q, want %q", got, pinned)
	}
}
