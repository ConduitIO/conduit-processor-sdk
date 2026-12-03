// Copyright © 2026 Meroxa, Inc.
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

package reference

import (
	"testing"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/matryer/is"
	"pgregory.net/rapid"
)

// TestReference_NilMetadata is the regression test for
// ConduitIO/conduit#3147: resolving a field under nil metadata created an
// empty map, so field.exclude on .Metadata.x turned a record with no metadata
// into one with {}. Invariant 6: only Set and Rename may create it.
func TestReference_NilMetadata(t *testing.T) {
	resolve := func(is *is.I, rec *opencdc.Record, ref string) Reference {
		r, err := MustResolver(is)(NewResolver(ref)).Resolve(rec)
		is.NoErr(err)
		return r
	}

	t.Run("resolve", func(t *testing.T) {
		is := is.New(t)
		rec := opencdc.Record{}
		resolve(is, &rec, ".Metadata.foo")
		is.True(rec.Metadata == nil)
	})
	t.Run("get", func(t *testing.T) {
		is := is.New(t)
		rec := opencdc.Record{}
		is.Equal(resolve(is, &rec, ".Metadata.foo").Get(), nil)
		is.True(rec.Metadata == nil)
	})
	t.Run("delete field", func(t *testing.T) {
		is := is.New(t)
		rec := opencdc.Record{}
		is.NoErr(resolve(is, &rec, ".Metadata.foo").Delete())
		is.True(rec.Metadata == nil)
	})
	t.Run("set nil on field", func(t *testing.T) {
		is := is.New(t)
		rec := opencdc.Record{}
		is.NoErr(resolve(is, &rec, ".Metadata.foo").Set(nil))
		is.True(rec.Metadata == nil)
	})
	t.Run("delete metadata", func(t *testing.T) {
		is := is.New(t)
		rec := opencdc.Record{}
		is.NoErr(resolve(is, &rec, ".Metadata").Delete())
		is.True(rec.Metadata == nil)
	})
	t.Run("set creates", func(t *testing.T) {
		is := is.New(t)
		rec := opencdc.Record{}
		is.NoErr(resolve(is, &rec, ".Metadata.foo").Set("bar"))
		is.Equal(rec.Metadata, opencdc.Metadata{"foo": "bar"})
	})
	t.Run("rename creates", func(t *testing.T) {
		is := is.New(t)
		rec := opencdc.Record{}
		renamed, err := resolve(is, &rec, ".Metadata.foo").Rename("baz")
		is.NoErr(err)
		is.Equal(renamed.Get(), "")
		is.True(rec.Metadata != nil)
	})
	t.Run("non-nil metadata keeps behaviour", func(t *testing.T) {
		is := is.New(t)
		rec := opencdc.Record{Metadata: opencdc.Metadata{"foo": "bar"}}
		is.NoErr(resolve(is, &rec, ".Metadata.foo").Delete())
		is.Equal(rec.Metadata, opencdc.Metadata{})
	})
}

// TestReference_Property_NilSidePreserved: for any reference into the key,
// payload or metadata, an operation that changes nothing (resolve, Get,
// Delete of a field that is not there, Set(nil) of a metadata field) leaves
// every nil side of the record nil. The check count follows -rapid.checks.
func TestReference_Property_NilSidePreserved(t *testing.T) {
	refs := []string{
		".Key.a", ".Key.a.b", ".Payload.Before.a", ".Payload.Before.a.b",
		".Payload.After.a", ".Payload.After.a.b", ".Metadata.a", ".Metadata",
	}
	nilSides := func(r opencdc.Record) [4]bool {
		return [4]bool{r.Key == nil, r.Payload.Before == nil, r.Payload.After == nil, r.Metadata == nil}
	}
	rapid.Check(t, func(t *rapid.T) {
		var rec opencdc.Record
		if rapid.Bool().Draw(t, "key") {
			rec.Key = opencdc.StructuredData{"x": 1}
		}
		if rapid.Bool().Draw(t, "before") {
			rec.Payload.Before = opencdc.StructuredData{"x": 1}
		}
		if rapid.Bool().Draw(t, "after") {
			rec.Payload.After = opencdc.StructuredData{"x": 1}
		}
		if rapid.Bool().Draw(t, "metadata") {
			rec.Metadata = opencdc.Metadata{"x": "1"}
		}
		want := nilSides(rec)

		ref := rapid.SampledFrom(refs).Draw(t, "ref")
		res, err := NewResolver(ref)
		if err != nil {
			t.Fatal(err)
		}
		r, err := res.Resolve(&rec)
		if err != nil {
			t.Fatal(err)
		}
		switch rapid.IntRange(0, 2).Draw(t, "op") {
		case 0:
			_ = r.Get()
		case 1:
			if err := r.Delete(); err != nil {
				t.Fatal(err)
			}
		case 2:
			if ref == ".Metadata.a" {
				if err := r.Set(nil); err != nil {
					t.Fatal(err)
				}
			}
		}
		// Only a side that was nil may be compared: Delete of an existing
		// side legitimately empties it, which keeps it non-nil.
		got := nilSides(rec)
		for i := range want {
			if want[i] && !got[i] {
				t.Fatalf("%s turned a nil side into a non-nil one (side %d): before %v after %v", ref, i, want, got)
			}
		}
	})
}
