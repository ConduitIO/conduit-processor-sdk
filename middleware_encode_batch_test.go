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

package sdk

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/conduitio/conduit-commons/config"
	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/matryer/is"
)

func badKeyMetadata(n int) opencdc.Record {
	r := plainRecord(n)
	r.Metadata = opencdc.Metadata{
		opencdc.MetadataKeySchemaSubject: "s",
		opencdc.MetadataKeySchemaVersion: "not-a-number",
	}
	return r
}

func badPayloadMetadata(n int) opencdc.Record {
	r := plainRecord(n)
	r.Metadata = opencdc.Metadata{
		opencdc.MetadataPayloadSchemaSubject: "s",
		opencdc.MetadataPayloadSchemaVersion: "not-a-number",
	}
	return r
}

func wrapEncode(ctx context.Context, t *testing.T, p Processor) BatchProcessor {
	t.Helper()
	e := (&ProcessorWithSchemaEncode{}).Wrap(p)
	if err := e.Configure(ctx, config.Config{}); err != nil {
		t.Fatal(err)
	}
	bp, ok := e.(BatchProcessor)
	if !ok {
		t.Fatalf("%T does not implement BatchProcessor", e)
	}
	return bp
}

// A record whose subject or version metadata cannot be read is an error in its own
// slot; the others are processed and answered in theirs. With the decode
// middleware off and encode on, this is the only per-record check left.
func TestProcessorWithSchemaEncode_ProcessBatch_UnreadableMetadataIsPerSlot(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()
	inner := &recordingBatchProcessor{}
	bp := wrapEncode(ctx, t, inner)
	in := []opencdc.Record{plainRecord(0), badKeyMetadata(1), plainRecord(2), badPayloadMetadata(3), plainRecord(4)}

	out, err := bp.ProcessBatch(ctx, in)

	is.NoErr(err)
	is.Equal(len(out), 5)
	for i, o := range out {
		if i == 1 || i == 3 {
			er, ok := o.(ErrorRecord)
			if !ok {
				t.Fatalf("slot %d: got %T, want ErrorRecord", i, o)
			}
			if !strings.Contains(er.Error.Error(), fmt.Sprintf("record %d:", i)) {
				t.Fatalf("error %q does not name record %d", er.Error, i)
			}
			continue
		}
		sr, ok := o.(SingleRecord)
		if !ok || string(sr.Position) != fmt.Sprintf("pos-%d", i) {
			t.Fatalf("slot %d: %T %v, want its own record", i, o, o)
		}
	}
	is.Equal(len(inner.batches), 1)
	is.Equal(len(inner.batches[0]), 3) // only the readable records reached the processor
}

func TestProcessorWithSchemaEncode_ProcessBatch_EveryRecordUnreadable(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()
	inner := &recordingBatchProcessor{}
	bp := wrapEncode(ctx, t, inner)

	out, err := bp.ProcessBatch(ctx, []opencdc.Record{badKeyMetadata(0), badPayloadMetadata(1)})

	is.NoErr(err)
	is.Equal(len(out), 2)
	for _, o := range out {
		_, ok := o.(ErrorRecord)
		is.True(ok)
	}
	is.Equal(len(inner.batches), 0)
}

// The wrapped processor's wrong-length result with an unreadable record present
// is still a whole-batch error, never a partial mapping.
func TestProcessorWithSchemaEncode_ProcessBatch_WrongLengthFailsTheBatch(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()
	bp := wrapEncode(ctx, t, &recordingBatchProcessor{resize: 1})

	out, err := bp.ProcessBatch(ctx, []opencdc.Record{plainRecord(0), badKeyMetadata(1), plainRecord(2)})

	is.True(err != nil)
	is.Equal(out, nil)
}
