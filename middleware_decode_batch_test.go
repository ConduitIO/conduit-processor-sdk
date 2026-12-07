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
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/conduitio/conduit-commons/config"
	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/matryer/is"
	"pgregory.net/rapid"
)

// Tests for the schema-decode middleware's ProcessBatch: an undecodable record
// is an error in its own slot, and the rest of the batch proceeds.

// recordingBatchProcessor is a BatchProcessor that returns each input as a
// SingleRecord and remembers the batches it was given.
type recordingBatchProcessor struct {
	UnimplementedProcessor
	batches [][]opencdc.Record
	err     error
	resize  int // when nonzero, add this many extra results (a contract violation)
}

func (p *recordingBatchProcessor) Process(_ context.Context, recs []opencdc.Record) []ProcessedRecord {
	out := make([]ProcessedRecord, len(recs))
	for i, r := range recs {
		out[i] = SingleRecord(r)
	}
	return out
}

func (p *recordingBatchProcessor) ProcessBatch(ctx context.Context, recs []opencdc.Record) ([]ProcessedRecord, error) {
	p.batches = append(p.batches, append([]opencdc.Record(nil), recs...))
	if p.err != nil {
		return nil, p.err
	}
	out := p.Process(ctx, recs)
	for i := 0; i < p.resize; i++ {
		out = append(out, SingleRecord{})
	}
	return out, nil
}

func wrapDecode(ctx context.Context, t *testing.T, p Processor) BatchProcessor {
	t.Helper()
	d := (&ProcessorWithSchemaDecode{}).Wrap(p)
	if err := d.Configure(ctx, config.Config{}); err != nil {
		t.Fatal(err)
	}
	bp, ok := d.(BatchProcessor)
	if !ok {
		t.Fatalf("%T does not implement BatchProcessor", d)
	}
	return bp
}

func TestProcessorWithSchemaDecode_ProcessBatch_PoisonRecordInTheMiddle(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()
	inner := &recordingBatchProcessor{}
	bp := wrapDecode(ctx, t, inner)
	in := []opencdc.Record{plainRecord(0), plainRecord(1), undecodablePayload(2), plainRecord(3), plainRecord(4)}

	out, err := bp.ProcessBatch(ctx, in)

	is.NoErr(err) // not a whole-batch failure
	is.Equal(len(out), 5)
	for i, o := range out {
		if i == 2 {
			er, ok := o.(ErrorRecord)
			if !ok {
				t.Fatalf("slot 2: got %T, want ErrorRecord", o)
			}
			if !strings.Contains(er.Error.Error(), "record 2:") {
				t.Fatalf("error %q does not name record 2", er.Error)
			}
			continue
		}
		sr, ok := o.(SingleRecord)
		if !ok {
			t.Fatalf("slot %d: got %T, want SingleRecord", i, o)
		}
		is.Equal(string(sr.Position), fmt.Sprintf("pos-%d", i)) // each result in its own slot
	}
	// The wrapped processor saw the four good records, once, in order.
	is.Equal(len(inner.batches), 1)
	is.Equal(len(inner.batches[0]), 4)
	for j, want := range []int{0, 1, 3, 4} {
		is.Equal(string(inner.batches[0][j].Position), fmt.Sprintf("pos-%d", want))
	}
}

func TestProcessorWithSchemaDecode_ProcessBatch_EveryRecordPoison(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()
	inner := &recordingBatchProcessor{}
	bp := wrapDecode(ctx, t, inner)

	out, err := bp.ProcessBatch(ctx, []opencdc.Record{undecodablePayload(0), undecodableKey(1)})

	is.NoErr(err)
	is.Equal(len(out), 2)
	for _, o := range out {
		_, ok := o.(ErrorRecord)
		is.True(ok)
	}
	is.Equal(len(inner.batches), 0) // nothing to process: not called
}

func TestProcessorWithSchemaDecode_ProcessBatch_NoPoisonIsPassedThrough(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()
	inner := &recordingBatchProcessor{}
	bp := wrapDecode(ctx, t, inner)
	in := []opencdc.Record{plainRecord(0), plainRecord(1)}

	out, err := bp.ProcessBatch(ctx, in)

	is.NoErr(err)
	is.Equal(len(out), 2)
	is.Equal(len(inner.batches), 1)
	is.Equal(len(inner.batches[0]), 2)
}

// The wrapped processor's own failure is still a failure of the whole batch.
func TestProcessorWithSchemaDecode_ProcessBatch_WrappedErrorFailsTheBatch(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()
	boom := errors.New("boom")
	bp := wrapDecode(ctx, t, &recordingBatchProcessor{err: boom})

	out, err := bp.ProcessBatch(ctx, []opencdc.Record{plainRecord(0), undecodablePayload(1), plainRecord(2)})

	is.True(errors.Is(err, boom))
	is.Equal(out, nil)
}

// A wrapped result of the wrong length, with a poison record in the batch, is
// not mapped back onto the batch: it is a whole-batch error, never a result in
// which a record is answered with another record's outcome.
func TestProcessorWithSchemaDecode_ProcessBatch_WrappedWrongLengthFailsTheBatch(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()
	bp := wrapDecode(ctx, t, &recordingBatchProcessor{resize: 1})

	out, err := bp.ProcessBatch(ctx, []opencdc.Record{plainRecord(0), undecodablePayload(1), plainRecord(2)})

	is.True(err != nil)
	is.Equal(out, nil)
}

// A processor without the batch surface still falls back.
func TestProcessorWithSchemaDecode_ProcessBatch_NoBatchSurfaceFallsBack(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()
	d := (&ProcessorWithSchemaDecode{}).Wrap(&plainProcessorForDecode{})
	bp, ok := d.(BatchProcessor)
	is.True(ok)

	_, err := bp.ProcessBatch(ctx, []opencdc.Record{plainRecord(0)})

	is.True(errors.Is(err, ErrNotBatchProcessor))
}

type plainProcessorForDecode struct{ UnimplementedProcessor }

// TestProcessorWithSchemaDecode_ProcessBatch_PropertyCountAndOrder: for any mix
// of good and poison records, the result has one entry per record, in input
// order; a poison record is an ErrorRecord at its own index, every other record
// is answered with itself, and the wrapped processor sees exactly the good
// records in order.
func TestProcessorWithSchemaDecode_ProcessBatch_PropertyCountAndOrder(t *testing.T) {
	ctx := context.Background()
	rapid.Check(t, func(rt *rapid.T) {
		n := rapid.IntRange(0, 48).Draw(rt, "size")
		poison := make([]bool, n)
		in := make([]opencdc.Record, n)
		var want []string
		for i := range in {
			switch rapid.IntRange(0, 3).Draw(rt, "kind") {
			case 0:
				in[i], poison[i] = undecodablePayload(i), true
			case 1:
				in[i], poison[i] = undecodableKey(i), true
			default:
				in[i] = plainRecord(i)
				want = append(want, string(in[i].Position))
			}
		}
		inner := &recordingBatchProcessor{}
		bp := wrapDecode(ctx, t, inner)

		out, err := bp.ProcessBatch(ctx, in)
		if err != nil {
			rt.Fatalf("a poison record failed the batch: %v", err)
		}
		if len(out) != n {
			rt.Fatalf("got %d results for %d records", len(out), n)
		}
		for i, o := range out {
			if poison[i] {
				if _, ok := o.(ErrorRecord); !ok {
					rt.Fatalf("slot %d: %T, want ErrorRecord", i, o)
				}
				continue
			}
			sr, ok := o.(SingleRecord)
			if !ok || string(sr.Position) != fmt.Sprintf("pos-%d", i) {
				rt.Fatalf("slot %d: %T %v, want its own record", i, o, o)
			}
		}
		var seen []string
		for _, b := range inner.batches {
			for _, r := range b {
				seen = append(seen, string(r.Position))
			}
		}
		if fmt.Sprint(seen) != fmt.Sprint(want) {
			rt.Fatalf("wrapped processor saw %v, want %v", seen, want)
		}
	})
}
