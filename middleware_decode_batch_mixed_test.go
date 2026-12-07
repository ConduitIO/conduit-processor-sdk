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

	"github.com/conduitio/conduit-commons/opencdc"
	"pgregory.net/rapid"
)

// The property below is the reviewer's stronger one: every decode error names its
// own index, results of every outcome type land in their own slot, and the
// wrapped processor is called once, or not at all when every record is poison.

// mixedBatchProcessor answers each record by its position number mod 4: single, filter, error, multi.
type mixedBatchProcessor struct {
	UnimplementedProcessor
	calls int
	delta int // add (positive) or drop (negative) results
}

func (p *mixedBatchProcessor) Process(context.Context, []opencdc.Record) []ProcessedRecord {
	panic("the batch surface must be used")
}

func mixedKind(r opencdc.Record) int {
	var n int
	if _, err := fmt.Sscanf(string(r.Position), "pos-%d", &n); err != nil {
		panic(err)
	}
	return n % 4
}

func (p *mixedBatchProcessor) ProcessBatch(_ context.Context, recs []opencdc.Record) ([]ProcessedRecord, error) {
	p.calls++
	out := make([]ProcessedRecord, 0, len(recs))
	for _, r := range recs {
		switch mixedKind(r) {
		case 0:
			out = append(out, SingleRecord(r))
		case 1:
			out = append(out, FilterRecord{})
		case 2:
			out = append(out, ErrorRecord{Error: errors.New("inner:" + string(r.Position))})
		case 3:
			out = append(out, MultiRecord{r, r})
		}
	}
	if p.delta > 0 {
		for i := 0; i < p.delta; i++ {
			out = append(out, SingleRecord{})
		}
	} else if p.delta < 0 && len(out) > 0 {
		k := -p.delta
		if k > len(out) {
			k = len(out)
		}
		out = out[:len(out)-k]
	}
	return out, nil
}

func TestProcessorWithSchemaDecode_ProcessBatch_PropertyMixedResults(t *testing.T) {
	ctx := context.Background()
	rapid.Check(t, func(rt *rapid.T) {
		n := rapid.IntRange(0, 64).Draw(rt, "n")
		// pattern: 0 random, 1 all poison, 2 none, 3 runs
		pat := rapid.IntRange(0, 3).Draw(rt, "pat")
		poison := make([]bool, n)
		in := make([]opencdc.Record, n)
		runOn := false
		for i := range in {
			switch pat {
			case 0:
				poison[i] = rapid.Bool().Draw(rt, "p")
			case 1:
				poison[i] = true
			case 3:
				if rapid.IntRange(0, 4).Draw(rt, "flip") == 0 {
					runOn = !runOn
				}
				poison[i] = runOn
			}
			if poison[i] {
				if i%2 == 0 {
					in[i] = undecodablePayload(i)
				} else {
					in[i] = undecodableKey(i)
				}
			} else {
				in[i] = plainRecord(i)
			}
		}
		inner := &mixedBatchProcessor{}
		bp := wrapDecode(ctx, t, inner)
		out, err := bp.ProcessBatch(ctx, in)
		if err != nil {
			rt.Fatalf("err: %v", err)
		}
		if len(out) != n {
			rt.Fatalf("len %d != %d", len(out), n)
		}
		anyGood := false
		for i, o := range out {
			pos := fmt.Sprintf("pos-%d", i)
			if poison[i] {
				er, ok := o.(ErrorRecord)
				if !ok || !strings.HasPrefix(er.Error.Error(), fmt.Sprintf("record %d:", i)) {
					rt.Fatalf("slot %d: %T %v", i, o, o)
				}
				continue
			}
			anyGood = true
			switch i % 4 {
			case 0:
				sr, ok := o.(SingleRecord)
				if !ok || string(sr.Position) != pos {
					rt.Fatalf("slot %d single: %T %v", i, o, o)
				}
			case 1:
				if _, ok := o.(FilterRecord); !ok {
					rt.Fatalf("slot %d filter: %T", i, o)
				}
			case 2:
				er, ok := o.(ErrorRecord)
				if !ok || er.Error.Error() != "inner:"+pos {
					rt.Fatalf("slot %d inner error: %T %v", i, o, o)
				}
			case 3:
				mr, ok := o.(MultiRecord)
				if !ok || len(mr) != 2 || string(mr[0].Position) != pos {
					rt.Fatalf("slot %d multi: %T %v", i, o, o)
				}
			}
		}
		anyPoison := false
		for _, b := range poison {
			anyPoison = anyPoison || b
		}
		if inner.calls > 1 || (anyGood && inner.calls != 1) || (anyPoison && !anyGood && inner.calls != 0) {
			rt.Fatalf("calls=%d anyGood=%v", inner.calls, anyGood)
		}
	})
}

func TestProcessorWithSchemaDecode_ProcessBatch_WrongLengthNeverPartial(t *testing.T) {
	ctx := context.Background()
	for _, delta := range []int{-1, -2, 1, 3} {
		for _, poisonFirst := range []bool{true, false} {
			in := []opencdc.Record{plainRecord(0), plainRecord(1), undecodablePayload(2), plainRecord(4)}
			if poisonFirst {
				in[0] = undecodableKey(0)
			}
			bp := wrapDecode(ctx, t, &mixedBatchProcessor{delta: delta})
			out, err := bp.ProcessBatch(ctx, in)
			if err == nil || out != nil {
				t.Fatalf("delta %d: out=%v err=%v", delta, out, err)
			}
		}
	}
}
