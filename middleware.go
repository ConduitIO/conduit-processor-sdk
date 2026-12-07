// Copyright © 2024 Meroxa, Inc.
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
	"strconv"
	"sync"

	"github.com/conduitio/conduit-commons/config"
	"github.com/conduitio/conduit-commons/lang"
	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-commons/schema"
	sdkschema "github.com/conduitio/conduit-processor-sdk/schema"
)

// ProcessorMiddleware wraps a Processor and adds functionality to it.
type ProcessorMiddleware interface {
	Wrap(Processor) Processor
}

// ProcessorMiddlewareOption is a function that can be used to configure a
// ProcessorMiddleware.
type ProcessorMiddlewareOption interface {
	Apply(ProcessorMiddleware)
}

// Available middleware options.
var (
	_ ProcessorMiddlewareOption = ProcessorWithSchemaEncodeConfig{}
	_ ProcessorMiddlewareOption = ProcessorWithSchemaDecodeConfig{}
)

// DefaultProcessorMiddleware returns a slice of middleware that is added to all
// processors by default.
func DefaultProcessorMiddleware(opts ...ProcessorMiddlewareOption) []ProcessorMiddleware {
	middleware := []ProcessorMiddleware{
		&ProcessorWithSchemaDecode{},
		&ProcessorWithSchemaEncode{},
	}

	// apply options to all middleware
	for _, m := range middleware {
		for _, opt := range opts {
			opt.Apply(m)
		}
	}
	return middleware
}

// ProcessorWithMiddleware wraps the processor into the supplied middleware.
func ProcessorWithMiddleware(p Processor, middleware ...ProcessorMiddleware) Processor {
	// apply middleware in reverse order to preserve the order as specified
	for i := len(middleware) - 1; i >= 0; i-- {
		p = middleware[i].Wrap(p)
	}
	return p
}

// -- ProcessorWithSchemaDecode --------------------------------------------

const (
	configProcessorWithSchemaDecodePayloadEnabled = "sdk.schema.decode.payload.enabled"
	configProcessorWithSchemaDecodeKeyEnabled     = "sdk.schema.decode.key.enabled"
)

// ProcessorWithSchemaDecodeConfig is the configuration for the
// ProcessorWithSchemaDecode middleware. Fields set to their zero value are
// ignored and will be set to the default value.
//
// ProcessorWithSchemaDecodeConfig can be used as a ProcessorMiddlewareOption.
type ProcessorWithSchemaDecodeConfig struct {
	// Whether to decode the record payload using its corresponding schema from the schema registry.
	// If unset, defaults to true.
	PayloadEnabled *bool
	// Whether to decode the record key using its corresponding schema from the schema registry.
	// If unset, defaults to true.
	KeyEnabled *bool
}

// Apply sets the default configuration for the ProcessorWithSchemaDecode middleware.
func (c ProcessorWithSchemaDecodeConfig) Apply(m ProcessorMiddleware) {
	if p, ok := m.(*ProcessorWithSchemaDecode); ok {
		p.Config = c
	}
}

func (c ProcessorWithSchemaDecodeConfig) SchemaPayloadEnabledParameterName() string {
	return configProcessorWithSchemaDecodePayloadEnabled
}

func (c ProcessorWithSchemaDecodeConfig) SchemaKeyEnabledParameterName() string {
	return configProcessorWithSchemaDecodeKeyEnabled
}

func (c ProcessorWithSchemaDecodeConfig) parameters() config.Parameters {
	return config.Parameters{
		configProcessorWithSchemaDecodeKeyEnabled: {
			Default:     strconv.FormatBool(*c.KeyEnabled),
			Type:        config.ParameterTypeBool,
			Description: "Whether to decode the record key using its corresponding schema from the schema registry.",
		},
		configProcessorWithSchemaDecodePayloadEnabled: {
			Default:     strconv.FormatBool(*c.PayloadEnabled),
			Type:        config.ParameterTypeBool,
			Description: "Whether to decode the record payload using its corresponding schema from the schema registry.",
		},
	}
}

// ProcessorWithSchemaDecode is a middleware that decodes the key and/or payload
// of a record using a schema before passing it to the processor. It takes the
// schema subject and version from the record metadata, fetches the schema from
// the schema service, and decodes the key and/or payload using the schema.
// If the schema subject and version is not found in the record metadata, it will
// log a warning and skip decoding the key and/or payload. This middleware is
// useful when the source connector sends the data with the schema attached.
//
// It adds two parameters to the processor config:
//   - `sdk.schema.decode.key.enabled` - Whether to decode the record key using its
//     corresponding schema from the schema registry.
//   - `sdk.schema.decode.payload.enabled` - Whether to decode the record payload
//     using its corresponding schema from the schema registry.
type ProcessorWithSchemaDecode struct {
	Config ProcessorWithSchemaDecodeConfig
}

// Wrap a Processor into the schema middleware. It will apply default configuration
// values if they are not explicitly set.
func (s *ProcessorWithSchemaDecode) Wrap(impl Processor) Processor {
	if s.Config.KeyEnabled == nil {
		s.Config.KeyEnabled = lang.Ptr(true)
	}
	if s.Config.PayloadEnabled == nil {
		s.Config.PayloadEnabled = lang.Ptr(true)
	}
	return &processorWithSchemaDecode{
		Processor: impl,
		defaults:  s.Config,
	}
}

// processorWithSchemaDecode is the actual middleware implementation.
type processorWithSchemaDecode struct {
	Processor
	defaults ProcessorWithSchemaDecodeConfig

	payloadEnabled bool
	keyEnabled     bool

	payloadWarnOnce sync.Once
	keyWarnOnce     sync.Once
}

func (p *processorWithSchemaDecode) Specification() (Specification, error) {
	spec, err := p.Processor.Specification()
	if err != nil {
		return spec, err //nolint:wrapcheck // middleware shouldn't wrap errors
	}

	// merge parameters from the processor and the schema decode middleware
	spec.Parameters = mergeParameters(spec.Parameters, p.defaults.parameters())
	return spec, nil
}

func (p *processorWithSchemaDecode) Configure(ctx context.Context, config config.Config) error {
	var err error
	p.keyEnabled = *p.defaults.KeyEnabled
	if val, ok := config[configProcessorWithSchemaDecodeKeyEnabled]; ok {
		p.keyEnabled, err = strconv.ParseBool(val)
		if err != nil {
			return fmt.Errorf("invalid %s: failed to parse boolean: %w", configProcessorWithSchemaDecodeKeyEnabled, err)
		}
		delete(config, configProcessorWithSchemaDecodeKeyEnabled)
	}

	p.payloadEnabled = *p.defaults.PayloadEnabled
	if val, ok := config[configProcessorWithSchemaDecodePayloadEnabled]; ok {
		p.payloadEnabled, err = strconv.ParseBool(val)
		if err != nil {
			return fmt.Errorf("invalid %s: failed to parse boolean: %w", configProcessorWithSchemaDecodePayloadEnabled, err)
		}
		delete(config, configProcessorWithSchemaDecodePayloadEnabled)
	}

	//nolint:wrapcheck // middleware shouldn't wrap errors
	return p.Processor.Configure(ctx, config)
}

// Process decodes each record's key and payload, then hands the batch to the
// wrapped processor. If record i fails to decode, records 0..i-1 are still
// processed and the result carries the ErrorRecord at index i, so Conduit
// nacks the record that failed and not the first one in the batch. Records
// after i are not decoded and get no result; Conduit retries them.
func (p *processorWithSchemaDecode) Process(ctx context.Context, records []opencdc.Record) []ProcessedRecord {
	for i := range records {
		if err := p.decodeRecord(ctx, &records[i]); err != nil {
			return processThenFailAt(ctx, p.Processor, records, i, fmt.Errorf("record %d: %w", i, err))
		}
	}

	return p.Processor.Process(ctx, records)
}

// ProcessBatch implements the [BatchProcessor] surface for the schema-decode
// middleware. It decodes each record's key and payload separately and delegates
// to the wrapped processor's ProcessBatch when it has one; otherwise it returns
// [ErrNotBatchProcessor] so the caller falls back to [Processor.Process].
//
// A record that fails to decode gets an [ErrorRecord] in its own slot of the
// result (named "record i: ..."), so Conduit nacks that record alone, usually
// into the dead-letter queue, and the rest of the batch proceeds: the wrapped
// processor is given only the records that decoded, and its results are put
// back at their original indexes. The batch as a whole fails only when the
// wrapped processor's ProcessBatch fails or returns a result of the wrong length
// for the records it was given. Before v0.10.2 one undecodable record failed the
// whole batch, so a poison record blocked its batch instead of reaching the DLQ.
func (p *processorWithSchemaDecode) ProcessBatch(ctx context.Context, records []opencdc.Record) ([]ProcessedRecord, error) {
	bp, ok := p.Processor.(BatchProcessor)
	if !ok {
		return nil, ErrNotBatchProcessor
	}

	// failed[i] is the decode error of record i, nil when it decoded. The slice
	// is only allocated at the first failure, so a batch with no poison record
	// costs nothing extra.
	var failed []error
	for i := range records {
		if err := p.decodeRecord(ctx, &records[i]); err != nil {
			if failed == nil {
				failed = make([]error, len(records))
			}
			failed[i] = fmt.Errorf("record %d: %w", i, err)
		}
	}
	if failed == nil {
		return bp.ProcessBatch(ctx, records) //nolint:wrapcheck // middleware shouldn't wrap errors
	}

	return processBatchSkipping(records, failed, func(good []opencdc.Record, _ []int) ([]ProcessedRecord, error) {
		return bp.ProcessBatch(ctx, good) //nolint:wrapcheck // middleware shouldn't wrap errors
	})
}

// processBatchSkipping runs run on the records of a batch whose failed entry is
// nil and puts its results back at the indexes of those records; every record
// with a non-nil failed entry gets an [ErrorRecord] holding that error in its own
// slot. run receives the good records and their indexes in records. run is not
// called when no record is good. A failure of run, or a result of the wrong
// length for the records it was given, fails the whole batch: the result is
// positional and cannot be mapped back, so none of it is used (invariant 3).
func processBatchSkipping(
	records []opencdc.Record,
	failed []error,
	run func(good []opencdc.Record, idx []int) ([]ProcessedRecord, error),
) ([]ProcessedRecord, error) {
	good := make([]opencdc.Record, 0, len(records))
	idx := make([]int, 0, len(records))
	for i, rec := range records {
		if failed[i] == nil {
			good = append(good, rec)
			idx = append(idx, i)
		}
	}

	var processed []ProcessedRecord
	if len(good) > 0 {
		var err error
		processed, err = run(good, idx)
		if err != nil {
			return nil, err
		}
		if len(processed) != len(good) {
			return nil, fmt.Errorf("processor ProcessBatch returned %d results for %d records", len(processed), len(good))
		}
	}

	out := make([]ProcessedRecord, len(records))
	next := 0
	for i := range records {
		if failed[i] != nil {
			out[i] = ErrorRecord{Error: failed[i]}
			continue
		}
		out[i] = processed[next]
		next++
	}
	return out, nil
}

func (p *processorWithSchemaDecode) decodeRecord(ctx context.Context, rec *opencdc.Record) error {
	if p.keyEnabled {
		if err := p.decodeKey(ctx, rec); err != nil {
			return err
		}
	}
	if p.payloadEnabled {
		if err := p.decodePayload(ctx, rec); err != nil {
			return err
		}
	}
	return nil
}

// processThenFailAt is the result of a batch whose record i failed before it
// reached the wrapped processor. It runs the wrapped processor on
// records[:i] and puts an ErrorRecord with err at index i.
//
// Conduit matches results to input records by index (Processor.Process), so
// the error must sit at i. Returning it alone at index 0 nacks record 0 with
// record i's error, and on arch v2 every good record ahead of i is
// dead-lettered in turn while the batch is retried (conduit#2968).
//
// If the wrapped processor returns fewer than i results, it stopped early
// on its own. The ErrorRecord is then dropped instead of being placed at the
// wrong index: Conduit retries everything past the returned results, record
// i included, and record i fails again at the right index.
// Invariant 3: every record still gets a result or a retry; none is dropped.
func processThenFailAt(ctx context.Context, next Processor, records []opencdc.Record, i int, err error) []ProcessedRecord {
	var out []ProcessedRecord
	if i > 0 {
		out = next.Process(ctx, records[:i])
		if len(out) < i {
			return out
		}
		out = out[:i] // more results than inputs breaks the contract; never let them shift index i
	}
	return append(out, ErrorRecord{Error: err})
}

func (p *processorWithSchemaDecode) decodeKey(ctx context.Context, rec *opencdc.Record) error {
	subject, errSubject := rec.Metadata.GetKeySchemaSubject()
	version, errVersion := rec.Metadata.GetKeySchemaVersion()
	switch {
	case errSubject != nil && !errors.Is(errSubject, opencdc.ErrMetadataFieldNotFound):
		return fmt.Errorf("failed to get key schema subject from metadata: %w", errSubject)
	case errVersion != nil && !errors.Is(errVersion, opencdc.ErrMetadataFieldNotFound):
		return fmt.Errorf("failed to get key schema version from metadata: %w", errVersion)
	case errors.Is(errSubject, opencdc.ErrMetadataFieldNotFound) ||
		errors.Is(errVersion, opencdc.ErrMetadataFieldNotFound):
		// log warning once, to avoid spamming the logs
		p.keyWarnOnce.Do(func() {
			Logger(ctx).Warn().Msgf(`record does not have an attached schema for the key, consider disabling the processor schema key decoding using "%s: false"`, configProcessorWithSchemaDecodeKeyEnabled)
		})
		return nil
	}

	// Invariant 6: a zero-length key is decoded, not skipped. Zero bytes is a
	// valid encoding of a real key (a zero-field record, or a "null"
	// schema), and connectors emit one: postgres sends StructuredData{} keys
	// for relations without a key. Skipping it would turn {} into an empty
	// key and move the record to a different partition (invariant 4).
	if rec.Key != nil {
		decodedKey, err := p.decode(ctx, rec.Key, subject, version)
		if err != nil {
			return fmt.Errorf("failed to decode key: %w", err)
		}
		rec.Key = decodedKey
	}

	return nil
}

func (p *processorWithSchemaDecode) decodePayload(ctx context.Context, rec *opencdc.Record) error {
	subject, errSubject := rec.Metadata.GetPayloadSchemaSubject()
	version, errVersion := rec.Metadata.GetPayloadSchemaVersion()
	switch {
	case errSubject != nil && !errors.Is(errSubject, opencdc.ErrMetadataFieldNotFound):
		return fmt.Errorf("failed to get payload schema subject from metadata: %w", errSubject)
	case errVersion != nil && !errors.Is(errVersion, opencdc.ErrMetadataFieldNotFound):
		return fmt.Errorf("failed to get payload schema version from metadata: %w", errVersion)
	case errors.Is(errSubject, opencdc.ErrMetadataFieldNotFound) ||
		errors.Is(errVersion, opencdc.ErrMetadataFieldNotFound):
		// log warning once, to avoid spamming the logs
		p.payloadWarnOnce.Do(func() {
			Logger(ctx).Warn().Msgf(`record does not have an attached schema for the payload, consider disabling the processor schema payload decoding using "%s: false"`, configProcessorWithSchemaDecodePayloadEnabled)
		})
		return nil
	}

	// Invariant 6: an absent payload part stays absent. A zero-length
	// RawData before or after means the part is missing, not a record whose
	// fields are all null, so it is not decoded into one.
	if !isAbsentData(rec.Payload.Before) {
		decodedPayloadBefore, err := p.decode(ctx, rec.Payload.Before, subject, version)
		if err != nil {
			return fmt.Errorf("failed to decode payload.before: %w", err)
		}
		rec.Payload.Before = decodedPayloadBefore
	}
	if !isAbsentData(rec.Payload.After) {
		decodedPayloadAfter, err := p.decode(ctx, rec.Payload.After, subject, version)
		if err != nil {
			return fmt.Errorf("failed to decode payload.after: %w", err)
		}
		rec.Payload.After = decodedPayloadAfter
	}

	return nil
}

// isAbsentData reports whether a payload part (before or after) carries no
// value: it is nil, or it is RawData of length zero. Both forms mean "absent",
// so neither is decoded; decoding zero bytes with the payload schema would
// invent an all-null record. Empty StructuredData is a value and is not
// absent. This is deliberately not used for the key, see decodeKey.
func isAbsentData(data opencdc.Data) bool {
	if data == nil {
		return true
	}
	raw, ok := data.(opencdc.RawData)
	return ok && len(raw) == 0
}

func (p *processorWithSchemaDecode) decode(ctx context.Context, data opencdc.Data, subject string, version int) (opencdc.StructuredData, error) {
	switch data := data.(type) {
	case opencdc.StructuredData:
		return data, nil // already decoded
	case opencdc.RawData: // let's decode it
	default:
		return nil, fmt.Errorf("unexpected data type %T", data)
	}

	sch, err := sdkschema.Get(ctx, subject, version)
	if err != nil {
		return nil, fmt.Errorf("failed to get schema for %s:%d: %w", subject, version, err)
	}

	var structuredData opencdc.StructuredData
	err = sch.Unmarshal(data.Bytes(), &structuredData)
	if err != nil {
		return nil, fmt.Errorf("failed to unmarshal bytes with schema: %w", err)
	}

	return structuredData, nil
}

// -- ProcessorWithSchemaEncode ----------------------------------------------

const (
	configProcessorSchemaEncodePayloadEnabled  = "sdk.schema.encode.payload.enabled"
	configProcessorSchemaEncodeKeyEnabled      = "sdk.schema.encode.key.enabled"
	configProcessorSchemaEncodePayloadStrategy = "sdk.schema.encode.payload.strategy"
	configProcessorSchemaEncodeKeyStrategy     = "sdk.schema.encode.key.strategy"
)

// ProcessorWithSchemaEncodeConfig is the configuration for the
// ProcessorWithSchemaEncode middleware. Fields set to their zero value are
// ignored and will be set to the default value.
//
// ProcessorWithSchemaEncodeConfig can be used as a ProcessorMiddlewareOption.
type ProcessorWithSchemaEncodeConfig struct {
	// Whether to encode the record payload using its corresponding schema from the schema registry.
	// If unset, defaults to true.
	PayloadEnabled *bool
	// Whether to encode the record key using its corresponding schema from the schema registry.
	// If unset, defaults to true.
	KeyEnabled *bool
	// How to build a new payload schema when the processed payload no longer
	// fits the schema the record carried. If unset, defaults to
	// [SchemaEncodeStrategyInfer]. Users can override it with
	// sdk.schema.encode.payload.strategy.
	PayloadStrategy SchemaEncodeStrategy
	// How to build a new key schema when the processed key no longer fits the
	// schema the record carried. If unset, defaults to
	// [SchemaEncodeStrategyInfer]. Users can override it with
	// sdk.schema.encode.key.strategy.
	KeyStrategy SchemaEncodeStrategy
}

// Apply sets the default configuration for the ProcessorWithSchemaEncode middleware.
func (c ProcessorWithSchemaEncodeConfig) Apply(m ProcessorMiddleware) {
	if s, ok := m.(*ProcessorWithSchemaEncode); ok {
		s.Config = c
	}
}

func (c ProcessorWithSchemaEncodeConfig) SchemaPayloadEnabledParameterName() string {
	return configProcessorSchemaEncodePayloadEnabled
}

func (c ProcessorWithSchemaEncodeConfig) SchemaKeyEnabledParameterName() string {
	return configProcessorSchemaEncodeKeyEnabled
}

// SchemaPayloadStrategyParameterName returns the name of the parameter that
// selects the payload [SchemaEncodeStrategy].
func (c ProcessorWithSchemaEncodeConfig) SchemaPayloadStrategyParameterName() string {
	return configProcessorSchemaEncodePayloadStrategy
}

// SchemaKeyStrategyParameterName returns the name of the parameter that
// selects the key [SchemaEncodeStrategy].
func (c ProcessorWithSchemaEncodeConfig) SchemaKeyStrategyParameterName() string {
	return configProcessorSchemaEncodeKeyStrategy
}

// schemaEncodeStrategies are the accepted values of the strategy parameters.
var schemaEncodeStrategies = []string{string(SchemaEncodeStrategyInfer), string(SchemaEncodeStrategyExtend)}

const schemaEncodeStrategyDescription = "How to build a new %s schema when the processed %s no longer fits the schema " +
	"the record carried. \"infer\" extracts a schema from the values (Avro int becomes long, date becomes " +
	"timestamp-micros, decimals become decimal(31,10)). \"extend\" keeps the carried type of every field " +
	"still present, adds new top-level fields as nullable with a null default, leaves out removed " +
	"top-level fields, and fails the record if a value does not fit its carried type."

func (c ProcessorWithSchemaEncodeConfig) parameters() config.Parameters {
	return config.Parameters{
		configProcessorSchemaEncodePayloadEnabled: {
			Default:     strconv.FormatBool(*c.PayloadEnabled),
			Type:        config.ParameterTypeBool,
			Description: "Whether to encode the record payload using its corresponding schema from the schema registry.",
		},
		configProcessorSchemaEncodeKeyEnabled: {
			Default:     strconv.FormatBool(*c.KeyEnabled),
			Type:        config.ParameterTypeBool,
			Description: "Whether to encode the record key using its corresponding schema from the schema registry.",
		},
		configProcessorSchemaEncodePayloadStrategy: {
			Default:     string(c.PayloadStrategy),
			Type:        config.ParameterTypeString,
			Description: fmt.Sprintf(schemaEncodeStrategyDescription, "payload", "payload"),
			Validations: []config.Validation{config.ValidationInclusion{List: schemaEncodeStrategies}},
		},
		configProcessorSchemaEncodeKeyStrategy: {
			Default:     string(c.KeyStrategy),
			Type:        config.ParameterTypeString,
			Description: fmt.Sprintf(schemaEncodeStrategyDescription, "key", "key"),
			Validations: []config.Validation{config.ValidationInclusion{List: schemaEncodeStrategies}},
		},
	}
}

// ProcessorWithSchemaEncode is a middleware that encodes the structured record
// payload and/or key returned by the processor with a schema, and attaches that
// schema to the record. Which schema it uses depends on the schema subject and
// version in the metadata of the processed record:
//
//   - Not set: the data is left structured and a warning is logged once.
//
//   - Changed by the processor: the schema registered under the new subject and
//     version is used. If the data does not fit it, the record fails.
//
//   - Unchanged: the schema the record came in with is used, as long as the
//     data still fits it exactly, meaning decoding the encoded bytes gives back
//     the same values (no dropped fields, no truncated times or numbers). Data a
//     processor returns unchanged fits, so it keeps its exact bytes and schema.
//     This includes fields typed ["null", record] or ["null", map], which
//     re-encode from their decoded form since conduit-commons v0.12.0
//     (conduit-commons#306).
//
//     If the data no longer fits, for example because the processor added a
//     field, a schema is extracted from the values, registered as a new version
//     of the same subject, and a warning is logged once per subject and
//     version. An extracted schema does not keep Avro logical types, enums or
//     named types, widens int to long, and stores times as timestamp-micros or
//     time-micros, so time precision finer than a microsecond is truncated
//     without an error. Processors that change the shape of their data and care
//     about exact types should attach the intended schema themselves. Before
//     and after share one payload schema. It is the one extracted from after
//     if both parts survive it unchanged; otherwise a top-level field that is
//     NULL in one part and set in the other is typed from the set value and
//     made nullable. A field before has and after lacks, at any depth (for
//     example one removed by field.exclude on .Payload.After.x of an update
//     with a full before image), fails the record instead of being dropped
//     from before. A field only after has fails it too.
//
//     With [SchemaEncodeStrategyExtend] (sdk.schema.encode.payload.strategy or
//     sdk.schema.encode.key.strategy set to "extend"), the new version is
//     built from the carried schema instead: fields still present keep their
//     exact carried definition, added top-level fields get an inferred
//     nullable type with a null default, removed top-level fields are left
//     out (all of them for {}, which gets a zero-field record schema), and
//     nil or zero-length raw parts are passed through unchanged. A {} part
//     encodes to zero bytes and still carries the zero-field schema's ID. A
//     value that does not fit its carried type fails the record with
//     [ErrSchemaExtendMismatch] and nothing is registered; so does an added
//     time.Time finer than a microsecond (it is inferred as timestamp-micros),
//     and a payload part that is still non-empty raw data next to a structured
//     one. See docs/design-documents/20261106-schema-encode-extend.md.
//
// It adds four parameters to the processor config:
//   - `sdk.schema.encode.key.enabled` and `sdk.schema.encode.payload.enabled` -
//     whether to encode the key and the payload.
//   - `sdk.schema.encode.key.strategy` and `sdk.schema.encode.payload.strategy` -
//     the [SchemaEncodeStrategy], "infer" (default) or "extend".
type ProcessorWithSchemaEncode struct {
	Config ProcessorWithSchemaEncodeConfig
}

// Wrap a Processor into the schema middleware. It will apply default configuration
// values if they are not explicitly set.
func (p *ProcessorWithSchemaEncode) Wrap(impl Processor) Processor {
	if p.Config.KeyEnabled == nil {
		p.Config.KeyEnabled = lang.Ptr(true)
	}
	if p.Config.PayloadEnabled == nil {
		p.Config.PayloadEnabled = lang.Ptr(true)
	}
	if p.Config.KeyStrategy == "" {
		p.Config.KeyStrategy = SchemaEncodeStrategyInfer
	}
	if p.Config.PayloadStrategy == "" {
		p.Config.PayloadStrategy = SchemaEncodeStrategyInfer
	}

	return &processorWithSchemaEncode{
		Processor: impl,
		defaults:  p.Config,
	}
}

// processorWithSchemaEncode is the actual middleware implementation.
type processorWithSchemaEncode struct {
	Processor
	defaults ProcessorWithSchemaEncodeConfig

	keyEnabled      bool
	payloadEnabled  bool
	keyStrategy     SchemaEncodeStrategy
	payloadStrategy SchemaEncodeStrategy

	payloadWarnOnce sync.Once
	keyWarnOnce     sync.Once

	// mismatchWarned holds the "kind subject:version" keys a schema mismatch
	// warning was already logged for, so each schema warns once.
	mismatchWarned sync.Map
}

// schemaMismatchWarning is logged once per middleware instance, data kind (key
// or payload) and schema subject:version when a processor kept the schema
// subject and version but returned data that no longer fits that schema.
const schemaMismatchWarning = "processed record %s no longer fits its schema %s:%d, so a schema is extracted from the values " +
	"and registered as a new version; extracted schemas do not keep Avro logical types, enums, named types or int vs long, " +
	"and store times as timestamp-micros or time-micros, so time precision finer than a microsecond is truncated. " +
	"To keep exact types, attach the intended schema to the record in the processor"

// warnSchemaMismatch logs schemaMismatchWarning the first time a mismatch is
// seen for kind and sch.
func (p *processorWithSchemaEncode) warnSchemaMismatch(ctx context.Context, kind string, sch schema.Schema, err error) {
	key := kind + " " + sch.Subject + ":" + strconv.Itoa(sch.Version)
	if _, warned := p.mismatchWarned.LoadOrStore(key, struct{}{}); warned {
		return
	}
	Logger(ctx).Warn().Err(err).Msgf(schemaMismatchWarning, kind, sch.Subject, sch.Version)
}

func (p *processorWithSchemaEncode) Specification() (Specification, error) {
	spec, err := p.Processor.Specification()
	if err != nil {
		return spec, err //nolint:wrapcheck // middleware shouldn't wrap errors
	}

	// merge parameters from the processor and the schema decode middleware
	spec.Parameters = mergeParameters(spec.Parameters, p.defaults.parameters())
	return spec, nil
}

func (p *processorWithSchemaEncode) Configure(ctx context.Context, config config.Config) error {
	var err error
	encodeKey := *p.defaults.KeyEnabled
	if val, ok := config[configProcessorSchemaEncodeKeyEnabled]; ok {
		encodeKey, err = strconv.ParseBool(val)
		if err != nil {
			return fmt.Errorf("invalid %s: failed to parse boolean: %w", configProcessorSchemaEncodeKeyEnabled, err)
		}
		delete(config, configProcessorSchemaEncodeKeyEnabled)
	}

	encodePayload := *p.defaults.PayloadEnabled
	if val, ok := config[configProcessorSchemaEncodePayloadEnabled]; ok {
		encodePayload, err = strconv.ParseBool(val)
		if err != nil {
			return fmt.Errorf("invalid %s: failed to parse boolean: %w", configProcessorSchemaEncodePayloadEnabled, err)
		}
		delete(config, configProcessorSchemaEncodePayloadEnabled)
	}

	keyStrategy, err := parseSchemaEncodeStrategy(config, configProcessorSchemaEncodeKeyStrategy, p.defaults.KeyStrategy)
	if err != nil {
		return err
	}
	payloadStrategy, err := parseSchemaEncodeStrategy(config, configProcessorSchemaEncodePayloadStrategy, p.defaults.PayloadStrategy)
	if err != nil {
		return err
	}

	p.keyEnabled = encodeKey
	p.payloadEnabled = encodePayload
	p.keyStrategy = keyStrategy
	p.payloadStrategy = payloadStrategy

	//nolint:wrapcheck // middleware shouldn't wrap errors
	return p.Processor.Configure(ctx, config)
}

// parseSchemaEncodeStrategy reads the strategy parameter key from config,
// removes it, and returns it, or def if it is not set. Both a configured value
// and the processor's default are validated.
func parseSchemaEncodeStrategy(config config.Config, key string, def SchemaEncodeStrategy) (SchemaEncodeStrategy, error) {
	val := string(def)
	if v, ok := config[key]; ok {
		val = v
		delete(config, key)
	}
	switch s := SchemaEncodeStrategy(val); s {
	case SchemaEncodeStrategyInfer, SchemaEncodeStrategyExtend:
		return s, nil
	default:
		return "", fmt.Errorf("invalid %s: %q is not one of %v", key, val, schemaEncodeStrategies)
	}
}

type subjectVersion struct {
	subject string
	version int
}

func (p *processorWithSchemaEncode) Process(ctx context.Context, records []opencdc.Record) []ProcessedRecord {
	if !p.keyEnabled && !p.payloadEnabled {
		return p.Processor.Process(ctx, records) // middleware is fully disabled
	}

	// First store incoming subject and version values. If record n has
	// unreadable schema metadata, only records[:n] are processed and the
	// ErrorRecord goes at index n (see processThenFailAt for why the index
	// matters, conduit#2968).
	keySubjectVersions, payloadSubjectVersions, failErr := p.subjectVersions(records)
	n := len(keySubjectVersions)

	// process records
	var recsOut []ProcessedRecord
	if failErr == nil || n > 0 {
		recsOut = p.Processor.Process(ctx, records[:n])
	}

	// encode key and payload with schema if subject and version didn't change
	for i, processedRec := range recsOut {
		if i >= n {
			break // should not happen if the processor respects the input length
		}

		switch processedRec := processedRec.(type) {
		case SingleRecord:
			encodedRecord, err := p.encodeRecord(ctx, opencdc.Record(processedRec), keySubjectVersions[i], payloadSubjectVersions[i])
			if err != nil {
				recsOut[i] = ErrorRecord{Error: err}
				continue
			}
			recsOut[i] = SingleRecord(encodedRecord)
		case MultiRecord:
			for j, rec := range processedRec {
				encodedRecord, err := p.encodeRecord(ctx, rec, keySubjectVersions[i], payloadSubjectVersions[i])
				if err != nil {
					recsOut[i] = ErrorRecord{Error: err}
					break
				}
				processedRec[j] = encodedRecord
			}
		default:
			continue // skip if not a single or multi record
		}
	}
	if failErr != nil {
		if len(recsOut) < n {
			// The wrapped processor stopped early; Conduit retries the rest,
			// record n included (Invariant 3: retried, not dropped).
			return recsOut
		}
		recsOut = append(recsOut[:n], ErrorRecord{Error: failErr})
	}
	return recsOut
}

// ProcessBatch implements the [BatchProcessor] surface for the schema-encode
// middleware. It delegates to the wrapped processor's ProcessBatch when it has
// one, then encodes the returned records with the schema subject and version
// each input record carried. A record whose subject or version metadata cannot
// be read gets an ErrorRecord in its own slot ("record i: ...") and the others
// proceed, as in the decode middleware, so no single record stops a batch. When
// the wrapped processor has no batch surface it returns [ErrNotBatchProcessor]
// so the caller falls back to [Processor.Process].
func (p *processorWithSchemaEncode) ProcessBatch(ctx context.Context, records []opencdc.Record) ([]ProcessedRecord, error) {
	bp, ok := p.Processor.(BatchProcessor)
	if !ok {
		return nil, ErrNotBatchProcessor
	}
	if !p.keyEnabled && !p.payloadEnabled {
		return bp.ProcessBatch(ctx, records) //nolint:wrapcheck // middleware shouldn't wrap errors
	}

	// A record whose subject or version metadata cannot be read gets an
	// ErrorRecord in its own slot, as in the decode middleware; the others
	// proceed. failed is only allocated at the first such record.
	keySubjectVersions := make([]subjectVersion, len(records))
	payloadSubjectVersions := make([]subjectVersion, len(records))
	var failed []error
	for i, rec := range records {
		ksv, err := p.keySubjectVersion(rec)
		var psv subjectVersion
		if err == nil {
			psv, err = p.payloadSubjectVersion(rec)
		}
		if err != nil {
			if failed == nil {
				failed = make([]error, len(records))
			}
			failed[i] = fmt.Errorf("record %d: %w", i, err)
			continue
		}
		keySubjectVersions[i], payloadSubjectVersions[i] = ksv, psv
	}
	if failed == nil {
		return p.encodeBatch(ctx, bp, records, keySubjectVersions, payloadSubjectVersions)
	}
	return processBatchSkipping(records, failed, func(good []opencdc.Record, idx []int) ([]ProcessedRecord, error) {
		gk := make([]subjectVersion, len(idx))
		gp := make([]subjectVersion, len(idx))
		for j, i := range idx {
			gk[j], gp[j] = keySubjectVersions[i], payloadSubjectVersions[i]
		}
		return p.encodeBatch(ctx, bp, good, gk, gp)
	})
}

// encodeBatch runs the wrapped processor's ProcessBatch on records and encodes
// what it returns with the subject and version each input record carried.
func (p *processorWithSchemaEncode) encodeBatch(
	ctx context.Context,
	bp BatchProcessor,
	records []opencdc.Record,
	keySubjectVersions, payloadSubjectVersions []subjectVersion,
) ([]ProcessedRecord, error) {
	recsOut, err := bp.ProcessBatch(ctx, records)
	if err != nil {
		return nil, err //nolint:wrapcheck // middleware shouldn't wrap errors
	}
	if len(recsOut) != len(records) {
		return nil, fmt.Errorf("processor ProcessBatch returned %d results for %d records", len(recsOut), len(records))
	}

	for i, processedRec := range recsOut {
		switch processedRec := processedRec.(type) {
		case SingleRecord:
			encodedRecord, encErr := p.encodeRecord(ctx, opencdc.Record(processedRec), keySubjectVersions[i], payloadSubjectVersions[i])
			if encErr != nil {
				recsOut[i] = ErrorRecord{Error: encErr}
				continue
			}
			recsOut[i] = SingleRecord(encodedRecord)
		case MultiRecord:
			for j, rec := range processedRec {
				encodedRecord, encErr := p.encodeRecord(ctx, rec, keySubjectVersions[i], payloadSubjectVersions[i])
				if encErr != nil {
					recsOut[i] = ErrorRecord{Error: encErr}
					break
				}
				processedRec[j] = encodedRecord
			}
		default:
			continue // skip if not a single or multi record
		}
	}
	return recsOut, nil
}

// subjectVersions reads the incoming key and payload schema subject and
// version of each record. It stops at the first record whose metadata cannot
// be read: the returned slices then cover only the records before it, and err
// names that record's index, which is len(keys).
func (p *processorWithSchemaEncode) subjectVersions(records []opencdc.Record) (keys, payloads []subjectVersion, err error) {
	keys = make([]subjectVersion, 0, len(records))
	payloads = make([]subjectVersion, 0, len(records))
	for i, rec := range records {
		ksv, err := p.keySubjectVersion(rec)
		if err != nil {
			return keys, payloads, fmt.Errorf("record %d: %w", i, err)
		}
		psv, err := p.payloadSubjectVersion(rec)
		if err != nil {
			return keys, payloads, fmt.Errorf("record %d: %w", i, err)
		}
		keys = append(keys, ksv)
		payloads = append(payloads, psv)
	}
	return keys, payloads, nil
}

func (p *processorWithSchemaEncode) encodeRecord(
	ctx context.Context,
	rec opencdc.Record,
	keySubjectVersion, payloadSubjectVersion subjectVersion,
) (opencdc.Record, error) {
	rec, err := p.encodeKey(ctx, rec, keySubjectVersion)
	if err != nil {
		return opencdc.Record{}, err
	}
	return p.encodePayload(ctx, rec, payloadSubjectVersion)
}

func (p *processorWithSchemaEncode) keySubjectVersion(rec opencdc.Record) (subjectVersion, error) {
	subject, err := rec.Metadata.GetKeySchemaSubject()
	if err != nil && !errors.Is(err, opencdc.ErrMetadataFieldNotFound) {
		return subjectVersion{}, fmt.Errorf("failed to get key schema subject: %w", err)
	}
	version, err := rec.Metadata.GetKeySchemaVersion()
	if err != nil && !errors.Is(err, opencdc.ErrMetadataFieldNotFound) {
		return subjectVersion{}, fmt.Errorf("failed to get key schema version: %w", err)
	}
	return subjectVersion{subject: subject, version: version}, nil
}

func (p *processorWithSchemaEncode) payloadSubjectVersion(rec opencdc.Record) (subjectVersion, error) {
	subject, err := rec.Metadata.GetPayloadSchemaSubject()
	if err != nil && !errors.Is(err, opencdc.ErrMetadataFieldNotFound) {
		return subjectVersion{}, fmt.Errorf("failed to get payload schema subject: %w", err)
	}
	version, err := rec.Metadata.GetPayloadSchemaVersion()
	if err != nil && !errors.Is(err, opencdc.ErrMetadataFieldNotFound) {
		return subjectVersion{}, fmt.Errorf("failed to get payload schema version: %w", err)
	}
	return subjectVersion{subject: subject, version: version}, nil
}

//nolint:funlen // maybe refactor in the future, like encodePayload
func (p *processorWithSchemaEncode) encodeKey(ctx context.Context, rec opencdc.Record, incomingSubjectVersion subjectVersion) (opencdc.Record, error) {
	if !p.keyEnabled {
		return rec, nil // key schema encoding is disabled
	}
	if _, ok := rec.Key.(opencdc.StructuredData); !ok {
		// log warning once, to avoid spamming the logs
		p.keyWarnOnce.Do(func() {
			Logger(ctx).Warn().Msgf(`record key is not structured, consider disabling the processor schema key encoding using "%s: false"`, configProcessorSchemaEncodeKeyEnabled)
		})
		return rec, nil
	}

	outgoingSubjectVersion, err := p.keySubjectVersion(rec)
	if err != nil {
		return opencdc.Record{}, err // already wrapped
	}

	var newSchema schema.Schema
	switch {
	case outgoingSubjectVersion == (subjectVersion{}):
		// key schema subject and version not found, skip encoding
		// log warning once, to avoid spamming the logs
		p.keyWarnOnce.Do(func() {
			Logger(ctx).Warn().Msgf(`outgoing record does not have an attached schema for the key, consider disabling the processor schema key encoding using "%s: false"`, configProcessorSchemaEncodeKeyEnabled)
		})
		return rec, nil
	case incomingSubjectVersion == outgoingSubjectVersion:
		// key schema subject and version didn't change
		oldSchema, err := sdkschema.Get(ctx, incomingSubjectVersion.subject, incomingSubjectVersion.version)
		if err != nil {
			return opencdc.Record{}, fmt.Errorf("failed to get schema for key: %w", err)
		}

		// Invariant 6: encode with the schema the record came in with whenever
		// the key still fits it losslessly. A schema extracted from the decoded
		// values loses types (date becomes timestamp-micros, enum becomes
		// string, int becomes long, ...).
		encoded, err := encodeLossless(oldSchema, rec.Key.(opencdc.StructuredData)) //nolint:forcetypeassert // checked above
		switch {
		case err == nil:
			rec.Key = opencdc.RawData(encoded)
			schema.AttachKeySchemaToRecord(rec, oldSchema)
			return rec, nil
		case !errors.Is(err, errSchemaMismatch):
			return opencdc.Record{}, fmt.Errorf("failed to encode key: %w", err)
		}

		if p.keyStrategy == SchemaEncodeStrategyExtend {
			return p.extendKey(ctx, rec, oldSchema)
		}

		// The processor changed the key so that it no longer fits the schema
		// (for example it added a field). Extract a new schema from the values
		// and register it as a new version of the subject.
		p.warnSchemaMismatch(ctx, "key", oldSchema, err)
		newSchema, err = p.schemaForType(ctx, oldSchema.Type, outgoingSubjectVersion.subject, rec.Key)
		if err != nil {
			return opencdc.Record{}, fmt.Errorf("failed to extract schema for key: %w", err)
		}
	default:
		// key schema subject or version changed, fetch the schema and encode the data
		newSchema, err = attachedKeySchema(ctx, outgoingSubjectVersion, rec.Key)
		if err != nil {
			return opencdc.Record{}, err // already wrapped
		}
	}

	encoded, err := p.encodeWithSchema(newSchema, rec.Key)
	if err != nil {
		return opencdc.Record{}, fmt.Errorf("failed to encode key: %w", err)
	}

	rec.Key = opencdc.RawData(encoded)
	schema.AttachKeySchemaToRecord(rec, newSchema)
	return rec, nil
}

// attachedKeySchema fetches the key schema a processor attached and checks
// that the key fits it.
func attachedKeySchema(ctx context.Context, sv subjectVersion, key opencdc.Data) (schema.Schema, error) {
	sch, err := sdkschema.Get(ctx, sv.subject, sv.version)
	if err != nil {
		return schema.Schema{}, fmt.Errorf("failed to get schema for key: %w", err)
	}
	// Invariant 6: the processor chose this schema, so the key must fit it. A
	// field the schema lacks would be dropped without an error.
	if err := checkNoDroppedFields(sch, key); err != nil {
		return schema.Schema{}, fmt.Errorf("failed to encode key: %w", err)
	}
	return sch, nil
}

//nolint:funlen // maybe refactor in the future
func (p *processorWithSchemaEncode) encodePayload(ctx context.Context, rec opencdc.Record, incomingSubjectVersion subjectVersion) (opencdc.Record, error) {
	if !p.payloadEnabled {
		return rec, nil // payload schema encoding is disabled
	}
	_, beforeIsStructured := rec.Payload.Before.(opencdc.StructuredData)
	_, afterIsStructured := rec.Payload.After.(opencdc.StructuredData)
	if !beforeIsStructured && !afterIsStructured {
		// log warning once, to avoid spamming the logs
		p.payloadWarnOnce.Do(func() {
			Logger(ctx).Warn().Msgf(`record payload is not structured, consider disabling the processor schema payload encoding using "%s: false"`, configProcessorSchemaEncodePayloadEnabled)
		})
		return rec, nil
	}

	outgoingSubjectVersion, err := p.payloadSubjectVersion(rec)
	if err != nil {
		return opencdc.Record{}, err // already wrapped
	}

	var newSchema schema.Schema
	switch {
	case outgoingSubjectVersion == (subjectVersion{}):
		// payload schema subject and version not found, skip encoding
		// log warning once, to avoid spamming the logs
		p.payloadWarnOnce.Do(func() {
			Logger(ctx).Warn().Msgf(`outgoing record does not have an attached schema for the payload, consider disabling the processor schema payload encoding using "%s: false"`, configProcessorSchemaEncodePayloadEnabled)
		})
		return rec, nil
	case incomingSubjectVersion == outgoingSubjectVersion:
		// payload schema subject and version didn't change
		oldSchema, err := sdkschema.Get(ctx, incomingSubjectVersion.subject, incomingSubjectVersion.version)
		if err != nil {
			return opencdc.Record{}, fmt.Errorf("failed to get schema for payload: %w", err)
		}

		// Invariant 6: encode with the schema the record came in with whenever
		// both before and after still fit it losslessly. A schema extracted
		// from the decoded values loses types (date becomes timestamp-micros,
		// enum becomes string, int becomes long, ...).
		fitted, err := encodePayloadLossless(oldSchema, rec.Payload)
		switch {
		case err == nil:
			rec.Payload = fitted
			schema.AttachPayloadSchemaToRecord(rec, oldSchema)
			return rec, nil
		case !errors.Is(err, errSchemaMismatch):
			return opencdc.Record{}, err // already wrapped
		}

		if p.payloadStrategy == SchemaEncodeStrategyExtend {
			return p.extendPayload(ctx, rec, oldSchema)
		}

		// The processor changed the payload so that it no longer fits the
		// schema (for example it added a field). Extract a new schema from the
		// values and register it as a new version of the subject.
		// Invariant 6: before and after share the new schema, so it is
		// inferred from both. A schema inferred from after alone cannot
		// encode a before whose nullable field is set where after's is NULL
		// (or the reverse), and would drop a field only before still has.
		p.warnSchemaMismatch(ctx, "payload", oldSchema, err)
		return p.inferPayload(ctx, rec, oldSchema.Type, outgoingSubjectVersion.subject)
	default:
		// payload schema subject or version changed, fetch the schema and encode the data
		newSchema, err = sdkschema.Get(ctx, outgoingSubjectVersion.subject, outgoingSubjectVersion.version)
		if err != nil {
			return opencdc.Record{}, fmt.Errorf("failed to get schema for payload: %w", err)
		}
		// Invariant 6: the processor chose this schema, so before and after
		// must fit it. A field the schema lacks would be dropped without an
		// error. Times finer than the schema's precision are still truncated.
		if err := checkPayloadNoDroppedFields(newSchema, rec.Payload); err != nil {
			return opencdc.Record{}, err // already wrapped
		}
	}

	// encode both before and after with the extracted schema
	if beforeIsStructured {
		encoded, err := p.encodeWithSchema(newSchema, rec.Payload.Before)
		if err != nil {
			return opencdc.Record{}, fmt.Errorf("failed to encode before payload: %w", err)
		}
		rec.Payload.Before = opencdc.RawData(encoded)
	}
	if afterIsStructured {
		encoded, err := p.encodeWithSchema(newSchema, rec.Payload.After)
		if err != nil {
			return opencdc.Record{}, fmt.Errorf("failed to encode after payload: %w", err)
		}
		rec.Payload.After = opencdc.RawData(encoded)
	}
	schema.AttachPayloadSchemaToRecord(rec, newSchema)
	return rec, nil
}

// encodePayloadLossless encodes the structured parts of payload with sch, if
// all of them fit it exactly (see encodeLossless). It returns the payload with
// the encoded bytes, or an error wrapping errSchemaMismatch if any part does
// not fit. The input payload is not modified.
func encodePayloadLossless(sch schema.Schema, payload opencdc.Change) (opencdc.Change, error) {
	if before, ok := payload.Before.(opencdc.StructuredData); ok {
		encoded, err := encodeLossless(sch, before)
		if err != nil {
			return opencdc.Change{}, fmt.Errorf("failed to encode before payload: %w", err)
		}
		payload.Before = opencdc.RawData(encoded)
	}
	if after, ok := payload.After.(opencdc.StructuredData); ok {
		encoded, err := encodeLossless(sch, after)
		if err != nil {
			return opencdc.Change{}, fmt.Errorf("failed to encode after payload: %w", err)
		}
		payload.After = opencdc.RawData(encoded)
	}
	return payload, nil
}

// extendKey encodes a key that no longer fits its carried schema with the
// carried schema extended to fit it (see [SchemaEncodeStrategyExtend]). A key
// whose fields were all removed ({}) gets a record schema with zero fields, so
// the metadata names a schema that matches the data. A nil or zero-length raw
// key never reaches this point: encodeKey passes it through unchanged.
func (p *processorWithSchemaEncode) extendKey(ctx context.Context, rec opencdc.Record, carried schema.Schema) (opencdc.Record, error) {
	key, _ := rec.Key.(opencdc.StructuredData) // checked by encodeKey
	sch, encoded, err := extendAndRegister(ctx, carried, []extendPart{{name: partKey, data: key}})
	if err != nil {
		return opencdc.Record{}, fmt.Errorf("failed to encode key: %w", err)
	}
	rec.Key = opencdc.RawData(encoded[0])
	schema.AttachKeySchemaToRecord(rec, sch)
	return rec, nil
}

// extendPayload encodes a payload that no longer fits its carried schema with
// the carried schema extended to fit it (see [SchemaEncodeStrategyExtend]).
// Only structured parts are encoded: a nil or zero-length raw before or after
// is absent and passed through unchanged. A structured part whose fields were
// all removed ({}) is a value, not an absent part; if every structured part is
// {}, the new version is a record schema with zero fields. A before or after
// that is still non-empty raw data fails the record with
// [ErrSchemaExtendMismatch], because its bytes were written with another schema.
func (p *processorWithSchemaEncode) extendPayload(ctx context.Context, rec opencdc.Record, carried schema.Schema) (opencdc.Record, error) {
	// Invariant 6: the extended schema is attached to the whole payload, so
	// every part must be encoded with it. Raw bytes left by the processor were
	// written with the carried schema (or another one) and would decode wrongly,
	// or into shifted values without an error, with the new version. Fail
	// before anything is registered.
	for _, part := range []struct {
		name string
		data opencdc.Data
	}{{partPayloadBefore, rec.Payload.Before}, {partPayloadAfter, rec.Payload.After}} {
		if raw, ok := part.data.(opencdc.RawData); ok && len(raw) > 0 {
			return opencdc.Record{}, fmt.Errorf("failed to encode payload: schema %s:%d: %s is raw data and cannot be re-encoded with the extended schema: %w",
				carried.Subject, carried.Version, part.name, ErrSchemaExtendMismatch)
		}
	}

	var parts []extendPart
	if before, ok := rec.Payload.Before.(opencdc.StructuredData); ok {
		parts = append(parts, extendPart{name: partPayloadBefore, data: before})
	}
	if after, ok := rec.Payload.After.(opencdc.StructuredData); ok {
		parts = append(parts, extendPart{name: partPayloadAfter, data: after})
	}
	if len(parts) == 0 {
		return rec, nil // not reached: encodePayload checks for a structured part
	}

	sch, encoded, err := extendAndRegister(ctx, carried, parts)
	if err != nil {
		return opencdc.Record{}, fmt.Errorf("failed to encode payload: %w", err)
	}
	for i, part := range parts {
		if part.name == partPayloadBefore {
			rec.Payload.Before = opencdc.RawData(encoded[i])
		} else {
			rec.Payload.After = opencdc.RawData(encoded[i])
		}
	}
	schema.AttachPayloadSchemaToRecord(rec, sch)
	return rec, nil
}

const (
	partKey           = "key"
	partPayloadBefore = "payload.before"
	partPayloadAfter  = "payload.after"
)

// extendAndRegister builds the extended schema for parts and registers it as
// a new version of the carried subject, unless the carried schema fits as it
// is. Nothing is registered unless every part encodes losslessly with it.
func extendAndRegister(ctx context.Context, carried schema.Schema, parts []extendPart) (schema.Schema, [][]byte, error) {
	res, err := extendSchema(carried, parts)
	if err != nil {
		return schema.Schema{}, nil, err
	}
	if res.bytes == nil {
		return carried, res.encoded, nil
	}
	sch, err := sdkschema.Create(ctx, schema.TypeAvro, carried.Subject, res.bytes)
	if err != nil {
		return schema.Schema{}, nil, fmt.Errorf("failed to register extended schema for subject %s: %w", carried.Subject, err)
	}
	return sch, res.encoded, nil
}

func (p *processorWithSchemaEncode) schemaForType(ctx context.Context, schemaType schema.Type, subject string, data any) (schema.Schema, error) {
	srd, err := schema.KnownSerdeFactories[schemaType].SerdeForType(data)
	if err != nil {
		return schema.Schema{}, fmt.Errorf("failed to create schema for value: %w", err)
	}

	sch, err := sdkschema.Create(ctx, schemaType, subject, []byte(srd.String()))
	if err != nil {
		return schema.Schema{}, fmt.Errorf("failed to create schema: %w", err)
	}

	return sch, nil
}

func (p *processorWithSchemaEncode) encodeWithSchema(sch schema.Schema, data any) ([]byte, error) {
	srd, err := sch.Serde()
	if err != nil {
		return nil, fmt.Errorf("failed to get serde for schema: %w", err)
	}

	encoded, err := srd.Marshal(data)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal data with schema: %w", err)
	}

	return encoded, nil
}
