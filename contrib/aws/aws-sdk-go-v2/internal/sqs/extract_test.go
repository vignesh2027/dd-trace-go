// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache License Version 2.0.
// This product includes software developed at Datadog (https://www.datadoghq.com/).
// Copyright 2016 Datadog, Inc.

package sqs

import (
	"encoding/base64"
	"encoding/json"
	"maps"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/DataDog/dd-trace-go/v2/ddtrace/mocktracer"
	"github.com/DataDog/dd-trace-go/v2/ddtrace/tracer"
)

func TestExtractSpanContext(t *testing.T) {
	mt := mocktracer.Start()
	defer mt.Stop()

	producer := tracer.StartSpan("producer")
	carrier := tracer.TextMapCarrier{}
	require.NoError(t, tracer.Inject(producer.Context(), carrier))
	producer.Finish()
	raw, err := json.Marshal(carrier)
	require.NoError(t, err)
	// Data Streams keys sit in the same carrier and must not disturb the extraction.
	dsmCarrier := maps.Clone(carrier)
	dsmCarrier["dd-pathway-ctx-base64"] = "AAAAAAAAAAAAAAAAAAAAAA=="
	withDSM, err := json.Marshal(dsmCarrier)
	require.NoError(t, err)

	str := func(v []byte) types.MessageAttributeValue {
		return types.MessageAttributeValue{DataType: aws.String("String"), StringValue: aws.String(string(v))}
	}
	bin := func(v []byte) types.MessageAttributeValue {
		return types.MessageAttributeValue{DataType: aws.String("Binary"), BinaryValue: v}
	}
	notification := func(attrType, value string) *string {
		body, err := json.Marshal(map[string]any{
			"Type":    "Notification",
			"Message": "hello",
			"MessageAttributes": map[string]any{
				"_datadog": map[string]string{"Type": attrType, "Value": value},
			},
		})
		require.NoError(t, err)
		return aws.String(string(body))
	}
	attrs := func(a types.MessageAttributeValue) map[string]types.MessageAttributeValue {
		return map[string]types.MessageAttributeValue{datadogKey: a}
	}

	for _, tc := range []struct {
		name    string
		msg     types.Message
		wantErr error
	}{
		{"string attribute", types.Message{Body: aws.String("x"), MessageAttributes: attrs(str(raw))}, nil},
		{"binary attribute", types.Message{Body: aws.String("x"), MessageAttributes: attrs(bin(raw))}, nil},
		{"data streams keys in carrier", types.Message{MessageAttributes: attrs(str(withDSM))}, nil},
		{"sns notification string", types.Message{Body: notification("String", string(raw))}, nil},
		{"sns notification binary", types.Message{Body: notification("Binary", base64.StdEncoding.EncodeToString(raw))}, nil},
		{"attribute wins over body", types.Message{Body: notification("String", "{}"), MessageAttributes: attrs(str(raw))}, nil},
		{"raw body without context", types.Message{Body: aws.String(`{"hello":"world"}`)}, tracer.ErrSpanContextNotFound},
		{"plain body", types.Message{Body: aws.String("hello")}, tracer.ErrSpanContextNotFound},
		{"no body", types.Message{}, tracer.ErrSpanContextNotFound},
		{"empty body", types.Message{Body: aws.String("")}, tracer.ErrSpanContextNotFound},
		{"missing attributes", types.Message{Body: aws.String("x"), MessageAttributes: map[string]types.MessageAttributeValue{"other": str(raw)}}, tracer.ErrSpanContextNotFound},
		{"attribute without value", types.Message{MessageAttributes: attrs(types.MessageAttributeValue{DataType: aws.String("String")})}, tracer.ErrSpanContextNotFound},
		{"empty string attribute", types.Message{MessageAttributes: attrs(str(nil))}, tracer.ErrSpanContextNotFound},
		{"empty binary attribute", types.Message{MessageAttributes: attrs(bin([]byte{}))}, tracer.ErrSpanContextNotFound},
		{"malformed attribute", types.Message{MessageAttributes: attrs(str([]byte(`{"x-datadog`)))}, tracer.ErrSpanContextNotFound},
		{"malformed notification", types.Message{Body: aws.String(`{"Type":"Notification","MessageAttributes":{"_datadog"`)}, tracer.ErrSpanContextNotFound},
		{"malformed notification binary", types.Message{Body: notification("Binary", "***")}, tracer.ErrSpanContextNotFound},
		{"notification attribute of other type", types.Message{Body: notification("Number", "1")}, tracer.ErrSpanContextNotFound},
		{"carrier without trace ids", types.Message{MessageAttributes: attrs(str([]byte(`{"foo":"bar"}`)))}, tracer.ErrSpanContextNotFound},
		{"corrupted ids", types.Message{MessageAttributes: attrs(str([]byte(`{"x-datadog-trace-id":"abc","x-datadog-parent-id":"1"}`)))}, tracer.ErrSpanContextCorrupted},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ExtractSpanContext(&tc.msg)
			if tc.wantErr != nil {
				assert.ErrorIs(t, err, tc.wantErr)
				assert.Nil(t, got)
				return
			}
			require.NoError(t, err)
			require.NotNil(t, got)
			assert.Equal(t, producer.Context().TraceID(), got.TraceID())
			assert.Equal(t, producer.Context().SpanID(), got.SpanID())
		})
	}
}
