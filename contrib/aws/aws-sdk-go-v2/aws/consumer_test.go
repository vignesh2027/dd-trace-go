// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache License Version 2.0.
// This product includes software developed at Datadog (https://www.datadoghq.com/).
// Copyright 2016 Datadog, Inc.

package aws

import (
	"context"
	"encoding/json"
	"strconv"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/DataDog/dd-trace-go/v2/ddtrace/mocktracer"
	"github.com/DataDog/dd-trace-go/v2/ddtrace/tracer"
)

func TestExtractSQSContext(t *testing.T) {
	for _, dsm := range []bool{false, true} {
		name := "data streams off"
		if dsm {
			name = "data streams on"
		}
		t.Run(name, func(t *testing.T) {
			if dsm {
				t.Setenv("DD_DATA_STREAMS_ENABLED", "true")
			}
			mt := mocktracer.Start()
			defer mt.Stop()

			// Produce under a started span and capture what SendMessage put on the wire.
			var sent []sqsCall
			producer, ctx := tracer.StartSpanFromContext(context.Background(), "producer")
			_, err := dsmClient(&sent, `{}`).SendMessage(ctx, &sqs.SendMessageInput{QueueUrl: aws.String(dsmQueueURL), MessageBody: aws.String("hello")})
			require.NoError(t, err)
			require.Len(t, sent, 1)
			var request struct {
				MessageAttributes map[string]sqstypes.MessageAttributeValue
			}
			require.NoError(t, json.Unmarshal(sent[0].body, &request))
			require.Contains(t, request.MessageAttributes, "_datadog")
			var injected map[string]string
			require.NoError(t, json.Unmarshal([]byte(aws.ToString(request.MessageAttributes["_datadog"].StringValue)), &injected))
			sendParentID, err := strconv.ParseUint(injected["x-datadog-parent-id"], 10, 64)
			require.NoError(t, err)

			// Feed the captured attributes into a ReceiveMessage response.
			response, err := json.Marshal(map[string]any{"Messages": []map[string]any{
				{"MessageId": "1", "Body": "hello", "MessageAttributes": request.MessageAttributes},
				{"MessageId": "2", "Body": "no context"},
			}})
			require.NoError(t, err)
			var received []sqsCall
			out, err := dsmClient(&received, string(response)).ReceiveMessage(context.Background(), &sqs.ReceiveMessageInput{
				QueueUrl:              aws.String(dsmQueueURL),
				MessageAttributeNames: []string{"_datadog"},
			})
			require.NoError(t, err)
			require.Len(t, out.Messages, 2)

			parent, err := ExtractSQSContext(out.Messages[0])
			require.NoError(t, err)
			consumer := tracer.StartSpan("sqs.process", tracer.ChildOf(parent))
			consumer.Finish()
			producer.Finish()

			var got *mocktracer.Span
			for _, s := range mt.FinishedSpans() {
				if s.OperationName() == "sqs.process" {
					got = s
				}
			}
			require.NotNil(t, got)
			// The parent is the span SendMessage started under the producer, whose id went out on the wire.
			assert.Equal(t, producer.Context().TraceID(), got.Context().TraceID())
			assert.Equal(t, sendParentID, got.ParentID())
			assert.NotEqual(t, producer.Context().SpanID(), got.ParentID())

			none, err := ExtractSQSContext(out.Messages[1])
			assert.ErrorIs(t, err, tracer.ErrSpanContextNotFound)
			assert.Nil(t, none)
		})
	}
}
