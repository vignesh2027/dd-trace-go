// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache License Version 2.0.
// This product includes software developed at Datadog (https://www.datadoghq.com/).
// Copyright 2016 Datadog, Inc.

package aws

import (
	"github.com/DataDog/dd-trace-go/contrib/aws/aws-sdk-go-v2/v2/internal/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"

	"github.com/DataDog/dd-trace-go/v2/ddtrace/tracer"
)

// ExtractSQSContext returns the span context of the producer of a message received from SQS, so that
// a consumer can continue the producer's trace:
//
//	parent, _ := awstrace.ExtractSQSContext(msg)
//	span := tracer.StartSpan("sqs.process", tracer.ChildOf(parent))
//	defer span.Finish()
//
// A nil parent is accepted by tracer.ChildOf and starts a new trace. The error is
// tracer.ErrSpanContextNotFound if the message carries no usable trace context, including an
// attribute that cannot be decoded, and tracer.ErrSpanContextCorrupted if the attribute decodes
// but its trace or span ids are invalid.
//
// The context comes from the "_datadog" message attribute, or from the one in the SNS notification
// in the message body when the queue subscribes to SNS with raw message delivery off. ReceiveMessage
// only returns the attribute if the request lists "_datadog" or "All" in MessageAttributeNames. The
// middleware adds "_datadog" itself when DD_DATA_STREAMS_ENABLED is true.
func ExtractSQSContext(msg types.Message) (*tracer.SpanContext, error) {
	return sqs.ExtractSpanContext(&msg)
}
