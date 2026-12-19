// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache License Version 2.0.
// This product includes software developed at Datadog (https://www.datadoghq.com/).
// Copyright 2016 Datadog, Inc.

package sqs

import (
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"

	"github.com/DataDog/dd-trace-go/v2/ddtrace/tracer"
)

// ExtractSpanContext returns the span context of the producer of a received message. It reads the
// "_datadog" message attribute, or the one in the SNS notification in the body when SNS raw message
// delivery is off. It returns tracer.ErrSpanContextNotFound if the message carries no trace context.
func ExtractSpanContext(msg *types.Message) (*tracer.SpanContext, error) {
	carrier, _ := datadogCarrier(msg)
	if carrier == nil {
		return nil, tracer.ErrSpanContextNotFound
	}
	return tracer.Extract(carrier)
}
