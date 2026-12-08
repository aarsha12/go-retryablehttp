// Copyright IBM Corp. 2015, 2025
// SPDX-License-Identifier: MPL-2.0

package retryablehttp

import (
	"fmt"
	"net/http"
	"sync/atomic"
	"time"
)

// RetryObservation is one attempt made by Client.Do.
// Reason is a short statement and does not include the response body.
type RetryObservation struct {
	Method     string
	URL        string
	Attempt    int
	Latency    time.Duration
	Backoff    time.Duration
	StatusCode int
	WillRetry  bool
	Reason     string
	Err        error
}

// ObserveRetry is called once per attempt after the client decides whether
// to retry. Backoff is the delay about to be waited, or zero when this
// attempt will not be retried.
type ObserveRetry func(RetryObservation)

// RetryMetrics counts attempts across concurrent Client.Do calls.
type RetryMetrics struct {
	attempts     atomic.Int64
	retries      atomic.Int64
	successes    atomic.Int64
	failures     atomic.Int64
	latencyNanos atomic.Int64
}

// Record adds one attempt to the counters.
func (m *RetryMetrics) Record(o RetryObservation) {
	if m == nil {
		return
	}
	m.attempts.Add(1)
	m.latencyNanos.Add(int64(o.Latency))
	if o.WillRetry {
		m.retries.Add(1)
		return
	}
	if o.Err != nil || o.StatusCode == 0 || o.StatusCode >= 400 {
		m.failures.Add(1)
		return
	}
	m.successes.Add(1)
}

// RetryRate is retries divided by attempts. It is zero when nothing has been recorded.
func (m *RetryMetrics) RetryRate() float64 {
	if m == nil {
		return 0
	}
	attempts := m.attempts.Load()
	if attempts == 0 {
		return 0
	}
	return float64(m.retries.Load()) / float64(attempts)
}

// MeanLatency is the average attempt latency. It is zero when nothing has been recorded.
func (m *RetryMetrics) MeanLatency() time.Duration {
	if m == nil {
		return 0
	}
	attempts := m.attempts.Load()
	if attempts == 0 {
		return 0
	}
	return time.Duration(m.latencyNanos.Load() / attempts)
}

// Hook returns an ObserveRetry that records into m and logs through logger.
// logger may be a Logger, a LeveledLogger, or nil. A nil logger still updates m.
func (m *RetryMetrics) Hook(logger interface{}) ObserveRetry {
	if m == nil {
		m = &RetryMetrics{}
	}
	return func(o RetryObservation) {
		m.Record(o)
		logRetryObservation(logger, o, m.RetryRate())
	}
}

// LogRetryObservations logs each attempt through logger and keeps a private
// RetryMetrics snapshot so concurrent requests share one retry rate.
// logger may be a Logger or a LeveledLogger, matching Client.Logger.
func LogRetryObservations(logger interface{}) ObserveRetry {
	return (&RetryMetrics{}).Hook(logger)
}

func logRetryObservation(logger interface{}, o RetryObservation, retryRate float64) {
	if logger == nil {
		return
	}
	switch l := logger.(type) {
	case LeveledLogger:
		if l == nil {
			return
		}
		keys := []interface{}{
			"method", o.Method,
			"url", o.URL,
			"attempt", o.Attempt,
			"latency", o.Latency,
			"backoff", o.Backoff,
			"status", o.StatusCode,
			"retry_rate", retryRate,
			"reason", o.Reason,
		}
		if o.Reason != "" || o.Err != nil {
			l.Error("retry observation", keys...)
		} else {
			l.Info("retry observation", keys...)
		}
	case Logger:
		if l == nil {
			return
		}
		l.Printf("retry observation method=%s url=%s attempt=%d latency=%s backoff=%s status=%d retry_rate=%g reason=%s",
			o.Method, o.URL, o.Attempt, o.Latency, o.Backoff, o.StatusCode, retryRate, o.Reason)
	}
}

func retryObservation(req *Request, attempt int, latency, backoff time.Duration, resp *http.Response, err error, willRetry bool) RetryObservation {
	status := 0
	if resp != nil {
		status = resp.StatusCode
	}
	var reason string
	switch {
	case err != nil:
		reason = fmt.Sprintf("request failed: %v", err)
	case resp != nil && resp.StatusCode >= 400:
		reason = resp.Status
	}
	return RetryObservation{
		Method:     req.Method,
		URL:        redactURL(req.URL),
		Attempt:    attempt,
		Latency:    latency,
		Backoff:    backoff,
		StatusCode: status,
		WillRetry:  willRetry,
		Reason:     reason,
		Err:        err,
	}
}
