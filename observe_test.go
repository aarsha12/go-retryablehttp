// Copyright IBM Corp. 2015, 2025
// SPDX-License-Identifier: MPL-2.0

package retryablehttp

import (
	"bytes"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

type plainLogger struct {
	buf bytes.Buffer
}

func (l *plainLogger) Printf(format string, args ...interface{}) {
	fmt.Fprintf(&l.buf, format, args...)
	l.buf.WriteByte('\n')
}

type captureLeveled struct {
	events []string
}

func (c *captureLeveled) Error(msg string, keysAndValues ...interface{}) {
	c.events = append(c.events, fmt.Sprint(append([]interface{}{"error", msg}, keysAndValues...)...))
}

func (c *captureLeveled) Info(msg string, keysAndValues ...interface{}) {
	c.events = append(c.events, fmt.Sprint(append([]interface{}{"info", msg}, keysAndValues...)...))
}

func (c *captureLeveled) Debug(msg string, keysAndValues ...interface{}) {}

func (c *captureLeveled) Warn(msg string, keysAndValues ...interface{}) {}

func TestObserveRetry_RetriesThenSucceeds(t *testing.T) {
	var calls int
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if calls == 1 {
			http.Error(w, "unavailable", http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	}))
	defer ts.Close()

	var obs []RetryObservation
	var requestHookCalls int
	metrics := &RetryMetrics{}
	plain := &plainLogger{}
	leveled := &captureLeveled{}
	plainHook := metrics.Hook(plain)
	leveledHook := (&RetryMetrics{}).Hook(leveled)

	client := NewClient()
	client.Logger = nil
	client.RetryWaitMin = 20 * time.Millisecond
	client.RetryWaitMax = 20 * time.Millisecond
	client.RetryMax = 1
	client.RequestLogHook = func(Logger, *http.Request, int) {
		requestHookCalls++
	}
	client.ObserveRetry = func(o RetryObservation) {
		obs = append(obs, o)
		plainHook(o)
		leveledHook(o)
	}

	resp, err := client.Get(ts.URL)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}
	if string(body) != "ok" {
		t.Fatalf("body = %q", body)
	}

	if requestHookCalls != 2 {
		t.Fatalf("RequestLogHook calls = %d, want 2", requestHookCalls)
	}
	if len(obs) != 2 {
		t.Fatalf("observations = %d, want 2", len(obs))
	}

	if !obs[0].WillRetry {
		t.Fatal("first attempt should retry")
	}
	if obs[0].Backoff != client.RetryWaitMin {
		t.Fatalf("backoff = %s, want %s", obs[0].Backoff, client.RetryWaitMin)
	}
	if obs[0].StatusCode != http.StatusInternalServerError {
		t.Fatalf("status = %d", obs[0].StatusCode)
	}
	if !strings.Contains(obs[0].Reason, "500") || !strings.Contains(obs[0].Reason, "Internal Server Error") {
		t.Fatalf("reason = %q", obs[0].Reason)
	}
	if obs[0].Latency <= 0 {
		t.Fatal("first latency should be non-zero")
	}

	if obs[1].WillRetry {
		t.Fatal("second attempt should not retry")
	}
	if obs[1].Backoff != 0 {
		t.Fatalf("second backoff = %s, want 0", obs[1].Backoff)
	}
	if obs[1].Reason != "" || obs[1].Err != nil {
		t.Fatalf("second attempt reason=%q err=%v", obs[1].Reason, obs[1].Err)
	}
	if obs[1].Latency <= 0 {
		t.Fatal("second latency should be non-zero")
	}
	if obs[1].StatusCode != http.StatusOK {
		t.Fatalf("second status = %d", obs[1].StatusCode)
	}

	if metrics.RetryRate() != 0.5 {
		t.Fatalf("retry rate = %v, want 0.5", metrics.RetryRate())
	}
	if metrics.MeanLatency() <= 0 {
		t.Fatal("mean latency should be non-zero")
	}
	if !strings.Contains(plain.buf.String(), "retry_rate=0.5") {
		t.Fatalf("plain log = %s", plain.buf.String())
	}
	if len(leveled.events) != 2 {
		t.Fatalf("leveled events = %d", len(leveled.events))
	}
	if !strings.HasPrefix(leveled.events[0], "error") || !strings.Contains(leveled.events[0], "retry_rate") {
		t.Fatalf("first leveled event = %s", leveled.events[0])
	}
	if !strings.HasPrefix(leveled.events[1], "info") {
		t.Fatalf("second leveled event = %s", leveled.events[1])
	}
}

func TestObserveRetry_ConnectionError(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := ln.Addr().String()
	ln.Close()

	var obs []RetryObservation
	client := NewClient()
	client.Logger = nil
	client.RetryMax = 0
	client.ObserveRetry = func(o RetryObservation) {
		obs = append(obs, o)
	}

	_, err = client.Get("http://" + addr)
	if err == nil {
		t.Fatal("expected connection error")
	}
	if len(obs) != 1 {
		t.Fatalf("observations = %d, want 1", len(obs))
	}
	if obs[0].StatusCode != 0 {
		t.Fatalf("status = %d, want 0", obs[0].StatusCode)
	}
	if obs[0].Err == nil || !strings.Contains(obs[0].Reason, "request failed") {
		t.Fatalf("reason = %q err = %v", obs[0].Reason, obs[0].Err)
	}
	if obs[0].WillRetry {
		t.Fatal("retry budget is exhausted")
	}
}

func TestObserveRetry_NilHook(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	defer ts.Close()

	client := NewClient()
	client.Logger = nil
	client.ObserveRetry = nil
	client.RequestLogHook = func(Logger, *http.Request, int) {}

	resp, err := client.Get(ts.URL)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	resp.Body.Close()
}
