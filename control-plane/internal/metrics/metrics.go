// Package metrics re-exports the shared metrics for the control plane.
package metrics

import (
	shared "github.com/runtime-fabric/fabric/pkg/metrics"
)

var (
	SandboxCreateTotal     = shared.SandboxCreateTotal
	SandboxDestroyTotal    = shared.SandboxDestroyTotal
	SandboxStartupDuration = shared.SandboxStartupDuration
	SandboxActiveCount     = shared.SandboxActiveCount
	WarmPoolSize           = shared.WarmPoolSize
	SchedulingLatency      = shared.SchedulingLatency
)

type Timer = shared.Timer

var NewTimer = shared.NewTimer
var Handler = shared.Handler
