// Package dispatch owns task routing and delivery.
//
// It selects queues and worker routes, signs task tokens and enqueues tasks.
// Deduplication and redelivery bookkeeping live on the Run's delivery intents
// (execution.RunTask).
package dispatch
