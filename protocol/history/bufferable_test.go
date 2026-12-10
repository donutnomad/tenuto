package history

import (
	"reflect"
	"testing"
)

// IsBufferable 覆盖全部事件类型：Run 状态变化、WFT 自身与命令事件不缓冲，其余事实缓冲。
func TestIsBufferableCoversEveryEventType(t *testing.T) {
	notBuffered := []EventType{
		EventWorkflowStarted, EventWorkflowCompleted, EventWorkflowFailed, EventWorkflowCancelled,
		EventWorkflowTerminated, EventWorkflowContinuedAsNew,
		EventWorkflowTaskScheduled, EventWorkflowTaskStarted, EventWorkflowTaskCompleted, EventWorkflowTaskTimedOut, EventWorkflowTaskFailed,
		EventActivityScheduled, EventActivityCancelRequested, EventTimerScheduled, EventTimerCancelled,
		EventChildWorkflowStarted, EventChildWorkflowCancelRequested, EventMarkerRecorded, EventWorkflowUpdateCompleted,
		EventSignalExternalWorkflowInitiated, EventExternalWorkflowUpdateInitiated,
	}
	buffered := []EventType{
		EventWorkflowCancellationRequested, EventActivityStarted, EventActivityAttemptFailed, EventActivityTimedOut,
		EventActivityCompleted, EventActivityFailed, EventActivityReset, EventActivityCancelled, EventTimerFired,
		EventChildWorkflowCompleted, EventChildWorkflowFailed, EventChildWorkflowCancelled, EventChildWorkflowTerminated,
		EventWorkflowSignaled, EventWorkflowUpdateAccepted, EventSearchAttributesUpserted,
		EventExternalWorkflowSignaled, EventSignalExternalWorkflowFailed, EventExternalWorkflowUpdateCompleted,
	}
	for _, typ := range notBuffered {
		if IsBufferable(typ) {
			t.Errorf("IsBufferable(%s) = true, want false", typ)
		}
	}
	for _, typ := range buffered {
		if !IsBufferable(typ) {
			t.Errorf("IsBufferable(%s) = false, want true", typ)
		}
	}
	// Event 是 tagged union：每种事件类型是一个指向结构体的字段。新增类型时表里要给它分类。
	kinds := 0
	eventType := reflect.TypeFor[Event]()
	for i := range eventType.NumField() {
		if field := eventType.Field(i).Type; field.Kind() == reflect.Pointer && field.Elem().Kind() == reflect.Struct {
			kinds++
		}
	}
	if got := len(notBuffered) + len(buffered); got != kinds {
		t.Fatalf("table classifies %d event types, Event has %d: classify the new type", got, kinds)
	}
}
