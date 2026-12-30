package mysqltest

import (
	"testing"

	"gorm.io/gorm"
)

// 测试库的慢查询日志不带参数值，见 testLogger。
func TestLoggerOmitsParameterValues(t *testing.T) {
	filter, ok := testLogger.(gorm.ParamsFilter)
	if !ok {
		t.Fatalf("%T does not filter parameters", testLogger)
	}
	if _, params := filter.ParamsFilter(t.Context(), "UPDATE t SET payload = ?", "large payload"); len(params) != 0 {
		t.Fatalf("logged parameters = %v, want none", params)
	}
}
