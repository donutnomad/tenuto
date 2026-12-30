package main

import (
	"testing"

	"golang.org/x/tools/go/analysis/analysistest"
)

// 每条规则在 testdata/src/<规则名> 里有该报与不该报的写法。
func TestAnalyzers(t *testing.T) {
	for _, analyzer := range analyzers {
		t.Run(analyzer.Name, func(t *testing.T) {
			analysistest.Run(t, analysistest.TestData(), analyzer, analyzer.Name)
		})
	}
}
