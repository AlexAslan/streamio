package expr_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/AlexAslan/streamio/internal/expr"
)

func BenchmarkExpr_Match(b *testing.B) {
	p, err := expr.Compile(`age > 18 and name = 'alice' and attrs.env in ('prod', 'staging')`, false)
	require.NoError(b, err)
	ev := p.NewEvaluator()
	rec := sample()

	b.ReportAllocs()
	for b.Loop() {
		_, _ = ev.Match(rec)
	}
}
