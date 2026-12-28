package minimax

import (
	"testing"

	"go.kenn.io/agentsview/internal/parser"
	"go.kenn.io/agentsview/internal/parsertest/fuzztest"
	"go.kenn.io/agentsview/internal/parsertest/minimaxfixture"
)

var fuzzMiniMax = fuzztest.Target{
	NewFactory: NewProviderFactory,
	Agent:      parser.AgentMiniMax,
	Place:      placeMiniMaxFuzzInput,
	Seeds: []fuzztest.Seed{
		{File: "minimax/user_message.json", Want: "Inspect the authentication flow."},
		{File: "minimax/tool_call.json", Want: "go test ./internal/auth/..."},
	},
}

func FuzzProviderMiniMax(f *testing.F) { fuzztest.Run(f, fuzzMiniMax) }

func placeMiniMaxFuzzInput(t *testing.T, root string, data []byte) {
	t.Helper()
	_, store := minimaxfixture.New(t, root)
	store.InsertSession(
		"fuzz-session", "Fuzz session", "/work", false, "",
		1_700_000_000_000, 1_700_000_001_000,
		`{"effectiveModel":"minimax/model"}`,
	)
	store.InsertMessage(
		1, "fuzz-session", "user", "turn-1",
		1_700_000_000_000, string(data), "api",
	)
}
