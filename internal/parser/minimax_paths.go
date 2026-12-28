package parser

import "runtime"

// MiniMaxDBName is the SQLite filename inside MiniMax Code's v2/sqlite directory.
const MiniMaxDBName = "runtime-state.sqlite"

// minimaxDefaultDirs returns the MiniMax Code data directories tried when no
// override is set. The producer was inspected on macOS only, so the default
// is claimed for macOS only; on other platforms the user sets
// MINIMAX_DATA_DIR, MAVIS_DATA_DIR, or agents.minimax.dirs.
func minimaxDefaultDirs() []string {
	if runtime.GOOS != "darwin" {
		return nil
	}
	return []string{".minimax"}
}
