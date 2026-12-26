package sessions

import (
	"encoding/json"
	"path/filepath"
	"strings"
)

// extractToolFiles maps explicit file-argument tools on webchat calls to File
// records, resolving relative paths against cwd when cwd is absolute. Shell
// commands and opaque MCP tools are never interpreted as file operations.
func extractToolFiles(tool, input, cwd string) []File {
	var fields []string
	op := "change"
	switch tool {
	case "view_file":
		fields, op = []string{"AbsolutePath", "absolute_path"}, "read"
	case "read_file":
		fields, op = []string{"Path", "path"}, "read"
	case "client_view_file":
		fields, op = []string{"absolute_path"}, "read"
	case "write_to_file", "replace_file_content", "multi_replace_file_content":
		fields = []string{"TargetFile"}
	case "write_file", "edit_file":
		fields = []string{"Path", "path"}
	case "client_create_file", "client_edit_file":
		fields = []string{"target_file"}
	default:
		return nil
	}
	var args map[string]json.RawMessage
	if json.Unmarshal([]byte(input), &args) != nil {
		return nil
	}
	for _, field := range fields {
		var path string
		if json.Unmarshal(args[field], &path) != nil {
			continue
		}
		var decoded string
		if json.Unmarshal([]byte(path), &decoded) == nil {
			path = decoded
		}
		path = strings.TrimSpace(path)
		if path == "" {
			continue
		}
		if !filepath.IsAbs(path) && filepath.IsAbs(cwd) {
			path = filepath.Join(cwd, path)
		}
		return []File{{Path: path, Op: op}}
	}
	return nil
}

// populateCallFiles returns a copy of calls with missing Files extracted from
// explicit file tools, reporting whether any call gained file entries.
func populateCallFiles(calls []Call, cwd string) ([]Call, bool) {
	if len(calls) == 0 {
		return nil, false
	}
	out := make([]Call, len(calls))
	copy(out, calls)
	changed := false
	for i := range out {
		if len(out[i].Files) > 0 {
			continue
		}
		if files := extractToolFiles(out[i].Tool, out[i].Input, cwd); len(files) > 0 {
			out[i].Files = files
			changed = true
		}
	}
	return out, changed
}
