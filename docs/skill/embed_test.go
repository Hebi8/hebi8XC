package skill

import (
	"bytes"
	"os"
	"testing"
)

func TestEmbeddedH8CSkillMatchesCanonicalFile(t *testing.T) {
	t.Parallel()
	if len(H8C) == 0 {
		t.Fatal("embedded H8C skill is empty")
	}
	if !bytes.HasPrefix(H8C, []byte("---\nname: h8c\n")) {
		t.Fatalf("embedded H8C skill missing expected frontmatter header")
	}
	disk, err := os.ReadFile("h8c/SKILL.md")
	if err != nil {
		t.Fatalf("reading canonical h8c/SKILL.md: %v", err)
	}
	if !bytes.Equal(H8C, disk) {
		t.Fatal("embedded H8C bytes differ from h8c/SKILL.md on disk")
	}
}
