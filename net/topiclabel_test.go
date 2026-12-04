package gossip

import "testing"

func TestTopicLabel(t *testing.T) {
	cases := map[string]string{
		// global topics pass through unchanged
		"folder":       "folder",
		"folder-views": "folder-views", // hyphen is not a separator
		"subject":      "subject",
		"jobs":         "jobs",
		// per-entity topics collapse to their class, separator kept so
		// "folder" and "folder:" stay distinct
		"notification:4958d7bd": "notification:",
		"thread:abc123":         "thread:",
		"folder:":               "folder:",
		// cuts at the FIRST separator, keeps it
		"a/b/c": "a/",
		"":      "",
	}
	for in, want := range cases {
		if got := topicLabel(in); got != want {
			t.Errorf("topicLabel(%q) = %q, want %q", in, got, want)
		}
	}
}
