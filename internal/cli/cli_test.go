package cli

import (
	"bytes"
	"strings"
	"testing"

	"github.com/Danielw412/dacq/internal/proto"
)

func TestDispatch(t *testing.T) {
	var out, errOut bytes.Buffer
	e := Env{strings.NewReader(""), &out, &errOut}
	if code := dispatch(e, nil); code != 0 || !strings.Contains(out.String(), "dacq run -- npm test") {
		t.Errorf("no arguments: code %d, output %q", code, out.String())
	}
	if code := dispatch(e, []string{"rnu"}); code != proto.ExitUsage || !strings.Contains(errOut.String(), `"rnu"`) {
		t.Errorf("unknown command: code %d, stderr %q", code, errOut.String())
	}
}
