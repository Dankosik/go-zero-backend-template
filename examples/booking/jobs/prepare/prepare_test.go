package prepare

import (
	"strings"
	"testing"
)

func TestBookingConfirmationTemplateV1(t *testing.T) {
	rendered, err := RenderConfirmation(1, "044bd3a3-4f66-4776-868f-258e951ef287", "west", "R<script>1</script>")
	if err != nil {
		t.Fatal(err)
	}
	if rendered.Subject != "Booking confirmed: west / R<script>1</script>" {
		t.Fatalf("unexpected subject %q", rendered.Subject)
	}
	if strings.Contains(rendered.HTML, "<script>") || !strings.Contains(rendered.HTML, "&lt;script&gt;") {
		t.Fatalf("HTML was not escaped: %q", rendered.HTML)
	}
	if !strings.Contains(rendered.Text, "Room: R<script>1</script>") {
		t.Fatalf("unexpected text body: %q", rendered.Text)
	}
}
