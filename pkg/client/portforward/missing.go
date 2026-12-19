package portforward

import (
	"bufio"
	"encoding/json"
	"errors"
	"io"
	"net/http"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/streaming/pkg/httpstream"
)

// MissingPodError preserves the final upgrade error for diagnostics.
type MissingPodError struct{ error }

func missingPod(s *metav1.Status, name string) bool {
	d := s.Details
	return s.Status == metav1.StatusFailure && s.Code == http.StatusNotFound &&
		s.Reason == metav1.StatusReasonNotFound && d != nil && d.Group == "" &&
		d.Kind == "pods" && d.Name == name
}

// One instance per agent upgrade. The fallback dialer discards the WebSocket
// error, and the SPDY upgrader reduces Status objects to their message.
type agentUpgrade struct {
	http.RoundTripper
	missing        bool
	name           string
	primaryMissing bool
}

func (u *agentUpgrade) observe(err error) {
	var failure *httpstream.UpgradeFailureError
	var status *apierrors.StatusError
	u.primaryMissing = errors.As(err, &failure) && errors.As(failure.Cause, &status) &&
		missingPod(&status.ErrStatus, u.name)
}

func (u *agentUpgrade) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := u.RoundTripper.RoundTrip(req)
	if err != nil || resp == nil || resp.Body == nil || req.Method != http.MethodPost || req.Response != nil {
		return resp, err
	}
	if resp.StatusCode == http.StatusNotFound || (u.primaryMissing && resp.StatusCode == http.StatusForbidden) {
		// Peek only at small error responses, replaying the entire body unchanged.
		reader := bufio.NewReader(resp.Body)
		resp.Body = struct {
			io.Reader
			io.Closer
		}{reader, resp.Body}
		if body, err := reader.Peek(reader.Size()); errors.Is(err, io.EOF) {
			var status metav1.Status
			if resp.StatusCode == http.StatusNotFound {
				u.missing = json.Unmarshal(body, &status) == nil && status.Kind == "Status" && missingPod(&status, u.name)
			} else {
				u.missing = len(body) == 0
			}
		}
	}
	return resp, nil
}
