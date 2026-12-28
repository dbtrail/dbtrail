package statefollow

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"

	"github.com/dbtrail/dbtrail/internal/storage"
)

// ErrNotFound is what a request for something the export does not have ends
// with: a file not saved yet, a snapshot removed since it was listed.
var ErrNotFound = errors.New("not found")

// Client asks an Export.
type Client struct {
	// Base is the export's address, such as https://dbtrail:8443.
	Base string
	// Token is sent as a bearer token.
	Token string
	// HTTP is the client to use. Nil is http.DefaultClient. No overall
	// timeout belongs on it: a snapshot file can take long, and the mirror
	// watches each request for silence itself.
	HTTP *http.Client
}

func (c *Client) get(ctx context.Context, p string, q url.Values) (*http.Response, error) {
	u := strings.TrimSuffix(c.Base, "/") + p
	if len(q) > 0 {
		u += "?" + q.Encode()
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+c.Token)
	hc := c.HTTP
	if hc == nil {
		hc = http.DefaultClient
	}
	resp, err := hc.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode == http.StatusOK {
		return resp, nil
	}
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
	resp.Body.Close()
	switch resp.StatusCode {
	case http.StatusNotFound:
		return nil, fmt.Errorf("%s: %w", p, ErrNotFound)
	case http.StatusForbidden:
		return nil, fmt.Errorf("%s: the token was refused", p)
	}
	return nil, fmt.Errorf("%s: %s: %s", p, resp.Status, strings.TrimSpace(string(body)))
}

func (c *Client) getJSON(ctx context.Context, p string, q url.Values, into any) error {
	resp, err := c.get(ctx, p, q)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	return json.NewDecoder(resp.Body).Decode(into)
}

// State asks what the export holds.
func (c *Client) State(ctx context.Context) (State, error) {
	var st State
	err := c.getJSON(ctx, "/v1/state", nil, &st)
	return st, err
}

// File reads one small file by its logical name.
func (c *Client) File(ctx context.Context, name string) ([]byte, error) {
	resp, err := c.get(ctx, "/v1/file", url.Values{"name": {name}})
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(io.LimitReader(resp.Body, maxStateFile+1))
	if err != nil {
		return nil, err
	}
	if len(b) > maxStateFile {
		return nil, errors.New("larger than a saved file can be")
	}
	return b, nil
}

// CopySource is one server's snapshot folder on the export, in the shape
// internal/copymirror reads a bucket in.
func (c *Client) CopySource(serverID string) *CopySource {
	return &CopySource{c: c, server: serverID}
}

// CopySource implements copymirror.Source over a Client.
type CopySource struct {
	c      *Client
	server string
}

// ListDirs names the directories directly under prefix.
func (s *CopySource) ListDirs(ctx context.Context, prefix string) ([]string, error) {
	var out struct {
		Dirs []string `json:"dirs"`
	}
	err := s.c.getJSON(ctx, "/v1/copy/dirs", url.Values{"server": {s.server}, "prefix": {prefix}}, &out)
	return out.Dirs, err
}

// ListInfo lists every file under prefix with its size.
func (s *CopySource) ListInfo(ctx context.Context, prefix string) ([]storage.ObjectInfo, error) {
	var out struct {
		Objects []Object `json:"objects"`
	}
	if err := s.c.getJSON(ctx, "/v1/copy/list", url.Values{"server": {s.server}, "prefix": {prefix}}, &out); err != nil {
		return nil, err
	}
	infos := make([]storage.ObjectInfo, len(out.Objects))
	for i, o := range out.Objects {
		infos[i] = storage.ObjectInfo{Key: o.Key, Size: o.Size, LastModified: o.Modified}
	}
	return infos, nil
}

// Get opens one file.
func (s *CopySource) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	resp, err := s.c.get(ctx, "/v1/copy/get", url.Values{"server": {s.server}, "key": {key}})
	if err != nil {
		return nil, err
	}
	return resp.Body, nil
}

// Gone reports whether err from Get means the file is not there: what
// copymirror.Config.Gone is set to for this source.
func Gone(err error) bool { return errors.Is(err, ErrNotFound) }
