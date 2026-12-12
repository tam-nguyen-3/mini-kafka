package transport

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/tam-nguyen-3/mini-kafka/internal/broker"
	"github.com/tam-nguyen-3/mini-kafka/internal/controller"
	"github.com/tam-nguyen-3/mini-kafka/internal/protocol"
)

// DefaultTimeout bounds a complete HTTP request, including its response body.
const DefaultTimeout = 5 * time.Second

// HTTPBrokerClient sends single attempts to the explicitly selected broker.
// It is safe for concurrent use. Construct it with NewHTTPBrokerClient.
// A failed produce response may hide a successful append: explicit retries can
// duplicate records. This transport provides neither deduplication nor failover.
type HTTPBrokerClient struct{ client *http.Client }

// HTTPControllerClient calls one controller destination.
// It is safe for concurrent use. Construct it with NewHTTPControllerClient.
type HTTPControllerClient struct {
	client  *http.Client
	baseURL string
}

var _ controller.BrokerClient = (*HTTPBrokerClient)(nil)

func newClient(timeout time.Duration) (*http.Client, error) {
	if timeout < 0 {
		return nil, fmt.Errorf("%w: negative timeout", ErrInvalidRequest)
	}
	if timeout == 0 {
		timeout = DefaultTimeout
	}
	return &http.Client{Timeout: timeout, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}, nil
}

// NewHTTPBrokerClient uses DefaultTimeout when timeout is zero; negatives fail.
func NewHTTPBrokerClient(timeout time.Duration) (*HTTPBrokerClient, error) {
	c, err := newClient(timeout)
	if err != nil {
		return nil, err
	}
	return &HTTPBrokerClient{client: c}, nil
}

// NewHTTPControllerClient validates its destination and finite request timeout.
func NewHTTPControllerClient(addr string, timeout time.Duration) (*HTTPControllerClient, error) {
	base, err := NormalizeAddress(addr)
	if err != nil {
		return nil, err
	}
	c, err := newClient(timeout)
	if err != nil {
		return nil, err
	}
	return &HTTPControllerClient{client: c, baseURL: base}, nil
}

func request(ctx context.Context, c *http.Client, base, method, path string, body any, out any, required ...string) error {
	var input io.Reader
	if body != nil {
		data, err := json.Marshal(body)
		if err != nil {
			return fmt.Errorf("encode request: %w", err)
		}
		input = bytes.NewReader(data)
	}
	req, err := http.NewRequestWithContext(ctx, method, base+path, input)
	if err != nil {
		return fmt.Errorf("create request: %w", err)
	}
	// Do not replay request bodies, including after redirects or connection errors.
	req.GetBody = nil
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.Do(req)
	if err != nil {
		return networkError(ctx, err)
	}
	defer resp.Body.Close()
	media, _, err := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	if err != nil || media != "application/json" {
		return fmt.Errorf("invalid HTTP %d response: expected application/json", resp.StatusCode)
	}
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return networkError(ctx, err)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil || fields == nil {
		return fmt.Errorf("invalid HTTP %d response: expected one JSON object", resp.StatusCode)
	}
	if resp.StatusCode != http.StatusOK {
		var remote protocol.ErrorResponse
		if err := json.Unmarshal(data, &remote); err != nil || remote.Code == "" || remote.Message == "" {
			return fmt.Errorf("invalid HTTP %d error response", resp.StatusCode)
		}
		return &RemoteError{Code: remote.Code, Message: remote.Message, StatusCode: resp.StatusCode}
	}
	for _, name := range required {
		raw, ok := fields[name]
		if !ok || bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
			return fmt.Errorf("invalid response: missing or null %s", name)
		}
	}
	if err := json.Unmarshal(data, out); err != nil {
		return fmt.Errorf("decode response: %w", err)
	}
	return nil
}
func networkError(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return fmt.Errorf("HTTP request: %w", ctx.Err())
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return fmt.Errorf("HTTP request: %w", errors.Join(broker.ErrBrokerUnreachable, err))
	}
	return fmt.Errorf("HTTP request: %w", errors.Join(ErrUnavailable, broker.ErrBrokerUnreachable, err))
}
func (c *HTTPBrokerClient) call(ctx context.Context, target broker.BrokerInfo, method, path string, body, out any, required ...string) error {
	base, err := NormalizeAddress(target.Addr)
	if err != nil {
		return err
	}
	return request(ctx, c.client, base, method, path, body, out, required...)
}

// AssignPartition requests idempotent local storage assignment.
func (c *HTTPBrokerClient) AssignPartition(ctx context.Context, target broker.BrokerInfo, placement broker.PartitionMetadata) error {
	var out protocol.EmptyResponse
	return c.call(ctx, target, "POST", "/partitions", placement, &out)
}

// Produce sends one append attempt; an error may hide a successful append.
func (c *HTTPBrokerClient) Produce(ctx context.Context, target broker.BrokerInfo, tp broker.TopicPartition, key, value string) (int64, error) {
	return c.ProduceWithAcks(ctx, target, tp, key, value, "")
}

// ProduceWithAcks sends one append attempt in the requested acknowledgment mode.
func (c *HTTPBrokerClient) ProduceWithAcks(ctx context.Context, target broker.BrokerInfo, tp broker.TopicPartition, key, value, acks string) (int64, error) {
	var out protocol.ProduceResponse
	err := c.call(ctx, target, "POST", "/produce", protocol.ProduceRequest{TopicPartition: tp, Key: key, Value: value, Acks: acks}, &out, "offset")
	if err == nil && acks == protocol.AcksAll && out.Acks != protocol.AcksAll {
		return 0, fmt.Errorf("%w: broker did not confirm acks=all", broker.ErrProduceUnconfirmed)
	}
	return out.Offset, err
}

// Fetch reads only the leader's committed prefix.
func (c *HTTPBrokerClient) Fetch(ctx context.Context, target broker.BrokerInfo, tp broker.TopicPartition, offset int64, maxRecords int) (broker.FetchResult, error) {
	return c.fetch(ctx, target, "/fetch", fetchQuery(tp, offset, maxRecords), "highWatermark")
}

func (c *HTTPBrokerClient) LocalFetch(ctx context.Context, target broker.BrokerInfo, tp broker.TopicPartition, offset int64, maxRecords int) (broker.FetchResult, error) {
	return c.fetch(ctx, target, "/local-fetch", fetchQuery(tp, offset, maxRecords))
}

func (c *HTTPBrokerClient) ReplicaFetch(ctx context.Context, target broker.BrokerInfo, follower broker.BrokerID, tp broker.TopicPartition, offset int64, maxRecords int) (broker.FetchResult, error) {
	return c.ReplicaFetchAtEpoch(ctx, target, follower, tp, broker.ReplicaReport{}, offset, maxRecords)
}

func (c *HTTPBrokerClient) ReplicaFetchAtEpoch(ctx context.Context, target broker.BrokerInfo, follower broker.BrokerID, tp broker.TopicPartition, report broker.ReplicaReport, offset int64, maxRecords int) (broker.FetchResult, error) {
	q := fetchQuery(tp, offset, maxRecords)
	q.Set("followerId", strconv.Itoa(int(follower)))
	if report.Epoch != 0 {
		q.Set("epoch", strconv.FormatUint(report.Epoch, 10))
		q.Set("session", report.Session)
		q.Set("digest", report.Digest)
	}
	return c.fetch(ctx, target, "/replica-fetch", q)
}

func fetchQuery(tp broker.TopicPartition, offset int64, maxRecords int) url.Values {
	return url.Values{"topic": {tp.Topic}, "partition": {strconv.Itoa(tp.Partition)}, "offset": {strconv.FormatInt(offset, 10)}, "max": {strconv.Itoa(maxRecords)}}
}

func (c *HTTPBrokerClient) fetch(ctx context.Context, target broker.BrokerInfo, path string, q url.Values, extra ...string) (broker.FetchResult, error) {
	var out broker.FetchResult
	fields := append([]string{"records", "logEndOffset"}, extra...)
	err := c.call(ctx, target, "GET", path+"?"+q.Encode(), nil, &out, fields...)
	return out, err
}

// State returns hosted partitions and their independently sampled LEOs.
func (c *HTTPBrokerClient) State(ctx context.Context, target broker.BrokerInfo) ([]broker.PartitionState, error) {
	var out protocol.StateResponse
	err := c.call(ctx, target, "GET", "/state", nil, &out, "partitions")
	return out.Partitions, err
}

// RegisterBroker advertises a broker destination to the controller.
func (c *HTTPControllerClient) RegisterBroker(ctx context.Context, id broker.BrokerID, addr string) error {
	var out protocol.EmptyResponse
	return request(ctx, c.client, c.baseURL, "POST", "/brokers", protocol.RegisterBrokerRequest{ID: id, Addr: addr}, &out)
}

// RegisterBrokerSession advertises a broker and obtains its heartbeat session.
func (c *HTTPControllerClient) RegisterBrokerSession(ctx context.Context, id broker.BrokerID, addr string) (string, error) {
	var out protocol.RegisterBrokerResponse
	err := request(ctx, c.client, c.baseURL, "POST", "/brokers", protocol.RegisterBrokerRequest{ID: id, Addr: addr}, &out, "session")
	if err == nil && out.Session == "" {
		err = errors.New("empty broker session in registration response")
	}
	return out.Session, err
}

func (c *HTTPControllerClient) Heartbeat(ctx context.Context, id broker.BrokerID, session string) error {
	var out protocol.EmptyResponse
	req := protocol.BrokerHeartbeatRequest{ID: id, Session: session}
	return request(ctx, c.client, c.baseURL, "POST", "/brokers/heartbeat", req, &out)
}

func (c *HTTPControllerClient) SyncLeadership(ctx context.Context, req broker.LeadershipRequest) (broker.LeadershipState, error) {
	var out broker.LeadershipState
	err := request(ctx, c.client, c.baseURL, "POST", "/leadership", req, &out, "placement", "committed", "leader", "lease")
	return out, err
}

// CreateTopic waits for all assignments; failures may leave a pending plan.
func (c *HTTPControllerClient) CreateTopic(ctx context.Context, name string, numPartitions, replicationFactor int) error {
	var out protocol.EmptyResponse
	req := protocol.CreateTopicRequest{Name: name, Partitions: numPartitions, ReplicationFactor: replicationFactor}
	return request(ctx, c.client, c.baseURL, "POST", "/topics", req, &out)
}

// SyncGroup joins or renews a member and fetches its current assignment.
func (c *HTTPControllerClient) SyncGroup(ctx context.Context, req protocol.GroupSyncRequest) (protocol.GroupSyncResponse, error) {
	var out protocol.GroupSyncResponse
	if err := request(ctx, c.client, c.baseURL, "POST", "/groups/sync", req, &out, "generation", "partitions"); err != nil {
		return protocol.GroupSyncResponse{}, err
	}
	if out.Generation == "" {
		return protocol.GroupSyncResponse{}, errors.New("empty group generation in sync response")
	}
	previous := -1
	for _, p := range out.Partitions {
		if p.Partition <= previous || p.NextOffset < 0 {
			return protocol.GroupSyncResponse{}, errors.New("invalid partition assignment in group sync response")
		}
		previous = p.Partition
	}
	return out, nil
}

// CommitGroup saves a processed position. A failed response may hide a commit.
func (c *HTTPControllerClient) CommitGroup(ctx context.Context, req protocol.GroupCommitRequest) error {
	var out protocol.EmptyResponse
	return request(ctx, c.client, c.baseURL, "POST", "/groups/commit", req, &out)
}

// Metadata returns published ownership and registered destinations.
func (c *HTTPControllerClient) Metadata(ctx context.Context) (broker.ClusterMetadata, error) {
	var out protocol.MetadataResponse
	err := request(ctx, c.client, c.baseURL, "GET", "/metadata", nil, &out, "brokers", "partitions")
	return out, err
}
