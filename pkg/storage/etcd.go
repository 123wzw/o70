package storage

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	pb "github.com/heterocluster/hc-manager/proto"
	clientv3 "go.etcd.io/etcd/client/v3"
)

type EtcdClient struct {
	client *clientv3.Client
	prefix string
}

func NewEtcdClient(endpoints []string) (*EtcdClient, error) {
	cli, err := clientv3.New(clientv3.Config{
		Endpoints:   endpoints,
		DialTimeout: 5 * time.Second,
	})
	if err != nil {
		return nil, fmt.Errorf("storage: failed to connect etcd: %w", err)
	}
	return &EtcdClient{client: cli, prefix: "/hc-manager/config/"}, nil
}

func (c *EtcdClient) GetNodeConfig(nodeID string) (map[string]string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	resp, err := c.client.Get(ctx, c.prefix+nodeID, clientv3.WithPrefix())
	if err != nil {
		return nil, fmt.Errorf("storage: etcd get failed for node %s: %w", nodeID, err)
	}

	config := make(map[string]string, len(resp.Kvs))
	for _, kv := range resp.Kvs {
		config[string(kv.Key)] = string(kv.Value)
	}
	return config, nil
}

func (c *EtcdClient) WatchConfig(nodeID string, callback func(key, value string)) error {
	watchCh := c.client.Watch(context.Background(), c.prefix+nodeID, clientv3.WithPrefix())
	for resp := range watchCh {
		for _, ev := range resp.Events {
			callback(string(ev.Kv.Key), string(ev.Kv.Value))
		}
	}
	return nil
}

func (c *EtcdClient) Close() error {
	return c.client.Close()
}

type EtcdStore struct {
	client *clientv3.Client
	prefix string
}

func NewEtcdStore(etcdClient *clientv3.Client) (*EtcdStore, error) {
	return &EtcdStore{
		client: etcdClient,
		prefix: "/hc-manager/",
	}, nil
}

func (s *EtcdStore) ListNodes(ctx context.Context, includeOffline bool) ([]*pb.NodeInfo, error) {
	resp, err := s.client.Get(ctx, s.prefix+"nodes/", clientv3.WithPrefix())
	if err != nil {
		return nil, fmt.Errorf("storage: etcd list nodes failed: %w", err)
	}

	var nodes []*pb.NodeInfo
	for _, kv := range resp.Kvs {
		var node pb.NodeInfo
		if err := json.Unmarshal(kv.Value, &node); err != nil {
			continue
		}
		if !includeOffline && node.GetState() == pb.NodeState_NODE_STATE_OFFLINE {
			continue
		}
		nodes = append(nodes, &node)
	}
	return nodes, nil
}

func (s *EtcdStore) CreateJob(ctx context.Context, spec *pb.JobSpec) (string, error) {
	data, err := json.Marshal(spec)
	if err != nil {
		return "", fmt.Errorf("storage: marshal job spec: %w", err)
	}

	jobID := spec.GetJobId()
	if jobID == "" {
		jobID = fmt.Sprintf("job-%d", time.Now().UnixNano())
	}

	key := s.prefix + "jobs/" + jobID
	_, err = s.client.Put(ctx, key, string(data))
	if err != nil {
		return "", fmt.Errorf("storage: etcd put job failed: %w", err)
	}

	statusKey := s.prefix + "job-status/" + jobID
	status := &pb.JobStatus{
		JobId:       jobID,
		State:       pb.JobState_JOB_STATE_PENDING,
		SubmittedAt: time.Now().Unix(),
	}
	statusData, _ := json.Marshal(status)
	s.client.Put(ctx, statusKey, string(statusData))

	return jobID, nil
}

func (s *EtcdStore) GetJobStatus(ctx context.Context, jobID string) (*pb.JobStatus, error) {
	resp, err := s.client.Get(ctx, s.prefix+"job-status/"+jobID)
	if err != nil {
		return nil, fmt.Errorf("storage: etcd get job status failed: %w", err)
	}
	if len(resp.Kvs) == 0 {
		return nil, fmt.Errorf("storage: job %s not found", jobID)
	}

	var status pb.JobStatus
	if err := json.Unmarshal(resp.Kvs[0].Value, &status); err != nil {
		return nil, fmt.Errorf("storage: unmarshal job status: %w", err)
	}
	return &status, nil
}

func (s *EtcdStore) DiagnoseNode(ctx context.Context, nodeID string, deviceTypes []pb.DeviceType, deepCheck bool) (*pb.DiagnoseResult, error) {
	return &pb.DiagnoseResult{
		NodeId:  nodeID,
		Healthy: true,
	}, nil
}

func (s *EtcdStore) QueryEnergy(ctx context.Context, query *pb.EnergyQuery) (*pb.EnergyData, error) {
	return &pb.EnergyData{
		NodeId: query.NodeId,
	}, nil
}
