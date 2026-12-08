// Copyright 2026 The Ray Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//  http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package instance_manager

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/ray-project/ray/go/pkg/log"
)

const (
	k8sSATokenPath = "/var/run/secrets/kubernetes.io/serviceaccount/token"
	k8sSACAPath    = "/var/run/secrets/kubernetes.io/serviceaccount/ca.crt"
	k8sSANamespace = "/var/run/secrets/kubernetes.io/serviceaccount/namespace"

	defaultKubeRayCRDGroup   = "ray.io"
	defaultKubeRayCRDVersion = "v1"
	kubeRayHeadGroupName     = "headgroup"

	maxRayClusterFetchTries = 5
	rayClusterFetchRetryS   = 5 * time.Second

	gkeTPUTopologyLabel    = "cloud.google.com/gke-tpu-topology"
	gkeTPUAcceleratorLabel = "cloud.google.com/gke-tpu-accelerator"
)

// ErrKubeRayPermissionDenied is returned when the Kubernetes API server rejects
// RayCluster CR reads with 401 Unauthorized or 403 Forbidden (for example on
// non-autoscaling clusters where KubeRay does not grant RBAC to the head pod).
var ErrKubeRayPermissionDenied = errors.New("kuberay RayCluster CR access denied")

type k8sHTTPStatusError struct {
	StatusCode int
	Path       string
	Body       string
}

func (e *k8sHTTPStatusError) Error() string {
	return fmt.Sprintf("k8s GET %s status %d: %s", e.Path, e.StatusCode, e.Body)
}

func (e *k8sHTTPStatusError) Unwrap() error {
	if e.StatusCode == http.StatusUnauthorized || e.StatusCode == http.StatusForbidden {
		return ErrKubeRayPermissionDenied
	}
	return nil
}

type rayClusterCR struct {
	Metadata struct {
		Name      string `json:"name"`
		Namespace string `json:"namespace"`
	} `json:"metadata"`
	Spec struct {
		HeadGroupSpec     kubeRayGroupSpec          `json:"headGroupSpec"`
		WorkerGroupSpecs  []kubeRayGroupSpec        `json:"workerGroupSpecs"`
		AutoscalerOptions *kubeRayAutoscalerOptions `json:"autoscalerOptions,omitempty"`
	} `json:"spec"`
}

type kubeRayAutoscalerOptions struct {
	IdleTimeoutSeconds *float64 `json:"idleTimeoutSeconds,omitempty"`
	UpscalingMode      string   `json:"upscalingMode,omitempty"`
}

type kubeRayGroupSpec struct {
	GroupName          string            `json:"groupName"`
	Replicas           *int              `json:"replicas,omitempty"`
	MinReplicas        int               `json:"minReplicas"`
	MaxReplicas        int               `json:"maxReplicas"`
	NumOfHosts         *int              `json:"numOfHosts,omitempty"`
	IdleTimeoutSeconds *float64          `json:"idleTimeoutSeconds,omitempty"`
	Priority           *int              `json:"priority,omitempty"`
	Resources          map[string]string `json:"resources,omitempty"`
	Labels             map[string]string `json:"labels,omitempty"`
	RayStartParams     map[string]string `json:"rayStartParams,omitempty"`
	Template           struct {
		Spec struct {
			NodeSelector map[string]string `json:"nodeSelector,omitempty"`
			Containers   []struct {
				Resources struct {
					Limits   map[string]string `json:"limits,omitempty"`
					Requests map[string]string `json:"requests,omitempty"`
				} `json:"resources,omitempty"`
			} `json:"containers,omitempty"`
		} `json:"spec,omitempty"`
	} `json:"template,omitempty"`
}

// KubeRayConfigReader reads the cluster autoscaling config from a Kubernetes
// RayCluster custom resource, matching Python's KubeRayConfigReader and
// AutoscalingConfigProducer.
type KubeRayConfigReader struct {
	clusterName  string
	namespace    string
	crdGroup     string
	crdVersion   string
	baseURL      string
	tokenPath    string
	httpClient   *http.Client
	retryDelay   time.Duration
	cachedConfig *AutoscalingConfig
}

// NewKubeRayConfigReader creates a KubeRayConfigReader using in-cluster
// Kubernetes credentials and fetches the initial RayCluster CR.
func NewKubeRayConfigReader(clusterName, namespace string) (*KubeRayConfigReader, error) {
	if strings.TrimSpace(clusterName) == "" {
		clusterName = os.Getenv("RAY_CLUSTER_NAME")
	}
	if strings.TrimSpace(clusterName) == "" {
		return nil, fmt.Errorf("kuberay config reader requires cluster_name")
	}

	if strings.TrimSpace(namespace) == "" {
		namespace = os.Getenv("RAY_CLUSTER_NAMESPACE")
	}
	if strings.TrimSpace(namespace) == "" {
		if b, err := os.ReadFile(k8sSANamespace); err == nil {
			namespace = strings.TrimSpace(string(b))
		}
	}
	if strings.TrimSpace(namespace) == "" {
		namespace = "default"
	}

	crdGroup := strings.TrimSpace(os.Getenv("KUBERAY_CRD_GROUP"))
	if crdGroup == "" {
		crdGroup = strings.TrimSpace(os.Getenv("KUBERAY_CRD_GROUP_NAME"))
	}
	if crdGroup == "" {
		crdGroup = defaultKubeRayCRDGroup
	}
	crdVersion := strings.TrimSpace(os.Getenv("KUBERAY_CRD_VER"))
	if crdVersion == "" {
		crdVersion = defaultKubeRayCRDVersion
	}

	host := os.Getenv("KUBERNETES_SERVICE_HOST")
	port := os.Getenv("KUBERNETES_SERVICE_PORT")
	if port == "" {
		port = os.Getenv("KUBERNETES_SERVICE_PORT_HTTPS")
	}
	if port == "" {
		port = "443"
	}
	if host == "" {
		return nil, fmt.Errorf("KUBERNETES_SERVICE_HOST is not set")
	}

	caPath := strings.TrimSpace(os.Getenv("RAY_KUBERAY_CA_CERT_PATH"))
	if caPath == "" {
		caPath = k8sSACAPath
	}
	caBytes, err := os.ReadFile(caPath)
	if err != nil {
		return nil, fmt.Errorf("read k8s CA certificate: %w", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caBytes) {
		return nil, fmt.Errorf("failed to parse k8s CA certificate")
	}

	tlsCfg := &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}
	clientCertPath := os.Getenv("RAY_KUBERAY_CLIENT_CERT_PATH")
	clientKeyPath := os.Getenv("RAY_KUBERAY_CLIENT_KEY_PATH")
	if clientCertPath != "" && clientKeyPath != "" {
		cert, err := tls.LoadX509KeyPair(clientCertPath, clientKeyPath)
		if err != nil {
			return nil, fmt.Errorf("load kuberay client certificate: %w", err)
		}
		tlsCfg.Certificates = []tls.Certificate{cert}
	}

	client := &http.Client{
		Timeout: 15 * time.Second,
		Transport: &http.Transport{
			TLSClientConfig: tlsCfg,
		},
	}

	reader := &KubeRayConfigReader{
		clusterName: clusterName,
		namespace:   namespace,
		crdGroup:    crdGroup,
		crdVersion:  crdVersion,
		baseURL:     "https://" + net.JoinHostPort(host, port),
		tokenPath:   k8sSATokenPath,
		httpClient:  client,
		retryDelay:  rayClusterFetchRetryS,
	}
	if err := reader.RefreshCachedAutoscalingConfig(); err != nil {
		return nil, err
	}
	return reader, nil
}

// newKubeRayConfigReaderWithClient constructs a KubeRayConfigReader with an
// explicit baseURL and http.Client for unit tests.
func newKubeRayConfigReaderWithClient(
	clusterName, namespace, crdGroup, crdVersion, baseURL string,
	client *http.Client,
) *KubeRayConfigReader {
	if crdGroup == "" {
		crdGroup = defaultKubeRayCRDGroup
	}
	if crdVersion == "" {
		crdVersion = defaultKubeRayCRDVersion
	}
	return &KubeRayConfigReader{
		clusterName: clusterName,
		namespace:   namespace,
		crdGroup:    crdGroup,
		crdVersion:  crdVersion,
		baseURL:     strings.TrimRight(baseURL, "/"),
		httpClient:  client,
		retryDelay:  time.Millisecond,
	}
}

// GetCachedAutoscalingConfig returns the most recently fetched autoscaling config.
func (r *KubeRayConfigReader) GetCachedAutoscalingConfig() (*AutoscalingConfig, error) {
	if r.cachedConfig == nil {
		return nil, fmt.Errorf("config not initialized, call RefreshCachedAutoscalingConfig first")
	}
	return r.cachedConfig, nil
}

// RefreshCachedAutoscalingConfig fetches the RayCluster CR from the Kubernetes
// API server and updates the cached AutoscalingConfig.
func (r *KubeRayConfigReader) RefreshCachedAutoscalingConfig() error {
	cr, err := r.fetchRayClusterWithRetries()
	if err != nil {
		return err
	}
	cfgMap, err := r.deriveAutoscalingConfigFromRayCR(cr)
	if err != nil {
		return err
	}
	asConfig, err := NewAutoscalingConfig(cfgMap, true)
	if err != nil {
		return fmt.Errorf("failed to create kuberay autoscaling config: %w", err)
	}
	r.cachedConfig = asConfig
	return nil
}

func (r *KubeRayConfigReader) fetchRayClusterWithRetries() (*rayClusterCR, error) {
	path := fmt.Sprintf("/apis/%s/%s/namespaces/%s/rayclusters/%s",
		url.PathEscape(r.crdGroup), url.PathEscape(r.crdVersion),
		url.PathEscape(r.namespace), url.PathEscape(r.clusterName))

	var lastErr error
	for attempt := 1; attempt <= maxRayClusterFetchTries; attempt++ {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		cr, err := r.getRayCluster(ctx, path)
		cancel()
		if err == nil {
			return cr, nil
		}
		lastErr = err
		if errors.Is(err, ErrKubeRayPermissionDenied) {
			break
		}
		if attempt < maxRayClusterFetchTries {
			log.Log.Error(err, "Failed to fetch RayCluster CR from K8s, retrying",
				"attempt", attempt, "cluster", r.clusterName, "namespace", r.namespace)
			time.Sleep(r.retryDelay)
		}
	}
	return nil, lastErr
}

func (r *KubeRayConfigReader) getRayCluster(ctx context.Context, path string) (*rayClusterCR, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, r.baseURL+path, nil)
	if err != nil {
		return nil, err
	}
	if r.tokenPath != "" {
		b, err := os.ReadFile(r.tokenPath)
		if err != nil {
			return nil, fmt.Errorf("read service account token: %w", err)
		}
		req.Header.Set("Authorization", "Bearer "+strings.TrimSpace(string(b)))
	}
	resp, err := r.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, &k8sHTTPStatusError{
			StatusCode: resp.StatusCode,
			Path:       path,
			Body:       strings.TrimSpace(string(body)),
		}
	}
	var cr rayClusterCR
	if err := json.Unmarshal(body, &cr); err != nil {
		return nil, fmt.Errorf("decode RayCluster CR %s: %w", path, err)
	}
	return &cr, nil
}

func (r *KubeRayConfigReader) deriveAutoscalingConfigFromRayCR(cr *rayClusterCR) (map[string]interface{}, error) {
	ns := cr.Metadata.Namespace
	if ns == "" {
		ns = r.namespace
	}
	clusterName := cr.Metadata.Name
	if clusterName == "" {
		clusterName = r.clusterName
	}

	availableNodeTypes := make(map[string]interface{}, 1+len(cr.Spec.WorkerGroupSpecs))
	headNodeType, err := nodeTypeFromGroupSpec(cr.Spec.HeadGroupSpec, true)
	if err != nil {
		return nil, err
	}
	availableNodeTypes[kubeRayHeadGroupName] = headNodeType

	globalMaxWorkers := 0
	for _, wg := range cr.Spec.WorkerGroupSpecs {
		nt, err := nodeTypeFromGroupSpec(wg, false)
		if err != nil {
			return nil, err
		}
		availableNodeTypes[wg.GroupName] = nt
		globalMaxWorkers += nt["max_workers"].(int)
	}

	idleTimeoutMinutes := 1.0
	upscalingSpeed := 1000
	if cr.Spec.AutoscalerOptions != nil {
		if cr.Spec.AutoscalerOptions.IdleTimeoutSeconds != nil {
			idleTimeoutMinutes = *cr.Spec.AutoscalerOptions.IdleTimeoutSeconds / 60.0
		}
		if cr.Spec.AutoscalerOptions.UpscalingMode == "Conservative" {
			upscalingSpeed = 1
		}
	}

	providerConfig := map[string]interface{}{
		"type":                        "kuberay",
		"namespace":                   ns,
		"crd_group":                   r.crdGroup,
		"crd_version":                 r.crdVersion,
		"disable_node_updaters":       true,
		"disable_launch_config_check": true,
		"foreground_node_launch":      true,
		"worker_liveness_check":       false,
	}

	return map[string]interface{}{
		"provider":                      providerConfig,
		"cluster_name":                  clusterName,
		"head_node_type":                kubeRayHeadGroupName,
		"available_node_types":          availableNodeTypes,
		"max_workers":                   globalMaxWorkers,
		"idle_timeout_minutes":          idleTimeoutMinutes,
		"upscaling_speed":               upscalingSpeed,
		"file_mounts":                   map[string]interface{}{},
		"cluster_synced_files":          []interface{}{},
		"file_mounts_sync_continuously": false,
		"initialization_commands":       []interface{}{},
		"setup_commands":                []interface{}{},
		"head_setup_commands":           []interface{}{},
		"worker_setup_commands":         []interface{}{},
		"head_start_ray_commands":       []interface{}{},
		"worker_start_ray_commands":     []interface{}{},
		"auth":                          map[string]interface{}{},
	}, nil
}

func nodeTypeFromGroupSpec(spec kubeRayGroupSpec, isHead bool) (map[string]interface{}, error) {
	groupName := spec.GroupName
	if isHead {
		groupName = kubeRayHeadGroupName
	}

	minWorkers := 0
	maxWorkers := 0
	if !isHead {
		numOfHosts := 1
		if spec.NumOfHosts != nil && *spec.NumOfHosts > 0 {
			numOfHosts = *spec.NumOfHosts
		}
		minWorkers = spec.MinReplicas * numOfHosts
		maxWorkers = spec.MaxReplicas * numOfHosts
	}

	resources, err := getRayResourcesFromGroupSpec(spec, isHead, groupName)
	if err != nil {
		return nil, err
	}

	labels := make(map[string]interface{}, len(spec.Labels))
	for k, v := range spec.Labels {
		labels[k] = v
	}

	nodeType := map[string]interface{}{
		"min_workers": minWorkers,
		"max_workers": maxWorkers,
		"node_config": map[string]interface{}{},
		"resources":   resources,
		"labels":      labels,
	}
	if spec.IdleTimeoutSeconds != nil {
		nodeType["idle_timeout_s"] = *spec.IdleTimeoutSeconds
	}
	if spec.Priority != nil {
		nodeType["priority"] = *spec.Priority
	}
	return nodeType, nil
}

func getRayResourcesFromGroupSpec(spec kubeRayGroupSpec, isHead bool, groupName string) (map[string]interface{}, error) {
	var limits, requests map[string]string
	if len(spec.Template.Spec.Containers) > 0 {
		limits = spec.Template.Spec.Containers[0].Resources.Limits
		requests = spec.Template.Spec.Containers[0].Resources.Requests
	}

	numCPUs, err := getNumCPUs(spec.Resources, spec.RayStartParams, limits, requests, groupName)
	if err != nil {
		return nil, err
	}

	resources := map[string]interface{}{
		"CPU": float64(numCPUs),
	}

	if numGPUs, ok := getNumGPUs(spec.Resources, spec.RayStartParams, limits, requests); ok {
		resources["GPU"] = float64(numGPUs)
	}

	customResources, err := getCustomResources(spec.Resources, spec.RayStartParams, groupName)
	if err != nil {
		return nil, err
	}

	if numTPUs, ok := getNumTPUs(spec.Resources, customResources, limits, requests); ok {
		if _, exists := customResources["TPU"]; !exists {
			resources["TPU"] = float64(numTPUs)
		}
		ns := spec.Template.Spec.NodeSelector
		if topology, hasTop := ns[gkeTPUTopologyLabel]; hasTop {
			if accel, hasAcc := ns[gkeTPUAcceleratorLabel]; hasAcc {
				if tpuType := tpuNodeSelectorsToType(topology, accel); tpuType != "" {
					resources[fmt.Sprintf("TPU-%s-head", tpuType)] = float64(1)
				}
			}
		}
	}

	if mem, ok := getMemory(spec.Resources, spec.RayStartParams, limits, requests); ok {
		resources["memory"] = float64(mem)
	}

	for k, v := range customResources {
		resources[k] = float64(v)
	}

	return resources, nil
}

func getNumCPUs(
	groupResources, rayStartParams, limits, requests map[string]string,
	groupName string,
) (int, error) {
	if q, ok := groupResources["CPU"]; ok {
		return parseK8sQuantityCeil(q)
	}
	if v, ok := rayStartParams["num-cpus"]; ok {
		return strconv.Atoi(strings.TrimSpace(v))
	}
	if q, ok := limits["cpu"]; ok {
		return parseK8sQuantityCeil(q)
	}
	if q, ok := requests["cpu"]; ok {
		return parseK8sQuantityCeil(q)
	}
	return 0, fmt.Errorf("autoscaler failed to detect CPU resources for group %s", groupName)
}

func getMemory(groupResources, rayStartParams, limits, requests map[string]string) (int64, bool) {
	if q, ok := groupResources["memory"]; ok {
		if v, err := parseK8sQuantityCeil64(q); err == nil {
			return v, true
		}
	}
	if v, ok := rayStartParams["memory"]; ok {
		if n, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64); err == nil {
			return n, true
		}
	}
	if q, ok := limits["memory"]; ok {
		if v, err := parseK8sQuantityCeil64(q); err == nil {
			return v, true
		}
	}
	if q, ok := requests["memory"]; ok {
		if v, err := parseK8sQuantityCeil64(q); err == nil {
			return v, true
		}
	}
	return 0, false
}

func getNumGPUs(groupResources, rayStartParams, limits, requests map[string]string) (int, bool) {
	if q, ok := groupResources["GPU"]; ok {
		if v, err := parseK8sQuantityCeil(q); err == nil {
			return v, true
		}
	}
	if v, ok := rayStartParams["num-gpus"]; ok {
		if n, err := strconv.Atoi(strings.TrimSpace(v)); err == nil {
			return n, true
		}
	}
	for _, m := range []map[string]string{limits, requests} {
		for k, q := range m {
			if strings.HasSuffix(k, "gpu") {
				if v, err := parseK8sQuantityCeil(q); err == nil && v > 0 {
					return v, true
				}
			}
		}
	}
	return 0, false
}

func getNumTPUs(
	groupResources map[string]string,
	customResources map[string]int,
	limits, requests map[string]string,
) (int, bool) {
	if q, ok := groupResources["TPU"]; ok {
		if v, err := parseK8sQuantityCeil(q); err == nil {
			return v, true
		}
	}
	if v, ok := customResources["TPU"]; ok {
		return v, true
	}
	for _, m := range []map[string]string{limits, requests} {
		if q, ok := m["google.com/tpu"]; ok {
			if v, err := parseK8sQuantityCeil(q); err == nil && v > 0 {
				return v, true
			}
		}
	}
	return 0, false
}

func getCustomResources(
	groupResources, rayStartParams map[string]string,
	groupName string,
) (map[string]int, error) {
	if len(groupResources) > 0 {
		out := make(map[string]int)
		for k, q := range groupResources {
			if k == "CPU" || k == "GPU" || k == "TPU" || k == "memory" {
				continue
			}
			v, err := parseK8sQuantityCeil(q)
			if err != nil {
				return nil, fmt.Errorf("invalid resource %q=%q for group %s: %w", k, q, groupName, err)
			}
			out[k] = v
		}
		return out, nil
	}

	raw, ok := rayStartParams["resources"]
	if !ok || strings.TrimSpace(raw) == "" {
		return map[string]int{}, nil
	}
	trimmed := strings.TrimSpace(raw)
	if len(trimmed) >= 2 && trimmed[0] == '"' && trimmed[len(trimmed)-1] == '"' {
		trimmed = strings.ReplaceAll(trimmed[1:len(trimmed)-1], `\`, "")
	}
	var parsed map[string]int
	if err := json.Unmarshal([]byte(trimmed), &parsed); err != nil {
		return nil, fmt.Errorf("invalid resources rayStartParam for group %s: %w", groupName, err)
	}
	return parsed, nil
}

func tpuNodeSelectorsToType(topology, accelerator string) string {
	parts := strings.Split(topology, "x")
	chips := 1
	for _, p := range parts {
		n, err := strconv.Atoi(p)
		if err != nil || n <= 0 {
			return ""
		}
		chips *= n
	}
	accel := strings.TrimPrefix(accelerator, "tpu-")
	if accel == "" {
		return ""
	}
	return fmt.Sprintf("%s-%d", accel, chips)
}

var k8sQuantityMultipliers = []struct {
	suffix string
	mult   float64
}{
	{"Ki", 1024},
	{"Mi", 1024 * 1024},
	{"Gi", 1024 * 1024 * 1024},
	{"Ti", 1024 * 1024 * 1024 * 1024},
	{"Pi", 1024 * 1024 * 1024 * 1024 * 1024},
	{"Ei", 1024 * 1024 * 1024 * 1024 * 1024 * 1024},
	{"m", 1e-3},
	{"k", 1e3},
	{"M", 1e6},
	{"G", 1e9},
	{"T", 1e12},
	{"P", 1e15},
	{"E", 1e18},
}

func parseK8sQuantityCeil(q string) (int, error) {
	v, err := parseK8sQuantityCeil64(q)
	if err != nil {
		return 0, err
	}
	return int(v), nil
}

func parseK8sQuantityCeil64(q string) (int64, error) {
	s := strings.TrimSpace(q)
	if s == "" {
		return 0, fmt.Errorf("empty k8s quantity")
	}
	mult := 1.0
	for _, entry := range k8sQuantityMultipliers {
		if strings.HasSuffix(s, entry.suffix) {
			s = strings.TrimSuffix(s, entry.suffix)
			mult = entry.mult
			break
		}
	}
	val, err := strconv.ParseFloat(s, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid k8s quantity %q: %w", q, err)
	}
	return int64(math.Ceil(val * mult)), nil
}
