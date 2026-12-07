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
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestKubeRayConfigReader_DerivesConfigFromRayClusterCR(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.Equal(t, http.MethodGet, r.Method)
		require.Equal(t, "/apis/daip.ray.io/v1/namespaces/zenap/rayclusters/ray-100core-go", r.URL.Path)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"metadata": map[string]any{
				"name":      "ray-100core-go",
				"namespace": "zenap",
			},
			"spec": map[string]any{
				"autoscalerOptions": map[string]any{
					"idleTimeoutSeconds": 120,
					"upscalingMode":      "Conservative",
				},
				"headGroupSpec": map[string]any{
					"rayStartParams": map[string]string{
						"num-cpus": "0",
					},
					"template": map[string]any{
						"spec": map[string]any{
							"containers": []map[string]any{
								{
									"resources": map[string]any{
										"limits": map[string]string{
											"cpu":    "8",
											"memory": "24Gi",
										},
									},
								},
							},
						},
					},
				},
				"workerGroupSpecs": []map[string]any{
					{
						"groupName":   "worker-std",
						"replicas":    2,
						"minReplicas": 2,
						"maxReplicas": 9,
						"labels": map[string]string{
							"pool": "std",
						},
						"rayStartParams": map[string]string{
							"num-cpus":  "14",
							"resources": `"{\"Custom\": 3}"`,
						},
						"template": map[string]any{
							"spec": map[string]any{
								"containers": []map[string]any{
									{
										"resources": map[string]any{
											"limits": map[string]string{
												"cpu":            "14",
												"memory":         "48Gi",
												"nvidia.com/gpu": "1",
											},
										},
									},
								},
							},
						},
					},
				},
			},
		})
	}))
	defer srv.Close()

	reader := newKubeRayConfigReaderWithClient(
		"ray-100core-go", "zenap", "daip.ray.io", "v1", srv.URL, srv.Client(),
	)
	require.NoError(t, reader.RefreshCachedAutoscalingConfig())

	cfg, err := reader.GetCachedAutoscalingConfig()
	require.NoError(t, err)
	assert.Equal(t, ProviderKubeRay, cfg.GetProvider())
	assert.Equal(t, "headgroup", cfg.GetHeadNodeType())
	assert.Equal(t, 9, cfg.GetConfig("max_workers", 0))
	require.NotNil(t, cfg.GetIdleTimeoutS())
	assert.Equal(t, 120.0, *cfg.GetIdleTimeoutS())
	assert.Equal(t, 1.0, cfg.GetUpscalingSpeed())

	nodeTypes := cfg.GetNodeTypeConfigs()
	require.Contains(t, nodeTypes, "headgroup")
	assert.Equal(t, int32(0), nodeTypes["headgroup"].MinWorkerNodes)
	assert.Equal(t, int32(1), nodeTypes["headgroup"].MaxWorkerNodes)
	assert.Equal(t, 0.0, nodeTypes["headgroup"].Resources["CPU"])
	assert.Equal(t, float64(24*1024*1024*1024), nodeTypes["headgroup"].Resources["memory"])

	require.Contains(t, nodeTypes, "worker-std")
	wg := nodeTypes["worker-std"]
	assert.Equal(t, int32(2), wg.MinWorkerNodes)
	assert.Equal(t, int32(9), wg.MaxWorkerNodes)
	assert.Equal(t, 14.0, wg.Resources["CPU"])
	assert.Equal(t, 1.0, wg.Resources["GPU"])
	assert.Equal(t, 3.0, wg.Resources["Custom"])
	assert.Equal(t, map[string]string{"pool": "std"}, wg.Labels)
}

func TestParseK8sQuantityCeil(t *testing.T) {
	v, err := parseK8sQuantityCeil("500m")
	require.NoError(t, err)
	assert.Equal(t, 1, v)

	v, err = parseK8sQuantityCeil("2000m")
	require.NoError(t, err)
	assert.Equal(t, 2, v)

	v64, err := parseK8sQuantityCeil64("2Gi")
	require.NoError(t, err)
	assert.Equal(t, int64(2*1024*1024*1024), v64)
}

func TestKubeRayConfigReader_ForbiddenNoRetry(t *testing.T) {
	var attempts int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		attempts++
		http.Error(w, `{"kind":"Status","status":"Failure","reason":"Forbidden","code":403}`, http.StatusForbidden)
	}))
	defer srv.Close()

	reader := newKubeRayConfigReaderWithClient("ray-head", "zenap", "ray.io", "v1", srv.URL, srv.Client())
	err := reader.RefreshCachedAutoscalingConfig()
	require.Error(t, err)
	assert.ErrorIs(t, err, ErrKubeRayPermissionDenied)
	assert.Equal(t, 1, attempts)
}
