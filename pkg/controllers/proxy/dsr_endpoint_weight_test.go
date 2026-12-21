package proxy

import (
	"context"
	"errors"
	"net"
	"strconv"
	"testing"
	"time"

	"github.com/moby/ipvs"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/vishvananda/netlink"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	v1core "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"
)

const (
	dsrWeightExternalIP = "1.1.1.1"
	dsrWeightSvcID      = "default/dsr-svc/http"
)

// setupDSRWeightTest returns a controller for a DSR service (Cluster traffic policy) with local endpoints
// 172.20.1.1-3 and remote endpoints 172.20.2.1-2, all ready. conditions overrides the conditions of
// individual endpoints.
func setupDSRWeightTest(t *testing.T, conditions map[string]endpointSliceInfo) (*mockIPVSState,
	*LinuxNetworkingMock, *NetworkServicesController) {
	t.Helper()
	intPolicyCluster := v1core.ServiceInternalTrafficPolicyCluster
	service := createDSRService("dsr-svc", "default", "10.100.1.1", dsrWeightExternalIP, 8080,
		&intPolicyCluster, v1core.ServiceExternalTrafficPolicyCluster)

	ipvsState, mock, nsc := setupTestControllerWithEndpoints(t, service,
		[]string{"172.20.1.1", "172.20.1.2", "172.20.1.3"},
		[]string{"172.20.2.1", "172.20.2.2"})

	endpoints := nsc.endpointsMap[dsrWeightSvcID]
	require.Len(t, endpoints, 5)
	for i, ep := range endpoints {
		if c, ok := conditions[ep.ip]; ok {
			endpoints[i].isReady = c.isReady
			endpoints[i].isServing = c.isServing
			endpoints[i].isTerminating = c.isTerminating
		}
	}
	return ipvsState, mock, nsc
}

// dsrDestinationWeights returns the weight of every destination added to an FWMark service, by IP
func dsrDestinationWeights(mock *LinuxNetworkingMock) map[string]int {
	weights := make(map[string]int)
	for _, call := range mock.ipvsAddServerCalls() {
		if call.IpvsSvc != nil && call.IpvsSvc.FWMark != 0 {
			weights[call.IpvsDst.Address.String()] = call.IpvsDst.Weight
		}
	}
	return weights
}

// clusterIPDestinations returns the IPs added to the regular (non FWMark) services
func clusterIPDestinations(mock *LinuxNetworkingMock) []string {
	var ips []string
	for _, call := range mock.ipvsAddServerCalls() {
		if call.IpvsSvc != nil && call.IpvsSvc.FWMark == 0 {
			ips = append(ips, call.IpvsDst.Address.String())
		}
	}
	return ips
}

func dsrServiceKey(t *testing.T, nsc *NetworkServicesController) string {
	t.Helper()
	fwMark, err := nsc.generateUniqueFWMark(dsrWeightExternalIP, tcpProtocol, "8080")
	require.NoError(t, err)
	return strconv.FormatUint(uint64(fwMark), 10)
}

func endpointIDs(ips ...string) []string {
	ids := make([]string, 0, len(ips))
	for _, ip := range ips {
		ids = append(ids, generateEndpointID(ip, "80"))
	}
	return ids
}

// useContainerdForLocalPods switches the local endpoints' pods to containerd container IDs, so that DSR setup goes
// through getContainerPidWithCRI
func useContainerdForLocalPods(t *testing.T, nsc *NetworkServicesController) {
	t.Helper()
	nsc.dsr = &dsrOpt{runtimeEndpoint: "unix:///run/containerd/containerd.sock"}
	pods, err := nsc.client.CoreV1().Pods("default").List(context.Background(), metav1.ListOptions{})
	require.NoError(t, err)
	for i := range pods.Items {
		pod := &pods.Items[i]
		pod.Status.ContainerStatuses[0].ContainerID = "containerd://" + pod.Name
		_, err = nsc.client.CoreV1().Pods("default").UpdateStatus(context.Background(), pod, metav1.UpdateOptions{})
		require.NoError(t, err)
	}
	require.Eventually(t, func() bool {
		for _, obj := range nsc.podLister.List() {
			pod := obj.(*v1core.Pod)
			if pod.Status.ContainerStatuses[0].ContainerID != "containerd://"+pod.Name {
				return false
			}
		}
		return true
	}, 10*time.Second, 10*time.Millisecond)
}

func TestDSR_EndpointsThatAreNotReadyStayAtWeightZero(t *testing.T) {
	_, mock, nsc := setupDSRWeightTest(t, map[string]endpointSliceInfo{
		// drained: readiness probe failing
		"172.20.1.2": {},
		// terminating, readiness probe still passing
		"172.20.1.3": {isServing: true, isTerminating: true},
		// terminating, readiness probe failing
		"172.20.2.2": {isTerminating: true},
	})

	active := make(map[string][]string)
	err := nsc.setupExternalIPServices(nsc.getServiceMap(), nsc.endpointsMap, active)
	require.NoError(t, err)

	assert.Equal(t, map[string]int{
		"172.20.1.1": 1,
		"172.20.1.2": 0,
		"172.20.1.3": 0,
		"172.20.2.1": 1,
		"172.20.2.2": 0,
	}, dsrDestinationWeights(mock))

	// every endpoint stays a destination, so cleanupStaleIPVSConfig doesn't delete any of them
	assert.ElementsMatch(t, endpointIDs("172.20.1.1", "172.20.1.2", "172.20.1.3", "172.20.2.1", "172.20.2.2"),
		active[dsrServiceKey(t, nsc)])

	// only the local endpoint at weight 1 gets the external IP inside its pod
	assert.Len(t, mock.configureContainerForDSRCalls(), 1)
	assert.Equal(t, "172.20.1.1", mock.configureContainerForDSRCalls()[0].EndpointIP)
}

func TestDSR_OtherServicesOnlyUseActiveEndpoints(t *testing.T) {
	_, mock, nsc := setupDSRWeightTest(t, map[string]endpointSliceInfo{
		"172.20.1.2": {},
		"172.20.1.3": {isServing: true, isTerminating: true},
		"172.20.2.2": {isTerminating: true},
	})

	err := nsc.syncIpvsServices(nsc.getServiceMap(), nsc.endpointsMap)
	require.NoError(t, err)

	// the ClusterIP service keeps the upstream behavior: ready or serving endpoints only
	assert.ElementsMatch(t, []string{"172.20.1.1", "172.20.1.3", "172.20.2.1"}, clusterIPDestinations(mock))
}

func TestDSR_ServingEndpointsGetNewConnectionsWhenNoneIsReady(t *testing.T) {
	terminatingServing := endpointSliceInfo{isServing: true, isTerminating: true}
	terminating := endpointSliceInfo{isTerminating: true}
	_, mock, nsc := setupDSRWeightTest(t, map[string]endpointSliceInfo{
		"172.20.1.1": terminatingServing,
		"172.20.1.2": terminating,
		"172.20.1.3": terminating,
		"172.20.2.1": terminatingServing,
		"172.20.2.2": terminating,
	})

	err := nsc.setupExternalIPServices(nsc.getServiceMap(), nsc.endpointsMap, make(map[string][]string))
	require.NoError(t, err)

	assert.Equal(t, map[string]int{
		"172.20.1.1": 1,
		"172.20.1.2": 0,
		"172.20.1.3": 0,
		"172.20.2.1": 1,
		"172.20.2.2": 0,
	}, dsrDestinationWeights(mock))
}

func TestDSR_ContainerNotFoundKeepsEndpointAtWeightZero(t *testing.T) {
	_, mock, nsc := setupDSRWeightTest(t, nil)
	useContainerdForLocalPods(t, nsc)
	mock.getContainerPidWithCRIFunc = func(_ string, containerID string) (int, error) {
		if containerID == "endpoint-pod-1" {
			return 0, status.Error(codes.NotFound, "an error occurred when try to find container")
		}
		return 12345, nil
	}

	active := make(map[string][]string)
	err := nsc.setupExternalIPServices(nsc.getServiceMap(), nsc.endpointsMap, active)
	require.NoError(t, err)

	assert.Equal(t, map[string]int{
		"172.20.1.1": 1,
		"172.20.1.2": 0,
		"172.20.1.3": 1,
		"172.20.2.1": 1,
		"172.20.2.2": 1,
	}, dsrDestinationWeights(mock))
	assert.ElementsMatch(t, endpointIDs("172.20.1.1", "172.20.1.2", "172.20.1.3", "172.20.2.1", "172.20.2.2"),
		active[dsrServiceKey(t, nsc)])
}

func TestDSR_EndpointSetupErrorLeavesItsDestinationAndSetsUpTheOthers(t *testing.T) {
	_, mock, nsc := setupDSRWeightTest(t, nil)
	useContainerdForLocalPods(t, nsc)
	mock.getContainerPidWithCRIFunc = func(_ string, containerID string) (int, error) {
		if containerID == "endpoint-pod-0" {
			return 0, errors.New("context deadline exceeded")
		}
		return 12345, nil
	}

	active := make(map[string][]string)
	err := nsc.setupExternalIPServices(nsc.getServiceMap(), nsc.endpointsMap, active)
	require.Error(t, err)

	// the failing endpoint's destination isn't touched, the others are set up
	weights := dsrDestinationWeights(mock)
	assert.NotContains(t, weights, "172.20.1.1")
	assert.Equal(t, map[string]int{"172.20.1.2": 1, "172.20.1.3": 1, "172.20.2.1": 1, "172.20.2.2": 1}, weights)

	// but it stays active, so that cleanupStaleIPVSConfig doesn't delete it
	assert.ElementsMatch(t, endpointIDs("172.20.1.1", "172.20.1.2", "172.20.1.3", "172.20.2.1", "172.20.2.2"),
		active[dsrServiceKey(t, nsc)])
}

func TestDSR_ServiceSetupErrorKeepsTheServiceAndItsEndpoints(t *testing.T) {
	ipvsState, mock, nsc := setupDSRWeightTest(t, nil)

	// destinations the service already has in IPVS, including one whose endpoint left the EndpointSlice
	existing := []*ipvs.Destination{
		{Address: net.ParseIP("172.20.1.1"), Port: 80},
		{Address: net.ParseIP("172.20.9.9"), Port: 80},
	}
	mock.ipvsGetDestinationsFunc = func(ipvsSvc *ipvs.Service) ([]*ipvs.Destination, error) {
		if ipvsSvc.FWMark != 0 {
			return existing, nil
		}
		return []*ipvs.Destination{}, nil
	}
	mock.ipvsDelDestinationFunc = func(*ipvs.Service, *ipvs.Destination) error { return nil }

	savedRoute := routeVIPTrafficToDirector
	t.Cleanup(func() { routeVIPTrafficToDirector = savedRoute })
	routeVIPTrafficToDirector = func(uint32, v1core.IPFamily) error {
		return netlink.ErrDumpInterrupted
	}

	active := make(map[string][]string)
	err := nsc.setupExternalIPServices(nsc.getServiceMap(), nsc.endpointsMap, active)
	require.Error(t, err)

	key := dsrServiceKey(t, nsc)
	assert.ElementsMatch(t, endpointIDs("172.20.1.1", "172.20.1.2", "172.20.1.3", "172.20.2.1", "172.20.2.2"),
		active[key])
	assert.Empty(t, dsrDestinationWeights(mock), "no destination is changed after the failure")

	// cleanup leaves the FWMark service in place and removes only the destination whose endpoint is gone
	require.NoError(t, nsc.cleanupStaleIPVSConfig(active))
	for _, call := range mock.ipvsDelServiceCalls() {
		assert.Zero(t, call.IpvsSvc.FWMark, "the FWMark service must not be deleted")
	}
	var deleted []string
	for _, call := range mock.ipvsDelDestinationCalls() {
		deleted = append(deleted, call.IpvsDst.Address.String())
	}
	assert.Equal(t, []string{"172.20.9.9"}, deleted)
	hasFWMarkService := false
	for _, svc := range ipvsState.services {
		hasFWMarkService = hasFWMarkService || svc.FWMark != 0
	}
	assert.True(t, hasFWMarkService)
}

func TestDSR_FailureBeforeTheFWMarkServiceIsSetUpKeepsTheExistingOne(t *testing.T) {
	ipvsState, mock, nsc := setupDSRWeightTest(t, nil)
	fwMark, err := strconv.ParseUint(dsrServiceKey(t, nsc), 10, 32)
	require.NoError(t, err)
	// the FWMark service exists from an earlier sync
	ipvsState.services = append(ipvsState.services, &ipvs.Service{FWMark: uint32(fwMark)})
	mock.ipvsDelDestinationFunc = func(*ipvs.Service, *ipvs.Destination) error { return nil }

	// the pod list (a live API call) fails in this sync
	nsc.client.(*fake.Clientset).PrependReactor("list", "pods",
		func(clienttesting.Action) (bool, runtime.Object, error) {
			return true, nil, errors.New("apiserver unavailable")
		})

	active := make(map[string][]string)
	err = nsc.setupExternalIPServices(nsc.getServiceMap(), nsc.endpointsMap, active)
	require.Error(t, err)
	assert.Empty(t, mock.ipvsAddFWMarkServiceCalls())
	assert.ElementsMatch(t, endpointIDs("172.20.1.1", "172.20.1.2", "172.20.1.3", "172.20.2.1", "172.20.2.2"),
		active[dsrServiceKey(t, nsc)])

	require.NoError(t, nsc.cleanupStaleIPVSConfig(active))
	for _, call := range mock.ipvsDelServiceCalls() {
		assert.Zero(t, call.IpvsSvc.FWMark, "the FWMark service must not be deleted")
	}
}

func TestDSR_LocalPolicyKeepsTheServiceWhenNoLocalEndpointIsReady(t *testing.T) {
	intPolicyCluster := v1core.ServiceInternalTrafficPolicyCluster
	service := createDSRService("dsr-svc", "default", "10.100.1.1", dsrWeightExternalIP, 8080,
		&intPolicyCluster, v1core.ServiceExternalTrafficPolicyLocal)
	_, mock, nsc := setupTestControllerWithEndpoints(t, service, []string{"172.20.1.1"}, []string{"172.20.2.1"})
	for i := range nsc.endpointsMap[dsrWeightSvcID] {
		ep := &nsc.endpointsMap[dsrWeightSvcID][i]
		if ep.isLocal {
			ep.isReady, ep.isServing = false, false
		}
	}

	active := make(map[string][]string)
	err := nsc.setupExternalIPServices(nsc.getServiceMap(), nsc.endpointsMap, active)
	require.NoError(t, err)

	assert.Equal(t, map[string]int{"172.20.1.1": 0}, dsrDestinationWeights(mock))
	assert.ElementsMatch(t, endpointIDs("172.20.1.1"), active[dsrServiceKey(t, nsc)])
}

func TestDSR_ReadyButTerminatingEndpointGetsWeightZero(t *testing.T) {
	// publishNotReadyAddresses marks terminating endpoints as ready
	_, mock, nsc := setupDSRWeightTest(t, map[string]endpointSliceInfo{
		"172.20.2.2": {isReady: true, isServing: true, isTerminating: true},
	})

	err := nsc.setupExternalIPServices(nsc.getServiceMap(), nsc.endpointsMap, make(map[string][]string))
	require.NoError(t, err)

	assert.Equal(t, 0, dsrDestinationWeights(mock)["172.20.2.2"])
	assert.Equal(t, 1, dsrDestinationWeights(mock)["172.20.2.1"])
}

func TestEligibleDSREndpoints_DuplicateEndpointKeepsTheBestConditions(t *testing.T) {
	cluster := v1core.ServiceExternalTrafficPolicyCluster
	svc := &serviceInfo{name: "svc", scheduler: IpvsMaglevHashing, extTrafficPolicy: &cluster}
	endpoints := []endpointSliceInfo{
		{ip: "10.0.0.1", port: 80},
		{ip: "10.0.0.2", port: 80, isReady: true, isServing: true},
		{ip: "10.0.0.1", port: 80, isReady: true, isServing: true},
		{ip: "10.0.0.2", port: 80, isServing: true, isTerminating: true},
	}

	eligible := eligibleDSREndpoints(endpoints, svc, v1core.IPv4Protocol, net.ParseIP(dsrWeightExternalIP))

	require.Len(t, eligible, 2)
	for _, ep := range eligible {
		assert.True(t, isReadyForNewConnections(ep), "endpoint %s", ep.ip)
	}
}

func TestBuildEndpointSliceInfo_KeepsEndpointConditions(t *testing.T) {
	es := newTestEndpointSlice("a", "svc", true, []string{"http"}, "10.1.0.1", "10.1.0.2", "10.1.0.3")
	es.Endpoints[1].Conditions = discoveryv1.EndpointConditions{Ready: new(false), Serving: new(false)}
	es.Endpoints[2].Conditions = discoveryv1.EndpointConditions{Ready: new(false), Serving: new(true),
		Terminating: new(true)}

	got := newTestNSCWithEndpointSlices(t, es).buildEndpointSliceInfo()["default/svc/http"]

	require.Len(t, got, 3)
	conditions := make(map[string][3]bool)
	for _, ep := range got {
		conditions[ep.ip] = [3]bool{ep.isReady, ep.isServing, ep.isTerminating}
	}
	assert.Equal(t, [3]bool{true, false, false}, conditions["10.1.0.1"])
	assert.Equal(t, [3]bool{false, false, false}, conditions["10.1.0.2"])
	assert.Equal(t, [3]bool{false, true, true}, conditions["10.1.0.3"])
}

func TestDSR_ServiceWithoutEndpointsIsNotDeleted(t *testing.T) {
	_, _, nsc := setupDSRWeightTest(t, nil)
	nsc.endpointsMap = endpointSliceInfoMap{}

	active := make(map[string][]string)
	err := nsc.setupExternalIPServices(nsc.getServiceMap(), nsc.endpointsMap, active)
	require.NoError(t, err)

	ids, ok := active[dsrServiceKey(t, nsc)]
	assert.True(t, ok, "the FWMark service is active even without destinations")
	assert.Empty(t, ids)
}

func TestActiveEndpointsMap(t *testing.T) {
	endpoints := endpointSliceInfoMap{
		"default/a/http": {
			{ip: "10.0.0.1", isReady: true, isServing: true},
			{ip: "10.0.0.2", isServing: true, isTerminating: true},
			{ip: "10.0.0.3"},
			{ip: "10.0.0.4", isTerminating: true},
		},
		"default/b/http": {
			{ip: "10.0.1.1"},
		},
	}

	active := activeEndpointsMap(endpoints)

	assert.Len(t, active, 1, "a service without active endpoints has no entry")
	var ips []string
	for _, ep := range active["default/a/http"] {
		ips = append(ips, ep.ip)
	}
	assert.Equal(t, []string{"10.0.0.1", "10.0.0.2"}, ips)
	assert.Len(t, endpoints["default/a/http"], 4, "the input map is not modified")
}
