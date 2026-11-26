/*
Copyright 2018 The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at
    http://www.apache.org/licenses/LICENSE-2.0
Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package gceGCEDriver

import (
	"context"
	"math"
	"sync"
	"testing"
	"time"

	csi "github.com/container-storage-interface/spec/lib/go/csi"
	"k8s.io/apimachinery/pkg/util/wait"
	gce "sigs.k8s.io/gcp-compute-persistent-disk-csi-driver/pkg/gce-cloud-provider/compute"
)

func initGCEDriver(t *testing.T, cloudDisks []*gce.CloudDisk, args *GCEControllerServerArgs) *GCEDriver {
	fakeCloudProvider, err := gce.CreateFakeCloudProvider(project, zone, cloudDisks)
	if err != nil {
		t.Fatalf("Failed to create fake cloud provider: %v", err)
	}
	return initGCEDriverWithCloudProvider(t, fakeCloudProvider, args)
}

func initBlockingGCEDriver(t *testing.T, cloudDisks []*gce.CloudDisk, readyToExecute chan chan gce.Signal) *GCEDriver {
	fakeCloudProvider, err := gce.CreateFakeCloudProvider(project, zone, cloudDisks)
	if err != nil {
		t.Fatalf("Failed to create fake cloud provider: %v", err)
	}
	fakeBlockingBlockProvider := &gce.FakeBlockingCloudProvider{
		FakeCloudProvider: fakeCloudProvider,
		ReadyToExecute:    readyToExecute,
	}
	return initGCEDriverWithCloudProvider(t, fakeBlockingBlockProvider, &GCEControllerServerArgs{})
}

func controllerServerForTest(cloudProvider gce.GCECompute, args *GCEControllerServerArgs) *GCEControllerServer {
	gceDriver := GetGCEDriver()
	errorBackoffInitialDuration := 200 * time.Millisecond
	errorBackoffMaxDuration := 5 * time.Minute
	fallbackRequisiteZones := []string{}
	enableStoragePools := false
	enableDataCache := false
	multiZoneVolumeHandleConfig := MultiZoneVolumeHandleConfig{}
	listVolumesConfig := ListVolumesConfig{}
	provisionableDisksConfig := ProvisionableDisksConfig{
		SupportsIopsChange:       []string{"hyperdisk-balanced", "hyperdisk-extreme"},
		SupportsThroughputChange: []string{"hyperdisk-balanced", "hyperdisk-throughput", "hyperdisk-ml"},
	}
	cs := NewControllerServer(gceDriver, cloudProvider, errorBackoffInitialDuration, errorBackoffMaxDuration, fallbackRequisiteZones, enableStoragePools, enableDataCache, multiZoneVolumeHandleConfig, listVolumesConfig, provisionableDisksConfig, true /* enableHdHA */, args)
	// The production conversion poll waits at least 10s before its first check,
	// which alone would exceed the package timeout in test/run-unit.sh once a few
	// tests start a watcher.
	cs.conversionPollBackoffOverride = wait.Backoff{Duration: time.Millisecond, Factor: 1.0, Steps: math.MaxInt32}
	return cs
}

func initGCEDriverWithCloudProvider(t *testing.T, cloudProvider gce.GCECompute, args *GCEControllerServerArgs) *GCEDriver {
	vendorVersion := "test-vendor"
	gceDriver := GetGCEDriver()

	controllerServer := controllerServerForTest(cloudProvider, args)
	// As in main, the controller belongs to the driver it is set up with, so
	// that it sees the driver's name.
	controllerServer.Driver = gceDriver
	err := gceDriver.SetupGCEDriver(driver, vendorVersion, nil, nil, nil, controllerServer, nil)
	if err != nil {
		t.Fatalf("Failed to setup GCE Driver: %v", err)
	}
	return gceDriver
}

type recordingGRPCServer struct {
	mu     sync.Mutex
	events []string
}

func (r *recordingGRPCServer) record(ev string) {
	r.mu.Lock()
	r.events = append(r.events, ev)
	r.mu.Unlock()
}

func (r *recordingGRPCServer) Start(string, csi.IdentityServer, csi.ControllerServer, csi.NodeServer) {
}
func (r *recordingGRPCServer) Wait()      {}
func (r *recordingGRPCServer) Stop()      { r.record("stop") }
func (r *recordingGRPCServer) ForceStop() { r.record("force-stop") }

type stubOverrideControllerServer struct {
	csi.UnimplementedControllerServer
}

func (*stubOverrideControllerServer) ControllerGetCapabilities(context.Context, *csi.ControllerGetCapabilitiesRequest) (*csi.ControllerGetCapabilitiesResponse, error) {
	return &csi.ControllerGetCapabilitiesResponse{}, nil
}

func TestGCEDriverOverrideAndShutdownHook(t *testing.T) {
	cp, err := gce.CreateFakeCloudProvider("proj-a", "us-central1-a", nil)
	if err != nil {
		t.Fatalf("CreateFakeCloudProvider: %v", err)
	}
	cs := controllerServerForTest(cp, nil)
	if cs.volumeLocks == nil || cs.errorBackoff == nil || cs.snapshotTokens == nil {
		t.Fatalf("expected non-nil defaults when args is nil")
	}

	drv := GetGCEDriver()
	if drv.activeControllerServer() != nil {
		t.Fatalf("expected untyped nil controller before setup")
	}
	if err := drv.SetupGCEDriver(driver, "v-test", nil, nil, nil, cs, nil); err != nil {
		t.Fatalf("SetupGCEDriver: %v", err)
	}
	if len(drv.GetControllerServiceCapabilities()) == 0 {
		t.Fatalf("expected non-empty controller service capabilities")
	}
	if drv.activeControllerServer() != cs {
		t.Fatalf("expected default activeControllerServer to return cs")
	}

	override := &stubOverrideControllerServer{}
	drv.SetControllerServer(override)
	resp, err := drv.activeControllerServer().ControllerGetCapabilities(context.Background(), &csi.ControllerGetCapabilitiesRequest{})
	if err != nil || len(resp.GetCapabilities()) != 0 {
		t.Fatalf("expected override ControllerServer to serve capabilities, got (%v, %v)", resp, err)
	}

	rec := &recordingGRPCServer{}
	drv.SetShutdownHook(func() { rec.record("hook") })
	drv.shutdown(rec)
	if len(rec.events) != 2 || rec.events[0] != "stop" || rec.events[1] != "hook" {
		t.Fatalf("shutdown event order = %v, want [stop hook]", rec.events)
	}
}
