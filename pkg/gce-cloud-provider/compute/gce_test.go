/*
Copyright 2023 The Kubernetes Authors.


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

package gcecloudprovider

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"

	"cloud.google.com/go/compute/metadata"
	"golang.org/x/oauth2"

	"google.golang.org/api/compute/v1"
	"google.golang.org/api/googleapi"
)

type mockTokenSource struct{}

func (*mockTokenSource) Token() (*oauth2.Token, error) {
	return &oauth2.Token{
		AccessToken:  "access",
		TokenType:    "Bearer",
		RefreshToken: "refresh",
		Expiry:       time.Now().Add(1 * time.Hour),
	}, nil
}
func TestIsGCEError(t *testing.T) {
	testCases := []struct {
		name          string
		inputErr      error
		reason        string
		expIsGCEError bool
	}{
		{
			name:          "Not googleapi.Error",
			inputErr:      errors.New("I am not a googleapi.Error"),
			reason:        "notFound",
			expIsGCEError: false,
		},
		{
			name: "googleapi.Error not found error",
			inputErr: &googleapi.Error{
				Code: http.StatusNotFound,
				Errors: []googleapi.ErrorItem{
					{
						Reason: "notFound",
					},
				},
				Message: "Not found",
			},
			reason:        "notFound",
			expIsGCEError: true,
		},
		{
			name: "wrapped googleapi.Error",
			inputErr: fmt.Errorf("encountered not found: %w", &googleapi.Error{
				Code: http.StatusNotFound,
				Errors: []googleapi.ErrorItem{
					{
						Reason: "notFound",
					},
				},
				Message: "Not found",
			},
			),
			reason:        "notFound",
			expIsGCEError: true,
		},
		{
			name:          "nil error",
			inputErr:      nil,
			reason:        "notFound",
			expIsGCEError: false,
		},
	}

	for _, tc := range testCases {
		t.Logf("Running test: %v", tc.name)
		isGCEError := IsGCEError(tc.inputErr, tc.reason)
		if tc.expIsGCEError != isGCEError {
			t.Fatalf("Got isGCEError '%t', expected '%t'", isGCEError, tc.expIsGCEError)
		}
	}
}

func TestErrorIsGCPViolationRegex(t *testing.T) {
	testCases := []struct {
		name           string
		inputErr       error
		expectedResult bool
	}{
		{
			name:           "is gcp org violation error, error code 400",
			inputErr:       errors.New("Failed to scale up: googleapi: Error 400: 'us-central1' violates constraint '`constraints/gcp.resourceLocations`' on the resource 'projects/test-project/locations/us-central1/clusters/test-cluster/nodePools/test-node-pool'"),
			expectedResult: true,
		},
		{
			name:           "is gcp org violation error, error code 412",
			inputErr:       errors.New("createSnapshot for content [snapcontent-xyz]: error occurred in createSnapshotWrapper: failed to take snapshot of the volume projects/test-project/regions/europe-west3/disks/pvc-test: \"rpc error: code = Internal desc = Failed to create snapshot: googleapi: Error 412: Location EU violates constraint constraints/gcp.resourceLocations on the resource projects/test-project/global/snapshots/snapshot-xyz., conditionNotMet\""),
			expectedResult: true,
		},
		{
			name:           "is not gcp org violation, error doesn't match",
			inputErr:       errors.New("createSnapshot for content [snapcontent-xyz]: error occurred in createSnapshotWrapper: failed to take snapshot of the volume projects/test-project/regions/europe-west3/disks/pvc-test: \"rpc error: code = Internal desc = Failed to create snapshot: googleapi: Error 500: Location EU violates constraint constraints/gcp.resourceLocations on the resource projects/test-project/global/snapshots/snapshot-xyz., conditionNotMet\""),
			expectedResult: false,
		},
		{
			name:           "is not gcp org violation error",
			inputErr:       errors.New("Some incorrect error message"),
			expectedResult: false,
		},
	}

	for _, tc := range testCases {
		t.Logf("Running test: %v", tc.name)
		result := IsGCPOrgViolationError(tc.inputErr)
		if tc.expectedResult != result {
			t.Fatalf("Got '%t', expected '%t'", result, tc.expectedResult)
		}
	}
}

func TestErrorIsSnapshotExistsError(t *testing.T) {
	testCases := []struct {
		name           string
		inputErr       error
		expectedResult bool
	}{
		{
			name:           "is snapshot already exists error",
			inputErr:       errors.New("The resource projects/test-project/global/snapshots/snapshot-xyz already exists, alreadyExists"),
			expectedResult: true,
		},
		{
			name:           "is not snapshot already exists error",
			inputErr:       errors.New("Some incorrect error message"),
			expectedResult: false,
		},
	}

	for _, tc := range testCases {
		t.Logf("Running test: %v", tc.name)
		result := IsSnapshotAlreadyExistsError(tc.inputErr)
		if tc.expectedResult != result {
			t.Fatalf("Got '%t', expected '%t'", result, tc.expectedResult)
		}
	}
}

func TestGetComputeVersion(t *testing.T) {
	testCases := []struct {
		name               string
		computeEndpoint    *url.URL
		computeEnvironment Environment
		computeVersion     GCEAPIVersion
		expectedEndpoint   string
		expectError        bool
	}{

		{
			name:               "check for production environment",
			computeEndpoint:    convertStringToURL("https://compute.googleapis.com"),
			computeEnvironment: EnvironmentProduction,
			computeVersion:     GCEAPIVersionBeta,
			expectedEndpoint:   "https://compute.googleapis.com/compute/beta/",
			expectError:        false,
		},
		{
			name:               "check for staging environment",
			computeEndpoint:    convertStringToURL("https://compute.googleapis.com"),
			computeEnvironment: EnvironmentStaging,
			computeVersion:     GCEAPIVersionV1,
			expectedEndpoint:   "https://compute.googleapis.com/compute/staging_v1/",
			expectError:        false,
		},
		{
			name:               "check for random string as endpoint",
			computeEndpoint:    convertStringToURL(""),
			computeEnvironment: "prod",
			computeVersion:     "v1",
			expectedEndpoint:   "compute/v1/",
			expectError:        true,
		},
	}
	for _, tc := range testCases {
		ctx := context.Background()
		computeOpts, err := getComputeVersion(ctx, nil, &mockTokenSource{}, tc.computeEndpoint, tc.computeEnvironment, tc.computeVersion, 0, "")
		service, _ := compute.NewService(ctx, computeOpts...)
		gotEndpoint := service.BasePath
		if err != nil && !tc.expectError {
			t.Fatalf("Got error %v", err)
		}
		if gotEndpoint != tc.expectedEndpoint && !tc.expectError {
			t.Fatalf("expected endpoint %s, got endpoint %s", tc.expectedEndpoint, gotEndpoint)
		}
	}

}

func convertStringToURL(urlString string) *url.URL {
	parsedURL, err := url.ParseRequestURI(urlString)
	if err != nil {
		return nil
	}
	return parsedURL
}

type errorTokenSource struct{}

func (*errorTokenSource) Token() (*oauth2.Token, error) {
	return nil, errors.New("auth failed transient error")
}

func TestCreateCloudService(t *testing.T) {
	testCases := []struct {
		name                 string
		tokenSource          oauth2.TokenSource
		failCloseOnAuthError bool
		expectError          bool
	}{
		{
			name:                 "failClose=false, auth fails -> Success (legacy behavior, proceed with nil options)",
			tokenSource:          &errorTokenSource{},
			failCloseOnAuthError: false,
			expectError:          false,
		},
		{
			name:                 "failClose=true, auth fails -> Error (fail-close behavior)",
			tokenSource:          &errorTokenSource{},
			failCloseOnAuthError: true,
			expectError:          true,
		},
		{
			name:                 "failClose=true, auth succeeds -> Success",
			tokenSource:          &mockTokenSource{},
			failCloseOnAuthError: true,
			expectError:          false,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			// We use dummy values for other parameters as they are not critical for auth failure testing
			_, err := createCloudService(ctx, "test-version", nil, tc.tokenSource, nil, EnvironmentProduction, tc.failCloseOnAuthError, 1*time.Nanosecond, "")
			if tc.expectError && err == nil {
				t.Fatalf("Expected error, but got nil")
			}
			if !tc.expectError && err != nil {
				t.Fatalf("Expected no error, but got: %v", err)
			}
		})
	}
}

func TestNewOauthClient_TransportConfig(t *testing.T) {
	ctx := context.Background()
	client, err := newOauthClient(ctx, &mockTokenSource{}, 5*time.Second)
	if err != nil {
		t.Fatalf("unexpected error creating oauth client: %v", err)
	}
	if client == nil {
		t.Fatalf("expected non-nil client")
	}

	oauth2Transport, ok := client.Transport.(*oauth2.Transport)
	if !ok {
		t.Fatalf("expected client.Transport to be *oauth2.Transport, got %T", client.Transport)
	}

	baseTransport, ok := oauth2Transport.Base.(*http.Transport)
	if !ok {
		t.Fatalf("expected oauth2Transport.Base to be *http.Transport, got %T", oauth2Transport.Base)
	}

	if baseTransport.ResponseHeaderTimeout != 60*time.Second {
		t.Errorf("expected ResponseHeaderTimeout to be 60s, got %v", baseTransport.ResponseHeaderTimeout)
	}
	if !baseTransport.ForceAttemptHTTP2 {
		t.Errorf("expected ForceAttemptHTTP2 to be true, got %v", baseTransport.ForceAttemptHTTP2)
	}
	if baseTransport.MaxIdleConns != 100 {
		t.Errorf("expected MaxIdleConns to be 100, got %v", baseTransport.MaxIdleConns)
	}
	if baseTransport.MaxIdleConnsPerHost != 100 {
		t.Errorf("expected MaxIdleConnsPerHost to be 100, got %v", baseTransport.MaxIdleConnsPerHost)
	}
	if baseTransport.IdleConnTimeout != 90*time.Second {
		t.Errorf("expected IdleConnTimeout to be 90s, got %v", baseTransport.IdleConnTimeout)
	}
	if baseTransport.TLSHandshakeTimeout != 10*time.Second {
		t.Errorf("expected TLSHandshakeTimeout to be 10s, got %v", baseTransport.TLSHandshakeTimeout)
	}
	if baseTransport.ExpectContinueTimeout != 1*time.Second {
		t.Errorf("expected ExpectContinueTimeout to be 1s, got %v", baseTransport.ExpectContinueTimeout)
	}
	if baseTransport.DialContext == nil {
		t.Errorf("expected DialContext to be non-nil")
	}

	client2, err := newOauthClient(ctx, &mockTokenSource{}, 5*time.Second)
	if err != nil {
		t.Fatalf("second newOauthClient error: %v", err)
	}
	if client2.Transport.(*oauth2.Transport).Base != baseTransport {
		t.Errorf("expected newOauthClient instances to share defaultBaseTransport")
	}
}

func TestGetComputeVersionDoesNotMutateEndpoint(t *testing.T) {
	ctx := context.Background()
	sharedEndpoint := &url.URL{
		Scheme:  "https",
		Host:    "compute.googleapis.com",
		Path:    "/orig/path",
		RawPath: "/orig%2Fpath",
	}

	for _, tc := range []struct {
		version GCEAPIVersion
		want    string
	}{
		{GCEAPIVersionV1, "https://compute.googleapis.com/compute/v1/"},
		{GCEAPIVersionBeta, "https://compute.googleapis.com/compute/beta/"},
		{GCEAPIVersionAlpha, "https://compute.googleapis.com/compute/alpha/"},
	} {
		opts, err := getComputeVersion(ctx, nil, &mockTokenSource{}, sharedEndpoint, EnvironmentProduction, tc.version, 0, "")
		if err != nil {
			t.Fatalf("getComputeVersion(%s) error: %v", tc.version, err)
		}
		if sharedEndpoint.Path != "/orig/path" || sharedEndpoint.RawPath != "/orig%2Fpath" {
			t.Fatalf("getComputeVersion(%s) mutated caller endpoint to Path=%q RawPath=%q", tc.version, sharedEndpoint.Path, sharedEndpoint.RawPath)
		}
		svc, err := compute.NewService(ctx, opts...)
		if err != nil {
			t.Fatalf("compute.NewService(%s) error: %v", tc.version, err)
		}
		if svc.BasePath != tc.want {
			t.Errorf("version %s BasePath = %q; want %q", tc.version, svc.BasePath, tc.want)
		}
	}
}

func TestReadProjectAndZone(t *testing.T) {
	dir := t.TempDir()
	gceConf := filepath.Join(dir, "gce.conf")
	if err := os.WriteFile(gceConf, []byte("[global]\nproject-id = test-host-proj\nzone = us-central1-a\n"), 0o600); err != nil {
		t.Fatalf("WriteFile gce.conf: %v", err)
	}
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("rsa.GenerateKey: %v", err)
	}
	der, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatalf("MarshalPKCS8PrivateKey: %v", err)
	}
	pemBytes := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der})
	credsFile := filepath.Join(dir, "creds.json")
	credsBytes, err := json.Marshal(map[string]string{
		"type":            "service_account",
		"client_email":    "test@test-host-proj.iam.gserviceaccount.com",
		"private_key":     string(pemBytes),
		"token_uri":       "https://oauth2.example.universe/token",
		"universe_domain": "example.universe",
	})
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}
	if err := os.WriteFile(credsFile, credsBytes, 0o600); err != nil {
		t.Fatalf("WriteFile creds.json: %v", err)
	}
	t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", credsFile)

	proj, projNum, z, ud, err := ReadProjectAndZone(context.Background(), gceConf)
	if err != nil {
		t.Fatalf("ReadProjectAndZone error: %v", err)
	}
	if proj != "test-host-proj" || projNum != 0 || z != "us-central1-a" || ud != "example.universe" {
		t.Fatalf("ReadProjectAndZone = (%q, %d, %q, %q); want (test-host-proj, 0, us-central1-a, example.universe)", proj, projNum, z, ud)
	}
}

func withStubMetadata(
	t *testing.T,
	onGCE func(context.Context) bool,
	get func(context.Context, string) (string, error),
	projID func(context.Context) (string, error),
	projNum func(context.Context) (string, error),
	zoneFn func(context.Context) (string, error),
) {
	t.Helper()
	origOnGCE, origGet, origProjID, origProjNum, origZone :=
		metadataOnGCE, metadataGet, metadataProjectID, metadataNumericProjectID, metadataZone
	if onGCE != nil {
		metadataOnGCE = onGCE
	}
	if get != nil {
		metadataGet = get
	}
	if projID != nil {
		metadataProjectID = projID
	}
	if projNum != nil {
		metadataNumericProjectID = projNum
	}
	if zoneFn != nil {
		metadataZone = zoneFn
	}
	t.Cleanup(func() {
		metadataOnGCE = origOnGCE
		metadataGet = origGet
		metadataProjectID = origProjID
		metadataNumericProjectID = origProjNum
		metadataZone = origZone
	})
}

func TestReadProjectAndZoneMetadataAndErrors(t *testing.T) {
	dir := t.TempDir()
	// Use alt token URL so resolveUniverseDomain exercises metadata lookup directly.
	gceConf := filepath.Join(dir, "gce.conf")
	if err := os.WriteFile(gceConf, []byte("[global]\ntoken-url = https://alt.example/token\nproject-id = host-proj\nzone = us-central1-a\n"), 0o600); err != nil {
		t.Fatalf("WriteFile gce.conf: %v", err)
	}

	t.Run("matching metadata project returns numeric project ID", func(t *testing.T) {
		withStubMetadata(t,
			func(context.Context) bool { return true },
			func(_ context.Context, suffix string) (string, error) {
				if suffix == "universe/universe-domain" {
					return "custom.universe\n", nil
				}
				return "", metadata.NotDefinedError(suffix)
			},
			func(context.Context) (string, error) { return "host-proj", nil },
			func(context.Context) (string, error) { return "999999", nil },
			nil,
		)
		proj, num, z, ud, err := ReadProjectAndZone(context.Background(), gceConf)
		if err != nil {
			t.Fatalf("ReadProjectAndZone error: %v", err)
		}
		if proj != "host-proj" || num != 999999 || z != "us-central1-a" || ud != "custom.universe" {
			t.Fatalf("got (%q, %d, %q, %q), want (host-proj, 999999, us-central1-a, custom.universe)", proj, num, z, ud)
		}
	})

	t.Run("mismatched config project does not return VM numeric project ID", func(t *testing.T) {
		withStubMetadata(t,
			func(context.Context) bool { return true },
			func(_ context.Context, suffix string) (string, error) { return "", metadata.NotDefinedError(suffix) },
			func(context.Context) (string, error) { return "different-vm-proj", nil },
			func(context.Context) (string, error) { return "777777", nil },
			nil,
		)
		proj, num, z, ud, err := ReadProjectAndZone(context.Background(), gceConf)
		if err != nil {
			t.Fatalf("ReadProjectAndZone error: %v", err)
		}
		if proj != "host-proj" || num != 0 || z != "us-central1-a" || ud != "" {
			t.Fatalf("got (%q, %d, %q, %q), want (host-proj, 0, us-central1-a, \"\")", proj, num, z, ud)
		}
	})

	t.Run("metadata universe-domain transient failure fails closed", func(t *testing.T) {
		withStubMetadata(t,
			func(context.Context) bool { return true },
			func(context.Context, string) (string, error) { return "", errors.New("metadata 503") },
			func(context.Context) (string, error) { return "host-proj", nil },
			func(context.Context) (string, error) { return "999999", nil },
			nil,
		)
		if _, _, _, _, err := ReadProjectAndZone(context.Background(), gceConf); err == nil {
			t.Fatal("expected error when universe-domain metadata fails with non-NotDefinedError")
		}
	})

	t.Run("cancelled context fails closed and propagates to metadata lookups", func(t *testing.T) {
		cancelled, cancel := context.WithCancel(context.Background())
		cancel()
		withStubMetadata(t,
			func(context.Context) bool { return false },
			nil,
			func(ctx context.Context) (string, error) { return "", ctx.Err() },
			nil,
			func(ctx context.Context) (string, error) { return "", ctx.Err() },
		)
		if _, _, _, _, err := ReadProjectAndZone(cancelled, gceConf); !errors.Is(err, context.Canceled) {
			t.Fatalf("ReadProjectAndZone(cancelled) err = %v, want context.Canceled", err)
		}
		if _, _, _, _, err := ReadProjectAndZone(cancelled, ""); !errors.Is(err, context.Canceled) {
			t.Fatalf("ReadProjectAndZone(cancelled, no config) err = %v, want context.Canceled", err)
		}
	})
}
