package durabletask

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	"github.com/microsoft/durabletask-go/api"
	"github.com/microsoft/durabletask-go/payload"
)

const (
	azureBlobAccountURLEnv  = "DURABLE_TEST_BLOB_ACCOUNT_URL"
	azureBlobAccessTokenEnv = "DURABLE_TEST_BLOB_ACCESS_TOKEN"
)

type bearerTokenCredential string

func (c bearerTokenCredential) GetToken(context.Context, policy.TokenRequestOptions) (azcore.AccessToken, error) {
	return azcore.AccessToken{Token: string(c), ExpiresOn: time.Now().Add(30 * time.Minute)}, nil
}

// Runs the payload transform against a real Azure Blob account using the
// upstream defaults, AccountURL and a bearer token. Set the account URL and a
// storage access token (for example from `az account get-access-token
// --resource https://storage.azure.com`) to enable it.
func TestLargePayloadRealAzureBlobStore(t *testing.T) {
	accountURL, token := os.Getenv(azureBlobAccountURLEnv), os.Getenv(azureBlobAccessTokenEnv)
	if accountURL == "" || token == "" {
		t.Skipf("set %s and %s to run against Azure Blob", azureBlobAccountURLEnv, azureBlobAccessTokenEnv)
	}
	store, err := payload.NewAzureBlobStore(payload.AzureBlobStoreOptions{
		AccountURL: accountURL,
		Credential: bearerTokenCredential(token),
		Container:  fmt.Sprintf("payload-%d", time.Now().UnixNano()),
	})
	if err != nil {
		t.Fatal(err)
	}
	options, err := api.NormalizeLargePayloadOptions(&api.LargePayloadOptions{Store: store, Resolver: store})
	if err != nil {
		t.Fatal(err)
	}
	const threshold, maxPayload = 256 * 1024, 10 * 1024 * 1024
	if options.ThresholdBytes != threshold || options.MaxPayloadBytes != maxPayload {
		t.Fatalf("defaults threshold=%d cap=%d", options.ThresholdBytes, options.MaxPayloadBytes)
	}

	for _, size := range []int{threshold - 1, threshold, threshold + 1, maxPayload} {
		t.Run(fmt.Sprintf("%d-bytes", size), func(t *testing.T) {
			value := strings.Repeat("x", size)
			stored, err := transformPayload(t.Context(), options, value, true)
			if err != nil {
				t.Fatal(err)
			}
			wantOffload := size >= threshold
			if api.IsLargePayloadReference(stored) != wantOffload {
				t.Fatalf("offloaded=%t, want %t", api.IsLargePayloadReference(stored), wantOffload)
			}
			wire := stored
			if wantOffload {
				if wire, err = wrapPayloadReference(stored, store); err != nil {
					t.Fatal(err)
				}
			}
			received, err := unwrapPayloadReference(wire, store, true)
			if err != nil {
				t.Fatal(err)
			}
			got, err := transformPayload(t.Context(), options, received, false)
			if err != nil || got != value {
				t.Fatalf("roundtrip equal=%t error=%v", got == value, err)
			}
		})
	}

	if _, err := transformPayload(t.Context(), options, strings.Repeat("x", maxPayload+1), true); !errors.Is(err, api.ErrLargePayloadTooLarge) {
		t.Fatalf("over cap error = %v", err)
	}
}
