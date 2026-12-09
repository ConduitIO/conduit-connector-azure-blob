// Copyright © 2026 Meroxa, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package destination

import (
	"context"
	"os"
	"strings"

	"github.com/Azure/azure-sdk-for-go/sdk/azidentity"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/container"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/service"
	"github.com/conduitio/conduit-objectstore/azurestore"
	"github.com/conduitio/conduit-objectstore/codes"
)

const codeClientError codes.Code = "client_error"

// clients builds the container and service clients from the configuration
// alone. It never uses DefaultAzureCredential, a managed identity, a workload
// identity or the Azure CLI chain: all of them are ambient, so a pipeline
// author would act as the Conduit host.
func clients(ctx context.Context, cfg *Config) (*container.Client, *service.Client, error) {
	_ = ctx
	method, err := cfg.authMethod()
	if err != nil {
		return nil, nil, err
	}
	// guard: refuse-ambient-credentials tests=^TestClients_RefusesAmbientCredentials$
	if method == "" {
		return nil, nil, codes.NewConfig(Family, codes.AmbientCredentialsUnsupported,
			"no credentials are set. The connector uses explicit credentials only: it does not use managed identity, workload identity or the Azure CLI. "+
				"Set one of accountKey, sasToken, connectionString, or tenantId with clientId and clientSecret")
	}
	base := strings.TrimRight(cfg.Endpoint, "/")
	if base == "" && cfg.AccountName != "" {
		base = "https://" + cfg.AccountName + ".blob.core.windows.net"
	}
	switch method {
	case "connectionString":
		cc, err := container.NewClientFromConnectionString(cfg.ConnectionString, cfg.Container, nil)
		if err != nil {
			return nil, nil, redactErr(err, cfg)
		}
		sc, err := service.NewClientFromConnectionString(cfg.ConnectionString, nil)
		if err != nil {
			return nil, nil, redactErr(err, cfg)
		}
		return cc, sc, nil
	case methodAccountKey:
		cred, err := container.NewSharedKeyCredential(cfg.AccountName, cfg.AccountKey)
		if err != nil {
			return nil, nil, redactErr(err, cfg)
		}
		cc, err := container.NewClientWithSharedKeyCredential(base+"/"+cfg.Container, cred, nil)
		if err != nil {
			return nil, nil, redactErr(err, cfg)
		}
		sc, err := service.NewClientWithSharedKeyCredential(base, cred, nil)
		if err != nil {
			return nil, nil, redactErr(err, cfg)
		}
		return cc, sc, nil
	case "sasToken":
		sas := "?" + strings.TrimPrefix(cfg.SASToken, "?")
		cc, err := container.NewClientWithNoCredential(base+"/"+cfg.Container+sas, nil)
		if err != nil {
			return nil, nil, redactErr(err, cfg)
		}
		sc, err := service.NewClientWithNoCredential(base+sas, nil)
		if err != nil {
			return nil, nil, redactErr(err, cfg)
		}
		return cc, sc, nil
	default: // entra
		// AZURE_AUTHORITY_HOST redirects token acquisition to a host named by the
		// environment: ambient, refused like the Google emulator host.
		if v := os.Getenv("AZURE_AUTHORITY_HOST"); v != "" {
			return nil, nil, codes.NewConfig(Family, codes.AmbientCredentialsUnsupported, "AZURE_AUTHORITY_HOST is set in the environment and would redirect token requests; unset it")
		}
		cred, err := azidentity.NewClientSecretCredential(cfg.TenantID, cfg.ClientID, cfg.ClientSecret, nil)
		if err != nil {
			return nil, nil, redactErr(err, cfg)
		}
		cc, err := container.NewClient(base+"/"+cfg.Container, cred, nil)
		if err != nil {
			return nil, nil, redactErr(err, cfg)
		}
		sc, err := service.NewClient(base, cred, nil)
		if err != nil {
			return nil, nil, redactErr(err, cfg)
		}
		return cc, sc, nil
	}
}

// redactErr removes every secret of the configuration from an SDK error, which
// can quote a URL or a connection string.
func redactErr(err error, cfg *Config) error {
	s := err.Error()
	for _, secret := range []string{cfg.AccountKey, cfg.SASToken, cfg.ConnectionString, cfg.ClientSecret} {
		if secret != "" {
			s = strings.ReplaceAll(s, secret, "[redacted]")
		}
	}
	return codes.NewConfig(Family, codeClientError, "azure client: %s", s)
}

// newStore builds the Azure store. With a shared key the store is built from
// the credential itself, so that the emulator gate of the Open checks reads the
// identity of the client that makes the requests; every other method has no
// such identity and can never use the emulator knob. HNS is refused at Open, so
// the key rules are the flat ones.
func newStore(ctx context.Context, cfg *Config) (*azurestore.Azure, error) {
	method, err := cfg.authMethod()
	if err != nil {
		return nil, err
	}
	if method == methodAccountKey {
		base := strings.TrimRight(cfg.Endpoint, "/")
		if base == "" {
			base = "https://" + cfg.AccountName + ".blob.core.windows.net"
		}
		st, err := azurestore.NewWithSharedKey(base+"/"+cfg.Container, base, cfg.AccountName, cfg.AccountKey, 0, false)
		if err != nil {
			return nil, redactErr(err, cfg)
		}
		return st, nil
	}
	cc, sc, err := clients(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return azurestore.New(cc, sc, 0, false)
}
