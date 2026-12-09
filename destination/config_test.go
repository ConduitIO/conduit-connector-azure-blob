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
	"strings"
	"testing"

	"github.com/conduitio/conduit-objectstore/codes"
)

func TestClients_RefusesAmbientCredentials(t *testing.T) {
	_, _, err := clients(context.Background(), &Config{Container: "c", AccountName: "a"})
	if !codes.Is(err, codes.AmbientCredentialsUnsupported) || !strings.HasPrefix(err.Error(), "azure.config.ambient_credentials_unsupported") {
		t.Fatalf("err = %v", err)
	}
	if _, _, err := clients(context.Background(), &Config{Container: "c", AccountName: "a", AccountKey: "a2V5", Endpoint: "http://127.0.0.1:1/a"}); err != nil {
		t.Fatalf("an account key is explicit: %v", err)
	}
	if _, _, err := clients(context.Background(), &Config{Container: "c", AccountName: "a", SASToken: "sv=1&sig=x", Endpoint: "http://127.0.0.1:1/a"}); err != nil {
		t.Fatalf("a SAS token is explicit: %v", err)
	}
}

func TestAuthMethodIsExactlyOne(t *testing.T) {
	c := &Config{AccountName: "a", AccountKey: "k", SASToken: "s"}
	if _, err := c.authMethod(); !codes.Is(err, codeMultipleAuth) {
		t.Fatalf("two methods must be refused: %v", err)
	}
	for name, tc := range map[string]struct {
		c  Config
		ok bool
	}{
		"none":              {Config{}, true}, // refused later, at Open, by clients
		"key without name":  {Config{AccountKey: "k"}, false},
		"key":               {Config{AccountName: "a", AccountKey: "k"}, true},
		"sas without name":  {Config{SASToken: "s"}, false},
		"connection string": {Config{ConnectionString: "UseDevelopmentStorage=true"}, true},
		"entra partial":     {Config{AccountName: "a", TenantID: "t", ClientID: "c"}, false},
		"entra":             {Config{AccountName: "a", TenantID: "t", ClientID: "c", ClientSecret: "s"}, true},
	} {
		t.Run(name, func(t *testing.T) {
			if err := tc.c.validateAuth(); (err == nil) != tc.ok {
				t.Fatalf("err = %v", err)
			}
		})
	}
}

func TestRedactErrRemovesEverySecret(t *testing.T) {
	cfg := &Config{AccountKey: "KEY1", SASToken: "SAS2", ConnectionString: "CS3", ClientSecret: "SEC4"}
	err := redactErr(context.DeadlineExceeded, cfg)
	if strings.Contains(err.Error(), "KEY1") {
		t.Fatal("unexpected")
	}
	err = redactErr(stringError("failed KEY1 SAS2 CS3 SEC4"), cfg)
	for _, s := range []string{"KEY1", "SAS2", "CS3", "SEC4"} {
		if strings.Contains(err.Error(), s) {
			t.Fatalf("%s leaked: %v", s, err)
		}
	}
}

type stringError string

func (e stringError) Error() string { return string(e) }

func TestConfigValidate(t *testing.T) {
	base := func() Config {
		return Config{Container: "c", Format: "json", Partitioner: "none", PartitionerTimezone: "UTC", PartitionerTimestampExtractor: "record", ParquetLayout: "opencdc",
			AccountName: "a", AccountKey: "k"}
	}
	for name, mut := range map[string]func(*Config){
		"typed needs parquet":            func(c *Config) { c.ParquetLayout = "typed" },
		"prefix slash":                   func(c *Config) { c.Prefix = "a/" },
		"create and expected pin":        func(c *Config) { c.StoreCreatePin, c.StoreExpectedPin = true, "x.y" },
		"endpoint user info":             func(c *Config) { c.Endpoint = "http://u:p@h/" },
		"max bytes above 200 MiB":        func(c *Config) { c.FileMaxBytes = 201 << 20 },
		"two auth methods":               func(c *Config) { c.SASToken = "s" },
		"assume flat needs endpoint":     func(c *Config) { c.StoreAssumeFlatNamespace = true },
		"connection string with account": func(c *Config) { c.AccountKey = ""; c.ConnectionString = "UseDevelopmentStorage=true" },
	} {
		t.Run(name, func(t *testing.T) {
			c := base()
			mut(&c)
			if err := c.Validate(context.Background()); err == nil {
				t.Fatal("must be refused")
			}
		})
	}
	c := base()
	if err := c.Validate(context.Background()); err != nil {
		t.Fatalf("a valid configuration is refused: %v", err)
	}
}

func TestValidationErrorsCarryStableCodes(t *testing.T) {
	base := Config{Container: "c", Format: "json", Partitioner: "none", PartitionerTimezone: "UTC", PartitionerTimestampExtractor: "record", ParquetLayout: "opencdc", AccountName: "a", AccountKey: "k"}
	for name, tc := range map[string]struct {
		mut  func(*Config)
		code codes.Code
	}{
		"typed needs parquet": {func(c *Config) { c.ParquetLayout = "typed" }, codeInvalidFormat},
		"prefix":              {func(c *Config) { c.Prefix = "a/" }, codeInvalidPrefix},
		"pin settings":        {func(c *Config) { c.StoreCreatePin, c.StoreExpectedPin = true, "x.y" }, codePinSettings},
		"endpoint":            {func(c *Config) { c.Endpoint = "ftp://h" }, codeInvalidEndpoint},
		"endpoint user":       {func(c *Config) { c.Endpoint = "http://u:p@h/" }, codeInvalidEndpoint},
		"file limit":          {func(c *Config) { c.FileMaxRecords = -1 }, codeInvalidFileLimit},
		"two methods":         {func(c *Config) { c.SASToken = "s" }, codeMultipleAuth},
		"key without name":    {func(c *Config) { c.AccountName = "" }, codeAuthMissingField},
		"assume flat":         {func(c *Config) { c.StoreAssumeFlatNamespace = true }, codeAssumeFlat},
		"connection string":   {func(c *Config) { c.AccountKey, c.ConnectionString = "", "UseDevelopmentStorage=true" }, codeEndpointIgnored},
	} {
		t.Run(name, func(t *testing.T) {
			c := base
			tc.mut(&c)
			err := c.Validate(context.Background())
			if !codes.Is(err, tc.code) || !strings.HasPrefix(err.Error(), "azure.config.") {
				t.Fatalf("err = %v, want azure.config.%s", err, tc.code)
			}
			if strings.Contains(err.Error(), "credentialsJSON") {
				t.Fatalf("the message names a GCS setting: %v", err)
			}
		})
	}
}
