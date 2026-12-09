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
	"errors"
	"fmt"
	"net/url"
	"strings"
	"time"

	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/conduitio/conduit-objectstore/azurestore"
	"github.com/conduitio/conduit-objectstore/codes"
	"github.com/conduitio/conduit-objectstore/format"
	"github.com/conduitio/conduit-objectstore/partitioner"
)

// Family names the connector in error codes: "azure.destination.key_exists".
const Family = "azure"

// Config is the destination configuration.
type Config struct {
	sdk.DefaultDestinationMiddleware

	// The blob container. It must exist: the connector never creates it.
	Container string `json:"container" validate:"required"`
	// Key prefix of every blob, without leading or trailing slash.
	Prefix string `json:"prefix"`
	// The storage account name. Required with accountKey, sasToken, or the
	// Entra settings; the endpoint is https://<accountName>.blob.core.windows.net
	// unless endpoint is set.
	AccountName string `json:"accountName"`
	// The storage account key (shared key authentication).
	AccountKey string `json:"accountKey"`
	// A SAS token (with or without the leading ?). It needs the permissions to
	// create blobs, read their properties, and read the container and service
	// properties for the checks at start; without the last two the connector
	// refuses to start unless allowUnprotectedBucket is set.
	SASToken string `json:"sasToken"`
	// A storage account connection string.
	ConnectionString string `json:"connectionString"`
	// Entra ID client secret authentication: tenantId, clientId and
	// clientSecret together. Managed identity, workload identity and the Azure
	// CLI credential chain are ambient and refused.
	TenantID     string `json:"tenantId"`
	ClientID     string `json:"clientId"`
	ClientSecret string `json:"clientSecret"`
	// The blob service URL, for Azurite or a private endpoint, for example
	// http://127.0.0.1:10000/devstoreaccount1. Default: https://<accountName>.blob.core.windows.net.
	Endpoint string `json:"endpoint"`

	// The object format: json (one OpenCDC-shaped JSON object per line),
	// bytearray (the payload bytes followed by format.bytearray.separator) or
	// parquet.
	Format format.Format `json:"format" validate:"required,inclusion=parquet|json|bytearray"`
	// Written after every record by format bytearray; \n, \r, \t and \\ are
	// resolved.
	BytearraySeparator string `json:"format.bytearray.separator" default:"\\n"`
	// File extension of bytearray objects.
	BytearrayExtension string `json:"format.bytearray.extension" default:".bin"`
	// Parquet layout: "opencdc" (operation, position, payload, key, metadata
	// as strings) or "typed" (the record's schema as typed columns plus the
	// _conduit_* row columns; every record needs a schema).
	ParquetLayout string `json:"format.parquet.layout" default:"opencdc" validate:"inclusion=opencdc|typed"`
	// Adds the _conduit_before struct column to the typed layout.
	ParquetIncludeBefore bool `json:"format.parquet.includeBefore"`
	// Compression: none or gzip for json and bytearray; none, gzip, snappy or
	// zstd for parquet. Empty is the format's default.
	Compression string `json:"compression"`

	// The directory layout under the prefix: none, default, field, time,
	// hourly or daily. See the S3 connector's documentation; the layouts are
	// the same.
	Partitioner                   string        `json:"partitioner" default:"none" validate:"inclusion=none|default|field|time|hourly|daily"`
	PartitionerFields             []string      `json:"partitioner.fields"`
	PartitionerPathFormat         string        `json:"partitioner.pathFormat"`
	PartitionerDuration           time.Duration `json:"partitioner.duration"`
	PartitionerTimezone           string        `json:"partitioner.timezone" default:"UTC"`
	PartitionerTimestampExtractor string        `json:"partitioner.timestampExtractor" default:"record" validate:"inclusion=record|recordField|wallclock"`
	PartitionerTimestampField     string        `json:"partitioner.timestampField"`

	// Rolls an object over at this many uncompressed bytes. 0 selects the
	// format's default (128 MiB parquet, 64 MiB otherwise). Refused above the
	// store's bound of 200 MiB (a single Put Blob).
	FileMaxBytes int64 `json:"file.maxBytes"`
	// Rolls an object over at this many records. 0 means no bound.
	FileMaxRecords int `json:"file.maxRecords"`

	// Run on a container without blob soft delete or an immutability policy, or whose
	// protection cannot be read. A delete or overwrite of acknowledged objects
	// is then not recoverable. Logs a warning on every start.
	AllowUnprotectedBucket bool `json:"allowUnprotectedBucket"`
	// The pin of the container this pipeline wrote to, "<uuid>.<etag>",
	// printed by the first run with store.createPin. A recreated container and a
	// copy-based restore fail Open when it does not match.
	StoreExpectedPin string `json:"store.expectedPin"`
	// First run only: create the pin object <prefix>/_conduit/pin (never
	// overwritten) and log the value to put in store.expectedPin.
	StoreCreatePin bool `json:"store.createPin"`
	// Run without a pin. A container that was deleted and recreated, or restored,
	// is then written to as if nothing happened. Logs a warning on every start.
	StoreAllowUnpinned bool `json:"store.allowUnpinned"`
}

// PartitionerConfig returns the partitioner settings.
func (c *Config) PartitionerConfig() partitioner.Config {
	return partitioner.Config{
		Family:             Family,
		Kind:               c.Partitioner,
		Fields:             c.PartitionerFields,
		PathFormat:         c.PartitionerPathFormat,
		Duration:           c.PartitionerDuration,
		Timezone:           c.PartitionerTimezone,
		TimestampExtractor: c.PartitionerTimestampExtractor,
		TimestampField:     c.PartitionerTimestampField,
	}
}

// Encoder builds the encoder from the format settings.
func (c *Config) Encoder() (format.Encoder, error) {
	e, err := format.NewEncoder(c.Format, c.BytearraySeparator, c.BytearrayExtension, format.Compression(c.Compression))
	if err != nil {
		return format.Encoder{}, err
	}
	e.Family = Family
	if c.ParquetLayout == string(format.LayoutTyped) && c.Format != format.Parquet {
		return format.Encoder{}, fmt.Errorf("format.parquet.layout: typed needs format parquet, got %s", c.Format)
	}
	return e, nil
}

// Validate implements sdk.Validatable.
func (c *Config) Validate(ctx context.Context) error {
	if err := c.DefaultDestinationMiddleware.Validate(ctx); err != nil {
		return err
	}
	if _, err := partitioner.New(c.PartitionerConfig()); err != nil {
		return err
	}
	if _, err := c.Encoder(); err != nil {
		return err
	}
	if c.FileMaxBytes < 0 || c.FileMaxRecords < 0 {
		return errors.New("file.maxBytes and file.maxRecords must not be negative")
	}
	if c.FileMaxBytes > azurestore.DefaultMaxObjectBytes {
		return fmt.Errorf("file.maxBytes: %d is above the store's bound of %d", c.FileMaxBytes, azurestore.DefaultMaxObjectBytes)
	}
	if strings.HasPrefix(c.Prefix, "/") || strings.HasSuffix(c.Prefix, "/") {
		return errors.New("prefix: must not start or end with a slash")
	}
	if c.StoreCreatePin && c.StoreExpectedPin != "" {
		return errors.New("store.createPin and store.expectedPin are exclusive: createPin is for the first run only")
	}
	if err := validateEndpoint(c.Endpoint); err != nil {
		return err
	}
	return c.validateAuth()
}

func validateEndpoint(ep string) error {
	if ep == "" {
		return nil
	}
	u, err := url.Parse(ep)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return errors.New("endpoint: must be an http or https URL")
	}
	if u.User != nil {
		return errors.New("endpoint: must not contain user info; use credentialsJSON")
	}
	return nil
}

// authMethod names the one authentication method configured. Everything not
// listed (managed identity, workload identity, the Azure CLI chain) is ambient.
func (c *Config) authMethod() (string, error) {
	var set []string
	if c.AccountKey != "" {
		set = append(set, "accountKey")
	}
	if c.SASToken != "" {
		set = append(set, "sasToken")
	}
	if c.ConnectionString != "" {
		set = append(set, "connectionString")
	}
	if c.TenantID != "" || c.ClientID != "" || c.ClientSecret != "" {
		set = append(set, "entra")
	}
	switch len(set) {
	case 0:
		return "", nil
	case 1:
		return set[0], nil
	}
	return "", codes.NewConfig(Family, codes.AmbientCredentialsUnsupported, "more than one authentication method is set (%s); set exactly one", strings.Join(set, ", "))
}

func (c *Config) validateAuth() error {
	m, err := c.authMethod()
	if err != nil {
		return err
	}
	switch m {
	case "accountKey", "sasToken":
		if c.AccountName == "" {
			return fmt.Errorf("accountName: required with %s", m)
		}
	case "entra":
		if c.TenantID == "" || c.ClientID == "" || c.ClientSecret == "" || c.AccountName == "" {
			return errors.New("tenantId, clientId, clientSecret and accountName must all be set for Entra ID authentication")
		}
	}
	return nil
}
