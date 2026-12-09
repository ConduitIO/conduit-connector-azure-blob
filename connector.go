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

//go:generate conn-sdk-cli specgen

// Package azure is the Conduit destination connector for Azure Blob Storage.
// It is a member of the object-storage family (S3, GCS, Azure Blob) and shares
// its write loop, formats and Open-time checks with the others through
// github.com/conduitio/conduit-objectstore.
package azure

import (
	_ "embed"

	"github.com/conduitio/conduit-connector-azure-blob/destination"
	sdk "github.com/conduitio/conduit-connector-sdk"
)

//go:embed connector.yaml
var specs string

var version = "(devel)"

// Connector is the plugin entry point.
var Connector = sdk.Connector{
	NewSpecification: sdk.YAMLSpecification(specs, version),
	NewDestination:   destination.NewDestination,
}
