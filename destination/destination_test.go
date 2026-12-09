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

package destination_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/container"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/sas"
	"github.com/conduitio/conduit-commons/opencdc"
	azure "github.com/conduitio/conduit-connector-azure-blob"
	"github.com/conduitio/conduit-connector-azure-blob/destination"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/conduitio/conduit-objectstore/codes"
)

// The tests that need Azurite read OBJECTSTORE_AZURITE_ENDPOINT, for example
// http://127.0.0.1:56242. They skip without it. Azurite is the protocol
// oracle, not the service: it does not report the account's hierarchical
// namespace flag, so the protection check is "unverifiable" on it and the tests
// that open a container use allowUnprotectedBucket.
const (
	account = "devstoreaccount1"
	key     = "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw=="
)

func endpoint(t *testing.T) string {
	t.Helper()
	ep := os.Getenv("OBJECTSTORE_AZURITE_ENDPOINT")
	if ep == "" {
		t.Skip("OBJECTSTORE_AZURITE_ENDPOINT not set")
	}
	return ep + "/" + account
}

func newContainer(t *testing.T, ep string) (string, *container.Client) {
	t.Helper()
	cred, err := container.NewSharedKeyCredential(account, key)
	if err != nil {
		t.Fatal(err)
	}
	name := fmt.Sprintf("azconn%d", time.Now().UnixNano())
	cc, err := container.NewClientWithSharedKeyCredential(ep+"/"+name, cred, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cc.Create(context.Background(), nil); err != nil {
		t.Fatal(err)
	}
	return name, cc
}

func open(t *testing.T, ep, cont string, extra map[string]string) (sdk.Destination, error) {
	t.Helper()
	// Azurite does not report the namespace flag, so the emulator knob is on by
	// default here; the tests of the refusal switch it off.
	cfg := map[string]string{"container": cont, "endpoint": ep, "accountName": account, "accountKey": key, "format": "json", "prefix": "out", "store.assumeFlatNamespace": "true"}
	for k, v := range extra {
		cfg[k] = v
	}
	d := destination.NewDestination()
	ctx := context.Background()
	if err := sdk.Util.ParseConfig(ctx, cfg, d.Config(), azure.Connector.NewSpecification().DestinationParams); err != nil {
		return nil, err
	}
	if err := d.Open(ctx); err != nil {
		return nil, err
	}
	t.Cleanup(func() { _ = d.Teardown(ctx) })
	return d, nil
}

func rec(i int) opencdc.Record {
	return opencdc.Record{
		Operation: opencdc.OperationCreate,
		Position:  opencdc.Position(fmt.Sprintf("p%04d", i)),
		Key:       opencdc.RawData(fmt.Sprintf("k%d", i)),
		Payload:   opencdc.Change{After: opencdc.RawData(fmt.Sprintf("v%d", i))},
	}
}

func wantCode(t *testing.T, err error, c codes.Code, prefix string) {
	t.Helper()
	if !codes.Is(err, c) || !strings.Contains(err.Error(), prefix) {
		t.Fatalf("err = %v, want %s", err, prefix)
	}
}

func blobs(t *testing.T, cc *container.Client, prefix string) map[string][]byte {
	t.Helper()
	out := map[string][]byte{}
	pager := cc.NewListBlobsFlatPager(&container.ListBlobsFlatOptions{Prefix: &prefix})
	for pager.More() {
		page, err := pager.NextPage(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		for _, b := range page.Segment.BlobItems {
			resp, err := cc.NewBlobClient(*b.Name).DownloadStream(context.Background(), nil)
			if err != nil {
				t.Fatal(err)
			}
			data, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			out[*b.Name] = data
		}
	}
	return out
}

func TestOpen_ChecksAgainstAzurite(t *testing.T) {
	ep := endpoint(t)
	cont, cc := newContainer(t, ep)

	// The namespace flag cannot be read on Azurite: refused, and
	// allowUnprotectedBucket does not waive it (D10).
	_, err := open(t, ep, cont, map[string]string{"store.assumeFlatNamespace": "false", "allowUnprotectedBucket": "true", "store.allowUnpinned": "true"})
	wantCode(t, err, codes.HNSUnverifiable, "azure.config.hns_unverifiable")

	// The container-SAS path (least privilege) cannot read the container's
	// properties or the account information: the connector does not start,
	// whatever is waived. Without the emulator knob it can never be verified.
	sas := containerSAS(t, cc, cont)
	if _, err = open(t, ep, cont, map[string]string{"accountKey": "", "sasToken": sas, "store.assumeFlatNamespace": "false", "allowUnprotectedBucket": "true", "store.allowUnpinned": "true"}); err == nil {
		t.Fatal("a container SAS that cannot show the namespace type must not open the connector")
	}

	// With the emulator knob, protection is still not shown (no immutability
	// policy; container soft delete is unreadable): refused without the opt-in.
	_, err = open(t, ep, cont, map[string]string{"store.allowUnpinned": "true"})
	wantCode(t, err, codes.BucketUnverifiable, "azure.config.bucket_unverifiable")

	// A missing container is never created.
	_, err = open(t, ep, fmt.Sprintf("nocontainer%d", time.Now().UnixNano()), map[string]string{"store.allowUnpinned": "true", "allowUnprotectedBucket": "true"})
	wantCode(t, err, codes.BucketMissing, "azure.destination.bucket_missing")

	// No pin.
	_, err = open(t, ep, cont, map[string]string{"allowUnprotectedBucket": "true"})
	wantCode(t, err, codes.StoreUnpinned, "azure.config.store_unpinned")
}

func containerSAS(t *testing.T, cc *container.Client, _ string) string {
	t.Helper()
	perms := sas.ContainerPermissions{Read: true, Add: true, Create: true, Write: true, List: true}
	u, err := cc.GetSASURL(perms, time.Now().Add(time.Hour), nil)
	if err != nil {
		t.Fatal(err)
	}
	return u[strings.Index(u, "?")+1:]
}

func TestPinLifecycle_RecreatedContainerIsRefused(t *testing.T) {
	ep := endpoint(t)
	cont, cc := newContainer(t, ep)
	extra := func(m map[string]string) map[string]string {
		m["allowUnprotectedBucket"] = "true"
		return m
	}
	if _, err := open(t, ep, cont, extra(map[string]string{"store.createPin": "true"})); err != nil {
		t.Fatal(err)
	}
	pin := readPin(t, cc)
	d, err := open(t, ep, cont, extra(map[string]string{"store.expectedPin": pin}))
	if err != nil {
		t.Fatal(err)
	}
	if n, err := d.Write(context.Background(), []opencdc.Record{rec(1), rec(2)}); err != nil || n != 2 {
		t.Fatalf("n=%d err=%v", n, err)
	}

	// The container is deleted and recreated empty (case 3).
	if _, err := cc.Delete(context.Background(), nil); err != nil {
		t.Fatal(err)
	}
	if err := recreate(cc); err != nil {
		t.Fatal(err)
	}
	_, err = open(t, ep, cont, extra(map[string]string{"store.expectedPin": pin}))
	wantCode(t, err, codes.BucketReplaced, "azure.destination.bucket_replaced")

	// The pin blob is rewritten with the same content: a new ETag (case 17).
	body := strings.SplitN(pin, ".", 2)[0]
	if _, err := cc.NewBlockBlobClient("out/_conduit/pin").UploadBuffer(context.Background(), []byte(body), nil); err != nil {
		t.Fatal(err)
	}
	_, err = open(t, ep, cont, extra(map[string]string{"store.expectedPin": pin}))
	wantCode(t, err, codes.StoreRestoredSuspected, "azure.destination.store_restored_suspected")
}

func recreate(cc *container.Client) error {
	var err error
	for range 40 { // Azurite may still be deleting
		if _, err = cc.Create(context.Background(), nil); err == nil {
			return nil
		}
		time.Sleep(100 * time.Millisecond)
	}
	return err
}

func readPin(t *testing.T, cc *container.Client) string {
	t.Helper()
	resp, err := cc.NewBlobClient("out/_conduit/pin").DownloadStream(context.Background(), nil)
	if err != nil {
		t.Fatalf("no pin: %v", err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return string(b) + "." + string(*resp.ETag)
}

func TestWrite_StoresEveryRecordAndPartitions(t *testing.T) {
	ep := endpoint(t)
	cont, cc := newContainer(t, ep)
	d, err := open(t, ep, cont, map[string]string{"store.allowUnpinned": "true", "allowUnprotectedBucket": "true", "partitioner": "default"})
	if err != nil {
		t.Fatal(err)
	}
	mk := func(i int, col, part string) opencdc.Record {
		r := rec(i)
		r.Metadata = opencdc.Metadata{opencdc.MetadataCollection: col, "kafka.partition": part}
		return r
	}
	n, err := d.Write(context.Background(), []opencdc.Record{mk(0, "orders", "0"), mk(1, "orders", "1"), mk(2, "orders", "0"), mk(3, "pay", "0")})
	if err != nil || n != 4 {
		t.Fatalf("n=%d err=%v", n, err)
	}
	dirs := map[string]bool{}
	count := map[int]int{}
	for k, v := range blobs(t, cc, "out/") {
		dirs[k[:strings.LastIndex(k, "/")]] = true
		for i := range 4 {
			if bytes.Contains(v, []byte(fmt.Sprintf("p%04d", i))) {
				count[i]++
			}
		}
	}
	if len(dirs) != 3 {
		t.Fatalf("directories %v, want 3", dirs)
	}
	for i := range 4 {
		if count[i] != 1 {
			t.Fatalf("record %d stored %d times", i, count[i])
		}
	}

	// A partition value ending in a dot is escaped, not rejected by the service.
	r := rec(20)
	r.Metadata = opencdc.Metadata{opencdc.MetadataCollection: "orders"}
	r.Payload.After = opencdc.StructuredData{"region": "end."}
	d2, err := open(t, ep, cont, map[string]string{"store.allowUnpinned": "true", "allowUnprotectedBucket": "true", "partitioner": "field", "partitioner.fields": "region", "prefix": "dots"})
	if err != nil {
		t.Fatal(err)
	}
	if n, err := d2.Write(context.Background(), []opencdc.Record{r}); err != nil || n != 1 {
		t.Fatalf("n=%d err=%v", n, err)
	}
	found := false
	for k := range blobs(t, cc, "dots/") {
		found = found || strings.Contains(k, "region=end%2E/")
	}
	if !found {
		t.Fatal("the trailing dot of a partition value must be escaped as %2E")
	}

	// A record the format refuses bounds the batch.
	d3, err := open(t, ep, cont, map[string]string{"store.allowUnpinned": "true", "allowUnprotectedBucket": "true", "format": "bytearray", "prefix": "ba"})
	if err != nil {
		t.Fatal(err)
	}
	tomb := rec(11)
	tomb.Payload.After = nil
	n, err = d3.Write(context.Background(), []opencdc.Record{rec(10), tomb, rec(12)})
	wantCode(t, err, codes.NullValue, "azure.destination.null_value")
	if n != 1 {
		t.Fatalf("n = %d, want 1", n)
	}
}

// A real-looking account behind a custom endpoint cannot use the emulator knob.
func TestOpen_EmulatorKnobIsRefusedForARealAccount(t *testing.T) {
	ep := endpoint(t)
	cont, _ := newContainer(t, ep)
	_, err := open(t, ep, cont, map[string]string{"accountName": "contosolake", "allowUnprotectedBucket": "true", "store.allowUnpinned": "true"})
	if !codes.Is(err, codes.EmulatorKnobRefused) {
		t.Fatalf("err = %v, want azure.config.emulator_knob_refused", err)
	}
}

// The knob needs a shared-key store: with a SAS token (which has no emulator
// identity) it is refused, whatever the endpoint.
func TestOpen_EmulatorKnobIsRefusedWithoutASharedKey(t *testing.T) {
	ep := endpoint(t)
	cont, cc := newContainer(t, ep)
	_, err := open(t, ep, cont, map[string]string{"accountKey": "", "sasToken": containerSAS(t, cc, cont), "allowUnprotectedBucket": "true", "store.allowUnpinned": "true"})
	if !codes.Is(err, codes.EmulatorKnobRefused) {
		t.Fatalf("err = %v, want azure.config.emulator_knob_refused", err)
	}
}
