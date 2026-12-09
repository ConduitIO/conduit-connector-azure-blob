# conduit-connector-azure-blob

A [Conduit](https://github.com/ConduitIO/conduit) destination connector for Azure Blob Storage. It is a member of the
object-storage family (S3, GCS, Azure Blob) and shares its formats, partitioners, object naming and write loop through
[`conduit-objectstore`](https://github.com/ConduitIO/conduit-objectstore).

**Status: beta, emulator-tested.** CI runs against Azurite only. No real Azure Storage account has run the suite yet
(design decision D3 in ConduitIO/conduit `docs/design-documents/20261203-gcs-azure-parquet-object-storage.md`).

The connector reference (parameters, delivery semantics, the checks at start, the typed Parquet layout and the known
limit) is in [`connector.yaml`](connector.yaml). Every blob is committed by a single Put Blob (200 MiB at most),
never by a block list.

## Quick start

```yaml
version: 2.2
pipelines:
  - id: to-azure
    status: running
    connectors:
      - id: src
        type: source
        plugin: builtin:generator
        settings:
          format.type: structured
          format.options.id: int
          format.options.name: string
      - id: dst
        type: destination
        plugin: standalone:azure-blob
        settings:
          container: my-container
          prefix: conduit/out
          format: json
          accountName: myaccount
          accountKey: ${AZURE_STORAGE_KEY}
          store.createPin: true          # first run only; the log prints the value for store.expectedPin
```

Create the container yourself, with blob soft delete or an immutability policy. The connector never creates it and
refuses a container it cannot show to be protected.

## Development

```sh
make test lint
```
