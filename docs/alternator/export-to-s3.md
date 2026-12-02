# Export to S3

Alternator supports DynamoDB's ExportTableToPointInTime, DescribeExport and
ListExports requests, which export a table to an S3 bucket. The export to S3
is experimental. Its behavior can change in a later version. See
[DynamoDB compatibility](compatibility.md#export-to-s3) for how it differs
from DynamoDB. This page describes how to set up the export, and what to do
after an export fails.

## Configuration

The bucket is reached through the one S3 endpoint of the
`object_storage_endpoints` configuration. See
{ref}`Configuring Object Storage <object-storage-configuration>` for how to
configure the endpoint. Without exactly one S3 endpoint, an export request
gets a ValidationException.

The export writes to the bucket with the credentials of the node, not of the
caller. Thus a role with MODIFY on ALL OBJECT STORAGE can export a table to
any bucket which these credentials can write to. The credentials need:

* `s3:PutObject` and `s3:AbortMultipartUpload` on the bucket, as in
  DynamoDB.
* `s3:GetObject`, `s3:PutObjectTagging` and `s3:DeleteObject`, because the
  data file is assembled from temporary, tagged pieces (tag `kind=piece`),
  which are copied into it and then deleted. Without `s3:GetObject`, the
  export fails with S3AccessDenied before it reads the table. Without
  `s3:DeleteObject`, the export succeeds, but the pieces stay in the bucket.
  In a bucket with versioning, a deleted piece stays as a noncurrent version
  until a lifecycle rule expires it.
* `kms:GenerateDataKey` and `kms:Decrypt` on the key, if the bucket encrypts
  new objects with a customer managed KMS key by default.

The number of running exports is limited per shard by the configuration
parameter `alternator_max_concurrent_exports_per_shard` (10 by default).
Above the limit, a request gets LimitExceededException.

Until all nodes of the cluster support the export to S3 (during an upgrade
from an earlier version), ExportTableToPointInTime fails with
UnknownOperationException. DescribeExport and ListExports work.

## Failed exports

One shard of one node runs the whole export. If that node stops, the export
ends as FAILED, and it is never resumed:

* The failure code is NodeShutdown after a clean shutdown or restart, and
  NodeFailure after a crash or a restart of gossip (`nodetool disablegossip`
  and `enablegossip`). It is also NodeFailure if a clean shutdown comes
  while the node cannot write the final state of the export, even if the
  export already uploaded everything.
* The node marks such an export FAILED when it starts again. If the node
  stays down, another node which serves Alternator marks its exports FAILED
  about an hour later. Until then they are reported as IN_PROGRESS.

If Alternator records an export request but cannot start the export (for
example, because the cluster is overloaded), ExportTableToPointInTime
returns the ExportDescription with the status FAILED, not an error. A retry
with the same ClientToken returns the same failed export, so a new export
needs a new ClientToken. If Alternator cannot store the FAILED state or the
ClientToken, or does not know if it stored the ClientToken, the request
returns an error. If the ClientToken was stored, a retry with the same
ClientToken returns its export. This export is IN_PROGRESS until Alternator
stores the FAILED state. Otherwise, the retry starts a new export.

FAILED does not always mean that the export stopped: after a restart of
gossip, or if its node was unreachable for more than an hour but kept
running, the export continues to write until it reads its FAILED state. It
reads it about once a minute, and before it uploads the manifests, but not
while its node cannot reach the other nodes. After it reads its FAILED
state, it still completes the data file with the items exported so far.

## Cleaning up after a failed export

A failed export does not delete what it uploaded to the directory of the
export (`AWSDynamoDB/<export id>/` under the prefix): the `_started` object,
the data file, temporary pieces of the data file (named after it, with
`_<number>` appended), and the manifest files, depending on how far it got.
The directory can hold the complete output of an export reported as FAILED,
if a shutdown came after the last upload. Only the ExportStatus tells
whether an export completed.

To clean up:

1. Stop the export from writing, because it can still run (see above): deny
   `s3:PutObject` on `arn:aws:s3:::<bucket>/<key prefix>AWSDynamoDB/<export id>/*`
   with a bucket policy, or restart all nodes, which stops their exports.
   The key prefix is S3Prefix, followed by `/` unless S3Prefix is empty or
   ends with `/`, with each `*` written as `${*}`, because a policy reads `*`
   as a wildcard. Without S3Prefix, the resource is
   `arn:aws:s3:::<bucket>/AWSDynamoDB/<export id>/*`.
2. Delete the objects of the directory (in a bucket with versioning, also
   their noncurrent versions).
3. If the node crashed while it uploaded the data file, there can also be
   incomplete multipart uploads, which a listing of the bucket does not
   show. Abort them with AbortMultipartUpload, or let a lifecycle rule
   expire incomplete multipart uploads.
4. Uploads which S3 accepted before the deny can still finish. Wait a few
   minutes, then list the objects and the multipart uploads again, and
   delete what appeared.

## Monitoring

The metrics `scylla_alternator_s3_exports_*` and
`scylla_alternator_s3_exported_items` count the exports of each node and the
items that they scanned, also of exports that fail later. If a node runs
exports and its count of exported items does not increase for a long time,
an export can be stuck, for example while it waits for S3.
