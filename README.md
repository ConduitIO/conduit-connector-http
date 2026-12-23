# Conduit Connector for HTTP

<!-- readmegen:description -->
Conduit HTTP source and destination connectors, they connect to an HTTP URL and send HTTP requests.<!-- /readmegen:description -->

## How to build?
Run `make build` to build the connector's binary.

## Testing
Run `make test` to run all the unit tests. 

Run `make test-splunk` to run the `splunk-hec` preset's integration tests against Splunk Enterprise in a container
(`test/splunk/docker-compose.yml`, an amd64 image pinned by digest; `make test-splunk-down` removes it).

## Source
The HTTP source connector pulls data from the HTTP URL every `pollingPeriod`, the source adds the `params` and `headers`
to the request, and sends it to the URL with the specified `method` from the `Configuration`. The returned data is
used to create an openCDC record and return it.

Note: when using the `OPTIONS` method, the resulted options will be added to the record's metadata.

### Configuration

<!-- readmegen:source.parameters.yaml -->
```yaml
version: 2.2
pipelines:
  - id: example
    status: running
    connectors:
      - id: example
        plugin: "http"
        type: source
        settings:
          # AckTimeout is how long a request waits for its record to be
          # acknowledged before the source answers 503 (the record stays in
          # flight and may still be acknowledged; the sender's retry is then a
          # duplicate that the idempotency key can detect). Zero takes the
          # sender profile's default. It must be below the sender's response
          # deadline.
          # Type: duration
          # Required: no
          ackTimeout: "0s"
          # AllowUnauthenticated is the explicit opt-in for `auth.mode: none`.
          # Type: bool
          # Required: no
          allowUnauthenticated: "false"
          # AuthBasicPassword is the accepted basic auth password.
          # Type: string
          # Required: no
          auth.basic.password: ""
          # AuthBasicUsername is the accepted basic auth username.
          # Type: string
          # Required: no
          auth.basic.username: ""
          # AuthBearerTokens are the accepted bearer tokens (several allow
          # rotation; spaces around each are trimmed).
          # Type: string
          # Required: no
          auth.bearer.tokens: ""
          # AuthHMACEncoding is the `generic-sha256` signature encoding: `hex`
          # or `base64`.
          # Type: string
          # Required: no
          auth.hmac.encoding: "hex"
          # AuthHMACHeader is the signature header of `generic-sha256`.
          # Type: string
          # Required: no
          auth.hmac.header: ""
          # AuthHMACPrefix is stripped from the `generic-sha256` header value.
          # Type: string
          # Required: no
          auth.hmac.prefix: ""
          # AuthHMACScheme is the signature scheme: `github`, `stripe`, `slack`,
          # `standard` (Standard Webhooks) or `generic-sha256`.
          # Type: string
          # Required: no
          auth.hmac.scheme: ""
          # AuthHMACSecrets are the accepted signing secrets (several allow
          # rotation; spaces around each are trimmed).
          # Type: string
          # Required: no
          auth.hmac.secrets: ""
          # AuthHMACTimestampHeader makes `generic-sha256` sign
          # `<timestamp>.<body>` and enforce the tolerance.
          # Type: string
          # Required: no
          auth.hmac.timestampHeader: ""
          # AuthHMACTolerance is how far a signed timestamp may be from now, in
          # either direction, for schemes that carry one. Zero or negative is
          # refused.
          # Type: duration
          # Required: no
          auth.hmac.tolerance: "5m"
          # AuthMode authenticates every request: `bearer`, `basic`, `hmac` or
          # `mtls`. A webhook source with no auth mode refuses to open. `none`
          # is refused unless allowUnauthenticated is true and the listener is
          # on loopback.
          # Type: string
          # Required: no
          auth.mode: ""
          # BatchMode lets one request carry many records: `ndjson` or
          # `json-array`. The request is answered 2xx only when all of its
          # records are acknowledged. `none` (default) makes the body one
          # record.
          # Type: string
          # Required: no
          batchMode: "none"
          # DedupMaxKeys bounds that memory.
          # Type: int
          # Required: no
          dedupMaxKeys: "100000"
          # DedupWindow is how long the source remembers an acknowledged
          # idempotency key (in memory only; lost on restart). Zero turns the
          # replay cache off; in-flight coalescing and the 409 on a key reused
          # with another body while the first request is in flight still apply.
          # Type: duration
          # Required: no
          dedupWindow: "10m"
          # Http headers to use in the request, comma separated list of :
          # separated pairs
          # Type: string
          # Required: no
          headers: ""
          # IdempotencyHeader names the request header that carries the sender's
          # idempotency key. The Standard Webhooks `webhook-id` header is also
          # used when this one is absent.
          # Type: string
          # Required: no
          idempotencyHeader: "Idempotency-Key"
          # ListenAddr is the address the webhook listener binds to.
          # Type: string
          # Required: no
          listen.addr: ":8080"
          # ListenMethod is the request method accepted; any other method is
          # 405.
          # Type: string
          # Required: no
          listen.method: "POST"
          # ListenPath is the one path the listener serves; any other path is
          # 404.
          # Type: string
          # Required: no
          listen.path: "/"
          # MaxBodyBytes is the largest accepted request body.
          # Type: int
          # Required: no
          maxBodyBytes: "1048576"
          # MaxPending is the most records that may be in flight (received, not
          # yet acknowledged). At the limit new requests get 429 with
          # Retry-After.
          # Type: int
          # Required: no
          maxPending: "1024"
          # MaxPendingBytes is the most request body bytes that may be in
          # flight.
          # Type: int
          # Required: no
          maxPendingBytes: "67108864"
          # MaxRequestsPerSecondPerIP limits each peer address; 0 disables it.
          # Type: float
          # Required: no
          maxRequestsPerSecondPerIP: "0.0"
          # MetadataHeaders lists request headers copied into record metadata as
          # `http.header.<lowercase name>` (for example an event type header).
          # Type: string
          # Required: no
          metadataHeaders: ""
          # HTTP method to use in the request
          # Type: string
          # Required: no
          method: "GET"
          # MinSenderRetryWindow is the shortest retry window the source accepts
          # for a `custom` sender. It cannot be set below 15 minutes: below that
          # a 503 during a routine restart loses events at the sender.
          # Type: duration
          # Required: no
          minSenderRetryWindow: "1h"
          # Mode selects what the source does. `poll` (default) is the original
          # polling source, frozen: it takes the parameters url, method,
          # pollingPeriod and the script.* parameters. `webhook` runs an HTTP
          # listener and answers each request with a 2xx only after the record
          # it carries has been durably handled downstream (acknowledged by the
          # destination). In `webhook` mode the url, method, pollingPeriod and
          # script.* parameters are not used.
          # Type: string
          # Required: no
          mode: "poll"
          # parameters to use in the request, use params.* as the config key and
          # specify its value, ex: set "params.id" as "1".
          # Type: string
          # Required: no
          params.*: ""
          # how often the connector will get data from the url
          # Type: duration
          # Required: no
          pollingPeriod: "5m"
          # The path to a .js file containing the code to prepare the request
          # data. The signature of the function needs to be: `function
          # getRequestData(cfg, previousResponse, position)` where: * `cfg` (a
          # map) is the connector configuration * `previousResponse` (a map)
          # contains data from the previous response (if any), returned by
          # `parseResponse` * `position` (a byte array) contains the starting
          # position of the connector. The function needs to return a Request
          # object.
          # Type: string
          # Required: no
          script.getRequestData: ""
          # The path to a .js file containing the code to parse the response.
          # The signature of the function needs to be: `function
          # parseResponse(bytes)` where `bytes` are the original response's raw
          # bytes (i.e. unparsed). The response should be a Response object.
          # Type: string
          # Required: no
          script.parseResponse: ""
          # SenderDeadline is how long the `custom` sender waits for a response.
          # Type: duration
          # Required: no
          sender.deadline: "0s"
          # SenderProfile declares which kind of sender calls this endpoint. The
          # response is the acknowledgement, so the sender must retry a request
          # that got no 2xx. Profiles: `stripe`, `standard` (Standard Webhooks)
          # and `custom` are admitted. `github` (never retries) and `slack`
          # (retries for about 6 minutes) are refused when the source opens.
          # Required.
          # Type: string
          # Required: no
          sender.profile: ""
          # SenderRetryWindow is how long the `custom` sender keeps retrying a
          # request that got no 2xx. It must be positive and at least
          # minSenderRetryWindow (which is at least 15 minutes).
          # Type: duration
          # Required: no
          sender.retryWindow: "0s"
          # ShutdownGrace is how long requests in flight may keep waiting for
          # their acknowledgement after the pipeline is asked to stop.
          # Type: duration
          # Required: no
          shutdownGrace: "10s"
          # SuccessStatus is the 2xx status written after the acknowledgement.
          # 202 is refused: the source never answers "accepted".
          # Type: int
          # Required: no
          successStatus: "200"
          # TLSCertFile and TLSKeyFile enable TLS on the listener.
          # Type: string
          # Required: no
          tls.certFile: ""
          # TLSClientCAFile is the CA that client certificates must chain to;
          # needed for `auth.mode: mtls`.
          # Type: string
          # Required: no
          tls.clientCAFile: ""
          # TLSKeyFile is the private key for tls.certFile.
          # Type: string
          # Required: no
          tls.keyFile: ""
          # Http url to send requests to. Required in `mode: poll`.
          # Type: string
          # Required: no
          url: ""
          # ValidateConnection sends a HEAD request when opening the connector
          # to check if the connection works.
          # Type: bool
          # Required: no
          validateConnection: "true"
          # Maximum delay before an incomplete batch is read from the source. 0
          # returns what is already queued without waiting.
          # Type: duration
          # Required: no
          sdk.batch.delay: "0"
          # Maximum size of batch before it gets read from the source.
          # Type: int
          # Required: no
          sdk.batch.size: "100"
          # Specifies whether to use a schema context name. If set to false, no
          # schema context name will be used, and schemas will be saved with the
          # subject name specified in the connector (not safe because of name
          # conflicts).
          # Type: bool
          # Required: no
          sdk.schema.context.enabled: "true"
          # Schema context name to be used. Used as a prefix for all schema
          # subject names. If empty, defaults to the connector ID.
          # Type: string
          # Required: no
          sdk.schema.context.name: ""
          # Whether to extract and encode the record key with a schema.
          # Type: bool
          # Required: no
          sdk.schema.extract.key.enabled: "true"
          # The subject of the key schema. If the record metadata contains the
          # field "opencdc.collection" it is prepended to the subject name and
          # separated with a dot.
          # Type: string
          # Required: no
          sdk.schema.extract.key.subject: "key"
          # Whether to extract and encode the record payload with a schema.
          # Type: bool
          # Required: no
          sdk.schema.extract.payload.enabled: "true"
          # The subject of the payload schema. If the record metadata contains
          # the field "opencdc.collection" it is prepended to the subject name
          # and separated with a dot.
          # Type: string
          # Required: no
          sdk.schema.extract.payload.subject: "payload"
          # The type of the payload schema.
          # Type: string
          # Required: no
          sdk.schema.extract.type: "avro"
```
<!-- /readmegen:source.parameters.yaml -->

## Destination

The HTTP destination connector pushes data from upstream resources to an HTTP URL via Conduit. the destination adds the
`params` and `headers` to the request, and sends it to the URL with the specified `method` from the `Configuration`. 

Note: The request `Body` that will be sent is the value under `record.Payload.After`, if you want to change the format
of that or manipulate the field in any way, please check our [Builtin Processors Docs](https://conduitdata.io/docs/using/processors/builtin/)
, or check [Standalone Processors Docs](https://conduitdata.io/docs/developing/processors/building) if you'd like to build your own processor .

#### Record headers

By default (`recordHeaders: true`) every request carries two headers that identify the record:

- `X-Conduit-Operation`: `create`, `update`, `delete` or `snapshot`.
- `X-Conduit-Key`: the record key's bytes, base64 (standard encoding) encoded. A structured key is its JSON encoding.
  The header is present only when the record has a non-empty key. A nil key, an empty raw key and a nil or empty
  structured key all count as "no key", and the header is then omitted (it is never sent empty).

The request body is unchanged. A record without `Payload.After` (a delete) is sent with an empty body, and the two
headers tell the receiver which record it is and that it was deleted. With `method: DELETE` the request is bodiless by
design (you can also put the id in the `url` template).

Things to be aware of:

- The key travels in a request header. Proxies, load balancers and servers may log headers, so do not use keys you
  would not want in those logs.
- A very large key can exceed a server's header size limit (commonly 8 KB), and the request will be rejected.
- If you set `recordHeaders: false`, requests carry no record headers. A record that has no `Payload.After`, or an empty
  one, then cannot be sent with `POST`, `PUT` or `PATCH`, because the request would carry neither a body nor a key. The
  write fails with an error instead of sending an anonymous request. Only turn the option off if you accept that.

### Configuration

<!-- readmegen:source.parameters.yaml -->
```yaml
version: 2.2
pipelines:
  - id: example
    status: running
    connectors:
      - id: example
        plugin: "http"
        type: source
        settings:
          # AckTimeout is how long a request waits for its record to be
          # acknowledged before the source answers 503 (the record stays in
          # flight and may still be acknowledged; the sender's retry is then a
          # duplicate that the idempotency key can detect). Zero takes the
          # sender profile's default. It must be below the sender's response
          # deadline.
          # Type: duration
          # Required: no
          ackTimeout: "0s"
          # AllowUnauthenticated is the explicit opt-in for `auth.mode: none`.
          # Type: bool
          # Required: no
          allowUnauthenticated: "false"
          # AuthBasicPassword is the accepted basic auth password.
          # Type: string
          # Required: no
          auth.basic.password: ""
          # AuthBasicUsername is the accepted basic auth username.
          # Type: string
          # Required: no
          auth.basic.username: ""
          # AuthBearerTokens are the accepted bearer tokens (several allow
          # rotation; spaces around each are trimmed).
          # Type: string
          # Required: no
          auth.bearer.tokens: ""
          # AuthHMACEncoding is the `generic-sha256` signature encoding: `hex`
          # or `base64`.
          # Type: string
          # Required: no
          auth.hmac.encoding: "hex"
          # AuthHMACHeader is the signature header of `generic-sha256`.
          # Type: string
          # Required: no
          auth.hmac.header: ""
          # AuthHMACPrefix is stripped from the `generic-sha256` header value.
          # Type: string
          # Required: no
          auth.hmac.prefix: ""
          # AuthHMACScheme is the signature scheme: `github`, `stripe`, `slack`,
          # `standard` (Standard Webhooks) or `generic-sha256`.
          # Type: string
          # Required: no
          auth.hmac.scheme: ""
          # AuthHMACSecrets are the accepted signing secrets (several allow
          # rotation; spaces around each are trimmed).
          # Type: string
          # Required: no
          auth.hmac.secrets: ""
          # AuthHMACTimestampHeader makes `generic-sha256` sign
          # `<timestamp>.<body>` and enforce the tolerance.
          # Type: string
          # Required: no
          auth.hmac.timestampHeader: ""
          # AuthHMACTolerance is how far a signed timestamp may be from now, in
          # either direction, for schemes that carry one. Zero or negative is
          # refused.
          # Type: duration
          # Required: no
          auth.hmac.tolerance: "5m"
          # AuthMode authenticates every request: `bearer`, `basic`, `hmac` or
          # `mtls`. A webhook source with no auth mode refuses to open. `none`
          # is refused unless allowUnauthenticated is true and the listener is
          # on loopback.
          # Type: string
          # Required: no
          auth.mode: ""
          # BatchMode lets one request carry many records: `ndjson` or
          # `json-array`. The request is answered 2xx only when all of its
          # records are acknowledged. `none` (default) makes the body one
          # record.
          # Type: string
          # Required: no
          batchMode: "none"
          # DedupMaxKeys bounds that memory.
          # Type: int
          # Required: no
          dedupMaxKeys: "100000"
          # DedupWindow is how long the source remembers an acknowledged
          # idempotency key (in memory only; lost on restart). Zero turns the
          # replay cache off; in-flight coalescing and the 409 on a key reused
          # with another body while the first request is in flight still apply.
          # Type: duration
          # Required: no
          dedupWindow: "10m"
          # Http headers to use in the request, comma separated list of :
          # separated pairs
          # Type: string
          # Required: no
          headers: ""
          # IdempotencyHeader names the request header that carries the sender's
          # idempotency key. The Standard Webhooks `webhook-id` header is also
          # used when this one is absent.
          # Type: string
          # Required: no
          idempotencyHeader: "Idempotency-Key"
          # ListenAddr is the address the webhook listener binds to.
          # Type: string
          # Required: no
          listen.addr: ":8080"
          # ListenMethod is the request method accepted; any other method is
          # 405.
          # Type: string
          # Required: no
          listen.method: "POST"
          # ListenPath is the one path the listener serves; any other path is
          # 404.
          # Type: string
          # Required: no
          listen.path: "/"
          # MaxBodyBytes is the largest accepted request body.
          # Type: int
          # Required: no
          maxBodyBytes: "1048576"
          # MaxPending is the most records that may be in flight (received, not
          # yet acknowledged). At the limit new requests get 429 with
          # Retry-After.
          # Type: int
          # Required: no
          maxPending: "1024"
          # MaxPendingBytes is the most request body bytes that may be in
          # flight.
          # Type: int
          # Required: no
          maxPendingBytes: "67108864"
          # MaxRequestsPerSecondPerIP limits each peer address; 0 disables it.
          # Type: float
          # Required: no
          maxRequestsPerSecondPerIP: "0.0"
          # MetadataHeaders lists request headers copied into record metadata as
          # `http.header.<lowercase name>` (for example an event type header).
          # Type: string
          # Required: no
          metadataHeaders: ""
          # HTTP method to use in the request
          # Type: string
          # Required: no
          method: "GET"
          # MinSenderRetryWindow is the shortest retry window the source accepts
          # for a `custom` sender. It cannot be set below 15 minutes: below that
          # a 503 during a routine restart loses events at the sender.
          # Type: duration
          # Required: no
          minSenderRetryWindow: "1h"
          # Mode selects what the source does. `poll` (default) is the original
          # polling source, frozen: it takes the parameters url, method,
          # pollingPeriod and the script.* parameters. `webhook` runs an HTTP
          # listener and answers each request with a 2xx only after the record
          # it carries has been durably handled downstream (acknowledged by the
          # destination). In `webhook` mode the url, method, pollingPeriod and
          # script.* parameters are not used.
          # Type: string
          # Required: no
          mode: "poll"
          # parameters to use in the request, use params.* as the config key and
          # specify its value, ex: set "params.id" as "1".
          # Type: string
          # Required: no
          params.*: ""
          # how often the connector will get data from the url
          # Type: duration
          # Required: no
          pollingPeriod: "5m"
          # The path to a .js file containing the code to prepare the request
          # data. The signature of the function needs to be: `function
          # getRequestData(cfg, previousResponse, position)` where: * `cfg` (a
          # map) is the connector configuration * `previousResponse` (a map)
          # contains data from the previous response (if any), returned by
          # `parseResponse` * `position` (a byte array) contains the starting
          # position of the connector. The function needs to return a Request
          # object.
          # Type: string
          # Required: no
          script.getRequestData: ""
          # The path to a .js file containing the code to parse the response.
          # The signature of the function needs to be: `function
          # parseResponse(bytes)` where `bytes` are the original response's raw
          # bytes (i.e. unparsed). The response should be a Response object.
          # Type: string
          # Required: no
          script.parseResponse: ""
          # SenderDeadline is how long the `custom` sender waits for a response.
          # Type: duration
          # Required: no
          sender.deadline: "0s"
          # SenderProfile declares which kind of sender calls this endpoint. The
          # response is the acknowledgement, so the sender must retry a request
          # that got no 2xx. Profiles: `stripe`, `standard` (Standard Webhooks)
          # and `custom` are admitted. `github` (never retries) and `slack`
          # (retries for about 6 minutes) are refused when the source opens.
          # Required.
          # Type: string
          # Required: no
          sender.profile: ""
          # SenderRetryWindow is how long the `custom` sender keeps retrying a
          # request that got no 2xx. It must be positive and at least
          # minSenderRetryWindow (which is at least 15 minutes).
          # Type: duration
          # Required: no
          sender.retryWindow: "0s"
          # ShutdownGrace is how long requests in flight may keep waiting for
          # their acknowledgement after the pipeline is asked to stop.
          # Type: duration
          # Required: no
          shutdownGrace: "10s"
          # SuccessStatus is the 2xx status written after the acknowledgement.
          # 202 is refused: the source never answers "accepted".
          # Type: int
          # Required: no
          successStatus: "200"
          # TLSCertFile and TLSKeyFile enable TLS on the listener.
          # Type: string
          # Required: no
          tls.certFile: ""
          # TLSClientCAFile is the CA that client certificates must chain to;
          # needed for `auth.mode: mtls`.
          # Type: string
          # Required: no
          tls.clientCAFile: ""
          # TLSKeyFile is the private key for tls.certFile.
          # Type: string
          # Required: no
          tls.keyFile: ""
          # Http url to send requests to. Required in `mode: poll`.
          # Type: string
          # Required: no
          url: ""
          # ValidateConnection sends a HEAD request when opening the connector
          # to check if the connection works.
          # Type: bool
          # Required: no
          validateConnection: "true"
          # Maximum delay before an incomplete batch is read from the source. 0
          # returns what is already queued without waiting.
          # Type: duration
          # Required: no
          sdk.batch.delay: "0"
          # Maximum size of batch before it gets read from the source.
          # Type: int
          # Required: no
          sdk.batch.size: "100"
          # Specifies whether to use a schema context name. If set to false, no
          # schema context name will be used, and schemas will be saved with the
          # subject name specified in the connector (not safe because of name
          # conflicts).
          # Type: bool
          # Required: no
          sdk.schema.context.enabled: "true"
          # Schema context name to be used. Used as a prefix for all schema
          # subject names. If empty, defaults to the connector ID.
          # Type: string
          # Required: no
          sdk.schema.context.name: ""
          # Whether to extract and encode the record key with a schema.
          # Type: bool
          # Required: no
          sdk.schema.extract.key.enabled: "true"
          # The subject of the key schema. If the record metadata contains the
          # field "opencdc.collection" it is prepended to the subject name and
          # separated with a dot.
          # Type: string
          # Required: no
          sdk.schema.extract.key.subject: "key"
          # Whether to extract and encode the record payload with a schema.
          # Type: bool
          # Required: no
          sdk.schema.extract.payload.enabled: "true"
          # The subject of the payload schema. If the record metadata contains
          # the field "opencdc.collection" it is prepended to the subject name
          # and separated with a dot.
          # Type: string
          # Required: no
          sdk.schema.extract.payload.subject: "payload"
          # The type of the payload schema.
          # Type: string
          # Required: no
          sdk.schema.extract.type: "avro"
```
<!-- /readmegen:source.parameters.yaml -->

## Destination

The HTTP destination connector pushes data from upstream resources to an HTTP URL via Conduit. the destination adds the
`params` and `headers` to the request, and sends it to the URL with the specified `method` from the `Configuration`. 

Note: The request `Body` that will be sent is the value under `record.Payload.After`, if you want to change the format
of that or manipulate the field in any way, please check our [Builtin Processors Docs](https://conduitdata.io/docs/using/processors/builtin/)
, or check [Standalone Processors Docs](https://conduitdata.io/docs/developing/processors/building) if you'd like to build your own processor .

A record without `Payload.After` (a delete) has no body. With `method: DELETE` it is sent as a bodiless request, which
is how a DELETE is normally addressed (put the id in the `url` template). With `POST`, `PUT` or `PATCH` such a request
would carry neither a body nor a key, so the receiver could not tell which record it was about; the destination fails
the write instead of sending it. Set `recordHeaders: true` to send `X-Conduit-Operation` (`create`, `update`,
`delete` or `snapshot`) and `X-Conduit-Key` (the record key's bytes, base64 encoded) on every request: a delete then
arrives with an empty body and the key that identifies it. Without `recordHeaders` the requests are unchanged.

### Presets

A preset is a receiver profile: it fixes the request shape, the batch limits, the auth, how a response is classified
(including a partial failure inside a 2xx or a 4xx) and what a success response means. With a preset, `url` is the
receiver's base url, and `method`, `batchMode`, `acceptStatus`, `followRedirects`, `legacyStatusHandling` and `params`
cannot be set. `requestTimeout`, `maxRetries`, `retryBudget`, `allowHosts` and `validateConnection` still apply.

#### `splunk-hec`: Splunk HTTP Event Collector

```yaml
destination: http
settings:
  preset: splunk-hec
  url: https://splunk.example.com:8088
  auth.token: ${SPLUNK_HEC_TOKEN}
  splunk.index: security          # optional; also splunk.source, splunk.sourcetype, splunk.host
  splunk.ack: indexer             # indexer (default) | accepted
```

Each record's `payload.after` becomes one HEC event: JSON is sent as JSON, UTF-8 text as a JSON string. A record with
no payload (a delete), or one that is neither JSON nor UTF-8 text, fails with `http.preset.record_unsupported`. Up to
1000 records or 1 MiB go in one request to `/services/collector/event`, on a channel (a GUID) chosen at Open.

**When is a record written?** With `splunk.ack: indexer` (the default) a 200 from HEC is not enough: it only means HEC
queued the data. The destination polls `/services/collector/ack` with the request's `ackId` and reports the records
written only when it answers `true`. This needs indexer acknowledgment (`useACK`) on the token, which Splunk
Enterprise offers; Splunk's documentation says Splunk Cloud offers it only for Kinesis Firehose. If no `true` arrives within
`splunk.ack.timeout` (2 minutes), the records are sent again, up to `maxRetries` times; Splunk may then hold them
twice (at-least-once). At Open, with `validateConnection`, the destination checks `/services/collector/health` and
that the token has indexer acknowledgment, and refuses to open with `http.preset.config_rejected` if it does not.

`splunk.ack: accepted` counts HEC's 200 as written. Records can then be lost if Splunk fails before indexing them.
It is never the default; name it only for a HEC without indexer acknowledgment. The destination logs the ack mode at
Open (a warning in `accepted` mode) and sets the gauge `conduit_http_preset_ack_mode{connector_id,preset,mode}`.

**Errors** are classified by the HEC code, not only the HTTP status:

| HEC response | What happens |
| --- | --- |
| `invalid-event-number` N with code 6, 12, 13 or 15 (bad event data) | Record N fails with `http.preset.record_rejected` (the pipeline's DLQ policy applies). Records before N are written only when the response's `ackId` reports `true`; otherwise they are sent again. Records after N are sent again in their own request and confirmed by the same rule before the write returns (see below). |
| Code 1, 2, 3, 4 (token), 7 (index), 10, 11 (channel), 14 (ack disabled), 16 | `http.preset.config_rejected`: every record of the request would fail the same way. |
| 429, 5xx, code 8, 9, 18 to 20 | Retried with backoff (honoring `Retry-After`), then `http.preset.retries_exhausted`. |
| Anything else (a body that is not a HEC response, a 2xx with a non-zero code, an out-of-range event number) | `http.preset.response_unattributable`; no record of the request is written. |
| No `true` for an `ackId` after every resend | `http.preset.ack_timeout`; counted in `conduit_http_ack_timeouts_total`. |

**Records after a refused one.** A write reports the records before the first failure as written and fails every
record from that failure on (the SDK's write contract). So when record N is refused, the destination first sends the
records after N again, as their own request, and confirms them with the same ack rule (in `indexer` mode, their
`ackId` must report `true`). Only then does the write return the error at N. Those records are then in Splunk, yet the
SDK fails them with N: their redelivery after a restart, or their copy in the DLQ, is a **duplicate**. The error says
how many of them were confirmed, and counts only confirmed ones. A further refused record among them is handled the
same way, up to 16 per write; past that, and when their resend fails, the remaining records are only failed, not
sent. In `accepted` mode the same applies, and the records before N, which carry no `ackId`, are sent again as well,
so they are duplicated in Splunk.

**Configuration errors and the DLQ policy.** `http.preset.config_rejected` fails the batch's records rather than leaving
them unacknowledged, because the SDK has no way to stop a destination without failing its records. Keep the default
DLQ policy (stop on the first failure) so that a configuration error stops the pipeline instead of sending records to
the DLQ. The planned fix is an engine change that lets a destination's write declare a fatal code
([ConduitIO/conduit#3800](https://github.com/ConduitIO/conduit/issues/3800)).

**Restarts and load balancers.** HEC numbers `ackId`s per channel from 0, and a splunkd restart starts again from 0 on
the same channel (verified on 10.6.2.5). An `ackId` that comes back twice therefore cannot tell which request it is
about. When that happens, or when a request ends without an answer, the destination discards every `ackId` it is
waiting for, moves to a new channel and sends those records again (they may be duplicated, never lost). Behind a load
balancer, indexer acknowledgment needs sticky sessions: every request of a channel, ack polls included, must reach the
same HEC node, or the `ackId`s of different nodes collide and the records are resent until `http.preset.ack_timeout`.
Splunk sets no cookie of its own; the destination keeps cookies in memory, so a load balancer that pins a client by
cookie works.

### Configuration

<!-- readmegen:destination.parameters.yaml -->
```yaml
version: 2.2
pipelines:
  - id: example
    status: running
    connectors:
      - id: example
        plugin: "http"
        type: destination
        settings:
          # URL is a Go template expression for the URL used in the HTTP
          # request, using Go [templates](https://pkg.go.dev/text/template). The
          # value provided to the template is
          # [opencdc.Record](https://conduitdata.io/docs/using/opencdc-record),
          # so the template has access to all its fields (e.g. .Position, .Key,
          # .Metadata, and so on). We also inject all template functions
          # provided by [sprig](https://masterminds.github.io/sprig/) to make it
          # easier to write templates.
          # Type: string
          # Required: yes
          url: ""
          # AcceptStatus lists extra 2xx statuses that count as delivered, for
          # receivers that answer 202 after durably queueing. Only 200, 201 and
          # 204 are delivered by default: any other 2xx fails with
          # `http.destination.unexpected_2xx`, because "accepted" is not proof
          # the receiver kept the record.
          # Type: string
          # Required: no
          acceptStatus: ""
          # AllowHosts narrows where the destination may connect: the url's host
          # must be in this list. The url template may vary the path and query
          # only, and the scheme, host and port after evaluation must equal the
          # url's.
          # Type: string
          # Required: no
          allowHosts: ""
          # AuthToken is the receiver's token for a preset (for splunk-hec, the
          # HEC token, sent as `Authorization: Splunk <token>`).
          # Type: string
          # Required: no
          auth.token: ""
          # BatchMode sends one request per Conduit batch instead of one per
          # record: `ndjson` (one payload.after per line) or `json-array`. The
          # receiver gives no per-record result, so a failed request fails the
          # whole batch and the SDK retries or fails it as a unit. The url
          # cannot be a template in this mode and records without payload.after
          # (deletes) are refused.
          # Type: string
          # Required: no
          batchMode: "none"
          # FollowRedirects follows redirects (up to 10) that stay on the
          # configured scheme, host and port. Off by default: a redirect to a
          # POST is not proof the receiver kept the record, so a 3xx fails with
          # `http.destination.redirect`.
          # Type: bool
          # Required: no
          followRedirects: "false"
          # Http headers to use in the request, comma separated list of :
          # separated pairs
          # Type: string
          # Required: no
          headers: ""
          # IdempotencyHeader names the header that carries the idempotency key
          # on POST and PATCH requests. The key is the same on every retry of
          # one delivery. It only helps if the receiver honors it: the
          # destination never claims exactly-once. With idempotencyKeyEnabled
          # off no key is sent, and a POST or PATCH that ends with an unknown
          # outcome (the request was sent, no answer came) is not retried,
          # because a retry could apply the record twice.
          # Type: string
          # Required: no
          idempotencyHeader: "Idempotency-Key"
          # IdempotencyKeyEnabled turns the idempotency key on (default). Turn
          # it off for a receiver that rejects unknown headers; a POST or PATCH
          # that ends with an unknown outcome is then not retried (see
          # idempotencyHeader).
          # Type: bool
          # Required: no
          idempotencyKeyEnabled: "true"
          # LegacyStatusHandling restores the previous status handling for two
          # minor releases: any status below 400 is success (including 202 and,
          # with redirects followed within the configured host, 3xx), any 4xx or
          # 5xx fails without retry. Timeouts, host pinning and the idempotency
          # key stay on.
          # Deprecated: it will be removed; set acceptStatus instead.
          # Type: bool
          # Required: no
          legacyStatusHandling: "false"
          # MaxRetries is how many times a request is retried after a transient
          # failure (408, 425, 429, 500, 502, 503, 504, or a transport error),
          # with exponential backoff, honoring Retry-After. Zero disables
          # retries.
          # Type: int
          # Required: no
          maxRetries: "5"
          # HTTP method to use in the request
          # Type: string
          # Required: no
          method: "POST"
          # parameters to use in the request, use params.* as the config key and
          # specify its value, ex: set "params.id" as "1".
          # Type: string
          # Required: no
          params.*: ""
          # Preset names a receiver profile that fixes the request shape, batch
          # limits, auth, response classification and what a success response
          # means: `none` (plain HTTP, the default) or `splunk-hec` (Splunk HTTP
          # Event Collector). With a preset, url is the receiver's base url
          # (scheme, host, port and an optional path prefix), the preset sends
          # one request per batch of up to 1000 records or 1 MiB, and method,
          # batchMode, acceptStatus, followRedirects, legacyStatusHandling and
          # params cannot be set.
          # Type: string
          # Required: no
          preset: "none"
          # RecordHeaders adds the record's identity to every request, so the
          # receiver can tell which record a request is about and what happened
          # to it: the header `X-Conduit-Operation` (create, update, delete or
          # snapshot) and, when the record has a key, `X-Conduit-Key` (the key's
          # bytes, base64 encoded; a structured key is its JSON encoding). The
          # request body is not changed, so a delete arrives with an empty body
          # and these headers. Keys appear in request headers, which proxies and
          # servers may log, and a very large key can exceed a server's header
          # size limit. If you turn this off, a record without a payload.after
          # body (a delete) cannot be sent with POST, PUT or PATCH and the write
          # fails instead, because the request would carry neither a body nor a
          # key.
          # Type: bool
          # Required: no
          recordHeaders: "true"
          # RequestTimeout bounds one request end to end (connect, send,
          # response headers and body). A receiver that accepts the connection
          # and never answers fails the write after this long instead of
          # stalling the pipeline.
          # Type: duration
          # Required: no
          requestTimeout: "30s"
          # RetryBudget bounds the whole delivery of one request, waits
          # included. A Retry-After that does not fit in what is left ends the
          # retries and fails the write, so the pipeline's error policy applies.
          # Type: duration
          # Required: no
          retryBudget: "60s"
          # SplunkAck is what counts as written for splunk-hec. `indexer`
          # (default) waits for HEC indexer acknowledgment: a record is written
          # when the ack id of its request reports true, which needs indexer
          # acknowledgment (useACK) on the token and is available in Splunk
          # Enterprise only. `accepted` counts HEC's 200, which means HEC queued
          # the data, not that it was indexed: records can be lost if Splunk
          # fails before indexing them. Name it only for a HEC without indexer
          # acknowledgment (Splunk Cloud).
          # Type: string
          # Required: no
          splunk.ack: "indexer"
          # SplunkAckPollInterval is the longest wait between two acknowledgment
          # polls. Polls start after 50 ms and back off to it.
          # Type: duration
          # Required: no
          splunk.ack.pollInterval: "1s"
          # SplunkAckTimeout is how long a request waits for its ack id to
          # report true before it is sent again (at-least-once: the resend may
          # duplicate events in Splunk). After maxRetries resends the write
          # fails with `http.preset.ack_timeout`.
          # Type: duration
          # Required: no
          splunk.ack.timeout: "2m"
          # SplunkHost sets the host of every event.
          # Type: string
          # Required: no
          splunk.host: ""
          # SplunkIndex sets the index of every event (empty: the token's
          # default).
          # Type: string
          # Required: no
          splunk.index: ""
          # SplunkSource sets the source of every event.
          # Type: string
          # Required: no
          splunk.source: ""
          # SplunkSourcetype sets the sourcetype of every event.
          # Type: string
          # Required: no
          splunk.sourcetype: ""
          # ValidateConnection sends a HEAD request when opening the connector
          # to check if the connection works.
          # Type: bool
          # Required: no
          validateConnection: "true"
          # Maximum delay before an incomplete batch is written to the
          # destination.
          # Type: duration
          # Required: no
          sdk.batch.delay: "0"
          # Maximum size of batch before it gets written to the destination.
          # Type: int
          # Required: no
          sdk.batch.size: "0"
          # Allow bursts of at most X records (0 or less means that bursts are
          # not limited). Only takes effect if a rate limit per second is set.
          # Note that if `sdk.batch.size` is bigger than `sdk.rate.burst`, the
          # effective batch size will be equal to `sdk.rate.burst`.
          # Type: int
          # Required: no
          sdk.rate.burst: "0"
          # Maximum number of records written per second (0 means no rate
          # limit).
          # Type: float
          # Required: no
          sdk.rate.perSecond: "0"
          # The format of the output record. See the Conduit documentation for a
          # full list of supported formats
          # (https://conduitdata.io/docs/using/connectors/configuration-parameters/output-format).
          # Type: string
          # Required: no
          sdk.record.format: "opencdc/json"
          # Options to configure the chosen output record format. Options are
          # normally key=value pairs separated with comma (e.g.
          # opt1=val2,opt2=val2), except for the `template` record format, where
          # options are a Go template.
          # Type: string
          # Required: no
          sdk.record.format.options: ""
          # Whether to extract and decode the record key with a schema.
          # Type: bool
          # Required: no
          sdk.schema.extract.key.enabled: "true"
          # Whether to extract and decode the record payload with a schema.
          # Type: bool
          # Required: no
          sdk.schema.extract.payload.enabled: "true"
```
<!-- /readmegen:destination.parameters.yaml -->