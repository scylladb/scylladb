*(Dummy entry for preview.)* TLS connections now default to TLS 1.3 only. Clients
that support only TLS 1.2 must be upgraded, or `tls_min_version` set to `1.2`
before upgrading ([#10002](https://github.com/scylladb/scylladb/issues/10002)).
