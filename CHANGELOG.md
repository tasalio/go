# Changelog

## 0.2.0

Implements SDK spec 1.4.0.

### Behaviour

- The key goes as `Authorization: Bearer <key>` on every request to ingest, `/v1/config` included; `X-Tasalio-Key` is no longer sent. Heartbeat pings still carry no key.
- An error's request headers are only `Accept`, `Accept-Language`, `Content-Length`, `Content-Type`, `Host`, `Referer` and `User-Agent`. Every other header is left out, including signature headers such as `Stripe-Signature` and `X-Hub-Signature-256`, which were sent before. With `SendDefaultPii` every header is sent, but one whose name holds `auth`, `token`, `secret`, `key`, `signature`, `cookie` or another sensitive term, or matches `RedactedKeys`, reads `[Filtered]`.
- An error's request URL and a request span's `url.path` are the route template, `/orders/{id}`, or else the path with ids, emails and tokens as `*`. The error's URL no longer carries the scheme and host.
- `Referer`, the `url.full` of `RoundTripper` spans, their `http` breadcrumbs and the URL in a `*url.Error` message lose their userinfo, query and fragment, with the path reduced the same way.

## 0.1.0

First release.
